//! The 0.1.2 additions on the async connection, against a real server: the same calls as
//! `parity.rs`, through `AsyncConnection`.

#![cfg(feature = "async")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::net::IpAddr;

use common::{Server, EVERY_TYPE_SELECT, TYPES_TABLE};
use nusadb::{
    AsyncConnection, BitString, Cidr, CursorOptions, Error, IpNet, MacAddr, Pipeline, Range,
    ScrollMode, ToSql, TypeTag, Value,
};

async fn connect(server: &Server) -> AsyncConnection {
    AsyncConnection::connect_config(&server.config())
        .await
        .unwrap()
}

/// Whether the server runs the statements a pipeline sends before one `Sync` as one transaction
/// (0.1.0-beta.25 on) rather than committing each on its own (older servers).
async fn sync_is_one_transaction(server: &Server) -> bool {
    let mut conn = connect(server).await;
    conn.execute("CREATE TABLE IF NOT EXISTS sync_probe (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.execute("DELETE FROM sync_probe").await.unwrap();
    let mut probe = Pipeline::new();
    probe
        .push("INSERT INTO sync_probe VALUES (1)", &[])
        .unwrap()
        .push("INSERT INTO sync_probe VALUES (1)", &[])
        .unwrap();
    assert!(conn.run_pipeline(&probe).await.is_err());
    let left: i64 = conn
        .query("SELECT count(*) FROM sync_probe")
        .await
        .unwrap()
        .rows[0]
        .get(0)
        .unwrap();
    left == 0
}

#[tokio::test]
async fn async_new_types_and_typed_arrays() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    conn.execute(TYPES_TABLE).await.unwrap();
    let host: IpAddr = "::1".parse().unwrap();
    let net: IpNet = "2001:db8::1/64".parse().unwrap();
    let block: Cidr = "2001:db8::/32".parse().unwrap();
    let mac: MacAddr = "08:00:2b:01:02:03".parse().unwrap();
    let bits = BitString::new("10110").unwrap();
    let span: Range<i64> = Range::closed_open(-5, 5);
    conn.query_params(
        "INSERT INTO kinds (id, mac, host, net, block, bits, r8) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        &[&1_i64, &mac, &host, &net, &block, &bits, &span],
    )
    .await
    .unwrap();
    let result = conn
        .query("SELECT mac, host, net, block, bits, r8 FROM kinds")
        .await
        .unwrap();
    assert_eq!(
        result.column_types,
        [
            TypeTag::Macaddr,
            TypeTag::Inet,
            TypeTag::Inet,
            TypeTag::Cidr,
            TypeTag::Varbit,
            TypeTag::Range
        ]
    );
    let row = &result.rows[0];
    assert_eq!(row.get::<MacAddr>(0).unwrap(), mac);
    assert_eq!(row.get::<IpAddr>(1).unwrap(), host);
    assert_eq!(row.get::<IpNet>(2).unwrap(), net);
    assert_eq!(row.get::<Cidr>(3).unwrap(), block);
    assert_eq!(row.get::<BitString>(4).unwrap(), bits);
    assert_eq!(row.get::<Range<i64>>(5).unwrap(), span);

    let arrays = conn
        .query("SELECT ARRAY[1,2], ARRAY['x','y z'], ARRAY['2024-01-01'::date]")
        .await
        .unwrap();
    assert_eq!(
        arrays.column_types,
        [
            TypeTag::ArrayOf(0x02),
            TypeTag::ArrayOf(0x05),
            TypeTag::ArrayOf(0x07)
        ]
    );
    assert_eq!(arrays.rows[0].get::<Vec<i64>>(0).unwrap(), vec![1, 2]);
    assert_eq!(
        arrays.rows[0].get::<Vec<String>>(1).unwrap(),
        vec!["x".to_owned(), "y z".to_owned()]
    );
    #[cfg(feature = "chrono")]
    assert_eq!(
        arrays.rows[0].get::<Vec<chrono::NaiveDate>>(2).unwrap(),
        vec![chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()]
    );
}

#[tokio::test]
async fn async_batches_and_pipelines() {
    let Some(server) = Server::start() else {
        return;
    };
    let one_transaction = sync_is_one_transaction(&server).await;
    let mut conn = connect(&server).await;
    conn.execute("CREATE TABLE b (id INT PRIMARY KEY, label TEXT)")
        .await
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=300_i64)
        .map(|i| vec![Value::Int(i), Value::Text(format!("{i}"))])
        .collect();
    assert_eq!(
        conn.execute_many("INSERT INTO b VALUES ($1, $2)", &rows)
            .await
            .unwrap(),
        300
    );
    let dup: Vec<[&dyn ToSql; 2]> = vec![[&301_i64, &"a"], [&1_i64, &"b"], [&302_i64, &"c"]];
    let err = conn
        .execute_many("INSERT INTO b VALUES ($1, $2)", &dup)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(nusadb::sqlstate::UNIQUE_VIOLATION));
    let count: i64 = conn.query("SELECT count(*) FROM b").await.unwrap().rows[0]
        .get(0)
        .unwrap();
    // Outside a transaction the call is one transaction: the row before the failing one is gone.
    assert_eq!(count, 300);
    assert!(!conn.in_transaction());
    // The failing row first, in the middle and last; in one chunk and across several.
    for size in [3_i64, 600] {
        for at in [0, size / 2, size - 1] {
            let rows: Vec<[i64; 2]> = (0..size)
                .map(|i| [if i == at { 1 } else { 1000 + i }, i])
                .collect();
            let err = conn
                .execute_many("INSERT INTO b VALUES ($1, $2::text)", &rows)
                .await
                .unwrap_err();
            assert_eq!(err.code(), Some(nusadb::sqlstate::UNIQUE_VIOLATION));
            let count: i64 = conn.query("SELECT count(*) FROM b").await.unwrap().rows[0]
                .get(0)
                .unwrap();
            assert_eq!(count, 300, "{size} rows, failing at {at}");
            assert!(!conn.in_transaction(), "{size} rows, failing at {at}");
        }
    }
    conn.execute("INSERT INTO b VALUES (301, 'x')")
        .await
        .unwrap();

    let mut pipeline = Pipeline::new();
    pipeline
        .push("DELETE FROM b WHERE id > $1", &[&300_i64])
        .unwrap()
        .push("SELECT count(*) FROM b", &[])
        .unwrap()
        .push("SELECT nope FROM b", &[])
        .unwrap()
        .push("DELETE FROM b", &[])
        .unwrap();
    match conn.run_pipeline(&pipeline).await.unwrap_err() {
        Error::Pipeline {
            index,
            source,
            completed,
        } => {
            assert_eq!(index, 2);
            assert_eq!(source.code(), Some(nusadb::sqlstate::UNDEFINED_COLUMN));
            assert_eq!(completed[0].affected(), 1);
            assert_eq!(completed[1].rows[0].get::<i64>(0).unwrap(), 300);
        }
        other => panic!("{other:?}"),
    }
    let count: i64 = conn.query("SELECT count(*) FROM b").await.unwrap().rows[0]
        .get(0)
        .unwrap();
    // The DELETE after the failure did not run. The one before it shared its Sync: a server that
    // runs a Sync as one transaction rolled it back, an older one committed it.
    assert_eq!(count, if one_transaction { 301 } else { 300 });
}

#[tokio::test]
async fn async_execute_many_runs_again_after_a_write_conflict() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    let update = "UPDATE hot SET n = n + 10 WHERE id = $1";
    let values =
        |rows: Vec<nusadb::Row>| -> Vec<i64> { rows.iter().map(|r| r.get(0).unwrap()).collect() };
    for in_transaction in [false, true] {
        conn.execute("DROP TABLE IF EXISTS hot").await.unwrap();
        conn.execute("CREATE TABLE hot (id INT PRIMARY KEY, n INT)")
            .await
            .unwrap();
        conn.execute("INSERT INTO hot VALUES (0, 0), (1, 0), (2, 0)")
            .await
            .unwrap();
        // A second connection holds row 1 and commits after 30 ms: the batch hits a write
        // conflict at once.
        let mut holder = connect(&server).await;
        holder.begin().await.unwrap();
        holder
            .execute("UPDATE hot SET n = n + 1 WHERE id = 1")
            .await
            .unwrap();
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            holder.commit().await.unwrap();
        });
        if in_transaction {
            // Inside the caller's transaction the conflict is the caller's to retry.
            conn.begin().await.unwrap();
            let err = conn
                .execute_many(update, [[0_i64], [1], [2]])
                .await
                .unwrap_err();
            assert_eq!(err.code(), Some("40001"));
            conn.rollback().await.unwrap();
            release.await.unwrap();
            let rows = conn
                .query("SELECT n FROM hot ORDER BY id")
                .await
                .unwrap()
                .rows;
            assert_eq!(values(rows), [0, 1, 0]);
        } else {
            let count = conn
                .execute_many(update, [[0_i64], [1], [2]])
                .await
                .unwrap();
            release.await.unwrap();
            assert_eq!(count, 3);
            assert!(!conn.in_transaction());
            let rows = conn
                .query("SELECT n FROM hot ORDER BY id")
                .await
                .unwrap()
                .rows;
            // 11: the batch ran again after the holder's commit.
            assert_eq!(values(rows), [10, 11, 10]);
        }
    }
}

#[tokio::test]
async fn async_cursors() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    conn.execute("CREATE TABLE c (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.execute("INSERT INTO c SELECT g FROM generate_series(1, 30) AS g")
        .await
        .unwrap();
    let err = conn
        .declare_cursor("outside", "SELECT id FROM c", &[])
        .await
        .err()
        .unwrap();
    assert_eq!(
        err.code(),
        Some(nusadb::sqlstate::NO_ACTIVE_SQL_TRANSACTION)
    );

    conn.begin().await.unwrap();
    {
        let mut cur = conn
            .declare_cursor_with(
                "cur",
                "SELECT id FROM c WHERE id <= $1 ORDER BY id",
                &[&20_i64],
                CursorOptions::new().scroll(true).itersize(4),
            )
            .await
            .unwrap();
        assert_eq!(cur.fetch(2).await.unwrap().len(), 2);
        let mut seen = Vec::new();
        while let Some(row) = cur.next().await {
            seen.push(row.unwrap().get::<i64>(0).unwrap());
            if seen.len() == 5 {
                break;
            }
        }
        assert_eq!(seen, [3, 4, 5, 6, 7]);
        assert!(cur.scroll(-7, ScrollMode::Relative).await.unwrap());
        assert_eq!(
            cur.fetch_one()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap(),
            1
        );
        assert!(!cur.scroll(25, ScrollMode::Absolute).await.unwrap());
        assert_eq!(cur.fetch_all().await.unwrap().len(), 19);
        cur.close().await.unwrap();
    }
    {
        let mut dropped = conn
            .declare_cursor("dropped", "SELECT id FROM c", &[])
            .await
            .unwrap();
        assert_eq!(dropped.fetch(1).await.unwrap().len(), 1);
    }
    // Closed before this statement, so the name is free.
    let again = conn
        .declare_cursor("dropped", "SELECT id FROM c", &[])
        .await
        .unwrap();
    again.close().await.unwrap();
    conn.commit().await.unwrap();

    let mut held = conn
        .declare_cursor_with(
            "held",
            "SELECT id FROM c",
            &[],
            CursorOptions::new().hold(true),
        )
        .await
        .unwrap();
    assert_eq!(held.fetch_all().await.unwrap().len(), 30);
    held.close().await.unwrap();
}

#[tokio::test]
async fn async_copy_rows_and_binary() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY, note TEXT, d DATE, r INT4RANGE)")
        .await
        .unwrap();
    let day = Value::Typed {
        tag: TypeTag::Date,
        text: "2024-01-02".to_owned(),
    };
    let span = Range::closed_open(1_i32, 3);
    let rows: Vec<Vec<&dyn ToSql>> = vec![
        vec![&1_i64, &"a\tb\nc\\d", &day, &span],
        vec![&2_i64, &Option::<&str>::None, &Option::<i64>::None, &span],
    ];
    assert_eq!(
        conn.copy_in_rows("COPY t FROM STDIN", &rows).await.unwrap(),
        2
    );
    let text = conn.copy_out_rows("COPY t TO STDOUT").await.unwrap();
    assert_eq!(text.len(), 2);
    let types = [TypeTag::Int, TypeTag::Text, TypeTag::Date, TypeTag::Range];
    let binary = conn
        .copy_out_binary("COPY t TO STDOUT WITH (FORMAT binary)", &types)
        .await
        .unwrap();
    let queried = conn.query("SELECT * FROM t").await.unwrap();
    let mut by_id = binary.clone();
    by_id.sort_by_key(|r| r[0].as_i64());
    let mut expected: Vec<Vec<Value>> = queried.rows.iter().map(|r| r.values().to_vec()).collect();
    expected.sort_by_key(|r| r[0].as_i64());
    assert_eq!(by_id, expected);

    conn.execute("CREATE TABLE t2 (id INT PRIMARY KEY, note TEXT, d DATE, r INT4RANGE)")
        .await
        .unwrap();
    assert_eq!(
        conn.copy_in_binary("COPY t2 FROM STDIN WITH (FORMAT binary)", &types, &binary)
            .await
            .unwrap(),
        2
    );
    let one: Vec<[i64; 1]> = vec![[9]];
    assert!(matches!(
        conn.copy_in_rows("COPY t2 (id) FROM STDIN BINARY", &one)
            .await,
        Err(Error::Usage(_))
    ));
    let bad: Vec<[&dyn ToSql; 1]> = vec![[&"x"]];
    assert!(matches!(
        conn.copy_in_binary("COPY t2 (id) FROM STDIN BINARY", &[TypeTag::Int], &bad)
            .await,
        Err(Error::Conversion(_))
    ));
    assert!(!conn.is_broken());
    let count: i64 = conn.query("SELECT count(*) FROM t2").await.unwrap().rows[0]
        .get(0)
        .unwrap();
    assert_eq!(count, 2);
}

#[tokio::test]
async fn async_binary_results_and_auto_prepare() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    let text = conn.query_params(EVERY_TYPE_SELECT, &[]).await.unwrap();
    let binary = conn.query_binary(EVERY_TYPE_SELECT, &[]).await.unwrap();
    assert_eq!(text.rows[0].values(), binary.rows[0].values());

    let config = nusadb::Config {
        binary_results: true,
        prepare_threshold: Some(1),
        ..server.config()
    };
    let mut bin = AsyncConnection::connect_config(&config).await.unwrap();
    for _ in 0..3 {
        let again = bin.query_params(EVERY_TYPE_SELECT, &[]).await.unwrap();
        assert_eq!(again.rows[0].values(), text.rows[0].values());
    }
    let mut stream = bin
        .query_stream_with("SELECT g FROM generate_series(1, 5) AS g", &[], 2)
        .await
        .unwrap();
    let mut sum = 0;
    while let Some(row) = stream.next().await {
        sum += row.unwrap().get::<i64>(0).unwrap();
    }
    assert_eq!(sum, 15);
    drop(stream);

    // The shared client follows the connection's binary setting.
    let client = nusadb::AsyncClient::from_connection(bin).await.unwrap();
    let shared = client.query_params(EVERY_TYPE_SELECT, &[]).await.unwrap();
    assert_eq!(shared.rows[0].values(), text.rows[0].values());
}

#[tokio::test]
async fn async_composite_types() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server).await;
    conn.execute("CREATE TYPE money_pair AS (amount NUMERIC, cur TEXT)")
        .await
        .unwrap();
    let ty = conn.composite_type("money_pair").await.unwrap();
    assert_eq!(ty.fields().len(), 2);
    let value = conn
        .query("SELECT ROW(12.5, 'IDR')::money_pair")
        .await
        .unwrap()
        .rows
        .remove(0);
    let record = ty.parse(value.value(0).unwrap()).unwrap();
    assert_eq!(record.value(0), Some(&Value::Numeric("12.5".to_owned())));
    assert_eq!(record.get_by_name::<String>("cur").unwrap(), "IDR");
}

/// The new async calls can run inside `tokio::spawn`: their futures are `Send`.
#[allow(dead_code)]
fn the_new_futures_are_send(mut conn: AsyncConnection) {
    tokio::spawn(async move {
        let rows: Vec<[&dyn ToSql; 1]> = vec![[&1_i64]];
        let _ = conn.execute_many("INSERT INTO t VALUES ($1)", &rows).await;
        let _ = conn.run_pipeline(&Pipeline::new()).await;
        let _ = conn.copy_in_rows("COPY t FROM STDIN", &rows).await;
        let _ = conn
            .copy_in_binary("COPY t FROM STDIN BINARY", &[TypeTag::Int], &rows)
            .await;
        let _ = conn.copy_out_rows("COPY t TO STDOUT").await;
        let _ = conn.query_binary("SELECT 1", &[]).await;
        let _ = conn.composite_type("t").await;
        let _ = conn.prepared_transactions().await;
        if let Ok(mut cur) = conn.declare_cursor("c", "SELECT 1", &[]).await {
            let _ = cur.next().await;
            let _ = cur.scroll(1, ScrollMode::Relative).await;
        }
    });
}
