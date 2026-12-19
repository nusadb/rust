//! Integration tests for the 0.1.2 additions on the sync connection, against a real server: the
//! new types, element-typed arrays, batches and pipelines, cursors, row and binary COPY, binary
//! results, SQL composition, automatic preparing and composite types.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::ops::Bound;

use common::{Server, EVERY_TYPE_SELECT, TYPES_TABLE};
use nusadb::sql::Sql;
use nusadb::{
    BitString, Cidr, Connection, CursorOptions, Error, FromRecord, IpNet, MacAddr, Pipeline, Range,
    Record, ScrollMode, ToSql, TsQuery, TsVector, TypeTag, Value, Xml,
};

fn connect(server: &Server) -> Connection {
    Connection::connect_config(&server.config()).unwrap()
}

/// Whether the server runs the statements a pipeline sends before one `Sync` as one transaction
/// (0.1.0-beta.25 on) rather than committing each on its own (older servers).
fn sync_is_one_transaction(server: &Server) -> bool {
    let mut conn = connect(server);
    conn.execute("CREATE TABLE IF NOT EXISTS sync_probe (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("DELETE FROM sync_probe").unwrap();
    let mut probe = Pipeline::new();
    probe
        .push("INSERT INTO sync_probe VALUES (1)", &[])
        .unwrap()
        .push("INSERT INTO sync_probe VALUES (1)", &[])
        .unwrap();
    assert!(conn.run_pipeline(&probe).is_err());
    let left: i64 = conn.query("SELECT count(*) FROM sync_probe").unwrap().rows[0]
        .get(0)
        .unwrap();
    left == 0
}

fn count(conn: &mut Connection, sql: &str) -> i64 {
    conn.query(sql).unwrap().rows[0].get(0).unwrap()
}

#[test]
fn new_types_bind_with_their_tags_and_read_back() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute(TYPES_TABLE).unwrap();

    let host: IpAddr = "10.1.2.3".parse().unwrap();
    let net: IpNet = "192.168.1.5/24".parse().unwrap();
    let block: Cidr = "10.0.0.0/8".parse().unwrap();
    let mac: MacAddr = "08:00:2b:01:02:03".parse().unwrap();
    let mac8: MacAddr = "08:00:2b:01:02:03:04:05".parse().unwrap();
    let flags = BitString::new("1011").unwrap();
    let bits = BitString::from_bits([true, false, true]);
    let r4: Range<i32> = Range::closed_open(1, 10);
    let r8: Range<i64> = Range::new(Bound::Unbounded, Bound::Excluded(5));
    let rn = Value::Typed {
        tag: TypeTag::Range,
        text: "(1.5,2.25]".to_owned(),
    };
    let rd = Value::Typed {
        tag: TypeTag::Range,
        text: "[2024-01-01,2024-02-01)".to_owned(),
    };
    let rt = Value::Typed {
        tag: TypeTag::Range,
        text: "[\"2024-01-01 10:00:00\",)".to_owned(),
    };
    let rz = Value::Typed {
        tag: TypeTag::Range,
        text: "(,\"2024-01-01 10:00:00+00\"]".to_owned(),
    };
    let doc = TsVector::from("a fat cat");
    let q = TsQuery::from("fat & cat");
    let x = Xml::from("<a>x</a>");
    let inserted = conn
        .query_params(
            // A bit string binds as VARBIT; this server takes one into a BIT(n) column only
            // through a cast.
            "INSERT INTO kinds VALUES \
             ($1,$2,$3,$4,$5,$6,$7::bit(4),$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
            &[
                &1_i64, &mac, &mac8, &host, &net, &block, &flags, &bits, &r4, &r8, &rn, &rd, &rt,
                &rz, &doc, &q, &x,
            ],
        )
        .unwrap();
    assert_eq!(inserted.affected(), 1);

    let result = conn.query("SELECT * FROM kinds").unwrap();
    assert_eq!(
        &result.column_types[1..],
        &[
            TypeTag::Macaddr,
            TypeTag::Macaddr8,
            TypeTag::Inet,
            TypeTag::Inet,
            TypeTag::Cidr,
            TypeTag::Bit,
            TypeTag::Varbit,
            TypeTag::Range,
            TypeTag::Range,
            TypeTag::Range,
            TypeTag::Range,
            TypeTag::Range,
            TypeTag::Range,
            TypeTag::Tsvector,
            TypeTag::Tsquery,
            TypeTag::Xml,
        ]
    );
    let row = &result.rows[0];
    assert_eq!(row.get::<MacAddr>(1).unwrap(), mac);
    assert_eq!(row.get::<MacAddr>(2).unwrap(), mac8);
    assert_eq!(row.get::<IpAddr>(3).unwrap(), host);
    assert_eq!(row.get::<Ipv4Addr>(3).unwrap(), Ipv4Addr::new(10, 1, 2, 3));
    assert_eq!(row.get::<IpNet>(4).unwrap(), net);
    let err = row.get::<IpAddr>(4).unwrap_err();
    assert!(err.to_string().contains("IpNet"), "{err}");
    assert_eq!(row.get::<Cidr>(5).unwrap(), block);
    assert_eq!(row.get::<BitString>(6).unwrap(), flags);
    assert_eq!(row.get::<BitString>(7).unwrap(), bits);
    assert_eq!(row.get::<Range<i32>>(8).unwrap(), r4);
    assert_eq!(row.get::<Range<i64>>(9).unwrap(), r8);
    assert_eq!(row.get::<String>(10).unwrap(), "(1.5,2.25]");
    assert_eq!(row.get::<TsVector>(14).unwrap().as_str(), "'a' 'cat' 'fat'");
    assert_eq!(
        row.get::<TsQuery>(15).unwrap(),
        TsQuery::from("'fat' & 'cat'")
    );
    assert_eq!(row.get::<Xml>(16).unwrap(), x);

    // Each parameter declares its own tag, so the server types `$1` by it alone.
    for (param, tag) in [
        (&host as &dyn ToSql, TypeTag::Inet),
        (&net, TypeTag::Inet),
        (&block, TypeTag::Cidr),
        (&mac, TypeTag::Macaddr),
        (&mac8, TypeTag::Macaddr8),
        (&bits, TypeTag::Varbit),
        (&doc, TypeTag::Tsvector),
        (&q, TypeTag::Tsquery),
        (&x, TypeTag::Xml),
    ] {
        let echoed = conn.query_params("SELECT $1", &[param]).unwrap();
        assert_eq!(echoed.column_types[0], tag, "{:?}", param.to_sql_text());
    }
    // A host bit set past the prefix is a host in a network, not a network.
    assert!("10.0.0.1/8".parse::<Cidr>().is_err());
    // A discrete range comes back in its [) form.
    let closed: Range<i64> = Range::new(Bound::Included(1), Bound::Included(10));
    let echoed = conn
        .query_params("SELECT $1::int8range", &[&closed])
        .unwrap();
    assert_eq!(
        echoed.rows[0].get::<Range<i64>>(0).unwrap(),
        Range::closed_open(1, 11)
    );
    assert!(echoed.rows[0].get::<Range<i64>>(0).unwrap().contains(&10));
    let empty: Range<i32> = conn.query("SELECT 'empty'::int4range").unwrap().rows[0]
        .get(0)
        .unwrap();
    assert!(empty.is_empty());
}

#[cfg(feature = "chrono")]
#[test]
fn chrono_and_decimal_ranges_round_trip() {
    use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let day = |d| NaiveDate::from_ymd_opt(2024, 1, d).unwrap();
    let dates: Range<NaiveDate> = Range::closed_open(day(1), day(31));
    let start: NaiveDateTime = day(1).and_hms_micro_opt(10, 0, 0, 500_000).unwrap();
    let stamps: Range<NaiveDateTime> = Range::new(Bound::Included(start), Bound::Unbounded);
    let instant: DateTime<Utc> = Utc.with_ymd_and_hms(2024, 1, 1, 10, 0, 0).unwrap();
    let zoned: Range<DateTime<Utc>> = Range::new(Bound::Unbounded, Bound::Included(instant));
    let row = &conn
        .query_params(
            "SELECT $1::daterange, $2::tsrange, $3::tstzrange",
            &[&dates, &stamps, &zoned],
        )
        .unwrap()
        .rows[0];
    assert_eq!(row.get::<Range<NaiveDate>>(0).unwrap(), dates);
    assert_eq!(row.get::<Range<NaiveDateTime>>(1).unwrap(), stamps);
    assert_eq!(row.get::<Range<DateTime<Utc>>>(2).unwrap(), zoned);

    #[cfg(feature = "decimal")]
    {
        use rust_decimal::Decimal;
        let numbers: Range<Decimal> = Range::new(
            Bound::Excluded("1.5".parse().unwrap()),
            Bound::Included("2.25".parse().unwrap()),
        );
        let row = &conn
            .query_params("SELECT $1::numrange", &[&numbers])
            .unwrap()
            .rows[0];
        assert_eq!(row.get::<Range<Decimal>>(0).unwrap(), numbers);
    }
}

#[test]
fn arrays_carry_their_element_type() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let result = conn
        .query(
            "SELECT ARRAY[1,NULL,3], ARRAY[1.5::float8], ARRAY[true,false], ARRAY['a b','',NULL], \
             ARRAY['2024-01-01'::date], ARRAY['10:00:00.25'::time], \
             ARRAY['2024-01-01 10:00'::timestamp], ARRAY['2024-01-01 10:00+00'::timestamptz], \
             ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid], ARRAY[1.50::numeric]",
        )
        .unwrap();
    assert_eq!(
        result.column_types,
        [0x02, 0x03, 0x01, 0x05, 0x07, 0x08, 0x0A, 0x0B, 0x0D, 0x04]
            .map(TypeTag::ArrayOf)
            .to_vec()
    );
    assert_eq!(result.column_types[0].name(), "INT[]");
    let row = &result.rows[0];
    assert_eq!(
        row.get::<Vec<Option<i64>>>(0).unwrap(),
        vec![Some(1), None, Some(3)]
    );
    assert!(row.get::<Vec<i64>>(0).is_err(), "a NULL needs Option");
    assert_eq!(
        row.value(0).unwrap().array_elements().unwrap(),
        vec![Value::Int(1), Value::Null, Value::Int(3)]
    );
    assert_eq!(row.get::<Vec<f64>>(1).unwrap(), vec![1.5]);
    assert_eq!(row.get::<Vec<bool>>(2).unwrap(), vec![true, false]);
    assert_eq!(
        row.get::<Vec<Value>>(2).unwrap(),
        vec![Value::Bool(true), Value::Bool(false)]
    );
    assert_eq!(
        row.get::<Vec<Option<String>>>(3).unwrap(),
        vec![Some("a b".to_owned()), Some(String::new()), None]
    );
    assert_eq!(
        row.get::<Vec<Value>>(4).unwrap(),
        vec![Value::Typed {
            tag: TypeTag::Date,
            text: "2024-01-01".to_owned()
        }]
    );
    assert_eq!(
        row.get::<Vec<Value>>(9).unwrap(),
        vec![Value::Numeric("1.50".to_owned())]
    );
    #[cfg(feature = "chrono")]
    {
        use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
        let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        assert_eq!(row.get::<Vec<NaiveDate>>(4).unwrap(), vec![date]);
        assert_eq!(
            row.get::<Vec<NaiveTime>>(5).unwrap(),
            vec![NaiveTime::from_hms_milli_opt(10, 0, 0, 250).unwrap()]
        );
        let at_ten: NaiveDateTime = date.and_hms_opt(10, 0, 0).unwrap();
        assert_eq!(row.get::<Vec<NaiveDateTime>>(6).unwrap(), vec![at_ten]);
        assert_eq!(
            row.get::<Vec<DateTime<Utc>>>(7).unwrap(),
            vec![at_ten.and_utc()]
        );
        // And back as a parameter.
        conn.execute("CREATE TABLE days (d DATE[])").unwrap();
        conn.query_params(
            "INSERT INTO days VALUES ($1)",
            &[&vec![date, date.succ_opt().unwrap()]],
        )
        .unwrap();
        let back: Vec<NaiveDate> = conn.query("SELECT d FROM days").unwrap().rows[0]
            .get(0)
            .unwrap();
        assert_eq!(back.len(), 2);
    }
    #[cfg(feature = "uuid")]
    assert_eq!(
        row.get::<Vec<uuid::Uuid>>(8).unwrap(),
        vec!["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
            .parse::<uuid::Uuid>()
            .unwrap()]
    );
    #[cfg(feature = "decimal")]
    assert_eq!(
        row.get::<Vec<rust_decimal::Decimal>>(9).unwrap(),
        vec!["1.50".parse().unwrap()]
    );
}

#[test]
fn execute_many_pipelines_and_stops_at_the_first_error() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute("CREATE TABLE b (id INT PRIMARY KEY, label TEXT)")
        .unwrap();

    // More rows than one chunk, with a NULL among the labels, which changes the parameter types.
    let rows: Vec<Vec<Value>> = (1..=600_i64)
        .map(|i| {
            let label = if i % 7 == 0 {
                Value::Null
            } else {
                Value::Text(format!("row {i}"))
            };
            vec![Value::Int(i), label]
        })
        .collect();
    let inserted = conn
        .execute_many("INSERT INTO b VALUES ($1, $2)", &rows)
        .unwrap();
    assert_eq!(inserted, 600);
    let nulls: i64 = conn
        .query("SELECT count(*) FROM b WHERE label IS NULL")
        .unwrap()
        .rows[0]
        .get(0)
        .unwrap();
    assert_eq!(nulls, 85);

    // A row whose parameter changes type is parsed again for it: text that is not a number
    // would be refused as the INT the first row declared.
    let changing: Vec<Vec<Value>> = vec![
        vec![Value::Int(700), Value::Int(5)],
        vec![Value::Int(701), Value::Text("abc".to_owned())],
    ];
    assert_eq!(
        conn.execute_many("INSERT INTO b VALUES ($1, $2::text)", &changing)
            .unwrap(),
        2
    );
    conn.execute("DELETE FROM b WHERE id >= 700").unwrap();

    // A duplicate key part way: the first error comes back, and outside a transaction the call is
    // one transaction, so the rows before it are rolled back with it.
    let batch: Vec<[&dyn ToSql; 2]> = vec![
        [&601_i64, &"a"],
        [&602_i64, &"b"],
        [&1_i64, &"dup"],
        [&603_i64, &"c"],
    ];
    let err = conn
        .execute_many("INSERT INTO b VALUES ($1, $2)", &batch)
        .unwrap_err();
    assert_eq!(err.code(), Some(nusadb::sqlstate::UNIQUE_VIOLATION));
    let count: i64 = conn.query("SELECT count(*) FROM b").unwrap().rows[0]
        .get(0)
        .unwrap();
    assert_eq!(count, 600, "none of the batch's rows stayed");
    assert!(!conn.in_transaction());

    // Inside a transaction the whole batch rolls back with it.
    conn.begin().unwrap();
    assert!(conn
        .execute_many("INSERT INTO b VALUES ($1, $2)", &batch)
        .is_err());
    conn.rollback().unwrap();
    let count: i64 = conn.query("SELECT count(*) FROM b").unwrap().rows[0]
        .get(0)
        .unwrap();
    assert_eq!(count, 600);

    // Updates report what they touched, and an empty batch does nothing.
    let ids: Vec<[i64; 1]> = vec![[1], [2], [999]];
    assert_eq!(
        conn.execute_many("UPDATE b SET label = 'x' WHERE id = $1", &ids)
            .unwrap(),
        2
    );
    let none: Vec<[i64; 1]> = Vec::new();
    assert_eq!(conn.execute_many("DELETE FROM b", &none).unwrap(), 0);
    assert_eq!(conn.query("SELECT 1").unwrap().rows.len(), 1);
}

/// Write row `id` of `hot` in an open transaction on a second connection, so a batch touching it
/// hits a write conflict (40001) at once, and commit after `millis` on another thread.
fn hold(server: &Server, id: i64, millis: u64) -> std::thread::JoinHandle<()> {
    let mut holder = connect(server);
    holder.begin().unwrap();
    holder
        .query_params("UPDATE hot SET n = n + 1 WHERE id = $1", &[&id])
        .unwrap();
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(millis));
        holder.commit().unwrap();
    })
}

fn hot_table(conn: &mut Connection, rows: i64) {
    conn.execute("DROP TABLE IF EXISTS hot").unwrap();
    conn.execute("CREATE TABLE hot (id INT PRIMARY KEY, n INT)")
        .unwrap();
    conn.execute(&format!(
        "INSERT INTO hot SELECT g, 0 FROM generate_series(0, {}) AS g",
        rows - 1
    ))
    .unwrap();
}

fn hot_values(conn: &mut Connection) -> Vec<i64> {
    conn.query("SELECT n FROM hot ORDER BY id")
        .unwrap()
        .rows
        .iter()
        .map(|r| r.get(0).unwrap())
        .collect()
}

#[test]
fn execute_many_runs_again_after_a_write_conflict() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let update = "UPDATE hot SET n = n + 10 WHERE id = $1";
    for size in [3_i64, 600] {
        hot_table(&mut conn, size);
        let holder = hold(&server, 1, 30);
        let ids: Vec<[i64; 1]> = (0..size).map(|i| [i]).collect();
        let count = conn.execute_many(update, &ids).unwrap();
        holder.join().unwrap();
        assert_eq!(
            count, size as u64,
            "the count of the attempt that went through"
        );
        assert!(!conn.in_transaction());
        let n = hot_values(&mut conn);
        // 11, not 10: the batch saw the holder's commit, so it ran again after it (a write conflict
        // does not wait).
        assert_eq!(n[1], 11, "{size} rows");
        assert_eq!(n.iter().filter(|v| **v == 10).count() as i64, size - 1);
    }

    // Inside the caller's transaction the conflict is the caller's to retry.
    hot_table(&mut conn, 3);
    let holder = hold(&server, 1, 30);
    conn.begin().unwrap();
    let err = conn.execute_many(update, [[0_i64], [1], [2]]).unwrap_err();
    assert_eq!(err.code(), Some("40001"));
    conn.rollback().unwrap();
    holder.join().unwrap();
    assert_eq!(hot_values(&mut conn), [0, 1, 0]);

    // The retries are bounded: a row held for longer than they last fails the call.
    hot_table(&mut conn, 3);
    let holder = hold(&server, 1, 3_000);
    let started = std::time::Instant::now();
    let err = conn.execute_many(update, [[0_i64], [1], [2]]).unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_millis(2_500));
    assert_eq!(err.code(), Some("40001"));
    assert!(!conn.in_transaction());
    assert_eq!(hot_values(&mut conn), [0, 0, 0]);
    holder.join().unwrap();
}

#[test]
fn execute_many_applies_none_of_its_rows_when_one_fails() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute("CREATE TABLE em (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO em VALUES (-1)").unwrap();
    // The failing row first, in the middle and last; in one chunk and across several.
    for size in [3_i64, 600] {
        for at in [0, size / 2, size - 1] {
            let rows: Vec<[i64; 1]> = (0..size).map(|i| [if i == at { -1 } else { i }]).collect();
            let err = conn
                .execute_many("INSERT INTO em VALUES ($1)", &rows)
                .unwrap_err();
            assert_eq!(
                err.code(),
                Some(nusadb::sqlstate::UNIQUE_VIOLATION),
                "{size} rows, failing at {at}"
            );
            assert_eq!(
                count(&mut conn, "SELECT count(*) FROM em"),
                1,
                "{size} rows, failing at {at}"
            );
            assert!(!conn.in_transaction(), "{size} rows, failing at {at}");
        }
    }
    // A row whose value cannot be rendered, in the second chunk, takes back the first chunk too.
    struct Unrenderable(i64);
    impl ToSql for Unrenderable {
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(self.0.to_string().into_bytes())
        }
        fn try_to_sql_text(&self) -> nusadb::Result<Option<Vec<u8>>> {
            if self.0 == 280 {
                Err(Error::Conversion("cannot render 280".to_owned()))
            } else {
                Ok(self.to_sql_text())
            }
        }
    }
    let rows: Vec<[Unrenderable; 1]> = (0..300_i64).map(|i| [Unrenderable(i)]).collect();
    assert!(matches!(
        conn.execute_many("INSERT INTO em VALUES ($1::int)", &rows),
        Err(Error::Conversion(_))
    ));
    assert_eq!(count(&mut conn, "SELECT count(*) FROM em"), 1);
    assert!(!conn.in_transaction());
    // A whole batch across chunks commits, and the connection is outside a transaction after.
    let rows: Vec<[i64; 1]> = (0..512_i64).map(|i| [i]).collect();
    assert_eq!(
        conn.execute_many("INSERT INTO em VALUES ($1)", &rows)
            .unwrap(),
        512
    );
    assert!(!conn.in_transaction());
    assert_eq!(count(&mut conn, "SELECT count(*) FROM em"), 513);
    // Inside a transaction the call is part of it.
    conn.begin().unwrap();
    conn.execute("INSERT INTO em VALUES (1000)").unwrap();
    assert_eq!(
        conn.execute_many("INSERT INTO em VALUES ($1)", [[1001_i64], [1002]])
            .unwrap(),
        2
    );
    assert!(conn.in_transaction());
    conn.commit().unwrap();
    assert_eq!(count(&mut conn, "SELECT count(*) FROM em"), 516);
}

#[test]
fn pipelines_return_a_result_per_statement_and_name_the_failure() {
    let Some(server) = Server::start() else {
        return;
    };
    let one_transaction = sync_is_one_transaction(&server);
    let mut conn = connect(&server);
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    let mut pipeline = Pipeline::new();
    pipeline
        .push("INSERT INTO p VALUES ($1)", &[&1_i64])
        .unwrap()
        .push("INSERT INTO p VALUES ($1), ($2)", &[&2_i64, &3_i64])
        .unwrap()
        .push("SELECT id FROM p ORDER BY id", &[])
        .unwrap();
    let results = conn.run_pipeline(&pipeline).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].affected(), 1);
    assert_eq!(results[1].affected(), 2);
    assert_eq!(results[2].rows.len(), 3);
    assert_eq!(results[2].columns, ["id"]);
    assert_eq!(results[2].column_types, [TypeTag::Int]);

    let mut failing = Pipeline::new();
    failing
        .push("INSERT INTO p VALUES ($1)", &[&10_i64])
        .unwrap()
        .push("INSERT INTO p VALUES ($1)", &[&1_i64])
        .unwrap()
        .push("INSERT INTO p VALUES ($1)", &[&11_i64])
        .unwrap();
    match conn.run_pipeline(&failing).unwrap_err() {
        Error::Pipeline {
            index,
            source,
            completed,
        } => {
            assert_eq!(index, 1);
            assert_eq!(source.code(), Some(nusadb::sqlstate::UNIQUE_VIOLATION));
            assert_eq!(completed.len(), 1);
        }
        other => panic!("{other:?}"),
    }
    let ids: Vec<i64> = conn
        .query("SELECT id FROM p ORDER BY id")
        .unwrap()
        .rows
        .iter()
        .map(|r| r.get(0).unwrap())
        .collect();
    // The statement after the failure was skipped. The one before it shared its Sync: a server
    // that runs a Sync as one transaction rolled it back, an older one committed it.
    let expected: &[i64] = if one_transaction {
        &[1, 2, 3]
    } else {
        &[1, 2, 3, 10]
    };
    assert_eq!(ids, expected);
    let err = conn.run_pipeline(&failing).unwrap_err();
    assert_eq!(err.code(), Some(nusadb::sqlstate::UNIQUE_VIOLATION));

    // A long pipeline goes out in chunks and still answers every statement.
    let mut long = Pipeline::new();
    for i in 100..700_i64 {
        long.push("SELECT $1::int8", &[&i]).unwrap();
    }
    let results = conn.run_pipeline(&long).unwrap();
    assert_eq!(results.len(), 600);
    assert_eq!(results[599].rows[0].get::<i64>(0).unwrap(), 699);
    assert!(conn.run_pipeline(&Pipeline::new()).unwrap().is_empty());
}

#[test]
fn cursors_fetch_scroll_and_close() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute("CREATE TABLE c (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO c SELECT g, 'v' || g FROM generate_series(1, 50) AS g")
        .unwrap();

    // A cursor without hold needs a transaction.
    let err = conn
        .declare_cursor("outside", "SELECT id FROM c", &[])
        .err()
        .unwrap();
    assert_eq!(
        err.code(),
        Some(nusadb::sqlstate::NO_ACTIVE_SQL_TRANSACTION)
    );

    conn.begin().unwrap();
    {
        let mut cur = conn
            .declare_cursor_with(
                "big rows",
                "SELECT id, v FROM c WHERE id > $1 ORDER BY id",
                &[&10_i64],
                CursorOptions::new().scroll(true).itersize(7),
            )
            .unwrap();
        let first = cur.fetch(3).unwrap();
        assert_eq!(first.len(), 3);
        assert_eq!(first[0].get::<i64>(0).unwrap(), 11);
        assert_eq!(cur.columns(), ["id", "v"]);
        assert_eq!(cur.column_types(), [TypeTag::Int, TypeTag::Text]);
        assert_eq!(cur.position(), 3);
        assert_eq!(cur.fetch_one().unwrap().unwrap().get::<i64>(0).unwrap(), 14);
        // Iterating reads 7 at a time; take a few, then the fetches continue from there.
        let next: Vec<i64> = cur
            .by_ref()
            .take(3)
            .map(|r| r.unwrap().get(0).unwrap())
            .collect();
        assert_eq!(next, [15, 16, 17]);
        assert_eq!(cur.fetch(2).unwrap()[1].get::<i64>(0).unwrap(), 19);
        // Scroll back and forth.
        assert!(cur.scroll(-4, ScrollMode::Relative).unwrap());
        assert_eq!(cur.fetch_one().unwrap().unwrap().get::<i64>(0).unwrap(), 16);
        assert!(cur.scroll(0, ScrollMode::Absolute).unwrap());
        assert_eq!(cur.fetch_one().unwrap().unwrap().get::<i64>(0).unwrap(), 11);
        assert!(
            !cur.scroll(100, ScrollMode::Absolute).unwrap(),
            "past the end"
        );
        assert_eq!(cur.position(), 1, "a failed scroll stays put");
        assert_eq!(cur.fetch_one().unwrap().unwrap().get::<i64>(0).unwrap(), 12);
        assert!(
            !cur.scroll(-10, ScrollMode::Relative).unwrap(),
            "before the start"
        );
        let rest = cur.fetch_all().unwrap();
        assert_eq!(rest.len(), 38);
        assert!(cur.fetch_one().unwrap().is_none());
        assert_eq!(cur.by_ref().count(), 0);
        cur.close().unwrap();
    }
    // Dropped without close: closed on the server, so the name is free again.
    {
        let mut cur = conn
            .declare_cursor("dropped", "SELECT id FROM c ORDER BY id", &[])
            .unwrap();
        assert_eq!(cur.fetch(1).unwrap().len(), 1);
    }
    let again = conn
        .declare_cursor("dropped", "SELECT id FROM c ORDER BY id", &[])
        .unwrap();
    again.close().unwrap();
    conn.commit().unwrap();

    // A held cursor outlives its transaction and works outside one.
    let mut held = conn
        .declare_cursor_with(
            "held",
            "SELECT id FROM c ORDER BY id",
            &[],
            CursorOptions::new().hold(true),
        )
        .unwrap();
    let all: Vec<i64> = held.by_ref().map(|r| r.unwrap().get(0).unwrap()).collect();
    assert_eq!(all.len(), 50);
    held.close().unwrap();
    assert!(conn.declare_cursor("bad\0name", "SELECT 1", &[]).is_err());
    assert_eq!(conn.query("SELECT 1").unwrap().rows.len(), 1);
}

#[test]
fn copy_rows_in_text_and_binary() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, note TEXT, raw BYTEA, nums INT[], ok BOOL, \
         at TIMESTAMPTZ, span INT4RANGE, ip INET, d DATE, f FLOAT8, n NUMERIC)",
    )
    .unwrap();
    let tricky = "tab\there\nnew line \\ back\\slash \u{e9}";
    let at = Value::Typed {
        tag: TypeTag::TimestampTz,
        text: "2024-01-01 10:00:00.25+00".to_owned(),
    };
    let day = Value::Typed {
        tag: TypeTag::Date,
        text: "2024-02-29".to_owned(),
    };
    let raw = vec![0_u8, 9, 10, 92];
    let nums = vec![1_i64, 2];
    let span = Range::closed_open(1_i32, 5);
    let ip = "10.0.0.1".parse::<IpAddr>().unwrap();
    let n = Value::Numeric("12.340".to_owned());
    let rows: Vec<Vec<&dyn ToSql>> = vec![
        vec![
            &1_i64, &tricky, &raw, &nums, &true, &at, &span, &ip, &day, &-1.5_f64, &n,
        ],
        vec![
            &2_i64,
            &Option::<&str>::None,
            &Option::<Vec<u8>>::None,
            &Option::<i64>::None,
            &Option::<bool>::None,
            &Option::<i64>::None,
            &Option::<i64>::None,
            &Option::<i64>::None,
            &Option::<i64>::None,
            &Option::<i64>::None,
            &Option::<i64>::None,
        ],
    ];
    assert_eq!(conn.copy_in_rows("COPY t FROM STDIN", &rows).unwrap(), 2);
    let back = conn.query("SELECT * FROM t ORDER BY id").unwrap();
    assert_eq!(back.rows[0].get::<String>(1).unwrap(), tricky);
    assert_eq!(back.rows[0].get::<Vec<u8>>(2).unwrap(), vec![0, 9, 10, 92]);
    assert_eq!(back.rows[0].get::<Vec<i64>>(3).unwrap(), vec![1, 2]);
    assert!(back.rows[1].values()[1..].iter().all(Value::is_null));

    // Out again, as rows of text.
    let text = conn
        .copy_out_rows("COPY (SELECT id, note, nums, ok FROM t ORDER BY id) TO STDOUT")
        .unwrap();
    assert_eq!(text.len(), 2);
    assert_eq!(text[0][1].as_deref(), Some(tricky));
    assert_eq!(text[0][2].as_deref(), Some("{1,2}"));
    assert_eq!(text[1][1], None);

    // Binary out: the same values a query returns, field by field.
    let types = back.column_types.clone();
    let binary = conn
        .copy_out_binary("COPY t TO STDOUT WITH (FORMAT binary)", &types)
        .unwrap();
    let mut sorted = binary.clone();
    sorted.sort_by_key(|r| r[0].as_i64());
    for (copied, queried) in sorted.iter().zip(&back.rows) {
        assert_eq!(copied.as_slice(), queried.values());
    }

    // Binary in: load what came out into a copy of the table, and compare.
    conn.execute(
        "CREATE TABLE t2 (id INT PRIMARY KEY, note TEXT, raw BYTEA, nums INT[], ok BOOL, \
         at TIMESTAMPTZ, span INT4RANGE, ip INET, d DATE, f FLOAT8, n NUMERIC)",
    )
    .unwrap();
    let loaded = conn
        .copy_in_binary("COPY t2 FROM STDIN WITH (FORMAT binary)", &types, &binary)
        .unwrap();
    assert_eq!(loaded, 2);
    let copied = conn.query("SELECT * FROM t2 ORDER BY id").unwrap();
    for (a, b) in copied.rows.iter().zip(&back.rows) {
        assert_eq!(a.values(), b.values());
    }

    // A value that is not its column's type is refused before anything is sent.
    let bad: Vec<Vec<&dyn ToSql>> = vec![vec![&"not a number"]];
    let err = conn
        .copy_in_binary("COPY t2 (id) FROM STDIN BINARY", &[TypeTag::Int], &bad)
        .unwrap_err();
    assert!(matches!(err, Error::Conversion(_)), "{err:?}");
    // A row of the wrong width too.
    let wide: Vec<Vec<&dyn ToSql>> = vec![vec![&50_i64, &51_i64]];
    assert!(matches!(
        conn.copy_in_binary("COPY t2 (id) FROM STDIN BINARY", &[TypeTag::Int], &wide),
        Err(Error::Usage(_))
    ));
    // The helper and the statement must agree on the format.
    let one: Vec<[i64; 1]> = vec![[70]];
    assert!(matches!(
        conn.copy_in_rows("COPY t2 (id) FROM STDIN BINARY", &one),
        Err(Error::Usage(_))
    ));
    assert!(matches!(
        conn.copy_out_binary("COPY t2 TO STDOUT", &types),
        Err(Error::Usage(_))
    ));
    assert!(matches!(
        conn.copy_out_rows("COPY t2 TO STDOUT WITH (FORMAT binary)"),
        Err(Error::Usage(_))
    ));
    // A COPY in the other direction is ended cleanly.
    assert!(matches!(
        conn.copy_out_rows("COPY t2 FROM STDIN"),
        Err(Error::Usage(_))
    ));
    assert!(matches!(
        conn.copy_in_rows("COPY t2 TO STDOUT", &one),
        Err(Error::Usage(_))
    ));
    // Types that do not match the stream are refused, and the connection stays usable.
    let err = conn
        .copy_out_binary("COPY t2 TO STDOUT WITH (FORMAT binary)", &[TypeTag::Int])
        .unwrap_err();
    assert!(matches!(err, Error::Conversion(_)), "{err:?}");
    assert!(!conn.is_broken());
    let count: i64 = conn.query("SELECT count(*) FROM t2").unwrap().rows[0]
        .get(0)
        .unwrap();
    assert_eq!(count, 2, "nothing refused was loaded");
}

#[test]
fn binary_results_match_text_results() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let text = conn.query_params(EVERY_TYPE_SELECT, &[]).unwrap();
    let binary = conn.query_binary(EVERY_TYPE_SELECT, &[]).unwrap();
    assert_eq!(text.column_types, binary.column_types);
    assert_eq!(text.rows[0].values(), binary.rows[0].values());
    assert!(text.rows[0].len() > 40);

    // A connection that asks for binary everywhere: parameters, prepared statements, streams and
    // pipelines all decode the same.
    let config = nusadb::Config {
        binary_results: true,
        ..server.config()
    };
    let mut bin = Connection::connect_config(&config).unwrap();
    let again = bin.query_params(EVERY_TYPE_SELECT, &[]).unwrap();
    assert_eq!(again.rows[0].values(), text.rows[0].values());
    let stmt = bin.prepare("SELECT $1::int8 + 1, $2::text").unwrap();
    let row = &bin.query_prepared(&stmt, &[&41_i64, &"x"]).unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 42);
    assert_eq!(row.get::<String>(1).unwrap(), "x");
    let streamed: Vec<i64> = bin
        .query_stream_with("SELECT g FROM generate_series(1, 10) AS g", &[], 3)
        .unwrap()
        .map(|r| r.unwrap().get(0).unwrap())
        .collect();
    assert_eq!(streamed, (1..=10).collect::<Vec<_>>());
    let mut pipeline = Pipeline::new();
    pipeline.push("SELECT $1::date", &[&"2024-02-29"]).unwrap();
    assert_eq!(
        bin.run_pipeline(&pipeline).unwrap()[0].rows[0]
            .get::<String>(0)
            .unwrap(),
        "2024-02-29"
    );
    // The simple protocol stays text, and still decodes the same.
    assert_eq!(
        bin.query(EVERY_TYPE_SELECT).unwrap().rows[0].values(),
        text.rows[0].values()
    );
    bin.set_binary_results(false);
    assert_eq!(
        bin.query_params(EVERY_TYPE_SELECT, &[]).unwrap().rows[0].values(),
        text.rows[0].values()
    );
}

#[test]
fn sql_composition_survives_hostile_input() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let table = "x\"; DROP TABLE victims; --";
    let column = "Mixed Case \"col\"";
    conn.execute("CREATE TABLE victims (id INT PRIMARY KEY)")
        .unwrap();
    let create = Sql::raw("CREATE TABLE {} (id INT PRIMARY KEY, {} TEXT)")
        .format(&[Sql::ident(table).unwrap(), Sql::ident(column).unwrap()])
        .unwrap();
    conn.execute(create.as_str()).unwrap();
    for (id, value) in [
        (1_i64, "it's"),
        (2, "'); DROP TABLE victims; --"),
        (3, "back\\slash \\' and \\\\"),
        (4, "$$ dollar $$"),
        (5, "{} braces {0}"),
        (6, "unicode \u{2603} \u{1f600}"),
    ] {
        let insert = Sql::raw("INSERT INTO {} VALUES ({}, {})")
            .format(&[
                Sql::ident(table).unwrap(),
                Sql::literal(&id).unwrap(),
                Sql::literal(&value).unwrap(),
            ])
            .unwrap();
        conn.execute(insert.as_str()).unwrap();
        let read = Sql::raw("SELECT {} FROM {} WHERE id = {}")
            .format(&[
                Sql::ident(column).unwrap(),
                Sql::name(&format!("public.{}", Sql::ident(table).unwrap())).unwrap(),
                Sql::literal(&id).unwrap(),
            ])
            .unwrap();
        let back: String = conn.query(read.as_str()).unwrap().rows[0].get(0).unwrap();
        assert_eq!(back, value);
    }
    assert!(
        conn.query("SELECT count(*) FROM victims").is_ok(),
        "still there"
    );

    // Literals keep their types.
    let typed = Sql::raw("SELECT {}, {}, {}, {}, {}")
        .format(&[
            Sql::literal(&-5_i64).unwrap(),
            Sql::literal(&1.5_f64).unwrap(),
            Sql::literal(&true).unwrap(),
            Sql::literal(&vec![1_u8, 2]).unwrap(),
            Sql::literal(&"10.0.0.0/8".parse::<Cidr>().unwrap()).unwrap(),
        ])
        .unwrap();
    let result = conn.query(typed.as_str()).unwrap();
    assert_eq!(
        result.column_types,
        [
            TypeTag::Int,
            TypeTag::Float,
            TypeTag::Bool,
            TypeTag::Bytes,
            TypeTag::Cidr
        ]
    );
    assert_eq!(result.rows[0].get::<i64>(0).unwrap(), -5);
    assert_eq!(
        conn.query(&format!("SELECT 1 - {}", Sql::literal(&-5_i64).unwrap()))
            .unwrap()
            .rows[0]
            .get::<i64>(0)
            .unwrap(),
        6,
        "a negative literal after a minus is not a comment"
    );

    // NUL is refused before anything is sent, here and in the ORM.
    assert!(matches!(Sql::ident("a\0b"), Err(Error::Usage(_))));
    assert!(matches!(Sql::literal(&"a\0b"), Err(Error::Usage(_))));
    let orm = nusadb::orm::Select::from("victims").filter("i\0d", 1_i64);
    assert!(matches!(orm.fetch(&mut conn), Err(Error::Usage(_))));
    // The ORM quotes through the same rules.
    let weird = nusadb::orm::Select::from(&format!("\"{}\"", table.replace('"', "\"\"")))
        .columns(&[column])
        .filter("id", 2_i64)
        .fetch(&mut conn)
        .unwrap();
    assert_eq!(
        weird.rows[0].get::<String>(0).unwrap(),
        "'); DROP TABLE victims; --"
    );
}

#[test]
fn statements_are_prepared_after_the_threshold() {
    let Some(server) = Server::start() else {
        return;
    };
    let config = nusadb::Config {
        prepare_threshold: Some(2),
        ..server.config()
    };
    let mut conn = Connection::connect_config(&config).unwrap();
    conn.execute("CREATE TABLE a (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    let sql = "INSERT INTO a VALUES ($1, $2)";
    for i in 0..10_i64 {
        // The types change part way (a NULL); the prepared statement is parsed again for them.
        let v: Option<String> = (i % 3 != 0).then(|| format!("v{i}"));
        conn.query_params(sql, &[&i, &v]).unwrap();
    }
    let count: i64 = conn.query("SELECT count(*) FROM a").unwrap().rows[0]
        .get(0)
        .unwrap();
    assert_eq!(count, 10);

    // A failure on the prepared statement leaves it usable, inside a transaction and out.
    assert!(conn.query_params(sql, &[&1_i64, &"dup"]).is_err());
    conn.begin().unwrap();
    assert!(conn.query_params(sql, &[&2_i64, &"dup"]).is_err());
    assert!(
        conn.query_params(sql, &[&100_i64, &"no"]).is_err(),
        "failed transaction"
    );
    conn.rollback().unwrap();
    conn.query_params(sql, &[&100_i64, &"yes"]).unwrap();
    // The prepared form gives the same rows as the unnamed one.
    let select = "SELECT v FROM a WHERE id = $1";
    let results: Vec<Option<String>> = (0..5)
        .map(|_| {
            conn.query_params(select, &[&100_i64]).unwrap().rows[0]
                .get(0)
                .unwrap()
        })
        .collect();
    assert!(results.iter().all(|r| r.as_deref() == Some("yes")));

    // Turned off, nothing changes for the caller.
    conn.set_prepare_threshold(None);
    assert_eq!(
        conn.query_params(select, &[&100_i64]).unwrap().rows.len(),
        1
    );
}

#[derive(Debug, PartialEq)]
struct Point {
    x: i64,
    label: Option<String>,
    on: bool,
}

impl FromRecord for Point {
    fn from_record(record: &Record) -> nusadb::Result<Self> {
        Ok(Self {
            x: record.get_by_name("x")?,
            label: record.get_by_name("label")?,
            on: record.get_by_name("on")?,
        })
    }
}

#[test]
fn composite_types_read_from_the_catalog() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    conn.execute("CREATE TYPE pt AS (x INT, label TEXT, \"on\" BOOL, d DATE, n NUMERIC(10,2))")
        .unwrap();
    conn.execute("CREATE TABLE shapes (id INT PRIMARY KEY, p pt)")
        .unwrap();
    conn.execute(
        "INSERT INTO shapes VALUES (1, ROW(7, 'a, \"b\"', true, DATE '2024-01-01', 2.5)), \
         (2, ROW(8, NULL, false, NULL, NULL)), (3, NULL)",
    )
    .unwrap();
    let ty = conn.composite_type("pt").unwrap();
    assert_eq!(ty.name(), "pt");
    let names: Vec<&str> = ty.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["x", "label", "on", "d", "n"]);
    let tags: Vec<TypeTag> = ty.fields().iter().map(|f| f.tag).collect();
    assert_eq!(
        tags,
        [
            TypeTag::Int,
            TypeTag::Text,
            TypeTag::Bool,
            TypeTag::Date,
            TypeTag::Numeric
        ]
    );
    assert_eq!(ty.fields()[4].type_name, "NUMERIC(10,2)");

    let rows = conn.query("SELECT p FROM shapes ORDER BY id").unwrap().rows;
    let first = ty.parse(rows[0].value(0).unwrap()).unwrap();
    assert_eq!(first.value(0), Some(&Value::Int(7)));
    assert_eq!(first.get::<String>(1).unwrap(), "a, \"b\"");
    assert_eq!(first.get::<String>(4).unwrap(), "2.50");
    assert_eq!(
        ty.decode::<Point>(rows[0].value(0).unwrap()).unwrap(),
        Point {
            x: 7,
            label: Some("a, \"b\"".to_owned()),
            on: true
        }
    );
    assert_eq!(
        ty.decode::<Point>(rows[1].value(0).unwrap()).unwrap(),
        Point {
            x: 8,
            label: None,
            on: false
        }
    );
    assert!(ty.parse_opt(rows[2].value(0).unwrap()).unwrap().is_none());
    // Without the type, every field is text that still converts.
    let untyped: Record = rows[0].get(0).unwrap();
    assert_eq!(untyped.get::<i64>(0).unwrap(), 7);
    #[cfg(feature = "chrono")]
    assert_eq!(
        first.get::<chrono::NaiveDate>(3).unwrap(),
        chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()
    );

    assert!(matches!(
        conn.composite_type("no_such_type"),
        Err(Error::Usage(_))
    ));
    // The catalog is a superuser's.
    let mut plain = Connection::connect_config(&server.plain_config()).unwrap();
    let err = plain.composite_type("pt").unwrap_err();
    assert_eq!(err.code(), Some(nusadb::sqlstate::INSUFFICIENT_PRIVILEGE));
}
