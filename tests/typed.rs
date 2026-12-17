//! Typed queries, `#[derive(FromRow)]` and migrations, against a real server.

#![cfg(feature = "derive")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use common::Server;
use nusadb::migrate::{Migration, Migrator};
use nusadb::{Connection, Error, FromRow};

fn connect(server: &Server) -> Connection {
    Connection::connect_config(&server.config()).unwrap()
}

#[derive(Debug, PartialEq, FromRow)]
struct User {
    id: i64,
    #[nusadb(rename = "full_name")]
    name: String,
    email: Option<String>,
    #[nusadb(default)]
    score: i32,
    #[nusadb(skip)]
    cached: Option<String>,
}

#[derive(Debug, PartialEq, FromRow)]
#[nusadb(rename_all = "camelCase")]
struct Camel {
    user_id: i64,
    display_name: String,
}

#[derive(Debug, PartialEq, FromRow)]
struct WithNested {
    id: i64,
    #[nusadb(flatten)]
    camel: Camel,
}

#[derive(Debug, PartialEq, FromRow)]
struct Pair(i64, String);

fn users(conn: &mut Connection) {
    conn.execute(
        "CREATE TABLE users (id BIGINT NOT NULL, full_name TEXT NOT NULL, email TEXT, \
         score INT NOT NULL, PRIMARY KEY (id))",
    )
    .unwrap();
    conn.execute("INSERT INTO users VALUES (1, 'Ann', 'ann@example.com', 7), (2, 'Bob', NULL, 3)")
        .unwrap();
}

#[test]
fn query_as_reads_structs_and_tuples() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    users(&mut conn);

    let all: Vec<User> = conn
        .query_as("SELECT * FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        all,
        vec![
            User {
                id: 1,
                name: "Ann".into(),
                email: Some("ann@example.com".into()),
                score: 7,
                cached: None
            },
            User {
                id: 2,
                name: "Bob".into(),
                email: None,
                score: 3,
                cached: None
            },
        ]
    );

    // `default`: a missing column reads as Default; a present one is read.
    let partial: User = conn
        .query_one_as(
            "SELECT id, full_name, email FROM users WHERE id = $1",
            &[&2_i64],
        )
        .unwrap();
    assert_eq!(partial.score, 0);

    // Without `default`, a missing column is an error naming it.
    let err = conn
        .query_as::<User>("SELECT id, email, score FROM users", &[])
        .unwrap_err();
    assert!(err.to_string().contains("full_name"), "{err}");

    let pairs: Vec<(i64, String)> = conn
        .query_as(
            "SELECT id, full_name FROM users WHERE score > $1 ORDER BY id",
            &[&1_i32],
        )
        .unwrap();
    assert_eq!(pairs, vec![(1, "Ann".into()), (2, "Bob".into())]);

    let tuple_struct: Vec<Pair> = conn
        .query_as("SELECT id, full_name FROM users ORDER BY id DESC", &[])
        .unwrap();
    assert_eq!(tuple_struct[0], Pair(2, "Bob".into()));

    let camel: Camel = conn
        .query_one_as(
            "SELECT id AS \"userId\", full_name AS \"displayName\" FROM users WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(
        camel,
        Camel {
            user_id: 1,
            display_name: "Ann".into()
        }
    );

    let nested: WithNested = conn
        .query_one_as(
            "SELECT id, id AS \"userId\", full_name AS \"displayName\" FROM users WHERE id = 2",
            &[],
        )
        .unwrap();
    assert_eq!(nested.camel.display_name, "Bob");
}

#[test]
fn one_opt_and_scalar() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    users(&mut conn);

    let none: Option<User> = conn
        .query_opt_as("SELECT * FROM users WHERE id = $1", &[&99_i64])
        .unwrap();
    assert!(none.is_none());
    let err = conn
        .query_one_as::<User>("SELECT * FROM users WHERE id = $1", &[&99_i64])
        .unwrap_err();
    assert!(matches!(err, Error::RowNotFound), "{err:?}");

    let count: i64 = conn
        .query_scalar("SELECT count(*) FROM users", &[])
        .unwrap();
    assert_eq!(count, 2);
    let email: Option<String> = conn
        .query_scalar("SELECT email FROM users WHERE id = $1", &[&2_i64])
        .unwrap();
    assert_eq!(email, None);
    let err = conn
        .query_scalar::<i64>("SELECT id FROM users WHERE id = 99", &[])
        .unwrap_err();
    assert!(matches!(err, Error::RowNotFound), "{err:?}");

    // A server error passes through unchanged.
    let err = conn
        .query_as::<(i64,)>("SELECT nope FROM users", &[])
        .unwrap_err();
    assert!(err.code().is_some(), "{err:?}");
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_typed_queries() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = nusadb::AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.execute("CREATE TABLE t (id BIGINT NOT NULL, name TEXT NOT NULL, PRIMARY KEY (id))")
        .await
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();
    let rows: Vec<(i64, String)> = conn
        .query_as("SELECT id, name FROM t ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let one: (String,) = conn
        .query_one_as("SELECT name FROM t WHERE id = $1", &[&2_i64])
        .await
        .unwrap();
    assert_eq!(one.0, "b");
    assert!(conn
        .query_opt_as::<(i64,)>("SELECT id FROM t WHERE id = 3", &[])
        .await
        .unwrap()
        .is_none());
    let n: i64 = conn
        .query_scalar("SELECT count(*) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(n, 2);
}

#[test]
fn migrations_apply_once_in_order() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let migrator = nusadb::migrations!("tests/migrations");
    assert_eq!(migrator.run(&mut conn).unwrap(), vec![1, 2]);
    assert_eq!(migrator.run(&mut conn).unwrap(), Vec::<i64>::new());
    let names: Vec<(String,)> = conn
        .query_as("SELECT name FROM people ORDER BY id", &[])
        .unwrap();
    assert_eq!(names, vec![("ann".to_owned(),), ("bob".to_owned(),)]);
    let applied = migrator.applied(&mut conn).unwrap();
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[1].name, "seed_people");

    // The same scripts read from the directory at run time are the same migrations.
    let from_dir =
        Migrator::from_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/migrations")).unwrap();
    assert_eq!(from_dir.migrations(), migrator.migrations());
    assert!(from_dir.run(&mut conn).unwrap().is_empty());

    // An edited script and an unknown recorded version are refused.
    let edited = Migrator::new(vec![
        Migration::new(1, "create_people", "CREATE TABLE other (id INT)"),
        migrator.migrations()[1].clone(),
    ])
    .unwrap();
    assert!(matches!(edited.run(&mut conn), Err(Error::Usage(_))));
    let fewer = Migrator::new(vec![migrator.migrations()[0].clone()]).unwrap();
    assert!(matches!(fewer.run(&mut conn), Err(Error::Usage(_))));
}

#[test]
fn a_failed_migration_leaves_nothing() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = connect(&server);
    let migrator = Migrator::new(vec![
        Migration::new(1, "one", "CREATE TABLE one (id INT NOT NULL, PRIMARY KEY (id))"),
        Migration::new(
            2,
            "two",
            "CREATE TABLE two (id INT NOT NULL, PRIMARY KEY (id));\nINSERT INTO missing VALUES (1);",
        ),
    ])
    .unwrap()
    .table("schema_log");
    let err = migrator.run(&mut conn).unwrap_err();
    assert!(err.code().is_some(), "{err:?}");
    assert!(!conn.in_transaction());
    let applied = migrator.applied(&mut conn).unwrap();
    assert_eq!(applied.iter().map(|a| a.version).collect::<Vec<_>>(), [1]);
    // Migration 2 rolled back whole: its table is not there.
    assert!(conn.query("SELECT * FROM two").is_err());
    conn.query("SELECT * FROM one").unwrap();

    // Not inside a transaction.
    conn.begin().unwrap();
    assert!(matches!(migrator.run(&mut conn), Err(Error::Usage(_))));
    conn.rollback().unwrap();
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_migrations() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = nusadb::AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    let migrator = nusadb::migrations!("tests/migrations");
    assert_eq!(migrator.run_async(&mut conn).await.unwrap(), vec![1, 2]);
    assert!(migrator.run_async(&mut conn).await.unwrap().is_empty());
    let bad = Migrator::new(vec![
        migrator.migrations()[0].clone(),
        migrator.migrations()[1].clone(),
        Migration::new(3, "bad", "INSERT INTO missing VALUES (1)"),
    ])
    .unwrap();
    assert!(bad.run_async(&mut conn).await.is_err());
    assert!(!conn.in_transaction());
    assert_eq!(bad.applied_async(&mut conn).await.unwrap().len(), 2);
}
