# Bensin: a typed ORM for NusaDB

Bensin maps Rust structs to NusaDB tables, on top of the [`nusadb`](../README.md) driver. Columns
are typed constants, so comparing a column with a value of the wrong type does not compile, and
every value goes to the server as a `$n` parameter, never pasted into the SQL.

```toml
[dependencies]
bensin = "0.1"                                          # sync
# bensin = { version = "0.1", features = ["async"] }   # + the _async methods on AsyncConnection
nusadb = "0.1"
```

Features: `async`, and `chrono`, `uuid`, `json`, `decimal` for columns of those crates' types.

## A model

```rust
use bensin::{Model, prelude::*};

#[derive(Model, Debug, Clone)]
#[bensin(table = "teams")]
struct Team {
    #[bensin(primary_key, auto)]      // the server assigns it (an identity column)
    id: i64,
    #[bensin(unique)]
    name: String,
}

#[derive(Model, Debug, Clone)]
#[bensin(table = "players")]
struct Player {
    #[bensin(primary_key, auto)]
    id: i64,
    #[bensin(references = "teams(id)")]
    team_id: Option<i64>,
    name: String,
    age: Option<i32>,                 // Option = a column that may be NULL
    #[bensin(column = "nick", sql_type = "VARCHAR(20)")]
    nickname: Option<String>,
}
```

The derive generates one constant per column (`Player::AGE`, `Player::TEAM_ID`, …), the
`FromRow` impl, and the [`Model`] impl.

| attribute | on | meaning |
| --- | --- | --- |
| `table = "name"` | struct | the table (default: the struct name in snake_case) |
| `rename_all = "rule"` | struct | column names from field names: `snake_case`, `camelCase`, … |
| `primary_key` | field | the key column; exactly one field |
| `auto` | field | filled by the server: left out of `INSERT` and `UPDATE`, read back after them |
| `column = "name"` | field | the column's name, when it differs from the field's |
| `sql_type = "…"` | field | the type `create_table` uses, instead of the one for the Rust type |
| `unique`, `references = "table"` / `"table(column)"` | field | constraints for `create_table` |
| `default` | field | `Default::default()` when a result has no such column |
| `skip` | field | not a column; always `Default::default()` |

## Using it

```rust
let mut conn = nusadb::Connection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?;
Team::create_table(&mut conn)?;
Player::create_table(&mut conn)?;

// Insert: returns the row as stored, with the id the server gave it.
let red = Team { id: 0, name: "red".into() }.insert(&mut conn)?;
let ann = Player { id: 0, team_id: Some(red.id), name: "Ann".into(), age: Some(31), nickname: None }
    .insert(&mut conn)?;
Player::insert_many(&[/* … */], &mut conn)?;   // one statement

// Query.
let adults = Player::find()
    .filter(Player::AGE.gte(18).and(Player::NAME.like("A%")))
    .order_by(Player::NAME.asc())
    .limit(20)
    .offset(40)
    .all(&mut conn)?;
let n = Player::find().filter(Player::AGE.is_null()).count(&mut conn)?;
let one = Player::find_by_key(ann.id, &mut conn)?;              // Option<Player>
let any = Player::find().filter(Player::TEAM_ID.is_in([1_i64, 2])).exists(&mut conn)?;

// Change one row (every column but the key and the auto ones), or many.
let mut ann = ann;
ann.age = Some(32);
let ann = ann.update(&mut conn)?;
Player::find().filter(Player::TEAM_ID.eq(red.id)).update().set(Player::AGE, Some(40)).run(&mut conn)?;
ann.upsert(&mut conn)?;                                         // INSERT … ON CONFLICT (key) DO UPDATE

// Delete.
ann.delete(&mut conn)?;
Player::find().filter(Player::AGE.lt(10)).delete(&mut conn)?;
```

Conditions: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `between`, `is_in`, `not_in`,
`is_null`, `is_not_null`, combined with `and`, `or`, `not`. `Expr::raw("length(name) > ?",
vec![3.into()])` covers the rest, still with parameters.

## Relations and joins

```rust
let reds = red.children(Player::TEAM_ID).order_by(Player::NAME.asc()).all(&mut conn)?;
let team: Option<Team> = reds[0].parent(Player::TEAM_ID, &mut conn)?;

// Every team with its players, in two queries in total (not one per team).
let teams = Team::find().all(&mut conn)?;
for (team, players) in bensin::load_children(teams, Player::TEAM_ID, None, &mut conn)? {
    println!("{}: {}", team.name, players.len());
}

// Filter on another table's columns; the rows read are still Players.
let on_red = Player::find()
    .inner_join::<Team>(Player::TEAM_ID.eq_col(Team::ID.nullable()))
    .filter(Team::NAME.eq("red"))
    .all(&mut conn)?;
```

## Transactions and async

A model method takes `&mut Connection`, so it runs inside the driver's transactions as is:

```rust
conn.transaction(|tx| {
    let team = Team { id: 0, name: "green".into() }.insert(tx)?;
    Player { id: 0, team_id: Some(team.id), name: "Gil".into(), age: None, nickname: None }.insert(tx)?;
    Ok(())
})?;
```

With the `async` feature every call has an `_async` twin on `nusadb::AsyncConnection`
(`insert_async`, `all_async`, `count_async`, `load_children_async`, …); bring them in with
`use bensin::prelude::*` or `use bensin::ModelAsync`.

## Not covered

One primary key column per model (no composite keys); joins read the first model's rows only;
`create_table` makes the table but does not alter it, so evolve a schema with the driver's
migrations (`nusadb::migrate`).

## License

Apache-2.0.
