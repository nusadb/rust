//! Loading the children of many parents at once.

use crate::{Connection, Result};

use crate::bensin::expr::{Expr, Fragment};
use crate::bensin::{Column, Model, Query};

/// `fk IN (key, key, …)` over the parents' keys (callers pass at least one parent).
fn children_query<P: Model, C: Model, T>(parents: &[P], fk: Column<C, T>) -> Query<C> {
    let mut f = Fragment::default();
    f.sql(format!("{} IN (", fk.qualified_name()));
    for (i, parent) in parents.iter().enumerate() {
        if i > 0 {
            f.sql(", ");
        }
        f.param(parent.key());
    }
    f.sql(")");
    Query::new().filter(Expr(f))
}

fn group<P: Model, C: Model, T>(
    parents: Vec<P>,
    children: Vec<C>,
    fk: Column<C, T>,
) -> Vec<(P, Vec<C>)> {
    let mut out: Vec<(P, Vec<C>)> = parents.into_iter().map(|p| (p, Vec::new())).collect();
    for child in children {
        let Some(value) = child
            .values()
            .into_iter()
            .find(|(name, _)| *name == fk.name())
            .map(|(_, v)| v)
        else {
            continue;
        };
        if let Some((_, list)) = out.iter_mut().find(|(p, _)| p.key() == value) {
            list.push(child);
        }
    }
    out
}

/// Each parent with its children of model `C` (those whose column `fk` holds the parent's key),
/// read in one query for all the parents. The children keep the order `order` gives, or the
/// server's when it is `None`.
///
/// ```ignore
/// let teams = Team::find().all(&mut conn)?;
/// for (team, players) in nusadb::bensin::load_children(teams, Player::TEAM_ID, None, &mut conn)? {
///     println!("{}: {}", team.name, players.len());
/// }
/// ```
///
/// # Errors
/// A server error.
pub fn load_children<P: Model, C: Model, T>(
    parents: Vec<P>,
    fk: Column<C, T>,
    order: Option<crate::bensin::Order>,
    conn: &mut Connection,
) -> Result<Vec<(P, Vec<C>)>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut q = children_query(&parents, fk);
    if let Some(order) = order {
        q = q.order_by(order);
    }
    let children = q.all(conn)?;
    Ok(group(parents, children, fk))
}

/// Async [`load_children`].
///
/// # Errors
/// As [`load_children`].
#[cfg(feature = "async")]
pub async fn load_children_async<P: Model, C: Model, T>(
    parents: Vec<P>,
    fk: Column<C, T>,
    order: Option<crate::bensin::Order>,
    conn: &mut crate::AsyncConnection,
) -> Result<Vec<(P, Vec<C>)>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut q = children_query(&parents, fk);
    if let Some(order) = order {
        q = q.order_by(order);
    }
    let children = q.all_async(conn).await?;
    Ok(group(parents, children, fk))
}
