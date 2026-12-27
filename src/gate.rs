use std::collections::HashSet;

use laravel::db::{self, Builder, Driver, Values, col, values};
use laravel::str::Uuid;

use crate::order;
use crate::tenant::{COLUMN, GATES, PROJECTED};

const MARKS_OF_ONE_INSERT: usize = 10_000;

pub(crate) async fn enter(tenant: &str, cleared: Option<i64>) -> laravel::Result<bool> {
    let Some(cleared) = cleared else {
        let first = values! { tenant_id: tenant, cleared: 0_i64 };
        db::table(GATES).insert(first).await?;
        return Ok(true);
    };
    let locked: Option<i64> = of(tenant)
        .select(["cleared"])
        .shared_lock()
        .skip_locked()
        .first()
        .await?;
    Ok(locked == Some(cleared))
}

pub(crate) async fn first_of_a_clearing() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        connection
            .query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .statement()
            .await?;
    }
    Ok(())
}

pub(crate) async fn close(tenant: &str, projector: &str) -> laravel::Result<()> {
    order::migrated(closed(tenant, projector).await)
}

async fn closed(tenant: &str, projector: &str) -> laravel::Result<()> {
    if !locked(tenant).await? {
        let first = values! { tenant_id: tenant, cleared: 0_i64 };
        let inserted = db::transaction(async |_| db::table(GATES).insert(first).await).await;
        if let Err(error) = inserted {
            if !db::is_unique_violation(&error) {
                return Err(error);
            }
            locked(tenant).await?;
        }
    }
    marks(tenant, projector).delete().await?;
    Ok(())
}

async fn locked(tenant: &str) -> laravel::Result<bool> {
    let gate: Option<i64> = of(tenant)
        .select(["cleared"])
        .lock_for_update()
        .first()
        .await?;
    Ok(gate.is_some())
}

pub(crate) async fn count(tenant: &str) -> laravel::Result<()> {
    of(tenant).increment("cleared", 1_i64).await?;
    Ok(())
}

pub(crate) async fn marked(
    tenant: &str,
    projector: &str,
    events: impl IntoIterator<Item = Uuid>,
) -> laravel::Result<HashSet<Uuid>> {
    let marked: laravel::Result<Vec<Uuid>> = marks(tenant, projector)
        .filter(col("event_id").is_in(events))
        .use_write_connection()
        .pluck("event_id")
        .await;
    Ok(order::migrated(marked)?.into_iter().collect())
}

pub(crate) async fn marked_of_each(
    tenant: &str,
    projectors: &[&str],
    events: impl IntoIterator<Item = Uuid>,
) -> laravel::Result<HashSet<(String, Uuid)>> {
    if projectors.is_empty() {
        return Ok(HashSet::new());
    }
    let marked: Vec<(String, Uuid)> = marks_of_each(tenant, projectors, events)
        .select(["projector", "event_id"])
        .use_write_connection()
        .get()
        .await?;
    Ok(marked.into_iter().collect())
}

pub(crate) async fn mark(rows: &[Values]) -> laravel::Result<()> {
    for rows in rows.chunks(MARKS_OF_ONE_INSERT) {
        db::table(PROJECTED).insert(rows.to_vec()).await?;
    }
    Ok(())
}

pub(crate) async fn unmark(
    tenant: &str,
    projector: &str,
    events: Vec<Uuid>,
) -> laravel::Result<()> {
    if !events.is_empty() {
        marks(tenant, projector)
            .filter(col("event_id").is_in(events))
            .delete()
            .await?;
    }
    Ok(())
}

pub(crate) async fn unmark_of_each(
    tenant: &str,
    projectors: &[&str],
    events: Vec<Uuid>,
) -> laravel::Result<()> {
    if !events.is_empty() {
        marks_of_each(tenant, projectors, events).delete().await?;
    }
    Ok(())
}

fn of(tenant: &str) -> Builder {
    db::table(GATES).filter(col(COLUMN).eq(tenant))
}

fn marks(tenant: &str, projector: &str) -> Builder {
    db::table(PROJECTED).filter(col(COLUMN).eq(tenant) & col("projector").eq(projector))
}

fn marks_of_each(
    tenant: &str,
    projectors: &[&str],
    events: impl IntoIterator<Item = Uuid>,
) -> Builder {
    db::table(PROJECTED).filter(
        col(COLUMN).eq(tenant)
            & col("projector").is_in(projectors.iter().copied())
            & col("event_id").is_in(events),
    )
}
