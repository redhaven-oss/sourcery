use std::time::{Duration, Instant};

use laravel::db::{self, AssertSqlSafe, DatabaseError, Driver, col, values};
use laravel::str::Uuid;

use crate::error::Error;
use crate::tenant::{COLUMN, EVENTS, HEADS, POSITIONS, Tenant, UNPOSITIONED};

const MARIADB_SNAPSHOT_CONFLICT: u16 = 1020;
const MOST_EVENTS: u64 = 1_000;

/// How much one call of [`position`] does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    events: u64,
    rounds: u32,
    time: Duration,
}

impl Limits {
    /// Rounds of `events` events at most, `rounds` rounds at most, and no round that starts after
    /// `time`. A round is one transaction. `None` when `events` isn't 1 to 1,000, or `rounds` is
    /// 0.
    #[must_use]
    pub const fn of(events: u64, rounds: u32, time: Duration) -> Option<Self> {
        if events == 0 || events > MOST_EVENTS || rounds == 0 {
            return None;
        }
        Some(Self {
            events,
            rounds,
            time,
        })
    }

    /// The most events of one round.
    #[must_use]
    pub const fn events(self) -> u64 {
        self.events
    }
}

/// The limits of a step in the background: rounds of 200 events, for 1 second at most.
pub const LIMITS: Limits = Limits {
    events: 200,
    rounds: 50,
    time: Duration::from_secs(1),
};

/// What one call of [`position`] did.
#[derive(Debug, PartialEq, Eq)]
pub struct Positioned {
    /// How many events got their positions.
    pub events: u64,
    /// How many rows of `sourcery_unpositioned` the step removed without a position, because
    /// their events were gone. The delete of the tenant leaves such a row, while an append runs.
    pub removed: u64,
    /// Why the step ended.
    pub end: End,
}

/// Why a call of [`position`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// No event of the tenant waited for a position when the last round read.
    Done,
    /// The step stopped at its limits after a full round, so events can still wait.
    Limits,
    /// Another transaction held the tenant's head: another step, or the delete of the tenant.
    Held,
    /// Another transaction held or removed a row of the round, so the round changed nothing.
    Busy,
    /// The tenant had no head: the delete of the tenant removed it while the step ran.
    NoHead,
}

/// What one round did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Round {
    /// The round gave `events` events their positions, removed `removed` rows whose events were
    /// gone, and read a full batch when `full`.
    Moved {
        /// How many events got their positions.
        events: u64,
        /// How many rows without their events it removed.
        removed: u64,
        /// It read as many rows as its limit.
        full: bool,
    },
    /// Another transaction held the tenant's head.
    Held,
    /// Another transaction held or removed a row of the batch.
    Busy,
    /// The tenant had no head.
    NoHead,
}

/// An event of a tenant's order, from [`read`].
#[derive(Debug, PartialEq)]
pub struct Ordered {
    /// Its place in the tenant's order, from 1.
    pub position: i64,
    /// The stored name of its aggregate.
    pub aggregate: String,
    /// The ID of its stream.
    pub stream_id: String,
    /// Its place in its stream, from 1.
    pub version: i64,
    /// Its stored name.
    pub event: String,
    /// Its payload, as JSON.
    pub payload: serde_json::Value,
}

pub(crate) async fn add(tenant: &Tenant, events: &[Uuid]) -> laravel::Result<u64> {
    let rows: Vec<_> = events
        .iter()
        .map(|event| values! { tenant_id: tenant.as_str(), event_id: *event })
        .collect();
    db::table(UNPOSITIONED).insert(rows).await
}

/// Gives the events of the tenant `tenant` that have no position yet their positions, in the
/// order of their appends. `tenant` is the ID as `sourcery_events` holds it: empty for the events
/// of no tenant.
///
/// It runs on the default connection, which holds the tenant's tables. It creates the tenant's
/// head when the tenant has none. It runs rounds, each in a transaction of its own, while each
/// round fills `limits.events`, up to the limits. A round never waits for a lock: when another
/// transaction holds what it needs, the call ends, and says so.
///
/// # Errors
///
/// [`Error::PositionInTransaction`] inside a transaction, or the database's error. Each round that
/// fails changes nothing.
pub async fn position(tenant: &str, limits: Limits) -> laravel::Result<Positioned> {
    if db::in_transaction()? {
        return Err(Error::PositionInTransaction.into());
    }
    let started = Instant::now();
    let mut positioned = Positioned {
        events: 0,
        removed: 0,
        end: End::Done,
    };
    if !has_work(tenant).await? {
        return Ok(positioned);
    }
    if !exists(tenant).await? {
        create(tenant).await?;
    }
    for _ in 0..limits.rounds {
        let done = busy_when_changed(
            db::transaction(async |_| round_of(tenant, limits.events).await).await,
        )?;
        let full = match done {
            Round::Moved {
                events,
                removed,
                full,
            } => {
                positioned.events += events;
                positioned.removed += removed;
                full
            }
            Round::Held | Round::Busy | Round::NoHead => {
                positioned.end = match done {
                    Round::Held => End::Held,
                    Round::Busy => End::Busy,
                    _ => End::NoHead,
                };
                return Ok(positioned);
            }
        };
        if !full {
            return Ok(positioned);
        }
        if started.elapsed() >= limits.time {
            break;
        }
    }
    positioned.end = End::Limits;
    Ok(positioned)
}

/// One round of [`position`], inside the caller's transaction, in a savepoint of its own: so a
/// round that fails changes nothing, even when the caller commits.
///
/// # Errors
///
/// [`Error::RoundOutsideTransaction`] outside a transaction, or the database's error.
pub async fn round(tenant: &str, limits: Limits) -> laravel::Result<Round> {
    if !db::in_transaction()? {
        return Err(Error::RoundOutsideTransaction.into());
    }
    busy_when_changed(db::transaction(async |_| round_of(tenant, limits.events).await).await)
}

fn busy_when_changed(done: laravel::Result<Round>) -> laravel::Result<Round> {
    match done {
        Err(error) if still_open(&error) => Ok(Round::Busy),
        done => done,
    }
}

async fn round_of(tenant: &str, events: u64) -> laravel::Result<Round> {
    let head: Option<i64> = db::table(HEADS)
        .select(["position"])
        .filter(col(COLUMN).eq(tenant))
        .skip_locked()
        .first()
        .await?;
    let Some(head) = head else {
        return Ok(if exists(tenant).await? {
            Round::Held
        } else {
            Round::NoHead
        });
    };
    let at = |column: &str| format!("{UNPOSITIONED}.{column}");
    let batch: Vec<(i64, Uuid, Option<Uuid>)> = db::table(UNPOSITIONED)
        .left_join(EVENTS, col(format!("{EVENTS}.id")).eq(col(at("event_id"))))
        .select([at("id"), at("event_id"), format!("{EVENTS}.id")])
        .filter(col(at(COLUMN)).eq(tenant))
        .order_by(at("id"))
        .limit(events)
        .get()
        .await?;
    if batch.is_empty() {
        return Ok(Round::Moved {
            events: 0,
            removed: 0,
            full: false,
        });
    }
    let keys: Vec<i64> = batch.iter().map(|(key, ..)| *key).collect();
    if claim(tenant, &keys).await? < keys.len() {
        return Ok(Round::Busy);
    }
    let found: Vec<Uuid> = batch.iter().filter_map(|(.., event)| *event).collect();
    let rows: Vec<_> = (head + 1..)
        .zip(&found)
        .map(
            |(position, event)| values! { tenant_id: tenant, position: position, event_id: *event },
        )
        .collect();
    let moved = if rows.is_empty() {
        0
    } else {
        db::table(POSITIONS).insert(rows).await?
    };
    remove(tenant, &keys).await?;
    db::table(HEADS)
        .filter(col(COLUMN).eq(tenant))
        .update(values! { position: head + i64::try_from(moved)? })
        .await?;
    Ok(Round::Moved {
        events: moved,
        removed: u64::try_from(keys.len() - found.len())?,
        full: u64::try_from(keys.len())? == events,
    })
}

fn by_the_primary_key_alone(start: &str, end: &str, keys: &[i64]) -> AssertSqlSafe<String> {
    let marks = vec!["?"; keys.len()].join(", ");
    AssertSqlSafe(format!(
        "{start} `{UNPOSITIONED}` AS `u` FORCE INDEX (PRIMARY) WHERE `u`.`{COLUMN}` = ? AND \
         `u`.`id` IN ({marks}){end}"
    ))
}

async fn claim(tenant: &str, keys: &[i64]) -> laravel::Result<usize> {
    let connection = db::default_connection()?;
    let claimed: Vec<(i64,)> = match connection.driver() {
        Driver::MySql | Driver::MariaDb => {
            let sql =
                by_the_primary_key_alone("SELECT `u`.`id` FROM", " FOR UPDATE SKIP LOCKED", keys);
            let query = keys
                .iter()
                .fold(connection.query(sql).bind(tenant), |query, key| {
                    query.bind(*key)
                });
            query.select_as().await?
        }
        Driver::Sqlite => return Ok(keys.len()),
        Driver::Postgres => {
            db::table(UNPOSITIONED)
                .select(["id"])
                .filter(col(COLUMN).eq(tenant) & col("id").is_in(keys.iter().copied()))
                .skip_locked()
                .get()
                .await?
        }
    };
    Ok(claimed.len())
}

async fn remove(tenant: &str, keys: &[i64]) -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if matches!(connection.driver(), Driver::MySql | Driver::MariaDb) {
        let sql = by_the_primary_key_alone("DELETE `u` FROM", "", keys);
        let query = keys
            .iter()
            .fold(connection.query(sql).bind(tenant), |query, key| {
                query.bind(*key)
            });
        query.statement().await?;
        return Ok(());
    }
    db::table(UNPOSITIONED)
        .filter(col(COLUMN).eq(tenant) & col("id").is_in(keys.iter().copied()))
        .delete()
        .await?;
    Ok(())
}

async fn has_work(tenant: &str) -> laravel::Result<bool> {
    db::table(UNPOSITIONED)
        .filter(col(COLUMN).eq(tenant))
        .use_write_connection()
        .exists()
        .await
}

async fn exists(tenant: &str) -> laravel::Result<bool> {
    db::table(HEADS)
        .filter(col(COLUMN).eq(tenant))
        .use_write_connection()
        .exists()
        .await
}

async fn create(tenant: &str) -> laravel::Result<()> {
    let head = values! { tenant_id: tenant, position: 0_i64 };
    match db::table(HEADS).insert(head).await {
        Err(error) if !db::is_unique_violation(&error) => Err(error),
        _ => Ok(()),
    }
}

/// The events of the tenant `tenant` after the position `after`, in the order of their
/// positions, at most `limit` of them. `tenant` is the ID as `sourcery_events` holds it.
///
/// It reads from the connection's writer.
///
/// # Errors
///
/// [`Error::Gap`] when a position after `after` has no event, or the database's error.
pub async fn read(tenant: &str, after: i64, limit: u64) -> laravel::Result<Vec<Ordered>> {
    let at = |column: &str| format!("{POSITIONS}.{column}");
    let of = |column: &str| format!("{EVENTS}.{column}");
    let rows: Vec<(i64, String, String, i64, String, serde_json::Value)> = db::table(POSITIONS)
        .join(EVENTS, col(of("id")).eq(col(at("event_id"))))
        .select([
            at("position"),
            of("aggregate"),
            of("stream_id"),
            of("version"),
            of("event"),
            of("payload"),
        ])
        .filter(col(at(COLUMN)).eq(tenant) & col(at("position")).gt(after))
        .order_by(at("position"))
        .limit(limit)
        .use_write_connection()
        .get()
        .await?;
    let mut ordered = Vec::with_capacity(rows.len());
    for (expected, (position, aggregate, stream_id, version, event, payload)) in
        (after + 1..).zip(rows)
    {
        if position != expected {
            return Err(Error::Gap {
                tenant: tenant.to_owned(),
                position: expected,
            }
            .into());
        }
        ordered.push(Ordered {
            position,
            aggregate,
            stream_id,
            version,
            event,
            payload,
        });
    }
    Ok(ordered)
}

pub(crate) fn still_open(error: &laravel::Error) -> bool {
    snapshot_conflict(
        error
            .downcast_ref::<DatabaseError>()
            .and_then(DatabaseError::as_server_error)
            .and_then(|server| server.mysql_errno),
    )
}

fn snapshot_conflict(number: Option<u16>) -> bool {
    number == Some(MARIADB_SNAPSHOT_CONFLICT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_snapshot_conflict_of_mariadb_means_the_other_writer_is_still_open() {
        assert!(snapshot_conflict(Some(1020)));
        for number in [None, Some(1062), Some(1213), Some(1205), Some(1021)] {
            assert!(!snapshot_conflict(number), "{number:?}");
        }
    }
}
