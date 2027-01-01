use std::time::{Duration, Instant};

use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;

use crate::error::{Error, Reach, Work};
use crate::marker;
use crate::stop;
use crate::tenant::{self, COLUMN, EVENTS, HEADS, POSITIONS, Reached, Tenant, UNPOSITIONED};

const MARIADB_SNAPSHOT_CONFLICT: u16 = 1020;
const INNODB_DEADLOCK: u16 = 1213;
const POSTGRES_DEADLOCK: &str = "40P01";
const MYSQL_UNKNOWN_COLUMN: u16 = 1054;
const POSTGRES_UNKNOWN_COLUMN: &str = "42703";
const MYSQL_UNKNOWN_TABLE: u16 = 1146;
const POSTGRES_UNKNOWN_TABLE: &str = "42P01";
const SQLITE_UNKNOWN_TABLE: &str = "no such table";
const SQLITE_ERROR: &str = "1";
const SQLITE_UNKNOWN_COLUMN: [&str; 2] = ["no such column", "has no column named"];
const MOST_EVENTS: u64 = 500;
const SLOT_LOCK_WAIT_SECONDS: i64 = 10;
pub(crate) const SLOT: &str = "sourcery_visit_";

/// How much one call of [`position`] does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    events: u64,
    rounds: u32,
    time: Duration,
}

impl Limits {
    /// Rounds of `events` events at most, `rounds` rounds at most, and no round that starts after
    /// `time`. A round is one transaction. `None` when `events` isn't 1 to 500, or `rounds` is 0.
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

    pub(crate) const fn rounds(self) -> u32 {
        self.rounds
    }

    pub(crate) const fn time(self) -> Duration {
        self.time
    }

    pub(crate) const fn lasting(self, time: Duration) -> Self {
        Self {
            events: self.events,
            rounds: u32::MAX,
            time,
        }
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
    /// Another transaction held or removed a row of the round, or the database ended the round in
    /// a deadlock. The round changed nothing.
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
#[derive(Clone, Debug, PartialEq)]
pub struct Ordered {
    /// Its place in the tenant's order, from 1.
    pub position: i64,
    /// Its ID.
    pub id: Uuid,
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
    /// What the application says about it, as a JSON object. None for an event that Sourcery 0.1
    /// appended.
    pub metadata: Option<serde_json::Value>,
    /// Which shape of its struct the payload has, from 1. None counts as 1.
    pub shape: Option<i32>,
    /// When it was appended, from `laravel::now()`.
    pub appended_at: Timestamp,
}

pub(crate) async fn add(tenant: &Tenant, events: &[Uuid]) -> laravel::Result<u64> {
    let rows: Vec<_> = events
        .iter()
        .map(|event| values! { tenant_id: tenant.as_str(), event_id: *event })
        .collect();
    db::table(UNPOSITIONED).insert(rows).await
}

/// Gives the events of the tenant that have no position yet their positions, in the order of
/// their appends.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. Outside both, it is no tenant without a tenancy package, and
/// [`Error::Outside`] with one.
///
/// It runs on the default connection, which holds the tenant's tables. It creates the tenant's
/// head when the tenant has none. Each transaction that writes ends with the tenancy package's
/// hold, and commits only when it gives `Yes`. It runs rounds, each in a transaction of its own,
/// while each round fills `limits.events`, up to the limits. A round skips each row that another
/// transaction holds: then the call ends, and says so. A round that the database ends in a
/// deadlock, or with MariaDB's error 1020, changed nothing, and the call ends as busy. So does a
/// deadlock at the insert of the head, and a hold that fails with a serialization failure or
/// with error 1020. On MySQL and MariaDB, a round waits for the delete of a tenant beside it, as
/// the crate's docs on the order say.
///
/// # Errors
///
/// [`Error::PositionInTransaction`] inside a transaction, an error of the scope, as
/// [`Error::Outside`], [`Error::TenantUnreachable`] when the tenancy package's hold doesn't let a
/// round commit, or the database's error, as when a round waits past the lock wait timeout. Each
/// round that fails changes nothing.
pub async fn position(limits: Limits) -> laravel::Result<Positioned> {
    if db::in_transaction()? {
        return Err(Error::PositionInTransaction.into());
    }
    let tenant = Tenant::current(Work::Order)?;
    let tenant = tenant.as_str();
    let started = Instant::now();
    let mut positioned = Positioned {
        events: 0,
        removed: 0,
        end: End::Done,
    };
    if !has_work(tenant).await? {
        return Ok(positioned);
    }
    if !exists(tenant).await? && !create(tenant).await? {
        positioned.end = End::Busy;
        return Ok(positioned);
    }
    for _ in 0..limits.rounds {
        stop::unless_stopped()?;
        let mut hold = Hold::default();
        let done =
            db::transaction(async |_| round_of(tenant, limits.events, &mut hold, false).await)
                .await;
        let done = match hold.after(done) {
            Err(error) if ended_the_round(&error) || hold.conflict() => Round::Busy,
            done => done?,
        };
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
/// [`Error::RoundOutsideTransaction`] outside a transaction, an error of the scope,
/// [`Error::TenantUnreachable`] when the tenancy package's hold doesn't let the round commit, or
/// the database's error. A deadlock, and MariaDB's error 1020, end the caller's whole transaction:
/// they are errors here too. So is a hold that fails with a serialization failure or with error
/// 1020: the call returns the database's own error.
pub async fn round(limits: Limits) -> laravel::Result<Round> {
    if !db::in_transaction()? {
        return Err(Error::RoundOutsideTransaction.into());
    }
    let tenant = Tenant::current(Work::Order)?;
    let tenant = tenant.as_str();
    let mut hold = Hold::default();
    let done =
        db::transaction(async |_| round_of(tenant, limits.events, &mut hold, true).await).await;
    hold.after(done)
}

fn has_the_settings_of_a_slot(connection: &str) -> bool {
    connection.starts_with(SLOT) || connection == stop::CONTROL
}

pub(crate) async fn first_on_slot() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if connection.driver() != Driver::Postgres || !has_the_settings_of_a_slot(connection.name()) {
        return Ok(());
    }
    let session: Option<(i32, i64, String, String)> = db::query!(
        connection,
        "SELECT pg_backend_pid(), CAST(EXTRACT(EPOCH FROM now()) * 1000000 AS BIGINT), set_config('lock_timeout', '10s', true), set_config('idle_in_transaction_session_timeout', '10s', true)"
    )
    .select_one_as()
    .await?;
    if let Some((id, began, ..)) = session {
        stop::in_session(id.into(), Some(began));
    }
    Ok(())
}

pub(crate) async fn first_of_round() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if !matches!(connection.driver(), Driver::MySql | Driver::MariaDb)
        || !has_the_settings_of_a_slot(connection.name())
    {
        return first_on_slot().await;
    }
    let session: Option<(i64, i64)> = db::query!(
        connection,
        "SELECT CAST(CONNECTION_ID() AS SIGNED), CAST(@@SESSION.innodb_lock_wait_timeout AS SIGNED)"
    )
    .select_one_as()
    .await?;
    let timeout = session.map_or(0, |(_, timeout)| timeout);
    if timeout != SLOT_LOCK_WAIT_SECONDS {
        return Err(laravel::Error::msg(shared_session(
            connection.name(),
            timeout,
        )));
    }
    if let Some((id, _)) = session {
        stop::in_session(id, None);
    }
    Ok(())
}

fn shared_session(connection: &str, timeout: i64) -> String {
    format!(
        "the round on the connection `{connection}` found `innodb_lock_wait_timeout` at {timeout}, \
         and Sourcery set {SLOT_LOCK_WAIT_SECONDS} when it opened the session: a proxy that shares \
         server sessions between clients gave the round another client's session; connect \
         Sourcery to the server, or to a proxy that keeps one server session for each client \
         session"
    )
}

async fn round_of(
    tenant: &str,
    events: u64,
    hold: &mut Hold,
    joined: bool,
) -> laravel::Result<Round> {
    first_of_round().await?;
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
    hold.last(tenant, Work::Order, joined).await?;
    Ok(Round::Moved {
        events: moved,
        removed: u64::try_from(keys.len() - found.len())?,
        full: u64::try_from(keys.len())? == events,
    })
}

#[expect(
    clippy::disallowed_types,
    reason = "the query builder has no `FORCE INDEX`; the text holds constants and marks, and binds each value"
)]
fn by_the_primary_key_alone(start: &str, end: &str, keys: &[i64]) -> db::AssertSqlSafe<String> {
    let marks = vec!["?"; keys.len()].join(", ");
    db::AssertSqlSafe(format!(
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

async fn create(tenant: &str) -> laravel::Result<bool> {
    stop::unless_stopped()?;
    let mut hold = Hold::default();
    let done = db::transaction(async |_| {
        let head = values! { tenant_id: tenant, position: 0_i64 };
        db::table(HEADS).insert(head).await?;
        hold.last(tenant, Work::Order, false).await
    })
    .await;
    match hold.after(done) {
        Err(error) if ended_the_round(&error) || hold.conflict() => Ok(false),
        Err(error) if !db::is_unique_violation(&error) => Err(error),
        _ => Ok(true),
    }
}

type OrderedRow = (
    i64,
    Uuid,
    String,
    String,
    i64,
    String,
    serde_json::Value,
    Option<serde_json::Value>,
    Option<i32>,
    Timestamp,
);

/// The events of the tenant after the position `after`, in the order of their positions, at most
/// `limit` of them.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. Outside both, it is no tenant without a tenancy package, and
/// [`Error::Outside`] with one.
/// It reads from the connection's writer.
///
/// # Errors
///
/// An error of the scope, [`Error::Gap`] when a position after `after` has no event,
/// [`Error::NotMigrated`], or the database's error.
pub async fn read(after: i64, limit: u64) -> laravel::Result<Vec<Ordered>> {
    let tenant = Tenant::current(Work::Order)?;
    read_in(tenant.as_str(), after, limit).await
}

pub(crate) async fn read_in(tenant: &str, after: i64, limit: u64) -> laravel::Result<Vec<Ordered>> {
    let rows = rows_from(tenant, after, limit).await?;
    in_order(tenant, after, rows).await
}

pub(crate) async fn read_past(
    tenant: &str,
    after: i64,
    event: Option<Uuid>,
    limit: u64,
) -> laravel::Result<Option<Vec<Ordered>>> {
    if after == 0 {
        return Ok(Some(read_in(tenant, after, limit).await?));
    }
    let mut rows = rows_from(tenant, after - 1, limit + 1).await?;
    let found = match rows.first() {
        Some(row) if row.0 == after => Some(rows.remove(0).1),
        _ => event_at(tenant, after).await?,
    };
    if found != event {
        return Ok(None);
    }
    rows.truncate(usize::try_from(limit)?);
    Ok(Some(in_order(tenant, after, rows).await?))
}

async fn rows_from(tenant: &str, after: i64, limit: u64) -> laravel::Result<Vec<OrderedRow>> {
    let at = |column: &str| format!("{POSITIONS}.{column}");
    let of = |column: &str| format!("{EVENTS}.{column}");
    let rows = db::table(POSITIONS)
        .join(EVENTS, col(of("id")).eq(col(at("event_id"))))
        .select([
            at("position"),
            of("id"),
            of("aggregate"),
            of("stream_id"),
            of("version"),
            of("event"),
            of("payload"),
            of("metadata"),
            of("shape"),
            of("appended_at"),
        ])
        .filter(col(at(COLUMN)).eq(tenant) & col(at("position")).gt(after))
        .order_by(at("position"))
        .limit(limit)
        .use_write_connection()
        .get()
        .await;
    migrated(rows)
}

async fn in_order(
    tenant: &str,
    after: i64,
    rows: Vec<OrderedRow>,
) -> laravel::Result<Vec<Ordered>> {
    let at = |column: &str| format!("{POSITIONS}.{column}");
    let mut ordered = Vec::with_capacity(rows.len());
    for (expected, row) in (after + 1..).zip(rows) {
        let (
            position,
            id,
            aggregate,
            stream_id,
            version,
            event,
            payload,
            metadata,
            shape,
            appended_at,
        ) = row;
        if position != expected {
            return Err(Error::Gap {
                tenant: tenant.to_owned(),
                position: expected,
            }
            .into());
        }
        ordered.push(Ordered {
            position,
            id,
            aggregate,
            stream_id,
            version,
            event,
            payload,
            metadata,
            shape,
            appended_at,
        });
    }
    let last = ordered.last().map_or(after, |event| event.position);
    let json = ordered.iter_mut().flat_map(|event| {
        let position = event.position;
        let both = [Some(&mut event.payload), event.metadata.as_mut()];
        both.into_iter().flatten().map(move |json| (position, json))
    });
    let events = db::table(POSITIONS).filter(
        col(at(COLUMN)).eq(tenant) & col(at("position")).gt(after) & col(at("position")).le(last),
    );
    let columns = [POSITIONS, "position", "event_id"];
    migrated(marker::put_back(json.collect(), events, columns).await)?;
    Ok(ordered)
}

pub(crate) fn migrated<T>(done: laravel::Result<T>) -> laravel::Result<T> {
    match done {
        Err(error) if lacks_a_part(&error) => Err(Error::NotMigrated.into()),
        done => done,
    }
}

fn lacks_a_part(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| {
            let (number, code) = (server.mysql_errno, server.code.as_deref());
            unknown_column(number, code, &server.message)
                || unknown_table(number, code, &server.message)
        })
}

fn unknown_column(number: Option<u16>, code: Option<&str>, message: &str) -> bool {
    let of_sqlite = matches!(code, None | Some(SQLITE_ERROR));
    number == Some(MYSQL_UNKNOWN_COLUMN)
        || code == Some(POSTGRES_UNKNOWN_COLUMN)
        || (of_sqlite
            && SQLITE_UNKNOWN_COLUMN
                .iter()
                .any(|text| message.contains(text)))
}

fn unknown_table(number: Option<u16>, code: Option<&str>, message: &str) -> bool {
    let of_sqlite = matches!(code, None | Some(SQLITE_ERROR));
    number == Some(MYSQL_UNKNOWN_TABLE)
        || code == Some(POSTGRES_UNKNOWN_TABLE)
        || (of_sqlite && message.contains(SQLITE_UNKNOWN_TABLE))
}

pub(crate) async fn event_at(tenant: &str, position: i64) -> laravel::Result<Option<Uuid>> {
    db::table(POSITIONS)
        .select(["event_id"])
        .filter(col(COLUMN).eq(tenant) & col("position").eq(position))
        .use_write_connection()
        .first()
        .await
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

fn ended_the_round(error: &laravel::Error) -> bool {
    let server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error);
    let number = server.and_then(|server| server.mysql_errno);
    let code = server.and_then(|server| server.code.as_deref());
    rolls_back_the_transaction(number, code)
}

fn rolls_back_the_transaction(number: Option<u16>, code: Option<&str>) -> bool {
    snapshot_conflict(number) || number == Some(INNODB_DEADLOCK) || code == Some(POSTGRES_DEADLOCK)
}

#[derive(Default)]
pub(crate) struct Hold {
    failed: Option<laravel::Error>,
    conflict: bool,
}

impl Hold {
    pub(crate) async fn last(
        &mut self,
        tenant: &str,
        work: Work,
        joined: bool,
    ) -> laravel::Result<()> {
        let failed = match tenant::hold().await {
            Ok(Reached::Yes) => return Ok(()),
            Ok(Reached::Later) => unreachable(tenant, Reach::Later, work),
            Ok(Reached::Gone) => unreachable(tenant, Reach::Gone, work),
            Err(error) => {
                let failed = held_back(tenant, joined, &*error);
                self.conflict = older_snapshot(&failed);
                failed
            }
        };
        self.failed = Some(failed.clone());
        Err(failed)
    }

    pub(crate) fn conflict(&self) -> bool {
        self.conflict
    }

    pub(crate) fn answer<T>(
        &mut self,
        done: laravel::Result<T>,
    ) -> laravel::Result<laravel::Result<T>> {
        match self.failed.take() {
            Some(failed) if !self.conflict => Err(failed),
            failed => Ok(failed.map_or(done, Err)),
        }
    }

    pub(crate) fn after<T>(&mut self, done: laravel::Result<T>) -> laravel::Result<T> {
        self.failed.take().map_or(done, Err)
    }
}

fn unreachable(tenant: &str, reach: Reach, work: Work) -> laravel::Error {
    Error::TenantUnreachable {
        tenant: tenant.to_owned(),
        reach,
        work,
    }
    .into()
}

fn older_snapshot(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| of_an_older_snapshot(server.kind, server.mysql_errno))
}

fn of_an_older_snapshot(kind: ErrorKind, number: Option<u16>) -> bool {
    kind == ErrorKind::SerializationFailure || snapshot_conflict(number)
}

pub(crate) fn held_back(
    tenant: &str,
    joined: bool,
    error: &(dyn std::error::Error + Send + Sync + 'static),
) -> laravel::Error {
    let found = std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |error| {
        error.source()
    })
    .find_map(of_the_database);
    let Some(database) = found else {
        return laravel::Error::msg(error.to_string());
    };
    let rolled_back = joined
        && database
            .as_server_error()
            .is_some_and(|server| snapshot_conflict(server.mysql_errno));
    let failed = laravel::Error::from(database);
    if rolled_back {
        return failed.context(format!(
            "the tenancy package's hold in the tenant `{tenant}` failed, and the server has \
             rolled the application's transaction back"
        ));
    }
    failed
}

fn of_the_database(error: &(dyn std::error::Error + 'static)) -> Option<DatabaseError> {
    let Some(database) = error.downcast_ref::<DatabaseError>() else {
        return error
            .downcast_ref::<std::io::Error>()
            .map(|error| DatabaseError::Io(std::io::Error::new(error.kind(), error.to_string())));
    };
    Some(match database {
        DatabaseError::Database(server) => DatabaseError::Database(server.clone()),
        DatabaseError::Tls(text) => DatabaseError::Tls(text.clone()),
        DatabaseError::PoolTimedOut => DatabaseError::PoolTimedOut,
        DatabaseError::PoolClosed => DatabaseError::PoolClosed,
        DatabaseError::Encode(text) => DatabaseError::Encode(text.clone()),
        DatabaseError::ColumnDecode { index, source } => DatabaseError::ColumnDecode {
            index: index.clone(),
            source: source.to_string().into(),
        },
        DatabaseError::ColumnNotFound(name) => DatabaseError::ColumnNotFound(name.clone()),
        DatabaseError::Protocol(text) => DatabaseError::Protocol(text.clone()),
        DatabaseError::Password(error) => DatabaseError::Password(error.clone()),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct InTheErrorOfItsQuery(DatabaseError);

    impl std::fmt::Display for InTheErrorOfItsQuery {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "{} (SQL: the query of the gate)", self.0)
        }
    }

    impl std::error::Error for InTheErrorOfItsQuery {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn a_hold_that_fails_in_the_database_returns_the_database_s_error_as_itself() {
        let password: laravel::Error = laravel::Error::msg("no password");
        let errors = [
            DatabaseError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "broken",
            )),
            DatabaseError::Tls("handshake".to_owned()),
            DatabaseError::PoolTimedOut,
            DatabaseError::PoolClosed,
            DatabaseError::Encode("bad".to_owned()),
            DatabaseError::ColumnDecode {
                index: "generation".to_owned(),
                source: "not text".into(),
            },
            DatabaseError::ColumnNotFound("generation".to_owned()),
            DatabaseError::Protocol("out of sync".to_owned()),
            DatabaseError::Password(password),
        ];
        for error in errors {
            let expected = format!("{error:?}");
            let in_a_query: Box<dyn std::error::Error + Send + Sync> =
                laravel::Error::from(InTheErrorOfItsQuery(error)).into();
            let held = held_back("acme", true, &*in_a_query);
            let found = held
                .downcast_ref::<DatabaseError>()
                .map(|found| format!("{found:?}"));
            assert_eq!(found.as_deref(), Some(expected.as_str()), "{held:?}");
            assert!(!older_snapshot(&held));
        }

        let other: Box<dyn std::error::Error + Send + Sync> = "the package's own error".into();
        let held = held_back("acme", false, &*other);
        assert!(held.downcast_ref::<DatabaseError>().is_none());
        assert_eq!(held.to_string(), "the package's own error");
    }

    #[test]
    fn a_serialization_failure_and_the_snapshot_conflict_of_mariadb_are_of_an_older_snapshot() {
        use ErrorKind::{Deadlock, Other, SerializationFailure};
        assert!(of_an_older_snapshot(SerializationFailure, None));
        assert!(of_an_older_snapshot(Other, Some(1020)));
        assert!(of_an_older_snapshot(SerializationFailure, Some(1213)));
        assert!(!of_an_older_snapshot(Deadlock, Some(1213)));
        assert!(!of_an_older_snapshot(Other, Some(1205)));
        assert!(!of_an_older_snapshot(Other, None));
    }

    #[test]
    fn a_deadlock_and_the_snapshot_conflict_of_mariadb_end_the_round_and_a_lock_wait_ends_no_round()
    {
        assert!(rolls_back_the_transaction(Some(1020), Some("HY000")));
        assert!(rolls_back_the_transaction(Some(1213), Some("40001")));
        assert!(rolls_back_the_transaction(None, Some("40P01")));
        for (number, code) in [
            (Some(1205), Some("HY000")),
            (Some(1062), Some("23000")),
            (None, Some("40001")),
            (None, Some("55P03")),
            (None, Some("23505")),
            (None, None),
        ] {
            assert!(
                !rolls_back_the_transaction(number, code),
                "{number:?} {code:?}"
            );
        }
    }

    #[test]
    fn an_unknown_column_is_1054_42703_or_a_message_of_sqlite_which_has_no_code_of_its_own() {
        for (number, code, message) in [
            (Some(1054), Some("42S22"), "Unknown column 'shape'"),
            (None, Some("42703"), "column \"shape\" does not exist"),
            (None, None, "no such column: shape in select"),
            (None, Some("1"), "table t has no column named revision"),
        ] {
            assert!(unknown_column(number, code, message), "{message}");
        }
        for (number, code, message) in [
            (Some(1146), Some("42S02"), "Table 't' doesn't exist"),
            (None, Some("42P01"), "relation \"t\" does not exist"),
            (None, Some("1"), "no such table: t"),
            (None, None, "no such table: t in select"),
            (None, Some("1811"), "no such column: raised by a trigger"),
        ] {
            assert!(!unknown_column(number, code, message), "{message}");
            let of_a_table = !message.contains("column");
            assert_eq!(
                unknown_table(number, code, message),
                of_a_table,
                "{message}"
            );
        }
        assert!(!unknown_table(
            None,
            Some("1811"),
            "no such table: raised by a trigger"
        ));
        assert!(!unknown_table(
            Some(1054),
            Some("42S22"),
            "Unknown column 'shape'"
        ));
    }

    #[test]
    fn only_the_snapshot_conflict_of_mariadb_means_the_other_writer_is_still_open() {
        assert!(snapshot_conflict(Some(1020)));
        for number in [None, Some(1062), Some(1213), Some(1205), Some(1021)] {
            assert!(!snapshot_conflict(number), "{number:?}");
        }
    }
}
