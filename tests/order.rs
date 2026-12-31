//! The order of each tenant's events, on connections of their own whose transactions commit, as in
//! `tests/production.rs`: appends, steps that give the events their positions, and readers. Each
//! test has an application in the `production` environment, on a database of its own. The program
//! has no tenancy package, so work in a tenant has the tenant's streams and order.

mod common;

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{
    Deployment, driver, innodb_status, lock_waits, signalled, snapshot_isolation, together,
};
use common::scoped::{position, read, round};
use common::{Order, OrderEvent, OrderPlaced, attempts, sourcery};
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, AssertSqlSafe, DatabaseError, Driver, ErrorKind, col, values};
use laravel::str::Uuid;
use redhaven_sourcery::__private::{End, Limits, Positioned, Round};
use redhaven_sourcery::{Error, stream};
use redhaven_tenant_contract::{Current, Id};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
}

/// The scope of the work of `tenant`: the tenant, or no tenant for `""`.
fn scope(tenant: &str) -> Current {
    if tenant.is_empty() {
        Current::Outside
    } else {
        self::tenant(tenant)
    }
}

/// Appends `events` events to the stream `id` of `order`, in the tenant `of`.
async fn append(of: &str, id: &str, events: usize) -> laravel::Result<()> {
    let placed = move |_: &Order| -> Result<Vec<OrderEvent>, common::OrderError> {
        Ok((1..=events)
            .map(|total| {
                OrderPlaced {
                    total: total as u64,
                }
                .into()
            })
            .collect())
    };
    let execute = async move { stream::<Order>(id).execute(placed).await };
    Box::pin(redhaven_tenant_contract::enter(scope(of), execute)).await?;
    Ok(())
}

/// The limits of the poller, but of no time: a slow machine ends no step before its last event.
const LIMITS: Limits = Limits::of(200, 50, Duration::MAX).unwrap();

/// Limits of 50 rounds of `events` events, and of no time: a slow machine runs each round too.
fn rounds_of(events: u64) -> Limits {
    limits(events, 50, Duration::MAX)
}

fn limits(events: u64, rounds: u32, time: Duration) -> Limits {
    Limits::of(events, rounds, time).expect("limits in their bounds")
}

/// A round that gave `events` events their positions, and read a full batch when `full`.
fn moved(events: u64, full: bool) -> Round {
    Round::Moved {
        events,
        removed: 0,
        full,
    }
}

/// Runs steps of `tenant` until no event of it waits for a position. Returns how many events got
/// positions.
async fn drain(tenant: &str) -> laravel::Result<u64> {
    let started = Instant::now();
    let mut events = 0;
    loop {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the step reached the end of the order of `{tenant}` within 15 seconds"
        );
        let positioned = position(tenant, LIMITS).await?;
        events += positioned.events;
        match positioned.end {
            End::Done => return Ok(events),
            End::Limits => {}
            end => panic!("no other transaction runs: {end:?}"),
        }
    }
}

/// The order of `tenant`, from its tables: the position, the stream, and the version of each
/// event that has a position, in the order of the positions.
async fn order_of(tenant: &str) -> laravel::Result<Vec<(i64, String, i64)>> {
    db::table("sourcery_positions")
        .join(
            "sourcery_events",
            col("sourcery_events.id").eq(col("sourcery_positions.event_id")),
        )
        .select([
            "sourcery_positions.position",
            "sourcery_events.stream_id",
            "sourcery_events.version",
        ])
        .filter(col("sourcery_positions.tenant_id").eq(tenant))
        .order_by("sourcery_positions.position")
        .get()
        .await
}

/// The key and the event of each row of `tenant` without a position, in the order of the keys.
async fn unpositioned(tenant: &str) -> laravel::Result<Vec<(i64, Uuid)>> {
    db::table("sourcery_unpositioned")
        .select(["id", "event_id"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("id")
        .get()
        .await
}

/// The head of `tenant`: its last position, if it has a row.
async fn head(tenant: &str) -> laravel::Result<Option<i64>> {
    db::table("sourcery_heads")
        .select(["position"])
        .filter(col("tenant_id").eq(tenant))
        .first()
        .await
}

/// The ID, the stream, and the version of each event of `tenant`, in the order of the streams,
/// then of the versions.
async fn events_of(tenant: &str) -> laravel::Result<Vec<(Uuid, String, i64)>> {
    db::table("sourcery_events")
        .select(["id", "stream_id", "version"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("stream_id")
        .order_by("version")
        .get()
        .await
}

/// Each row of the four tables, as text, so that a test sees any change.
async fn everything() -> laravel::Result<Vec<String>> {
    let mut rows = Vec::new();
    let events: Vec<(Uuid, String, String, i64)> = db::table("sourcery_events")
        .select(["id", "tenant_id", "stream_id", "version"])
        .order_by("id")
        .get()
        .await?;
    rows.extend(events.iter().map(|row| format!("event {row:?}")));
    let keys: Vec<(i64, String, Uuid)> = db::table("sourcery_unpositioned")
        .select(["id", "tenant_id", "event_id"])
        .order_by("id")
        .get()
        .await?;
    rows.extend(keys.iter().map(|row| format!("unpositioned {row:?}")));
    let positions: Vec<(String, i64, Uuid)> = db::table("sourcery_positions")
        .select(["tenant_id", "position", "event_id"])
        .order_by("tenant_id")
        .order_by("position")
        .get()
        .await?;
    rows.extend(positions.iter().map(|row| format!("position {row:?}")));
    let heads: Vec<(String, i64)> = db::table("sourcery_heads")
        .select(["tenant_id", "position"])
        .order_by("tenant_id")
        .get()
        .await?;
    rows.extend(heads.iter().map(|row| format!("head {row:?}")));
    Ok(rows)
}

/// Checks the order of `tenant` after its last step: positions 1, 2, 3 … with no gap, one for each
/// event, in the order of the versions of each stream, and the head at the last position.
async fn assert_whole(tenant: &str) -> laravel::Result<usize> {
    let order = order_of(tenant).await?;
    let events = events_of(tenant).await?;

    let positions: Vec<i64> = order.iter().map(|(position, ..)| *position).collect();
    let expected: Vec<i64> = (1..=i64::try_from(events.len()).unwrap()).collect();
    assert_eq!(positions, expected, "the positions of `{tenant}`");
    let mut ordered: Vec<(String, i64)> = order
        .iter()
        .map(|(_, stream, version)| (stream.clone(), *version))
        .collect();
    let mut last: BTreeMap<&str, i64> = BTreeMap::new();
    for (stream, version) in &ordered {
        let before = last.insert(stream, *version).unwrap_or(0);
        assert_eq!(
            *version,
            before + 1,
            "in `{tenant}`, version {version} of `{stream}` follows version {before}: {order:?}"
        );
    }
    ordered.sort();
    let stored: Vec<(String, i64)> = events
        .into_iter()
        .map(|(_, stream, version)| (stream, version))
        .collect();
    assert_eq!(ordered, stored, "each event of `{tenant}` has one position");
    assert_eq!(unpositioned(tenant).await?, []);
    let last = positions.last().copied();
    if last.is_some() {
        assert_eq!(head(tenant).await?, last);
    }
    Ok(positions.len())
}

/// A reader of the order of `tenant` that keeps its position, as a projector will.
struct Reader {
    tenant: String,
    position: i64,
    /// The stream and the version of each event that it read, in the order of its reads.
    read: Vec<(String, i64)>,
}

impl Reader {
    fn of(tenant: &str) -> Self {
        Self {
            tenant: tenant.to_owned(),
            position: 0,
            read: Vec::new(),
        }
    }

    /// Reads the events after its position, `limit` at most, and keeps the last position.
    async fn next(&mut self, limit: u64) -> laravel::Result<usize> {
        let ordered = read(&self.tenant, self.position, limit).await?;
        for event in &ordered {
            assert_eq!(event.position, self.position + 1, "{ordered:?}");
            self.position = event.position;
            self.read.push((event.stream_id.clone(), event.version));
        }
        Ok(ordered.len())
    }

    /// Reads until no event follows its position.
    async fn read_to_the_end(&mut self) -> laravel::Result<()> {
        while self.next(7).await? > 0 {}
        Ok(())
    }

    /// Checks that it read each event of its tenant once, in the order of the positions.
    async fn assert_read_each(&self) -> laravel::Result<()> {
        let order: Vec<(String, i64)> = order_of(&self.tenant)
            .await?
            .into_iter()
            .map(|(_, stream, version)| (stream, version))
            .collect();
        assert_eq!(self.read, order);
        Ok(())
    }
}

#[laravel::test]
async fn many_writers_and_steps_at_once_give_each_event_one_position_in_the_order_of_its_stream() {
    let deployment = Deployment::new("order_race");
    deployment
        .run(deployment.configure().create(), async || {
            let writing = Arc::new(AtomicBool::new(true));
            let mut readers = Vec::new();
            for of in ["", "acme"] {
                let writing = Arc::clone(&writing);
                readers.push(laravel::task::spawn(async move {
                    let mut reader = Reader::of(of);
                    while writing.load(Ordering::Acquire) {
                        reader.next(3).await?;
                    }
                    Ok::<_, laravel::Error>(reader)
                }));
            }
            let steps: Vec<_> = (0..4)
                .map(|step| {
                    let writing = Arc::clone(&writing);
                    let of = if step % 2 == 0 { "" } else { "acme" };
                    laravel::task::spawn(async move {
                        let mut events = 0;
                        while writing.load(Ordering::Acquire) {
                            events += position(of, rounds_of(2)).await?.events;
                        }
                        Ok::<_, laravel::Error>(events)
                    })
                })
                .collect();
            let writers = (0..8).map(|writer| async move {
                let of = if writer % 2 == 0 { "" } else { "acme" };
                let mut appended = 0;
                for round in 0..8 {
                    let id = format!("stream-{}", (writer + round) % 3);
                    match append(of, &id, 1 + round % 2).await {
                        Ok(()) => appended += 1,
                        Err(error) => assert!(
                            matches!(sourcery(&error), Error::Conflict { .. }),
                            "{error}"
                        ),
                    }
                }
                appended
            });
            let appended: usize = together(writers).await.into_iter().sum();
            writing.store(false, Ordering::Release);
            let mut moved = 0;
            for step in steps {
                moved += step.await??;
            }
            for of in ["", "acme"] {
                moved += drain(of).await?;
            }

            assert!(appended > 16, "{appended}");
            let mut ordered = 0;
            for of in ["", "acme"] {
                ordered += assert_whole(of).await?;
            }
            assert_eq!(u64::try_from(ordered).unwrap(), moved);
            for reader in readers {
                let mut reader = reader.await??;
                reader.read_to_the_end().await?;
                reader.assert_read_each().await?;
            }
            Ok(())
        })
        .await;
}

/// An append to the stream `id` of no tenant in a transaction of its own, held open until it is
/// released. Then it commits.
struct HeldAppend {
    task: JoinHandle<laravel::Result<()>>,
    release: Arc<Notify>,
}

async fn hold_append(id: &'static str) -> HeldAppend {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut task = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            db::transaction(async |_| {
                append("", id, 1).await?;
                held.notify_one();
                release.notified().await;
                Ok(())
            })
            .await
        }
    });
    signalled(&held, &mut task).await;

    HeldAppend { task, release }
}

impl HeldAppend {
    async fn commit(self) -> laravel::Result<()> {
        self.release.notify_one();
        self.task.await?
    }
}

/// A round of a step of `tenant` in a transaction of its own, held open after its statements
/// until it is released. Then it commits.
struct HeldStep {
    task: JoinHandle<laravel::Result<Round>>,
    release: Arc<Notify>,
    /// The ID of the connection of the step, on MySQL and MariaDB.
    connection: Option<i64>,
}

/// Creates the head of `tenant` at the position 0, as a step does before its first round.
async fn create_head(tenant: &str) -> laravel::Result<()> {
    if head(tenant).await?.is_none() {
        db::table("sourcery_heads")
            .insert(values! { tenant_id: tenant, position: 0_i64 })
            .await?;
    }
    Ok(())
}

async fn hold_step(tenant: &'static str, events: u64) -> HeldStep {
    create_head(tenant).await.unwrap();
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let connection = Arc::new(Mutex::new(None));
    let mut task = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        let connection = Arc::clone(&connection);
        async move {
            db::transaction(async |_| {
                let moved = round(tenant, rounds_of(events)).await?;
                if matches!(driver(), Driver::MySql | Driver::MariaDb) {
                    let id = db::default_connection()?
                        .query("SELECT CONNECTION_ID()")
                        .scalar::<i64>()
                        .await?;
                    *connection.lock().unwrap() = id;
                }
                held.notify_one();
                release.notified().await;
                Ok(moved)
            })
            .await
        }
    });
    signalled(&held, &mut task).await;
    let connection = *connection.lock().unwrap();

    HeldStep {
        task,
        release,
        connection,
    }
}

impl HeldStep {
    async fn commit(self) -> laravel::Result<Round> {
        self.release.notify_one();
        self.task.await?
    }
}

/// Runs `work`, and fails the test when a transaction waits for a lock before it ends.
async fn at_once<T>(work: impl Future<Output = laravel::Result<T>>) -> laravel::Result<T> {
    tokio::select! {
        done = work => done,
        waited = lock_waits(1) => panic!("the work waits for a lock: {waited:?}"),
    }
}

/// Runs `work` in a transaction whose wait for a lock fails after a second.
async fn impatient<T>(work: impl AsyncFnOnce() -> laravel::Result<T>) -> laravel::Result<T> {
    Box::pin(db::transaction(async |_| {
        let connection = db::default_connection()?;
        let set = match connection.driver() {
            Driver::Postgres => "SET LOCAL lock_timeout = '1s'",
            _ => "SET SESSION innodb_lock_wait_timeout = 1",
        };
        connection.query(set).statement().await?;
        let done = work().await;
        if connection.driver() != Driver::Postgres {
            connection
                .query("SET SESSION innodb_lock_wait_timeout = DEFAULT")
                .statement()
                .await?;
        }
        done
    }))
    .await
}

#[laravel::test]
async fn an_append_that_commits_after_a_step_gets_a_later_position_and_no_reader_skips_it() {
    let deployment = Deployment::new("order_late");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                // An open transaction of SQLite holds the file, so the step waits for the append.
                return Ok(());
            }
            let late = hold_append("late").await;
            append("", "early", 1).await?;
            let committed = unpositioned("").await?;
            let mut reader = Reader::of("");

            let first = at_once(position("", LIMITS)).await?;
            reader.next(10).await?;
            let held = hold_step("", 10).await;
            at_once(late.commit()).await?;
            let keys = unpositioned("").await?;
            let empty = held.commit().await?;
            let second = position("", LIMITS).await?;
            reader.next(10).await?;

            assert_eq!(committed.len(), 1, "the late append is open: {committed:?}");
            assert_eq!(first.events, 1);
            assert_eq!(
                empty,
                moved(0, false),
                "the late append was open when the step read"
            );
            assert!(
                keys[0].0 < committed[0].0,
                "the late append took the lower key: {keys:?} {committed:?}"
            );
            assert_eq!(second.events, 1);
            assert_eq!(
                order_of("").await?,
                [(1, "early".to_owned(), 1), (2, "late".to_owned(), 1)]
            );
            assert_eq!(assert_whole("").await?, 2);
            reader.assert_read_each().await?;
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn the_keys_of_an_append_follow_its_versions_and_of_later_appends_are_higher() {
    let deployment = Deployment::new("order_monotonic");
    deployment
        .run(deployment.configure().create(), async || {
            for round in 0..20 {
                append("", "7", 1 + round % 5).await?;
                append("", &format!("other-{round}"), 2).await?;
            }
            let keys: Vec<(i64, String, i64)> = db::table("sourcery_unpositioned")
                .join(
                    "sourcery_events",
                    col("sourcery_events.id").eq(col("sourcery_unpositioned.event_id")),
                )
                .select([
                    "sourcery_unpositioned.id",
                    "sourcery_events.stream_id",
                    "sourcery_events.version",
                ])
                .filter(col("sourcery_events.stream_id").eq("7"))
                .order_by("sourcery_unpositioned.id")
                .get()
                .await?;

            let versions: Vec<i64> = keys.iter().map(|(_, _, version)| *version).collect();
            let expected: Vec<i64> = (1..=i64::try_from(versions.len()).unwrap()).collect();
            assert_eq!(
                versions, expected,
                "\nThe database gave the rows of `sourcery_unpositioned` keys out of the order of \
                 their appends. The step gives positions in the order of the keys, so the positions \
                 of a stream would not follow its versions. Sourcery needs a database that gives \
                 each new row a higher key, as one primary does.\n"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn positions_follow_versions_when_event_ids_are_out_of_order_and_a_batch_cuts_a_stream() {
    let deployment = Deployment::new("order_cut");
    deployment
        .run(deployment.configure().create(), async || {
            append("", "long", 30).await?;
            append("", "short", 1).await?;
            append("", "long", 4).await?;
            let ids: Vec<Uuid> = events_of("")
                .await?
                .into_iter()
                .filter(|(_, stream, _)| stream == "long")
                .map(|(id, ..)| id)
                .collect();

            let mut rounds = Vec::new();
            loop {
                assert!(
                    rounds.len() < 10,
                    "the step reached the end in 6 rounds: {rounds:?}"
                );
                let positioned = position("", limits(7, 1, Duration::from_secs(1))).await?;
                rounds.push(positioned.events);
                if positioned.end != End::Limits {
                    break;
                }
            }

            assert!(
                ids.windows(2).any(|pair| pair[0] > pair[1]),
                "the IDs that one append makes in one millisecond sort in random order: {ids:?}"
            );
            assert_eq!(rounds, [7, 7, 7, 7, 7, 0]);
            assert_eq!(assert_whole("").await?, 35);
            let order = order_of("").await?;
            assert_eq!(order[30], (31, "short".to_owned(), 1));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn two_steps_of_one_tenant_at_once_one_moves_and_the_other_leaves_at_once() {
    let deployment = Deployment::new("order_two_steps");
    deployment
        .run(deployment.configure().create(), async || {
            append("", "7", 3).await?;
            if driver() == Driver::Sqlite {
                // A step of SQLite holds the file, so the second step waits for the first, and
                // then finds no event without a position.
                let done = together([position("", LIMITS), position("", LIMITS)]).await;
                let moved: u64 = done.into_iter().map(|done| done.unwrap().events).sum();
                assert_eq!(moved, 3);
                assert_eq!(assert_whole("").await?, 3);
                return Ok(());
            }
            let before = position("", limits(1, 1, Duration::from_secs(1))).await?;
            let held = hold_step("", 1).await;

            let second = at_once(position("", LIMITS)).await?;
            let first = held.commit().await?;
            let third = position("", LIMITS).await?;

            assert_eq!(
                second,
                Positioned {
                    events: 0,
                    removed: 0,
                    end: End::Held
                }
            );
            assert_eq!(before.events, 1);
            assert_eq!(first, moved(1, true));
            assert_eq!(third.events, 1);
            assert_eq!(assert_whole("").await?, 3);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn no_append_waits_for_a_step_that_is_open_and_a_step_waits_for_no_open_append() {
    let deployment = Deployment::new("order_no_wait");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            for id in ["moved", "same"] {
                append("acme", id, 2).await?;
            }
            let held = hold_step("acme", 3).await;

            at_once(impatient(async || append("acme", "other", 2).await)).await?;
            at_once(impatient(async || append("acme", "same", 1).await)).await?;
            at_once(impatient(async || append("acme", "moved", 1).await)).await?;
            at_once(impatient(async || append("globex", "same", 1).await)).await?;
            assert_eq!(held.commit().await?, moved(3, true));

            append("", "committed", 1).await?;
            let open = hold_append("open").await;
            let moved = at_once(position("", LIMITS)).await?;
            let acme = at_once(position("acme", LIMITS)).await?;
            open.commit().await?;

            assert_eq!(moved.events, 1, "the open append has no committed event");
            assert_eq!(acme.events, 5);
            assert_eq!(assert_whole("acme").await?, 8);
            assert_eq!(drain("").await?, 1);
            Ok(())
        })
        .await;
}

/// A lock that a transaction holds, as the server's lock table shows it.
#[derive(Debug, Clone, PartialEq)]
struct Held {
    table: String,
    index: String,
    /// Whether the lock is on the record alone, and not on the gap before it.
    record_alone: bool,
    /// The key of the record, as the server writes it.
    key: String,
}

/// The record locks of the transaction on the connection `connection`, on Sourcery's tables.
///
/// MySQL's purge moves the lock of a transaction to another record, and then names its own thread
/// as the lock's. So the locks are found by their transaction, not by their thread.
async fn locks_of(connection: i64) -> laravel::Result<Vec<Held>> {
    if driver() == Driver::MySql {
        let sql = "SELECT CAST(l.OBJECT_NAME AS CHAR), CAST(COALESCE(l.INDEX_NAME, '') AS CHAR), \
                   CAST(l.LOCK_MODE AS CHAR), CAST(l.LOCK_DATA AS CHAR) \
                   FROM performance_schema.data_locks l \
                   WHERE l.ENGINE_TRANSACTION_ID = ( \
                   SELECT MAX(o.ENGINE_TRANSACTION_ID) FROM performance_schema.data_locks o \
                   JOIN performance_schema.threads t ON t.THREAD_ID = o.THREAD_ID \
                   WHERE t.PROCESSLIST_ID = ?) AND l.LOCK_TYPE = 'RECORD' \
                   AND l.OBJECT_SCHEMA = DATABASE()";
        for _ in 0..500 {
            let rows: Vec<(String, String, String, Option<String>)> = db::default_connection()?
                .query(sql)
                .bind(connection)
                .select_as()
                .await?;
            // While the purge moves a lock, a read can find none. The next read finds it.
            if rows.is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            }
            // MySQL gives no key for a record whose page left its memory. A read brings it back.
            if let Some((table, index, ..)) = rows.iter().find(|(.., key)| key.is_none()) {
                let sql = format!("SELECT * FROM {table} FORCE INDEX (`{index}`)");
                let read = db::default_connection()?.query(AssertSqlSafe(sql));
                read.select().await?;
                continue;
            }
            return Ok(rows
                .into_iter()
                .map(|(table, index, mode, key)| Held {
                    table,
                    index,
                    record_alone: mode.contains("REC_NOT_GAP"),
                    key: key.unwrap_or_default(),
                })
                .collect());
        }
        panic!("the transaction holds no record lock, or its locks stay without their keys");
    }
    for _ in 0..500 {
        let held = mariadb_locks_of(connection).await?;
        if let Some(held) = held
            && !held.iter().any(|lock| lock.key.starts_with("Record lock"))
        {
            return Ok(held);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "For 10 s, MariaDB's status left out the transaction of connection {connection}, or the \
         fields of a record that it locks. MariaDB cuts its status when it grows long, as with the \
         locks of another test, and writes the fields of a record only when it gets the record's \
         page without a wait."
    );
}

/// The record locks of the transaction on the connection `connection`, as one read of MariaDB's
/// status shows them, or `None` when the status left out the transaction. A record whose fields
/// the status left out has the key `Record lock, …`.
async fn mariadb_locks_of(connection: i64) -> laravel::Result<Option<Vec<Held>>> {
    let status = innodb_status().await?;
    let thread = format!("MariaDB thread id {connection},");
    let Some(transaction) = status
        .split("---TRANSACTION")
        .find(|transaction| transaction.contains(&thread))
    else {
        return Ok(None);
    };
    let mut held = Vec::new();
    let mut lock: Option<(String, String, bool)> = None;
    for line in transaction.lines() {
        if let Some(rest) = line.strip_prefix("RECORD LOCKS ") {
            let index = rest.split(" index ").nth(1).unwrap_or_default();
            let (index, rest) = index.split_once(" of table ").unwrap_or_default();
            let table = rest.split('`').nth(3).unwrap_or_default();
            lock = Some((
                table.to_owned(),
                index.to_owned(),
                rest.contains("locks rec but not gap"),
            ));
        } else if line.starts_with("Record lock, heap no") {
            let (table, index, record_alone) = lock.clone().expect("a record of a lock");
            held.push(Held {
                table,
                index,
                record_alone,
                key: line.to_owned(),
            });
        } else if let Some(field) = line.trim_start().strip_prefix("0: ") {
            if let Some(last) = held.last_mut()
                && last.key.starts_with("Record lock")
            {
                last.key = field.to_owned();
            }
        } else if !line.trim_start().starts_with(char::is_numeric) {
            lock = lock.filter(|_| !line.starts_with("TABLE LOCK"));
        }
    }
    Ok(Some(held))
}

/// Fails unless the claim and the delete of a round, as `plans_of` reads them, each read a range
/// of the primary key alone.
fn assert_each_reads_a_range_of_the_primary_key(
    plans: &[(String, Option<String>, Option<String>)],
    case: &str,
) {
    assert_eq!(
        plans.len(),
        2,
        "the claim and the delete of the round: {case}"
    );
    for plan in plans {
        assert_eq!(
            (plan.0.as_str(), plan.1.as_deref(), plan.2.as_deref()),
            ("u", Some("range"), Some("PRIMARY")),
            "\nWith {case}, a statement of the round doesn't read a range of the primary key: \
             {plans:?}\nMariaDB turns a list of `in_predicate_conversion_threshold` values or more, \
             1,000 by default, into a join, and then scans and locks the whole table. Keep \
             `MOST_EVENTS` well below it.\n"
        );
    }
}

/// The plan of the last claim and the last delete of a round of the rows `keys` of acme in `sent`,
/// on MySQL and MariaDB: the table, the access type and the index of each row of their `EXPLAIN`.
/// For one key, MySQL's `EXPLAIN` of the delete reads the row with its lock, and waits for the
/// round.
async fn plans_of(
    sent: &[String],
    keys: &[i64],
) -> laravel::Result<Vec<(String, Option<String>, Option<String>)>> {
    let mut plans = Vec::new();
    for start in ["SELECT `u`.`id` FROM", "DELETE `u` FROM"] {
        let sql = sent
            .iter()
            .rev()
            .find(|sql| sql.starts_with(start) && sql.matches('?').count() == keys.len() + 1)
            .unwrap_or_else(|| panic!("the round sends `{start} …` for {} keys", keys.len()));
        let connection = db::default_connection()?;
        let explain = keys.iter().fold(
            connection
                .query(AssertSqlSafe(format!("EXPLAIN {sql}")))
                .bind("acme"),
            |query, key| query.bind(*key),
        );
        for row in explain.select().await? {
            plans.push((
                row.try_get::<Option<String>>("table")?.unwrap_or_default(),
                row.try_get::<Option<String>>("type")?,
                row.try_get::<Option<String>>("key")?,
            ));
        }
    }
    Ok(plans)
}

/// The key of a record of `sourcery_unpositioned` with the key `key`, as the lock table of the
/// server writes the first field of the index `index`.
fn written_key(key: i64, index: &str, tenant: &str) -> String {
    if driver() == Driver::MySql {
        return if index == "PRIMARY" {
            key.to_string()
        } else {
            format!("'{tenant}', {key}")
        };
    }
    if index == "PRIMARY" {
        let flipped = u64::from_ne_bytes(key.to_ne_bytes()) ^ (1 << 63);
        format!("len 8; hex {flipped:016x}; asc")
    } else {
        let hex = tenant.bytes().fold(String::new(), |mut hex, byte| {
            write!(hex, "{byte:02x}").unwrap();
            hex
        });
        format!("len {}; hex {hex}; asc {tenant};", tenant.len())
    }
}

/// Whether a lock of the lock table is on a record of the step: its head, a position that it
/// writes, or a row of `moved`.
fn of_the_step(lock: &Held, moved: &[i64]) -> bool {
    match lock.table.as_str() {
        "sourcery_heads" | "sourcery_positions" => lock.key.contains("acme"),
        "sourcery_unpositioned" => moved.iter().any(|key| {
            lock.key
                .starts_with(&written_key(*key, &lock.index, "acme"))
        }),
        _ => false,
    }
}

/// Whether a lock of the lock table is on the end of a page of the index: the gap after the last
/// record of the page.
fn on_the_end_of_a_page(lock: &Held) -> bool {
    lock.key.contains("supremum")
}

/// Drains each tenant, and empties the table `sourcery_unpositioned` of the rows that are deleted
/// already. Those stay in their pages until the server's purge removes them. It then merges a page
/// into the next one, and moves a step's lock on the end of that page to the first record of the
/// next one.
async fn start_with_no_old_rows() -> laravel::Result<()> {
    for of in ["acme", "globex", "initech", ""] {
        drain(of).await?;
    }
    db::default_connection()?
        .query("TRUNCATE TABLE sourcery_unpositioned")
        .statement()
        .await?;
    Ok(())
}

#[laravel::test]
async fn a_step_of_a_batch_that_is_the_whole_table_locks_its_rows_alone_and_waits_for_no_append() {
    let deployment = Deployment::new("order_locks");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            if driver() == Driver::MariaDb {
                db::default_connection()?
                    .query("SET GLOBAL innodb_status_output_locks = ON")
                    .statement()
                    .await?;
            }
            let most = usize::try_from(most_events())?;
            for (size, tenants, open) in [1, 2, 50, 200, most]
                .into_iter()
                .flat_map(|size| [(size, 1, false), (size, 2, false), (size, 1, true), (size, 2, true)])
            {
                let case = format!("{size} rows of acme, of {tenants} tenants, an open append: {open}");
                start_with_no_old_rows().await?;
                append("acme", "7", size).await?;
                if tenants == 2 {
                    append("globex", "7", size).await?;
                }
                let open = if open { Some(hold_append("open").await) } else { None };
                let keys: Vec<i64> = unpositioned("acme").await?.iter().map(|(key, _)| *key).collect();
                let rows = db::table("sourcery_unpositioned").count().await?;
                if tenants == 1 && open.is_none() {
                    assert_eq!(rows, u64::try_from(size)?, "the batch is each row of the table: {case}");
                }
                let sent = attempts();
                let held = hold_step("acme", u64::try_from(size)?).await;
                let plans = if innodb && size > 1 {
                    let sent = sent.lock().unwrap().clone();
                    plans_of(&sent, &keys).await?
                } else {
                    Vec::new()
                };
                let locks = if innodb {
                    locks_of(held.connection.unwrap()).await?
                } else {
                    Vec::new()
                };
                for (of, id) in [("acme", "7"), ("acme", "new"), ("globex", "7"), ("initech", "1")] {
                    at_once(impatient(async || append(of, id, 1).await)).await?;
                }
                let globex = at_once(position("globex", LIMITS)).await?;
                assert_eq!(held.commit().await?, moved(u64::try_from(size)?, true), "{case}");
                let after = at_once(position("", LIMITS)).await?;
                let opened = open.is_some();
                if let Some(open) = open {
                    open.commit().await?;
                }

                assert_eq!(globex.end, End::Done, "{case}");
                assert_eq!(after.events, 0, "no event of no tenant waits, or one is open: {case}");
                if innodb && size > 1 {
                    assert_each_reads_a_range_of_the_primary_key(&plans, &case);
                }
                if opened {
                    drain("").await?;
                }
                if innodb {
                        assert!(!locks.is_empty(), "the step holds its locks: {case}");
                    }
                    for lock in &locks {
                        assert!(
                            (of_the_step(lock, &keys) && lock.record_alone)
                                || (lock.table == "sourcery_unpositioned"
                                    && on_the_end_of_a_page(lock)),
                            "\nWith {case}, the step holds a lock that isn't on one of its records \
                             alone: {lock:?}\nA lock on a gap, or on another record, stops appends. \
                             Each statement of a round finds its rows by the primary key alone, \
                             and InnoDB locks no gap then, but the end of the page before a record \
                             that starts a page. Each lock:\n{locks:#?}\n"
                        );
                    }
            }
            for of in ["acme", "globex", "initech", ""] {
                drain(of).await?;
                assert_whole(of).await?;
            }
            if innodb {
                let key = unpositioned("acme").await?.last().map_or(i64::MAX, |(key, _)| *key);
                let control = range_delete_locks(key).await?;
                assert!(
                    control.iter().any(|lock| !lock.record_alone),
                    "\nA delete by a range of keys locks the gap after it, and the parse of the lock \
                     table sees no such lock:\n{control:#?}\nFix `locks_of` for the server's lock \
                     table.\n"
                );
            }
            Ok(())
        })
        .await;
}

/// Whether the database stopped a statement that waited for a lock longer than its timeout.
fn waited_for_a_lock(error: &laravel::Error) -> bool {
    let server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error);
    server.and_then(|server| server.mysql_errno) == Some(1205)
        || server.and_then(|server| server.code.as_deref()) == Some("55P03")
}

/// Inserts a row of `sourcery_unpositioned` with the key `key`, of a tenant whose event is gone.
async fn insert_key(key: i64) -> laravel::Result<u64> {
    db::table("sourcery_unpositioned")
        .insert(values! { id: key, tenant_id: "other", event_id: laravel::str::uuid() })
        .await
}

#[laravel::test]
async fn an_insert_below_a_key_of_a_round_waits_only_at_the_end_of_a_page_and_only_for_that_round()
{
    let deployment = Deployment::new("order_page_end");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            if driver() == Driver::MariaDb {
                db::default_connection()?
                    .query("SET GLOBAL innodb_status_output_locks = ON")
                    .statement()
                    .await?;
            }
            let most = i64::try_from(most_events())?;
            let rows: Vec<_> = (0..most + 200)
                .map(|row| {
                    let tenant = if row < most { "acme" } else { "globex" };
                    values! { id: 2 * row + 1, tenant_id: tenant, event_id: laravel::str::uuid() }
                })
                .collect();
            db::table("sourcery_unpositioned").insert(rows).await?;
            if driver() == Driver::Postgres {
                db::default_connection()?
                    .query("SELECT setval('sourcery_unpositioned_id_seq', 100000)")
                    .statement()
                    .await?;
            }
            let keys: Vec<i64> = unpositioned("acme")
                .await?
                .iter()
                .map(|(key, _)| *key)
                .collect();
            let held = hold_step("acme", most_events()).await;
            let mut waited = Vec::new();
            for key in &keys {
                match impatient(async || insert_key(key - 1).await).await {
                    Ok(_) => {}
                    Err(error) if waited_for_a_lock(&error) => waited.push(key - 1),
                    Err(error) => return Err(error),
                }
            }
            at_once(impatient(async || append("other", "7", 1).await)).await?;
            for row in (most..most + 200).step_by(20) {
                at_once(impatient(async || insert_key(2 * row + 2).await)).await?;
            }
            let round = held.commit().await?;
            for key in &waited {
                at_once(insert_key(*key)).await?;
            }

            assert_eq!(
                round,
                Round::Moved {
                    events: 0,
                    removed: most_events(),
                    full: true
                }
            );
            assert!(
                waited.len() * 10 < keys.len(),
                "\nOf {} inserts of a key just below a key of the round, {} waited: {waited:?}. An \
                 insert waits for the round only at the end of a page, before a key of the round \
                 that starts the next page.\n",
                keys.len(),
                waited.len()
            );
            if !innodb {
                assert!(waited.is_empty(), "PostgreSQL locks no gap: {waited:?}");
            }
            Ok(())
        })
        .await;
}

/// The locks of a delete of the rows of acme without a position up to `key`, by a range: what
/// the step must not do. The delete rolls back.
async fn range_delete_locks(key: i64) -> laravel::Result<Vec<Held>> {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let connection = Arc::new(Mutex::new(None));
    let mut task = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        let connection = Arc::clone(&connection);
        async move {
            db::transaction(async |_| {
                db::table("sourcery_unpositioned")
                    .filter(col("tenant_id").eq("acme") & col("id").le(key))
                    .delete()
                    .await?;
                *connection.lock().unwrap() = db::default_connection()?
                    .query("SELECT CONNECTION_ID()")
                    .scalar::<i64>()
                    .await?;
                held.notify_one();
                release.notified().await;
                Err::<(), _>(laravel::Error::msg("the test rolls the delete back"))
            })
            .await
        }
    });
    signalled(&held, &mut task).await;
    let id = connection
        .lock()
        .unwrap()
        .expect("the connection of the delete");
    let locks = locks_of(id).await;
    release.notify_one();
    assert!(task.await?.is_err());
    locks
}

#[laravel::test]
async fn two_tenants_have_two_orders_from_1_and_their_steps_never_wait_for_each_other() {
    let deployment = Deployment::new("order_tenants");
    deployment
        .run(deployment.configure().create(), async || {
            for (of, id) in [
                ("acme", "7"),
                ("globex", "7"),
                ("acme", "8"),
                ("", "7"),
                ("Acme", "7"),
            ] {
                append(of, id, 2).await?;
            }
            if driver() != Driver::Sqlite {
                let held = hold_step("acme", 10).await;
                let globex = at_once(position("globex", LIMITS)).await?;
                let none = at_once(position("", LIMITS)).await?;
                assert_eq!(held.commit().await?, moved(4, false));
                assert_eq!((globex.events, none.events), (2, 2));
            }
            for of in ["acme", "globex", "", "Acme"] {
                drain(of).await?;
            }

            assert_eq!(assert_whole("acme").await?, 4);
            assert_eq!(
                assert_whole("Acme").await?,
                2,
                "each tenant ID compares exactly"
            );
            assert_eq!(assert_whole("globex").await?, 2);
            assert_eq!(assert_whole("").await?, 2);
            assert_eq!(order_of("globex").await?[0].0, 1);
            Ok(())
        })
        .await;
}

/// Fails the next statement whose SQL starts with the text in `next`, once. The text has no
/// quotes around names.
fn fail_next(next: &Arc<Mutex<Option<&'static str>>>) {
    let next = Arc::clone(next);
    db::manager().before_executing(move |query| {
        let mut next = next.lock().unwrap();
        let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
        match *next {
            Some(start) if sql.starts_with(start) => {
                *next = None;
                Err(laravel::Error::msg(format!("the test fails `{start}`")))
            }
            _ => Ok(()),
        }
    });
}

#[laravel::test]
async fn a_step_that_fails_at_any_statement_changes_nothing() {
    let deployment = Deployment::new("order_fails");
    deployment
        .run(deployment.configure().create(), async || {
            let next = Arc::new(Mutex::new(None));
            fail_next(&next);
            append("", "7", 3).await?;
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            let mut starts = vec![
                "insert into sourcery_heads",
                "select position from sourcery_heads",
                "select sourcery_unpositioned.id, sourcery_unpositioned.event_id, sourcery_events.id",
            ];
            match driver() {
                Driver::Sqlite => {}
                _ if innodb => starts.push("select u.id from sourcery_unpositioned as u force index"),
                _ => starts.push("select id from sourcery_unpositioned"),
            }
            starts.push("insert into sourcery_positions");
            starts.push(if innodb {
                "delete u from sourcery_unpositioned as u force index"
            } else {
                "delete from sourcery_unpositioned"
            });
            starts.push("update sourcery_heads");
            let mut before = everything().await?;
            for start in starts {
                *next.lock().unwrap() = Some(start);
                let error = position("", LIMITS).await.expect_err(start);

                assert!(error.to_string().contains(start), "{error}");
                assert_eq!(next.lock().unwrap().as_deref(), None, "{start} ran");
                let after = everything().await?;
                assert_eq!(after, before, "{start}");
                if start == "insert into sourcery_heads" {
                    create_head("").await?;
                    before = everything().await?;
                    assert_eq!(head("").await?, Some(0));
                }
            }

            assert_eq!(position("", LIMITS).await?.events, 3);
            assert_eq!(assert_whole("").await?, 3);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_round_whose_row_another_writer_holds_changes_nothing_and_waits_for_no_lock() {
    let deployment = Deployment::new("order_busy");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                // SQLite has one writer, so no other writer holds a row while a step runs.
                return Ok(());
            }
            append("", "7", 1).await?;
            drain("").await?;
            append("", "8", 2).await?;
            let keys = unpositioned("").await?;
            let before = everything().await?;
            let (deleting, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut deleter = laravel::task::spawn({
                let (deleting, release) = (Arc::clone(&deleting), Arc::clone(&release));
                let key = keys[1].0;
                async move {
                    db::transaction(async |_| {
                        db::table("sourcery_unpositioned")
                            .filter(col("tenant_id").eq("") & col("id").eq(key))
                            .delete()
                            .await?;
                        deleting.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                }
            });
            signalled(&deleting, &mut deleter).await;

            let busy = at_once(position("", LIMITS)).await;
            let unchanged = everything().await;
            release.notify_one();
            deleter.await??;
            let (busy, unchanged) = (busy?, unchanged?);
            let after = position("", LIMITS).await?;

            assert_eq!(
                busy,
                Positioned {
                    events: 0,
                    removed: 0,
                    end: End::Busy
                }
            );
            assert_eq!(unchanged, before);
            assert_eq!(after.events, 1, "the other writer deleted a row");
            Ok(())
        })
        .await;
}

/// The tables of Sourcery in the order that Tenantry deletes the rows of a tenant: the order of
/// their names.
const TENANTRY_ORDER: [&str; 4] = [
    "sourcery_events",
    "sourcery_heads",
    "sourcery_positions",
    "sourcery_unpositioned",
];

/// A delete of the rows of `tenant` from each table of `order`, in one transaction, as the delete
/// of a tenant does. It stops after `pause` statements until it is released, and then commits.
struct TenantDelete {
    task: JoinHandle<laravel::Result<()>>,
    release: Arc<Notify>,
}

/// The isolation of a delete of a tenant: the database's own, which is REPEATABLE READ on MySQL
/// and MariaDB, or READ COMMITTED.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Isolation {
    Default,
    ReadCommitted,
}

async fn delete_tenant(
    tenant: &'static str,
    order: [&'static str; 4],
    pause: usize,
) -> TenantDelete {
    delete_tenant_at(tenant, order, pause, Isolation::Default).await
}

/// Starts the transaction of the framework again at READ COMMITTED, on its connection. MySQL and
/// MariaDB take the isolation of a session when its next transaction starts. MySQL takes no
/// `START TRANSACTION` in a prepared statement, so its next statement starts it, without
/// autocommit.
async fn at_read_committed() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        connection
            .query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .statement()
            .await?;
        return Ok(());
    }
    for sql in [
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "COMMIT",
        "SET autocommit = 0",
    ] {
        connection.query(sql).statement().await?;
    }
    Ok(())
}

/// Commits the transaction of `at_read_committed`, and gives its connection back as it was.
async fn end_read_committed() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        return Ok(());
    }
    for sql in [
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET autocommit = 1",
    ] {
        connection.query(sql).statement().await?;
    }
    Ok(())
}

async fn delete_tenant_at(
    tenant: &'static str,
    order: [&'static str; 4],
    pause: usize,
    isolation: Isolation,
) -> TenantDelete {
    let (paused, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut task = laravel::task::spawn({
        let (paused, release) = (Arc::clone(&paused), Arc::clone(&release));
        async move {
            db::transaction(async |_| {
                if isolation == Isolation::ReadCommitted {
                    at_read_committed().await?;
                }
                for (at, table) in order.into_iter().enumerate() {
                    if at == pause {
                        paused.notify_one();
                        release.notified().await;
                    }
                    db::table(table)
                        .filter(col("tenant_id").eq(tenant))
                        .delete()
                        .await?;
                }
                if pause == order.len() {
                    paused.notify_one();
                    release.notified().await;
                }
                if isolation == Isolation::ReadCommitted {
                    end_read_committed().await?;
                }
                Ok(())
            })
            .await
        }
    });
    signalled(&paused, &mut task).await;
    TenantDelete { task, release }
}

impl TenantDelete {
    async fn commit(self) -> laravel::Result<()> {
        self.release.notify_one();
        self.task.await?
    }
}

/// The tenants of a case of a delete: one that sorts just before the deleted tenant, the deleted
/// tenant, and one that sorts just after it.
fn beside(case: &str) -> [&'static str; 3] {
    ["s", "t", "v"].map(|end| &*Box::leak(format!("{case}{end}").into_boxed_str()))
}

/// What a tenant beside a deleted tenant does during its delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beside {
    /// The step of the tenant before it, which has positions.
    StepBefore,
    /// An append of the tenant before it, to its last stream.
    AppendBefore,
    /// The first step of the tenant after it, which has its head.
    FirstStepAfter,
    /// The first step of the tenant after it, which has no head yet.
    FirstStepWithoutAHeadAfter,
    /// An append of the tenant after it, to a stream before its streams.
    AppendAfter,
}

const BESIDE: [Beside; 5] = [
    Beside::StepBefore,
    Beside::AppendBefore,
    Beside::FirstStepAfter,
    Beside::FirstStepWithoutAHeadAfter,
    Beside::AppendAfter,
];

/// Gives the tenant before the deleted tenant `t` 3 events with positions and 2 without, and `t`
/// 3 events with positions and `rows` without. The tenant after `t` gets what `work` needs.
async fn prepare(work: Beside, [s, t, v]: [&'static str; 3], rows: usize) -> laravel::Result<()> {
    for of in [s, t] {
        append(of, "7", 3).await?;
        drain(of).await?;
    }
    append(s, "7", 2).await?;
    for rows in (0..rows).step_by(100).map(|start| (rows - start).min(100)) {
        append(t, "7", rows).await?;
    }
    match work {
        Beside::FirstStepAfter => {
            create_head(v).await?;
            append(v, "7", 2).await?;
        }
        Beside::FirstStepWithoutAHeadAfter => append(v, "7", 2).await?,
        Beside::AppendAfter => {
            append(v, "7", 3).await?;
            drain(v).await?;
        }
        Beside::StepBefore | Beside::AppendBefore => {}
    }
    Ok(())
}

/// The plan of the delete of the rows of `tenant` from `sourcery_unpositioned`, on MySQL and
/// MariaDB: `ALL` when it scans the whole table.
async fn delete_plan(tenant: &str) -> laravel::Result<Option<String>> {
    let rows = db::default_connection()?
        .query("EXPLAIN DELETE FROM sourcery_unpositioned WHERE tenant_id = ?")
        .bind(tenant)
        .select()
        .await?;
    rows[0].try_get::<Option<String>>("type")
}

/// What `work` did during the delete of a tenant.
enum During {
    AtOnce,
    /// It waited for a lock: an append, which the database stopped after a second, or a step,
    /// which still runs.
    Waited(Option<JoinHandle<laravel::Result<Positioned>>>),
}

/// Runs `work` while the delete of the tenant between `s` and `v` holds its locks.
async fn during(work: Beside, [s, _, v]: [&'static str; 3]) -> laravel::Result<During> {
    let append_to = match work {
        Beside::AppendBefore => Some((s, "7")),
        Beside::AppendAfter => Some((v, "0")),
        _ => None,
    };
    if let Some((of, id)) = append_to {
        return match impatient(async || append(of, id, 1).await).await {
            Ok(()) => Ok(During::AtOnce),
            Err(error) if waited_for_a_lock(&error) => Ok(During::Waited(None)),
            Err(error) => Err(error),
        };
    }
    let of = if work == Beside::StepBefore { s } else { v };
    let mut step = laravel::task::spawn(async move { position(of, LIMITS).await });
    tokio::select! {
        done = &mut step => {
            let done = done??;
            assert_eq!((done.events, done.end), (2, End::Done), "{work:?}");
            Ok(During::AtOnce)
        }
        waited = lock_waits(1) => {
            waited?;
            Ok(During::Waited(Some(step)))
        }
    }
}

/// Ends the work of `during` after the delete commits, and returns whether it waited.
async fn after(done: During, work: Beside, [s, _, v]: [&'static str; 3]) -> laravel::Result<bool> {
    match done {
        During::AtOnce => Ok(false),
        During::Waited(Some(step)) => {
            let done = step.await??;
            assert_eq!((done.events, done.end), (2, End::Done), "{work:?}");
            Ok(true)
        }
        During::Waited(None) => {
            let (of, id) = if work == Beside::AppendBefore {
                (s, "7")
            } else {
                (v, "0")
            };
            at_once(append(of, id, 1)).await?;
            Ok(true)
        }
    }
}

#[laravel::test]
async fn at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends()
 {
    let deployment = Deployment::new("order_beside");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            for (case, work) in BESIDE.into_iter().enumerate() {
                let tenants = beside(&format!("c{case}"));
                prepare(work, tenants, 3).await?;

                let delete = delete_tenant(tenants[1], TENANTRY_ORDER, 4).await;
                let done = during(work, tenants).await?;
                delete.commit().await?;
                let waited = after(done, work, tenants).await?;

                assert_eq!(
                    waited, innodb,
                    "\n{work:?}: on MySQL and MariaDB at REPEATABLE READ, the delete of a tenant \
                     locks the gaps at both edges of its rows in each index, and an insert into \
                     them waits until the delete ends. PostgreSQL locks no gap. The docs of the \
                     order and `LOCKS` in tests/order_model.rs say so.\n"
                );
                for of in [tenants[0], tenants[2]] {
                    drain(of).await?;
                    assert_whole(of).await?;
                }
                assert_eq!(rows_of(tenants[1]).await?, Vec::<String>::new(), "{work:?}");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn at_repeatable_read_a_delete_that_scans_the_table_makes_each_append_wait_and_each_step_busy()
 {
    let deployment = Deployment::new("order_scan");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            prepare(Beside::StepBefore, ["s", "t", "v"], 300).await?;
            append("zz", "7", 3).await?;
            drain("zz").await?;
            append("zz", "7", 2).await?;
            if innodb {
                assert_eq!(
                    delete_plan("t").await?.as_deref(),
                    Some("ALL"),
                    "the case scans"
                );
            }

            let delete = delete_tenant("t", TENANTRY_ORDER, 4).await;
            let mut waited = Vec::new();
            for (of, id) in [("zz", "7"), ("aa", "1")] {
                match impatient(async || append(of, id, 1).await).await {
                    Ok(()) => {}
                    Err(error) if waited_for_a_lock(&error) => waited.push(of),
                    Err(error) => return Err(error),
                }
            }
            let step = at_once(position("zz", LIMITS)).await?;
            delete.commit().await?;

            let expected = if innodb { vec!["zz", "aa"] } else { Vec::new() };
            assert_eq!(
                waited, expected,
                "\nOn MySQL and MariaDB at REPEATABLE READ, a delete whose plan scans the table \
                 locks each row and each gap of it, and each append waits until the delete ends.\n"
            );
            let busy = Positioned {
                events: 0,
                removed: 0,
                end: End::Busy,
            };
            if innodb {
                assert_eq!(step, busy, "the delete holds each row of the table");
            } else {
                assert_eq!(
                    (step.events, step.end),
                    (3, End::Done),
                    "the append went on"
                );
            }
            for of in ["s", "zz", "aa"] {
                drain(of).await?;
                assert_whole(of).await?;
            }
            assert_eq!(rows_of("t").await?, Vec::<String>::new());
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_deadlock_with_the_delete_of_the_tenant_beside_it_ends_the_round_as_busy_and_changes_nothing()
 {
    let deployment = Deployment::new("order_deadlock");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            prepare(Beside::StepBefore, ["s", "t", "v"], 300).await?;
            if innodb {
                assert_eq!(delete_plan("t").await?.as_deref(), Some("ALL"), "the case scans");
            }
            let before = rows_of("s").await?;

            let delete = delete_tenant("t", TENANTRY_ORDER, 3).await;
            let mut step = laravel::task::spawn(async { position("s", LIMITS).await });
            if innodb {
                tokio::select! {
                    done = &mut step => panic!("the step waits at its positions: {done:?}"),
                    waited = lock_waits(1) => waited?,
                }
            }
            delete.commit().await?;
            let done = step.await??;
            let unchanged = rows_of("s").await?;
            let after = position("s", LIMITS).await?;

            if innodb {
                assert_eq!(
                    done,
                    Positioned {
                        events: 0,
                        removed: 0,
                        end: End::Busy
                    },
                    "\nThe delete's scan waits for the rows that the round claimed, while the round \
                     waits for the delete's gap before its positions. The database ends the round in \
                     the deadlock, so the round changed nothing, and the step is busy.\n"
                );
                assert_eq!(unchanged, before, "the round changed nothing");
                assert_eq!((after.events, after.end), (2, End::Done));
            } else {
                assert_eq!((done.events, done.end), (2, End::Done), "PostgreSQL locks no gap");
            }
            assert_whole("s").await?;
            assert_eq!(rows_of("t").await?, Vec::<String>::new());
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn on_postgresql_a_round_that_the_database_ends_in_a_deadlock_is_busy_and_changes_nothing() {
    let deployment = Deployment::new("order_pg_deadlock");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() != Driver::Postgres {
                // The deadlock of MySQL and MariaDB is the one with the delete of a tenant beside it.
                return Ok(());
            }
            // PostgreSQL ends the one that looks for a deadlock while there is one, and each looks
            // once in a wait. The round looks after 3 seconds, and the writer too late to be it.
            let connection = db::default_connection()?;
            connection
                .query(
                    "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET deadlock_timeout = 3000', \
                     current_database()); END $$",
                )
                .statement()
                .await?;
            connection.disconnect();
            append("s", "7", 3).await?;
            drain("s").await?;
            append("s", "7", 2).await?;
            let before = rows_of("s").await?;
            let (held, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut writer = laravel::task::spawn({
                let (held, go) = (Arc::clone(&held), Arc::clone(&go));
                async move {
                    db::transaction(async |_| {
                        db::default_connection()?
                            .query("SET LOCAL deadlock_timeout = '1min'")
                            .statement()
                            .await?;
                        let event = laravel::str::uuid();
                        db::table("sourcery_positions")
                            .insert(values! { tenant_id: "s", position: 4_i64, event_id: event })
                            .await?;
                        held.notify_one();
                        go.notified().await;
                        db::table("sourcery_unpositioned")
                            .select(["id"])
                            .filter(col("tenant_id").eq("s"))
                            .lock_for_update()
                            .get::<(i64,)>()
                            .await?;
                        db::table("sourcery_positions")
                            .filter(col("tenant_id").eq("s") & col("position").eq(4_i64))
                            .delete()
                            .await?;
                        Ok(())
                    })
                    .await
                }
            });
            signalled(&held, &mut writer).await;

            let mut step = laravel::task::spawn(async { position("s", LIMITS).await });
            tokio::select! {
                done = &mut step => panic!("the round waits for the other writer's position: {done:?}"),
                waited = lock_waits(1) => waited?,
            }
            go.notify_one();
            let done = step.await??;
            writer.await??;
            let unchanged = rows_of("s").await?;
            let after = position("s", LIMITS).await?;

            assert_eq!(
                done,
                Positioned {
                    events: 0,
                    removed: 0,
                    end: End::Busy
                },
                "\nPostgreSQL ends the round in the deadlock with 40P01, and rolls it back. So the \
                 round changed nothing, and the step is busy.\n"
            );
            assert_eq!(unchanged, before, "the round changed nothing");
            assert_eq!((after.events, after.end), (2, End::Done));
            assert_whole("s").await?;
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_round_that_waits_past_the_lock_timeout_is_the_database_s_error_and_changes_nothing() {
    let deployment = Deployment::new("order_timeout");
    let mut app = ConnectionConfig::new(deployment.url(60_000));
    if deployment
        .server
        .as_deref()
        .is_some_and(|url| url.starts_with("my") || url.starts_with("maria"))
    {
        app = app.initialize("SET SESSION innodb_lock_wait_timeout = 1");
    }
    app.max_connections = 16;
    let configured = deployment.configure().with_config(move |config, _| {
        config.database.add_connection("app", app.clone());
    });
    deployment
        .run(configured.create(), async || {
            if !matches!(driver(), Driver::MySql | Driver::MariaDb) {
                // Only MySQL and MariaDB lock the gap before the deleted tenant's positions.
                return Ok(());
            }
            prepare(Beside::StepBefore, ["s", "t", "v"], 3).await?;
            let before = rows_of("s").await?;

            let delete = delete_tenant("t", TENANTRY_ORDER, 4).await;
            let error = position("s", LIMITS).await.expect_err("the round waits too long");
            let unchanged = rows_of("s").await?;
            delete.commit().await?;
            let after = position("s", LIMITS).await?;

            assert!(
                waited_for_a_lock(&error),
                "\nAfter a lock wait timeout, InnoDB rolls back the statement alone, and the round's \
                 transaction stays open. So the step returns the error, and the transaction of the \
                 round rolls back: {error}\n"
            );
            assert_eq!(unchanged, before, "the round changed nothing");
            assert_eq!((after.events, after.end), (2, End::Done));
            assert_whole("s").await?;
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round() {
    let deployment = Deployment::new("order_read_committed");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            for rows in [3, 300] {
                for (case, work) in BESIDE.into_iter().enumerate() {
                    let tenants = beside(&format!("r{rows}c{case}"));
                    prepare(work, tenants, rows).await?;
                    if innodb {
                        let plan = delete_plan(tenants[1]).await?;
                        assert_eq!(plan.as_deref() == Some("ALL"), rows == 300, "{plan:?}");
                    }

                    let delete =
                        delete_tenant_at(tenants[1], TENANTRY_ORDER, 4, Isolation::ReadCommitted)
                            .await;
                    let done = during(work, tenants).await?;
                    delete.commit().await?;
                    let waited = after(done, work, tenants).await?;

                    assert!(
                        !waited,
                        "\n{work:?}, with {rows} rows of the deleted tenant: at READ COMMITTED, the \
                         delete of a tenant locks no gap, and no other tenant waits for it.\n"
                    );
                    for of in [tenants[0], tenants[2]] {
                        drain(of).await?;
                        assert_whole(of).await?;
                    }
                    assert_eq!(rows_of(tenants[1]).await?, Vec::<String>::new());
                }
                let [s, t, _] = beside(&format!("d{rows}"));
                prepare(Beside::StepBefore, [s, t, "-"], rows).await?;
                let delete = delete_tenant_at(t, TENANTRY_ORDER, 3, Isolation::ReadCommitted).await;
                let step = at_once(position(s, LIMITS)).await?;
                delete.commit().await?;
                assert_eq!((step.events, step.end), (2, End::Done), "no deadlock: {rows} rows");
                assert_whole(s).await?;
            }
            Ok(())
        })
        .await;
}

/// Deletes the rows of `tenant` in one transaction. The database may end it in a deadlock with the
/// work of a tenant beside it, and Tenantry then runs its delete again, 3 times in all.
async fn delete_as_tenantry(tenant: &str) -> laravel::Result<()> {
    db::transaction(async |_| {
        for table in TENANTRY_ORDER {
            db::table(table)
                .filter(col("tenant_id").eq(tenant))
                .delete()
                .await?;
        }
        Ok(())
    })
    .await
}

fn is_a_deadlock(error: &laravel::Error) -> bool {
    let error = error.downcast_ref::<DatabaseError>();
    let server = error.and_then(DatabaseError::as_server_error);
    server.is_some_and(|server| server.kind == ErrorKind::Deadlock)
}

/// The tenants of `churn` that stay.
const STEADY: [&str; 3] = ["", "acme", "acme2"];

/// Two steps of each tenant of `STEADY`, and three appenders, for `seconds`, while the tenants
/// beside them are created and deleted, in Tenantry's order. Then the order of each tenant of
/// `STEADY` is whole.
async fn churn(name: &'static str, seconds: u64) {
    let deployment = Deployment::new(name);
    deployment
        .run(deployment.configure().create(), async || {
            let deadline = Instant::now() + Duration::from_secs(seconds);
            let writing = Arc::new(AtomicBool::new(true));
            let mut steps = Vec::new();
            for (of, limits) in STEADY
                .into_iter()
                .flat_map(|of| [(of, LIMITS), (of, limits(3, 5, Duration::from_millis(50)))])
            {
                let writing = Arc::clone(&writing);
                steps.push(laravel::task::spawn(async move {
                    let mut errors = Vec::new();
                    while writing.load(Ordering::Acquire) {
                        if let Err(error) = position(of, limits).await {
                            errors.push(error.to_string());
                        }
                    }
                    errors
                }));
            }
            let appenders = (0..9).map(|appender| async move {
                let of = STEADY[appender % 3];
                let mut errors = Vec::new();
                for call in (0..).take_while(|_| Instant::now() < deadline) {
                    let id = format!("s{}", (appender + call) % 5);
                    match append(of, &id, 1 + call % 3).await {
                        Err(error) if !matches!(sourcery(&error), Error::Conflict { .. }) => {
                            errors.push(error.to_string());
                        }
                        _ => {}
                    }
                }
                errors
            });
            let beside = laravel::task::spawn(async move {
                let mut errors = Vec::new();
                for cycle in (0..).take_while(|_| Instant::now() < deadline) {
                    for of in ["acmd", "acme1", "acmf"] {
                        for stream in 0..5 {
                            append(of, &format!("c{stream}"), 3).await?;
                        }
                        if cycle % 2 == 0
                            && let Err(error) = position(of, LIMITS).await
                        {
                            errors.push(error.to_string());
                        }
                        let mut deleted = delete_as_tenantry(of).await;
                        for _ in 1..3 {
                            if !deleted.as_ref().is_err_and(is_a_deadlock) {
                                break;
                            }
                            deleted = delete_as_tenantry(of).await;
                        }
                        if let Err(error) = deleted {
                            errors.push(format!("the delete of {of}: {error}"));
                        }
                    }
                }
                Ok::<_, laravel::Error>(errors)
            });
            let appended: Vec<String> = together(appenders).await.into_iter().flatten().collect();
            let beside = beside.await??;
            writing.store(false, Ordering::Release);
            let mut stepped = Vec::new();
            for step in steps {
                stepped.extend(step.await?);
            }

            assert_eq!(
                appended,
                Vec::<String>::new(),
                "each append commits, or conflicts"
            );
            assert_eq!(
                stepped,
                Vec::<String>::new(),
                "\nA step returns no error: a round that the database ends is busy.\n"
            );
            assert_eq!(
                beside,
                Vec::<String>::new(),
                "each delete and each step of them"
            );
            for of in STEADY {
                drain(of).await?;
                assert!(assert_whole(of).await? > 0, "`{of}` has events");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn appends_and_steps_keep_each_order_whole_while_the_tenants_beside_them_come_and_go() {
    churn("order_churn", 5).await;
}

#[laravel::test]
#[ignore = "it runs for a minute: run it with `cargo test --test order -- --ignored`"]
async fn for_a_minute_appends_and_steps_keep_each_order_whole_while_tenants_come_and_go() {
    churn("order_churn_minute", 60).await;
}

/// The rows of `tenant` in the four tables.
async fn rows_of(tenant: &str) -> laravel::Result<Vec<String>> {
    Ok(everything()
        .await?
        .into_iter()
        .filter(|row| row.contains(&format!("\"{tenant}\"")))
        .collect())
}

#[laravel::test]
async fn a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails() {
    let deployment = Deployment::new("order_tenant_delete");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                // SQLite has one writer, so a step waits for the delete, or the delete for it.
                return Ok(());
            }
            let mut reverse = TENANTRY_ORDER;
            reverse.reverse();
            append("globex", "7", 2).await?;
            let mut cases = 0;
            for order in [TENANTRY_ORDER, reverse] {
                for pause in 0..=order.len() {
                    let tenant: &'static str = Box::leak(format!("t{cases}").into_boxed_str());
                    cases += 1;
                    append(tenant, "7", 2).await?;
                    drain(tenant).await?;
                    append(tenant, "7", 2).await?;
                    append(tenant, "8", 1).await?;
                    let case = format!("{order:?}, paused after {pause} statements");

                    let delete = delete_tenant(tenant, order, pause).await;
                    let during = at_once(position(tenant, LIMITS)).await;
                    let other = at_once(position("globex", LIMITS)).await?;
                    delete
                        .commit()
                        .await
                        .unwrap_or_else(|error| panic!("{case}: {error}"));
                    let after = position(tenant, LIMITS).await?;

                    let during = during.unwrap_or_else(|error| panic!("{case}: {error}"));
                    let deleted = order[..pause].contains(&"sourcery_heads");
                    let held = order[..pause].contains(&"sourcery_unpositioned");
                    let expected = if deleted {
                        End::Held
                    } else if held {
                        End::Busy
                    } else {
                        End::Done
                    };
                    assert_eq!(during.end, expected, "{case}: {during:?}");
                    assert_eq!(other.end, End::Done, "{case}");
                    assert_eq!(
                        after,
                        Positioned {
                            events: 0,
                            removed: 0,
                            end: End::Done
                        },
                        "{case}"
                    );
                    assert_eq!(rows_of(tenant).await?, Vec::<String>::new(), "{case}");
                }
            }
            assert_eq!(assert_whole("globex").await?, 2);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn the_delete_of_a_tenant_waits_for_a_step_that_holds_its_rows_and_then_deletes_them() {
    let deployment = Deployment::new("order_step_then_delete");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            let mut reverse = TENANTRY_ORDER;
            reverse.reverse();
            for (at, order) in [TENANTRY_ORDER, reverse].into_iter().enumerate() {
                let tenant: &'static str = if at == 0 { "first" } else { "second" };
                append(tenant, "7", 2).await?;
                drain(tenant).await?;
                append(tenant, "7", 3).await?;
                let held = hold_step(tenant, 10).await;

                let mut delete = laravel::task::spawn(async move {
                    db::transaction(async |_| {
                        for table in order {
                            db::table(table)
                                .filter(col("tenant_id").eq(tenant))
                                .delete()
                                .await?;
                        }
                        Ok(())
                    })
                    .await
                });
                tokio::select! {
                    waited = lock_waits(1) => waited?,
                    done = &mut delete => panic!("the delete waits for no lock: {done:?}"),
                }
                let step = held.commit().await?;
                delete
                    .await?
                    .unwrap_or_else(|error| panic!("{order:?}: {error}"));

                assert_eq!(step, moved(3, false), "{order:?}");
                assert_eq!(rows_of(tenant).await?, Vec::<String>::new(), "{order:?}");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_row_whose_event_is_gone_is_removed_and_gets_no_position() {
    let deployment = Deployment::new("order_orphans");
    deployment
        .run(deployment.configure().create(), async || {
            append("acme", "7", 2).await?;
            append("acme", "gone", 2).await?;
            append("acme", "8", 1).await?;
            db::table("sourcery_events")
                .filter(col("tenant_id").eq("acme") & col("stream_id").eq("gone"))
                .delete()
                .await?;

            let positioned = position("acme", LIMITS).await?;

            assert_eq!(
                positioned,
                Positioned {
                    events: 3,
                    removed: 2,
                    end: End::Done
                }
            );
            assert_eq!(
                order_of("acme").await?,
                [
                    (1, "7".to_owned(), 1),
                    (2, "7".to_owned(), 2),
                    (3, "8".to_owned(), 1)
                ]
            );
            assert_eq!(assert_whole("acme").await?, 3);
            append("acme", "gone", 1).await?;
            db::table("sourcery_events")
                .filter(col("tenant_id").eq("acme") & col("stream_id").eq("gone"))
                .delete()
                .await?;
            let only_gone = position("acme", LIMITS).await?;
            assert_eq!(
                only_gone,
                Positioned {
                    events: 0,
                    removed: 1,
                    end: End::Done
                }
            );
            assert_eq!(head("acme").await?, Some(3), "no event moved the head");
            assert_eq!(unpositioned("acme").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_stream_whose_versions_have_a_gap_is_an_error_and_never_takes_another_version() {
    let deployment = Deployment::new("order_broken_stream");
    deployment
        .run(deployment.configure().create(), async || {
            append("acme", "7", 3).await?;
            db::table("sourcery_events")
                .filter(col("tenant_id").eq("acme") & col("version").eq(1))
                .delete()
                .await?;

            let error = append("acme", "7", 1).await.expect_err("version 1 is gone");

            assert!(
                matches!(
                    sourcery(&error),
                    Error::BrokenStream { aggregate: "order", id, version: 1 } if id == "7"
                ),
                "{error}"
            );
            assert_eq!(events_of("acme").await?.len(), 2);
            Ok(())
        })
        .await;
}

#[test]
fn limits_out_of_their_bounds_are_none() {
    let second = Duration::from_secs(1);
    assert_eq!(Limits::of(0, 1, second), None);
    assert_eq!(Limits::of(501, 1, second), None);
    assert_eq!(Limits::of(1, 0, second), None);
    let least = Limits::of(1, 1, Duration::ZERO).expect("the least limits");
    let most = Limits::of(500, u32::MAX, second).expect("the most events");
    assert_eq!((least.events(), most.events()), (1, 500));
    assert_eq!(most_events(), 500, "the docs of `Limits::of` say 500");
    assert_eq!(LIMITS.events(), 200);
}

/// The most events of a round that `Limits::of` takes.
fn most_events() -> u64 {
    let (mut taken, mut refused) = (1, 1 << 32);
    while refused - taken > 1 {
        let middle = u64::midpoint(taken, refused);
        if Limits::of(middle, 1, Duration::ZERO).is_some() {
            taken = middle;
        } else {
            refused = middle;
        }
    }
    taken
}

#[laravel::test]
async fn the_most_events_of_a_round_fit_the_binds_of_each_database() {
    let deployment = Deployment::new("order_most");
    deployment
        .run(deployment.configure().create(), async || {
            let most = most_events();
            append("", "7", usize::try_from(most + 1)?).await?;

            let first = position("", limits(most, 1, Duration::from_secs(1))).await?;
            let rest = position("", limits(most, 1, Duration::from_secs(1))).await?;

            assert_eq!((first.events, first.end), (most, End::Limits));
            assert_eq!((rest.events, rest.end), (1, End::Done));
            assert_eq!(assert_whole("").await?, usize::try_from(most + 1)?);
            Ok(())
        })
        .await;
}

#[laravel::test(app = common::create)]
async fn a_round_outside_a_transaction_is_an_error_before_any_sql() -> laravel::Result<()> {
    stream::<Order>("7").execute(|order| order.place(1)).await?;
    let attempts = attempts();

    let error = round("", LIMITS).await.expect_err("no transaction");

    assert!(
        matches!(sourcery(&error), Error::RoundOutsideTransaction),
        "{error}"
    );
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

#[laravel::test]
async fn a_round_inside_the_caller_s_transaction_returns_the_error_that_ended_that_transaction() {
    let deployment = Deployment::new("order_caller");
    deployment
        .run(deployment.configure().create(), async || {
            if !snapshot_isolation().await? {
                // Only MariaDB with snapshot isolation ends a transaction on a row read before.
                return Ok(());
            }
            append("", "old", 2).await?;
            drain("").await?;
            append("", "old", 2).await?;
            let (viewed, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let said = Arc::new(Mutex::new(None));
            let mut caller = laravel::task::spawn({
                let (viewed, go, said) = (Arc::clone(&viewed), Arc::clone(&go), Arc::clone(&said));
                async move {
                    db::transaction(async |_| {
                        db::table("sourcery_heads").count().await?;
                        viewed.notify_one();
                        go.notified().await;
                        append("", "mine", 1).await?;
                        let done = round("", LIMITS).await;
                        *said.lock().unwrap() = Some(format!("{done:?}"));
                        done
                    })
                    .await
                }
            });
            signalled(&viewed, &mut caller).await;
            let other = position("", LIMITS).await?;
            go.notify_one();
            let done = caller.await?;
            let mine = db::table("sourcery_events")
                .filter(col("stream_id").eq("mine"))
                .count()
                .await?;

            let said = said.lock().unwrap().take().expect("the round ran");
            assert_eq!((other.events, other.end), (2, End::Done));
            assert!(
                said.starts_with("Err(") && said.contains("Record has changed since last read"),
                "\nMariaDB ends the caller's whole transaction with 1020, so the round returns the \
                 error, and never says busy: {said}\n"
            );
            assert!(done.is_err(), "the caller's transaction ended");
            assert_eq!(
                mine, 0,
                "the caller's transaction rolled back, with its append"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_round_inside_the_caller_s_transaction_that_fails_changes_nothing_when_it_commits() {
    let deployment = Deployment::new("order_savepoint");
    deployment
        .run(deployment.configure().create(), async || {
            let next = Arc::new(Mutex::new(None));
            fail_next(&next);
            append("", "7", 2).await?;
            create_head("").await?;
            let before = everything().await?;
            *next.lock().unwrap() = Some("update sourcery_heads");

            let failed = db::transaction(async |_| Ok(round("", LIMITS).await.is_err())).await?;

            assert!(failed, "the update fails");
            assert_eq!(everything().await?, before);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_whose_head_another_writer_creates_at_the_same_moment_still_moves() {
    let deployment = Deployment::new("order_head");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            append("acme", "7", 2).await?;
            let (created, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut creator = laravel::task::spawn({
                let (created, release) = (Arc::clone(&created), Arc::clone(&release));
                async move {
                    db::transaction(async |_| {
                        db::table("sourcery_heads")
                            .insert(values! { tenant_id: "acme", position: 0_i64 })
                            .await?;
                        created.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                }
            });
            signalled(&created, &mut creator).await;
            let step = laravel::task::spawn(async { position("acme", LIMITS).await });
            lock_waits(1).await?;
            release.notify_one();
            creator.await??;

            assert_eq!(step.await??.events, 2);
            assert_eq!(assert_whole("acme").await?, 2);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_stops_at_its_rounds_and_its_time_and_says_that_events_wait() {
    let deployment = Deployment::new("order_limits");
    deployment
        .run(deployment.configure().create(), async || {
            append("", "7", 5).await?;

            let rounds = position("", limits(1, 2, Duration::MAX)).await?;
            let time = position("", limits(1, 50, Duration::ZERO)).await?;
            let full = position("", rounds_of(2)).await?;
            let rest = position("", rounds_of(2)).await?;

            let stopped = |events| Positioned {
                events,
                removed: 0,
                end: End::Limits,
            };
            assert_eq!(rounds, stopped(2));
            assert_eq!(time, stopped(1));
            assert_eq!(
                full,
                Positioned {
                    events: 2,
                    removed: 0,
                    end: End::Done
                }
            );
            assert_eq!(rest.events, 0);
            assert_eq!(assert_whole("").await?, 5);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_without_events_to_move_sends_one_read_and_opens_no_transaction() {
    let deployment = Deployment::new("order_idle");
    deployment
        .run(deployment.configure().create(), async || {
            append("", "7", 1).await?;
            drain("").await?;
            let attempts = attempts();

            let positioned = position("", LIMITS).await?;

            let attempts = attempts.lock().unwrap().clone();
            assert_eq!(positioned.events, 0);
            assert_eq!(attempts.len(), 1, "{attempts:?}");
            assert!(attempts[0].starts_with("select exists"), "{attempts:?}");
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_returns_an_error_of_the_head_s_insert_other_than_a_duplicate() {
    let deployment = Deployment::new("order_head_error");
    deployment
        .run(deployment.configure().create(), async || {
            let next = Arc::new(Mutex::new(None));
            fail_next(&next);
            append("", "7", 1).await?;
            *next.lock().unwrap() = Some("insert into sourcery_heads");

            let error = position("", LIMITS).await.expect_err("the insert fails");

            assert!(error.to_string().contains("the test fails"), "{error}");
            assert_eq!(head("").await?, None);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn an_append_and_its_rows_without_a_position_commit_together_or_not_at_all() {
    let deployment = Deployment::new("order_atomic");
    deployment
        .run(deployment.configure().create(), async || {
            let next = Arc::new(Mutex::new(None));
            fail_next(&next);
            *next.lock().unwrap() = Some("insert into sourcery_unpositioned");
            let failed = append("", "7", 2).await;
            let rolled_back = db::transaction(async |_| {
                append("", "8", 2).await?;
                Err::<(), _>(laravel::Error::msg("the caller rolls back"))
            })
            .await;
            append("", "9", 2).await?;

            assert!(failed.is_err());
            assert!(rolled_back.is_err());
            let events = events_of("").await?;
            let streams: Vec<&str> = events
                .iter()
                .map(|(_, stream, _)| stream.as_str())
                .collect();
            assert_eq!(streams, ["9", "9"]);
            let ids: Vec<Uuid> = events.iter().map(|(id, ..)| *id).collect();
            let rows: Vec<Uuid> = unpositioned("")
                .await?
                .into_iter()
                .map(|(_, id)| id)
                .collect();
            assert_eq!(rows, ids);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_reader_reads_the_events_after_its_position_in_order_and_stops_at_a_gap() {
    let deployment = Deployment::new("order_read");
    deployment
        .run(deployment.configure().create(), async || {
            append("", "7", 2).await?;
            append("", "8", 1).await?;
            append("acme", "7", 1).await?;
            drain("").await?;
            drain("acme").await?;

            let all = read("", 0, 10).await?;
            let after = read("", 1, 1).await?;
            let end = read("", 3, 10).await?;
            let acme = read("acme", 0, 10).await?;
            db::table("sourcery_positions")
                .filter(col("tenant_id").eq("") & col("position").eq(2))
                .delete()
                .await?;
            let gap = read("", 1, 10).await.expect_err("position 2 is gone");
            let before_the_gap = read("", 0, 1).await?;

            let read: Vec<_> = all
                .iter()
                .map(|event| {
                    (
                        event.position,
                        event.aggregate.as_str(),
                        event.stream_id.as_str(),
                        event.version,
                        event.event.as_str(),
                    )
                })
                .collect();
            assert_eq!(
                read,
                [
                    (1, "order", "7", 1, "order.placed"),
                    (2, "order", "7", 2, "order.placed"),
                    (3, "order", "8", 1, "order.placed")
                ]
            );
            assert_eq!(all[1].payload, serde_json::json!({ "total": 2 }));
            assert_eq!(after.len(), 1);
            assert_eq!(after[0].position, 2);
            assert_eq!(end.len(), 0);
            assert_eq!(acme.len(), 1);
            assert_eq!((acme[0].position, acme[0].stream_id.as_str()), (1, "7"));
            assert!(
                matches!(
                    sourcery(&gap),
                    Error::Gap { tenant, position: 2 } if tenant.is_empty()
                ),
                "{gap}"
            );
            assert_eq!(before_the_gap.len(), 1);
            Ok(())
        })
        .await;
}

#[laravel::test(app = common::create)]
async fn a_step_inside_a_transaction_is_an_error_before_any_sql() -> laravel::Result<()> {
    stream::<Order>("7").execute(|order| order.place(1)).await?;
    let attempts = attempts();

    let error = db::transaction(async |_| position("", LIMITS).await)
        .await
        .expect_err("the step runs in a transaction");

    assert!(
        matches!(sourcery(&error), Error::PositionInTransaction),
        "{error}"
    );
    let attempts = attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert!(attempts[0].starts_with("a transaction"), "{attempts:?}");
    Ok(())
}

#[laravel::test]
#[ignore = "it measures, and asserts nothing: run it with `cargo test --release --test order -- \
            --ignored --nocapture`"]
async fn the_cost_of_an_execute_and_of_a_step_of_a_full_batch() {
    let deployment = Deployment::new("order_cost");
    deployment
        .run(deployment.configure().create(), async || {
            let calls = 1_000;
            for warm in 0..calls / 10 {
                append("", &format!("warm-{warm}"), 1).await?;
            }
            let started = Instant::now();
            for at in 0..calls {
                append("", &format!("write-{at}"), 1).await?;
            }
            let execute = started.elapsed() / calls;
            drain("").await?;
            let batches = 20;
            let mut step = Duration::ZERO;
            for batch in 0..batches {
                append(
                    "",
                    &format!("batch-{batch}"),
                    usize::try_from(LIMITS.events())?,
                )
                .await?;
                let started = Instant::now();
                let positioned =
                    position("", limits(LIMITS.events(), 1, Duration::from_secs(1))).await?;
                step += started.elapsed();
                assert_eq!(positioned.events, LIMITS.events());
            }

            println!(
                "execute: {execute:?}, a step of {} events: {:?}",
                LIMITS.events(),
                step / batches
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_deadlock_at_the_insert_of_a_head_ends_the_step_as_busy() {
    let deployment = Deployment::new("order_head_deadlock");
    deployment
        .run(deployment.configure().create(), async || {
            append("acme", "7", 2).await?;
            let base = common::unique_violation().await;
            let deadlock = Mutex::new(Some(common::server_error(
                &base,
                ErrorKind::Deadlock,
                Some(1213),
            )));
            db::manager().before_executing(move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if !sql.starts_with("insert into sourcery_heads") {
                    return Ok(());
                }
                deadlock.lock().unwrap().take().map_or(Ok(()), Err)
            });

            let busy = position("acme", LIMITS).await?;
            assert_eq!((busy.events, busy.end), (0, End::Busy));
            let done = position("acme", LIMITS).await?;
            assert_eq!((done.events, done.end), (2, End::Done));
            assert_eq!(assert_whole("acme").await?, 2);
            Ok(())
        })
        .await;
}
