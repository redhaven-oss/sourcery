//! One synchronous projector in random orders of appends, rounds, replays, erasures, and changes of
//! the program. After each order the background runs to the end. Then the table holds each event
//! once, and it is the table that a replay writes. The handler itself checks the order within each
//! stream.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::deployment::{Deployment, driver, runs_again};
use common::{bounded, statements};
use laravel::db::{self, Driver, col, values};
use laravel::str::Uuid;
use redhaven_sourcery::__private::{Ended, LIMITS, Limits, position, replay, run};
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, Personal, Recorded, personal, projector, stream,
};
use redhaven_tenant_contract::{Current, Id};
use serde::{Deserialize, Serialize};

const READY: i32 = 1_000_000_000;
const SYNC: &str = "lines";
/// The projector after its `sync` went. The tests give it the checkpoint and the marks of `lines`.
const BACKGROUND: &str = "lines-in-the-background";

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "bill.added")]
struct Added {
    line: u64,
    by: Personal<String>,
}

#[derive(EventSet, Clone, Debug)]
enum BillEvent {
    Added(Added),
}

#[derive(Default)]
struct Bill;

impl Aggregate for Bill {
    const NAME: &'static str = "bill";
    type Event = BillEvent;

    fn apply(&mut self, _: &BillEvent) {}
}

/// Each event that the handler got twice, or before the one before it in its stream.
static BROKEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

async fn add_line(BillEvent::Added(added): BillEvent, recorded: &Recorded) -> laravel::Result<()> {
    let of_the_stream = |version: i64| {
        let tenant = col("tenant_id").eq(recorded.tenant.as_str());
        let stream = col("stream_id").eq(recorded.stream_id.as_str());
        db::table("bill_lines").filter(tenant & stream & col("version").eq(version))
    };
    let before = recorded.version == 1 || of_the_stream(recorded.version - 1).exists().await?;
    if !before || of_the_stream(recorded.version).exists().await? {
        let stream = (&recorded.tenant, &recorded.stream_id, recorded.version);
        let what = if before { "twice" } else { "too early" };
        BROKEN.lock().unwrap().push(format!("{stream:?} {what}"));
    }
    db::table("bill_lines")
        .insert(values! {
            event_id: recorded.id,
            tenant_id: recorded.tenant.as_str(),
            stream_id: recorded.stream_id.as_str(),
            version: recorded.version,
            line: i64::try_from(added.line)?,
            added_by: added.by.get().cloned(),
            old: false,
        })
        .await?;
    Ok(())
}

#[projector(name = "lines", sync, revision = 2, clear = clear_lines)]
async fn lines(event: BillEvent, recorded: &Recorded) -> laravel::Result<()> {
    add_line(event, recorded).await
}

#[projector(name = "lines-in-the-background", revision = 2, clear = clear_in_the_background)]
async fn lines_in_the_background(event: BillEvent, recorded: &Recorded) -> laravel::Result<()> {
    add_line(event, recorded).await
}

async fn clear_lines(tenant: &str) -> laravel::Result<()> {
    let rows = db::table("bill_lines").filter(col("tenant_id").eq(tenant));
    rows.delete().await.map(drop)
}

/// An erasure cleans each projector of the program. The one without a checkpoint has no lines.
async fn clear_in_the_background(tenant: &str) -> laravel::Result<()> {
    let of_it = col("tenant_id").eq(tenant) & col("projector").eq(BACKGROUND);
    let checkpoint = db::table("sourcery_checkpoints").filter(of_it);
    if checkpoint.exists().await? {
        clear_lines(tenant).await?;
    }
    Ok(())
}

/// A generator of numbers, the same for the same seed.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

fn scope(tenant: &str) -> Current {
    Current::Tenant(Id::from(tenant))
}

async fn write(id: String, lines: u64, person: u64) -> laravel::Result<()> {
    let events = |_: &Bill| {
        let added = (0..lines).map(|line| {
            let by = Personal::new(format!("p{person}"), format!("P{person}"));
            Added { line, by }.into()
        });
        Ok::<_, laravel::Error>(added.collect())
    };
    Box::pin(stream::<Bill>(id).execute(events)).await.map(drop)
}

/// An append of a program that doesn't have the projector, or has it in the background.
async fn write_without_the_projector(tenant: &str, id: &str) -> laravel::Result<()> {
    db::transaction(async |_| {
        let last: Option<i64> = db::table("sourcery_events")
            .select(["version"])
            .filter(col("tenant_id").eq(tenant) & col("stream_id").eq(id))
            .order_by(col("version").desc())
            .first()
            .await?;
        let event = laravel::str::uuid7();
        db::table("sourcery_events")
            .insert(values! {
                id: event,
                tenant_id: tenant,
                aggregate: "bill",
                stream_id: id,
                version: last.unwrap_or(0) + 1,
                event: "bill.added",
                payload: serde_json::json!({ "line": 7, "by": { "$personal": { "person": "p" } } }),
                appended_at: laravel::now().timestamp(),
            })
            .await?;
        db::table("sourcery_unpositioned")
            .insert(values! { tenant_id: tenant, event_id: event })
            .await?;
        Ok(())
    })
    .await
}

type Line = (Uuid, String, i64, i64, Option<String>, bool);

async fn table(tenant: &str) -> laravel::Result<Vec<Line>> {
    db::table("bill_lines")
        .select([
            "event_id",
            "stream_id",
            "version",
            "line",
            "added_by",
            "old",
        ])
        .filter(col("tenant_id").eq(tenant))
        .order_by("stream_id")
        .order_by("version")
        .get()
        .await
}

/// Runs the step and the projector to the end.
async fn drain(projector: &str) -> laravel::Result<()> {
    for _ in 0..200 {
        let step = position(LIMITS).await?;
        let ran = run(projector, LIMITS).await?;
        if step.events == 0 && ran.end == Ended::Done {
            return Ok(());
        }
    }
    panic!("`{projector}` doesn't come to the end");
}

/// Drains, and checks the table against the events and against the table of a replay.
async fn check(tenant: &str, projector: &str, order: &str) -> laravel::Result<()> {
    drain(projector).await?;
    let found = table(tenant).await?;
    let events: Vec<Uuid> = db::table("sourcery_events")
        .filter(col("tenant_id").eq(tenant))
        .order_by("stream_id")
        .order_by("version")
        .pluck("id")
        .await?;
    let ids: Vec<Uuid> = found.iter().map(|(id, ..)| *id).collect();
    assert_eq!(ids, events, "{order}");
    let broken = BROKEN.lock().unwrap().clone();
    assert!(broken.is_empty(), "{order}: {broken:?}");
    // Only a checkpoint of 0.4 leaves a mark, which means nothing: a projector in the background
    // that isn't ready reads none.
    let ready = db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant) & col("revision").ge(READY));
    let marks = db::table("sourcery_projected").filter(col("tenant_id").eq(tenant));
    let left = ready.exists().await? && marks.exists().await?;
    assert!(!left, "{order}: a mark stayed");
    if !events.is_empty() {
        assert!(replay(projector).await?);
        drain(projector).await?;
        assert_eq!(
            found,
            table(tenant).await?,
            "{order}: a replay writes another"
        );
    }
    Ok(())
}

async fn deployed(name: &'static str, test: impl AsyncFnOnce() -> laravel::Result<()>) {
    let deployment = Deployment::new(name);
    deployment
        .run(deployment.configure().create(), async || {
            let id = match driver() {
                Driver::Postgres | Driver::MariaDb => "UUID",
                Driver::Sqlite => "BLOB",
                Driver::MySql => "CHAR(36)",
            };
            let create = format!(
                "CREATE TABLE bill_lines (event_id {id} PRIMARY KEY, tenant_id VARCHAR(63) NOT \
                 NULL, stream_id VARCHAR(60) NOT NULL, version BIGINT NOT NULL, line BIGINT NOT \
                 NULL, added_by VARCHAR(60), old BOOLEAN NOT NULL)"
            );
            let connection = db::default_connection()?;
            connection
                .query(db::AssertSqlSafe(create))
                .statement()
                .await?;
            test().await
        })
        .await;
}

async fn checkpoint_to(tenant: &str, change: db::Values) -> laravel::Result<()> {
    let checkpoint = db::table("sourcery_checkpoints").filter(col("tenant_id").eq(tenant));
    checkpoint.update(change).await.map(drop)
}

/// One step of an order, one after the other. It gives the name of the projector after it.
async fn step(
    tenant: &str,
    projector: &'static str,
    random: &mut Random,
) -> laravel::Result<(&'static str, String)> {
    let few = Limits::of(1 + random.below(3), 1, Duration::from_secs(60)).unwrap();
    let id = random.below(4).to_string();
    let what = match random.below(16) {
        0..=4 => {
            let (lines, person) = (random.below(4), random.below(3));
            match write(id.clone(), lines, person).await {
                Err(error) if !refused(&error) => return Err(error),
                _ => format!("{lines} events of {id}"),
            }
        }
        5 | 6 => {
            write_without_the_projector(tenant, &id).await?;
            format!("an unmarked event of {id}")
        }
        7 | 8 => format!("{:?}", position(few).await?),
        9..=11 => format!("{:?}", run(projector, few).await?),
        12 => format!("a replay: {}", replay(projector).await?),
        13 => {
            personal::erase(format!("p{}", random.below(3))).await?;
            "an erasure".to_owned()
        }
        14 => {
            // A new program with a higher revision, or a table that Sourcery 0.4 wrote.
            let lower = random.below(2) == 0;
            let rows = db::table("bill_lines").filter(col("tenant_id").eq(tenant));
            if lower {
                rows.update(values! { old: true }).await?;
                checkpoint_to(tenant, values! { revision: READY + 1 }).await?;
                "a new revision".to_owned()
            } else {
                rows.delete().await?;
                let from_the_start = values! {
                    revision: 2_i32,
                    position: 0_i64,
                    event_id: None::<Uuid>,
                };
                checkpoint_to(tenant, from_the_start).await?;
                "a checkpoint of 0.4".to_owned()
            }
        }
        _ => {
            // Without a head, an append would make a checkpoint for `lines` again.
            let head = db::table("sourcery_heads").filter(col("tenant_id").eq(tenant));
            let moves = db::table("sourcery_checkpoints").filter(col("tenant_id").eq(tenant));
            if !head.exists().await? || !moves.exists().await? {
                return Ok((projector, "no switch".to_owned()));
            }
            let other = if projector == SYNC { BACKGROUND } else { SYNC };
            checkpoint_to(tenant, values! { projector: other }).await?;
            db::table("sourcery_projected")
                .filter(col("tenant_id").eq(tenant))
                .update(values! { projector: other })
                .await?;
            return Ok((other, format!("now `{other}`")));
        }
    };
    Ok((projector, what))
}

fn refused(error: &laravel::Error) -> bool {
    matches!(error.downcast_ref(), Some(Error::PersonErased { .. }))
}

#[laravel::test]
async fn each_order_of_appends_rounds_replays_and_deploys_projects_each_event_once() {
    deployed("sync_orders", async || {
        for seed in 1..=40_u64 {
            let tenant = format!("t{seed}");
            let work = async {
                let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
                let mut projector = SYNC;
                let mut order = format!("seed {seed}");
                for _ in 0..30 {
                    let (next, what) = step(&tenant, projector, &mut random).await?;
                    projector = next;
                    order = format!("{order}; {what}");
                }
                check(&tenant, projector, &order).await
            };
            let work = redhaven_tenant_contract::enter(scope(&tenant), work);
            bounded(format!("the order {seed}"), "a round never ends", work).await?;
        }
        Ok(())
    })
    .await;
}

/// The appends of one of the writers at once.
async fn writer(tenant: String, seed: u64) -> laravel::Result<()> {
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    for n in 0..12 {
        let id = random.below(4).to_string();
        let (lines, person) = (1 + random.below(2), random.below(40));
        let done = match random.below(6) {
            0 => write_without_the_projector(&tenant, &id).await,
            1 => write(format!("{seed}-{n}"), lines, person).await,
            2 => {
                let rolls_back = random.below(2) == 0;
                db::transaction(async |_| {
                    write(id.clone(), lines, person).await?;
                    write(format!("{seed}-{n}"), lines, person).await?;
                    if rolls_back {
                        return Err(Error::PersonErased { person: id }.into());
                    }
                    Ok(())
                })
                .await
            }
            _ => write(id, lines, person).await,
        };
        if let Err(error) = done {
            let conflict = db::is_unique_violation(&error) || runs_again(&error);
            assert!(conflict || refused(&error), "{error:?}");
        }
    }
    Ok(())
}

/// The rounds, the replays, and the erasures beside the writers, until they are `done`.
async fn background(seed: u64, done: Arc<AtomicBool>) -> laravel::Result<()> {
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    while !done.load(Ordering::Relaxed) {
        let few = Limits::of(1 + random.below(5), 1, Duration::from_secs(60)).unwrap();
        let ended = match random.below(20) {
            0 => replay(SYNC).await.map(drop),
            1 => personal::erase(format!("p{}", random.below(40))).await,
            2..=8 => position(few).await.map(drop),
            _ => run(SYNC, few).await.map(drop),
        };
        if let Err(error) = ended {
            assert!(
                db::is_unique_violation(&error) || runs_again(&error),
                "{error:?}"
            );
        }
    }
    Ok(())
}

#[laravel::test]
async fn appends_beside_rounds_replays_and_erasures_project_each_event_once() {
    deployed("sync_at_once", async || {
        for seed in 1..=4_u64 {
            let tenant = format!("t{seed}");
            let done = Arc::new(AtomicBool::new(false));
            let runners: Vec<_> = (0..2)
                .map(|n| {
                    let work = background(seed * 100 + n, Arc::clone(&done));
                    laravel::task::spawn(redhaven_tenant_contract::enter(scope(&tenant), work))
                })
                .collect();
            let writers: Vec<_> = (0..4)
                .map(|n| {
                    let work = writer(tenant.clone(), seed * 100 + 50 + n);
                    laravel::task::spawn(redhaven_tenant_contract::enter(scope(&tenant), work))
                })
                .collect();
            let work = async {
                let mut ended = Vec::new();
                for writer in writers {
                    ended.push(writer.await);
                }
                done.store(true, Ordering::Relaxed);
                for runner in runners {
                    ended.push(runner.await);
                }
                for work in ended {
                    work??;
                }
                Ok::<_, laravel::Error>(())
            };
            bounded(format!("the writers {seed}"), "an append never ends", work).await?;
            let work = check(&tenant, SYNC, "at once");
            let work = redhaven_tenant_contract::enter(scope(&tenant), work);
            bounded(format!("the drain {seed}"), "a round never ends", work).await?;
        }
        Ok(())
    })
    .await;
}

/// The statements of an append for one synchronous projector. `tests/sync.rs` counts them for five.
#[laravel::test]
async fn one_projector_costs_an_append_as_many_requests_as_five() {
    deployed("sync_one", async || {
        let sent = statements();
        for (id, more) in [("a", 4), ("b", 3), ("a", 3)] {
            sent.lock().unwrap().clear();
            write(id.to_owned(), 1, 1).await?;
            let tables = ["_gates", "_projected", "_checkpoints"];
            let own = |sql: &&String| tables.iter().any(|table| sql.contains(table));
            assert_eq!(
                sent.lock().unwrap().iter().filter(own).count(),
                more,
                "{id}"
            );
        }
        Ok(())
    })
    .await;
}
