//! Writers, steps of the order, and runs of two projectors at the same time, for each of three
//! tenants, with failures in the handler, real deadlocks between the runs, and restarts. At the end,
//! each projector has handled each event of each tenant once, in the order of the positions.
//!
//! `load` fails at random before and after its writes, and panics at random. `hot` updates two
//! rows that each tenant shares, in an order that changes with each event, so two of its rounds
//! deadlock. Each writes a row for each event into `applied`, which has no unique key, and adds 1
//! to a counter. So an event applied twice, or not at all, shows in the rows and in the counter.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::scoped::{position, restart, run, scope};
use common::{Order, OrderError, OrderPlaced};
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Driver, col, values};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{End, Ended, LIMITS, Limits};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, projector, stream};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize, Debug)]
#[event(name = "cart.placed")]
struct CartPlaced {
    total: u64,
}

#[derive(EventSet, Debug)]
enum CartEvent {
    Placed(CartPlaced),
}

#[derive(Default)]
struct Cart;

impl Aggregate for Cart {
    const NAME: &'static str = "cart";
    type Event = CartEvent;

    fn apply(&mut self, _: &CartEvent) {}
}

#[derive(EventSet, Debug)]
enum Placed {
    Order(OrderPlaced),
    Cart(CartPlaced),
}

/// Whether `load` fails at random. The end of each test turns it off.
static FAILING: AtomicBool = AtomicBool::new(true);
static SEED: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
static FAILED: AtomicU64 = AtomicU64::new(0);
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());
static ENDS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

const TENANTS: [&str; 3] = ["t1", "t2", ""];
const PROJECTORS: [&str; 2] = ["load", "hot"];

/// A number of a sequence that each call moves on.
fn random() -> u64 {
    let mut x = SEED.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Whether `load` fails now: the first time, so that a slow run has a failure too, and then once in
/// `times`.
fn fails(times: u64) -> bool {
    let first = FAILED.load(Ordering::Relaxed) == 0;
    let fails = FAILING.load(Ordering::Relaxed) && (first || random().is_multiple_of(times));
    if fails {
        FAILED.fetch_add(1, Ordering::Relaxed);
    }
    fails
}

/// Counts one end of a piece of work.
fn note(end: String) {
    *ENDS.lock().unwrap().entry(end).or_default() += 1;
}

/// Writes the row of the event of `recorded` in `applied`, and adds 1 to the counter of
/// `projector`.
async fn apply(projector: &str, recorded: &Recorded) -> laravel::Result<()> {
    db::table("applied")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            projector: projector,
            position: recorded.position,
            aggregate: recorded.aggregate.as_str(),
            stream_id: recorded.stream_id.as_str(),
            version: recorded.version,
        })
        .await?;
    db::table("counters")
        .filter(col("tenant_id").eq(recorded.tenant.as_str()) & col("projector").eq(projector))
        .increment("total", 1)
        .await?;
    Ok(())
}

#[projector(name = "load")]
async fn load(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    if fails(100) {
        return Err(laravel::Error::msg(
            "the test fails the event before its writes",
        ));
    }
    apply("load", recorded).await?;
    assert!(!fails(200), "the test panics after the writes of the event");
    if fails(33) {
        return Err(laravel::Error::msg(
            "the test fails the event after its writes",
        ));
    }
    Ok(())
}

#[projector(name = "hot")]
async fn hot(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    apply("hot", recorded).await?;
    let keys = if recorded.position.unwrap() % 2 == 0 {
        ["a", "b"]
    } else {
        ["b", "a"]
    };
    for key in keys {
        db::table("hot")
            .filter(col("k").eq(key))
            .increment("n", 1)
            .await?;
    }
    Ok(())
}

/// Appends `events` events to the stream `id` of `A`, in `tenant`.
async fn append<A: Aggregate>(
    tenant: &str,
    id: String,
    events: u64,
    placed: fn(u64) -> A::Event,
) -> laravel::Result<()> {
    let execute = async move {
        stream::<A>(id)
            .execute(move |_| Ok::<_, OrderError>((1..=events).map(placed).collect()))
            .await
    };
    Box::pin(redhaven_tenant_contract::enter(scope(tenant), execute)).await?;
    Ok(())
}

fn app(deployment: &Deployment) -> Application {
    let mut connection = ConnectionConfig::new(deployment.url(60_000));
    connection.max_connections = 48;
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(redhaven_sourcery::SourceryServiceProvider);
        })
        .with_env("APP_ENV", "production")
        .with_migrations(common::migrations())
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", connection.clone());
        })
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create()
}

/// Creates `applied`, without a unique key, the counters, and the two rows of `hot`.
async fn create_tables() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    let id = match driver() {
        Driver::Postgres => "id BIGSERIAL PRIMARY KEY",
        Driver::Sqlite => "id INTEGER PRIMARY KEY AUTOINCREMENT",
        _ => "id BIGINT AUTO_INCREMENT PRIMARY KEY",
    };
    let applied = format!(
        "CREATE TABLE applied ({id}, tenant_id VARCHAR(63) NOT NULL, projector VARCHAR(128) NOT \
         NULL, position BIGINT NOT NULL, aggregate VARCHAR(128) NOT NULL, stream_id VARCHAR(255) \
         NOT NULL, version BIGINT NOT NULL)"
    );
    for table in [
        applied.as_str(),
        "CREATE TABLE counters (tenant_id VARCHAR(63) NOT NULL, projector VARCHAR(128) NOT NULL, \
         total BIGINT NOT NULL, PRIMARY KEY (tenant_id, projector))",
        "CREATE TABLE hot (k VARCHAR(8) NOT NULL PRIMARY KEY, n BIGINT NOT NULL)",
    ] {
        connection
            .query(laravel::db::AssertSqlSafe(table.to_owned()))
            .statement()
            .await?;
    }
    for k in ["a", "b"] {
        db::table("hot").insert(values! { k: k, n: 0_i64 }).await?;
    }
    for tenant in TENANTS {
        for projector in PROJECTORS {
            db::table("counters")
                .insert(values! { tenant_id: tenant, projector: projector, total: 0_i64 })
                .await?;
        }
    }
    Ok(())
}

/// How long the load waits for the first event that fails, on a slow machine.
const PATIENCE: Duration = Duration::from_secs(60);

/// Whether the load goes on: until `until`, and then until an event failed, within `PATIENCE`.
fn goes_on(until: Instant) -> bool {
    let now = Instant::now();
    now < until || (FAILED.load(Ordering::Relaxed) == 0 && now < until + PATIENCE)
}

/// The work of one tenant while the load goes on: three writers, a step of the order, and three runners of
/// each projector, which restart it at random when it waits or stops.
fn work(
    tenant: &'static str,
    until: Instant,
    appended: &Arc<AtomicU64>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut tasks = Vec::new();
    for writer in 0..3 {
        let appended = Arc::clone(appended);
        tasks.push(laravel::task::spawn(async move {
            let mut i = 0_u64;
            while goes_on(until) {
                let id = format!("{writer}-{}", i % 5);
                let events = 1 + random() % 3;
                let done = if i.is_multiple_of(2) {
                    append::<Order>(tenant, id, events, |total| OrderPlaced { total }.into()).await
                } else {
                    append::<Cart>(tenant, id, events, |total| CartPlaced { total }.into()).await
                };
                match done {
                    Ok(()) => {
                        appended.fetch_add(events, Ordering::Relaxed);
                    }
                    Err(error) => note(format!("append error: {error}")),
                }
                i += 1;
            }
        }));
    }
    tasks.push(laravel::task::spawn(async move {
        while goes_on(until) {
            match position(tenant, LIMITS).await {
                Ok(positioned) => note(format!("step {:?}", positioned.end)),
                Err(error) => note(format!("step error: {error}")),
            }
        }
    }));
    for projector in PROJECTORS {
        for _ in 0..3 {
            tasks.push(laravel::task::spawn(async move {
                let limits = Limits::of(1 + random() % 9, 3, Duration::from_secs(1)).unwrap();
                while goes_on(until) {
                    match run(projector, tenant, limits).await {
                        Ok(ran) => {
                            note(format!("{projector} {:?}", ran.end));
                            let stopped = matches!(ran.end, Ended::Waits | Ended::Stopped);
                            if stopped
                                && random().is_multiple_of(2)
                                && let Err(error) = restart(projector, tenant).await
                            {
                                note(format!("restart error: {error}"));
                            }
                        }
                        Err(error) => note(format!("{projector} error: {error}")),
                    }
                }
            }));
        }
    }
    tasks
}

/// Runs steps of `tenant` until no event of it waits for a position, within 15 seconds: a step that
/// never reaches an end, as one that never creates the head, fails the test instead of hanging it.
async fn step_to_the_end(tenant: &str) -> laravel::Result<()> {
    let started = Instant::now();
    loop {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the step reached the end of the order of `{tenant}` within 15 seconds"
        );
        let end = position(tenant, LIMITS).await?.end;
        if end == End::Done {
            return Ok(());
        }
    }
}

/// Runs the projector to the end of the order of `tenant`, without failures, within a limit:
/// a run that never reaches an end fails the test instead of hanging it. The limit is 15 seconds,
/// and 10 ms for each event of `tenant`. It grows with the events because a long load leaves a
/// long backlog. Each event of the backlog takes a few milliseconds.
async fn drain(projector: &str, tenant: &str) -> laravel::Result<()> {
    let events = db::table("sourcery_events")
        .filter(col("tenant_id").eq(tenant))
        .count()
        .await?;
    let limit = Duration::from_secs(15) + Duration::from_millis(10 * events);
    let started = Instant::now();
    restart(projector, tenant).await?;
    loop {
        assert!(
            started.elapsed() < limit,
            "`{projector}` reached the end of the order of `{tenant}`, of {events} events, within \
             {limit:?}"
        );
        let ran = run(projector, tenant, LIMITS).await?;
        match ran.end {
            Ended::Done => return Ok(()),
            Ended::Limits => {}
            _ => restart(projector, tenant).await?,
        }
    }
}

/// What the rows of `projector` in `tenant` get wrong: none when it applied each event of the
/// order once, in order.
async fn wrong(projector: &str, tenant: &str) -> laravel::Result<Vec<String>> {
    let mut wrong = Vec::new();
    let order: Vec<(i64, String, String, i64)> = db::table("sourcery_positions")
        .join(
            "sourcery_events",
            col("sourcery_events.id").eq(col("sourcery_positions.event_id")),
        )
        .select([
            "sourcery_positions.position",
            "sourcery_events.aggregate",
            "sourcery_events.stream_id",
            "sourcery_events.version",
        ])
        .filter(col("sourcery_positions.tenant_id").eq(tenant))
        .order_by("sourcery_positions.position")
        .get()
        .await?;
    let applied: Vec<(i64, String, String, i64)> = db::table("applied")
        .select(["position", "aggregate", "stream_id", "version"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .order_by("id")
        .get()
        .await?;
    let events: i64 = db::table("sourcery_events")
        .filter(col("tenant_id").eq(tenant))
        .count()
        .await?
        .try_into()?;
    if i64::try_from(order.len())? != events {
        wrong.push(format!(
            "{tenant:?} has {events} events, and {} positions",
            order.len()
        ));
    }
    if applied != order {
        let mut positions: Vec<i64> = applied.iter().map(|row| row.0).collect();
        let in_order = positions.is_sorted();
        positions.sort_unstable();
        let twice = positions
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .count();
        wrong.push(format!(
            "{tenant:?}/{projector} applied {} rows for {} positions, {twice} twice, in order: \
             {in_order}",
            applied.len(),
            order.len(),
        ));
    }
    let counter: Option<i64> = db::table("counters")
        .select(["total"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .first()
        .await?;
    if counter != Some(events) {
        wrong.push(format!(
            "{tenant:?}/{projector} counts {counter:?} for {events} events"
        ));
    }
    Ok(wrong)
}

/// The work of each tenant for `seconds`, and until an event failed, then the checks.
async fn under_load(deployment: &'static Deployment, seconds: u64) {
    FAILING.store(true, Ordering::Relaxed);
    deployment
        .run(app(deployment), async || {
            create_tables().await?;
            let until = Instant::now() + Duration::from_secs(seconds);
            let appended = Arc::new(AtomicU64::new(0));
            let tasks: Vec<_> = TENANTS
                .into_iter()
                .flat_map(|tenant| work(tenant, until, &appended))
                .collect();
            for task in tasks {
                task.await
                    .expect("no work panics: a panic of a handler is a failure of its event");
            }
            FAILING.store(false, Ordering::Relaxed);
            assert!(
                FAILED.load(Ordering::Relaxed) > 0,
                "no event failed within {PATIENCE:?} after the {seconds} seconds of the load: \
                 `load` fails its first event, so no run of it reached an event"
            );

            let mut wrong = Vec::new();
            for tenant in TENANTS {
                step_to_the_end(tenant).await?;
                for projector in PROJECTORS {
                    drain(projector, tenant).await?;
                    wrong.extend(self::wrong(projector, tenant).await?);
                }
            }
            let all: i64 = db::table("sourcery_events").count().await?.try_into()?;
            let hot: Vec<(String, i64)> = db::table("hot")
                .select(["k", "n"])
                .order_by("k")
                .get()
                .await?;
            if hot.iter().any(|(_, n)| *n != all) {
                wrong.push(format!("the rows of `hot` are {hot:?} for {all} events"));
            }
            let ends = ENDS.lock().unwrap().clone();
            println!(
                "{:?}: appended {}, failed {} events",
                driver(),
                appended.load(Ordering::Relaxed),
                FAILED.load(Ordering::Relaxed),
            );
            for (end, count) in &ends {
                println!("{count:>7}  {}", end.chars().take(200).collect::<String>());
            }
            let errors: Vec<_> = ends.keys().filter(|end| end.contains("error")).collect();
            assert!(wrong.is_empty(), "{wrong:#?}");
            assert!(
                errors.is_empty(),
                "a piece of work returned an error: {errors:#?}"
            );
            assert!(
                all > 0 && FAILED.load(Ordering::Relaxed) > 0,
                "the load appended and failed events"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn under_load_each_projector_applies_each_event_once_in_order() {
    static DEPLOYMENT: LazyLock<Deployment> = LazyLock::new(|| Deployment::new("load"));
    under_load(&DEPLOYMENT, 3).await;
}

/// The same load for `SOURCERY_LOAD_SECONDS` seconds, 60 by default.
#[laravel::test]
#[ignore = "a minute of load; run it with `--ignored` after a change to the rounds"]
async fn under_a_long_load_each_projector_applies_each_event_once_in_order() {
    static DEPLOYMENT: LazyLock<Deployment> = LazyLock::new(|| Deployment::new("long_load"));
    let seconds = std::env::var("SOURCERY_LOAD_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(60);
    under_load(&DEPLOYMENT, seconds).await;
}
