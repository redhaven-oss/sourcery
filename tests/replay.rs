//! The replay of a projector: a raised revision, and `sourcery:replay`. The projector of the tests is
//! at revision 3, and a test gives its checkpoints a lower or a higher one. Each test has a database
//! of its own, as in `tests/build.rs`. The tenancy package is the test's own: it runs the work of
//! each tenant in its scope, except that the tenant `gone` isn't there, and that other work holds the
//! tenants of `HELD`.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver, signalled};
use common::scoped::{position, replay, restart, run, run_to_the_end, scope};
use common::{
    Order, OrderError, OrderPlaced, Places, Plan, PlanPlaced, bounded, server_error, slot,
};
use laravel::db::{self, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use laravel::testing::{MakesConsoleRequests, TestCommandResult};
use redhaven_sourcery::__private::{Ended, LIMITS, Limits, Poller, Ran, Times};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy, Work};
use tokio::sync::Notify;

/// The tenants that other work holds.
static HELD: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn run_in(current: Current, work: Work) -> Reaching {
    let tenant = match &current {
        Current::Tenant(id) => id.to_string(),
        _ => String::new(),
    };
    Box::pin(async move {
        if tenant == "gone" {
            return Ok(Reach::Gone);
        }
        if HELD.lock().unwrap().contains(&tenant) {
            return Ok(Reach::Later);
        }
        redhaven_tenant_contract::enter(current, work).await;
        Ok(Reach::Yes)
    })
}

/// The hold gives `Gone` for the tenant `deleted`, and `Later` for `deleting`.
fn hold() -> Reaching {
    Box::pin(async {
        Ok(match redhaven_tenant_contract::current() {
            Current::Tenant(id) if id.to_string() == "deleted" => Reach::Gone,
            Current::Tenant(id) if id.to_string() == "deleting" => Reach::Later,
            _ => Reach::Yes,
        })
    })
}

fn connection() -> Option<String> {
    None
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("replays").visits(run_in, hold, connection, list));

#[derive(EventSet, Debug)]
enum Placed {
    Order(OrderPlaced),
    Plan(PlanPlaced),
}

/// Writes a row of `daily` for each event, with the revision that wrote it.
#[projector(name = "daily", revision = 3, clear = clear_daily)]
async fn daily(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    let tenant = recorded.tenant.as_str();
    gate(tenant, recorded.position.unwrap()).await;
    db::table("daily")
        .insert(values! { tenant_id: tenant, position: recorded.position, revision: 3_i32 })
        .await?;
    if fails(tenant, Fault::Commit) {
        db::after_commit(|| async { Err(laravel::Error::msg("the test fails after the commit")) })
            .await?;
    }
    if fails(tenant, Fault::Event(recorded.position.unwrap())) {
        return Err(laravel::Error::msg("the test fails the event"));
    }
    Ok(())
}

async fn clear_daily(tenant: &str) -> laravel::Result<()> {
    db::table("daily")
        .filter(col("tenant_id").eq(tenant))
        .delete()
        .await?;
    assert!(!fails(tenant, Fault::ClearPanics), "the test panics");
    if fails(tenant, Fault::ClearHangs) {
        std::future::pending::<()>().await;
    }
    if fails(tenant, Fault::Clear) {
        return Err(laravel::Error::msg("the test fails the clear"));
    }
    Ok(())
}

/// A projector without `clear`, so at revision 1.
#[projector(name = "plain")]
async fn plain(_: Placed, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    Clear,
    ClearPanics,
    ClearHangs,
    Event(i64),
    Commit,
}

/// The faults of each tenant, each with how many more times it comes.
static FAULTS: Mutex<Vec<(String, Fault, u32)>> = Mutex::new(Vec::new());

fn fail(tenant: &str, fault: Fault, times: u32) {
    FAULTS
        .lock()
        .unwrap()
        .push((tenant.to_owned(), fault, times));
}

fn fails(tenant: &str, fault: Fault) -> bool {
    let mut faults = FAULTS.lock().unwrap();
    let found = faults
        .iter_mut()
        .find(|(of, at, times)| of == tenant && *at == fault && *times > 0);
    found.is_some_and(|(_, _, times)| {
        *times -= 1;
        true
    })
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

/// The events at which the handler waits, once: the tenant and the position.
static GATES: Mutex<Vec<(String, i64, Arc<Gate>)>> = Mutex::new(Vec::new());

fn gate_at(tenant: &str, position: i64) -> Arc<Gate> {
    let gate = Arc::new(Gate::default());
    let at = (tenant.to_owned(), position, Arc::clone(&gate));
    GATES.lock().unwrap().push(at);
    gate
}

async fn gate(tenant: &str, position: i64) {
    let gate = {
        let mut gates = GATES.lock().unwrap();
        let at = gates
            .iter()
            .position(|(of, at, _)| of == tenant && *at == position);
        at.map(|at| gates.remove(at).2)
    };
    if let Some(gate) = gate {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
}

/// Each error that Sourcery reported, as text.
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The reports that hold each text of `texts`.
fn reports(texts: &[&str]) -> usize {
    let reported = REPORTED.lock().unwrap();
    reported
        .iter()
        .filter(|report| texts.iter().all(|text| report.contains(text)))
        .count()
}

fn app(deployment: &Deployment) -> Application {
    deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

async fn deployed(name: &'static str, test: impl AsyncFnOnce(Application) -> laravel::Result<()>) {
    deployed_on(&Deployment::new(name), test).await;
}

async fn deployed_on(
    deployment: &Deployment,
    test: impl AsyncFnOnce(Application) -> laravel::Result<()>,
) {
    let app = app(deployment);
    deployment
        .run(app.clone(), async || {
            db::default_connection()?
                .query(
                    "CREATE TABLE daily (tenant_id VARCHAR(63) NOT NULL, position BIGINT NOT NULL, \
                     revision INTEGER NOT NULL, PRIMARY KEY (tenant_id, position))",
                )
                .statement()
                .await?;
            test(app).await
        })
        .await;
}

/// The poller of `app`, with the lease, and with no pause of the builder.
async fn poller(app: &Application, change: impl FnOnce(&mut Times)) -> Poller {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller.use_times(|times| {
        times.pause = Duration::ZERO;
        change(times);
    });
    poller
        .lease_at(Instant::now(), Duration::ZERO)
        .await
        .unwrap();
    assert!(poller.holds());
    poller
}

/// Runs the slot 0 again and again until `done` holds, 15 seconds at most.
async fn slot_until(
    app: &Application,
    what: &str,
    mut done: impl AsyncFnMut() -> laravel::Result<bool>,
) {
    let ticks = async {
        while !done().await.unwrap() {
            slot(app, 0).await;
        }
    };
    laravel::task::timeout(Duration::from_secs(15), Box::pin(ticks))
        .await
        .unwrap_or_else(|_| panic!("within 15 s, {what}"));
}

/// Appends `events` events of an order of `tenant`, or of a plan of no tenant for `""`.
async fn append(tenant: &str, events: u64) -> laravel::Result<()> {
    if tenant.is_empty() {
        append_to::<Plan>(tenant, events).await
    } else {
        append_to::<Order>(tenant, events).await
    }
}

async fn append_to<A: Places>(tenant: &str, events: u64) -> laravel::Result<()> {
    let events = move |_: &A| -> Result<Vec<A::Event>, OrderError> {
        Ok((1..=events).map(A::placed).collect())
    };
    let execute = async move { stream::<A>("7").execute(events).await };
    Box::pin(redhaven_tenant_contract::enter(scope(tenant), execute)).await?;
    Ok(())
}

async fn quiet(tenant: &str) -> laravel::Result<()> {
    db::table("sourcery_signals")
        .filter(col("tenant_id").eq(tenant))
        .delete()
        .await?;
    Ok(())
}

/// A tenant with `events` events and no traffic, whose tables another revision wrote: the old rows
/// have the revision 1.
async fn old(tenant: &str, events: i64, revision: Option<i32>) -> laravel::Result<()> {
    append(tenant, u64::try_from(events)?).await?;
    while position(tenant, LIMITS).await?.events > 0 {}
    assert_eq!(run_to_the_end("daily", tenant).await?.end, Ended::Done);
    assert_eq!(run_to_the_end("plain", tenant).await?.end, Ended::Done);
    db::table("daily")
        .filter(col("tenant_id").eq(tenant))
        .update(values! { revision: 1_i32 })
        .await?;
    set(tenant, values! { revision: revision }).await?;
    quiet(tenant).await
}

/// Changes the checkpoint of `daily` for `tenant`.
async fn set(tenant: &str, change: db::Values) -> laravel::Result<()> {
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("daily"))
        .update(change)
        .await?;
    Ok(())
}

/// The revision that wrote each row of `daily`, by the position.
async fn rows(tenant: &str) -> laravel::Result<Vec<(i64, i32)>> {
    db::table("daily")
        .select(["position", "revision"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("position")
        .get()
        .await
}

fn all(last: i64, revision: i32) -> Vec<(i64, i32)> {
    (1..=last).map(|position| (position, revision)).collect()
}

#[derive(Debug, PartialEq)]
struct Checkpoint {
    position: i64,
    revision: Option<i32>,
    attempts: i32,
    stopped: bool,
    building: bool,
}

type CheckpointRow = (i64, Option<i32>, i32, bool, Option<i64>);

async fn checkpoint(tenant: &str) -> laravel::Result<Checkpoint> {
    let row: Option<CheckpointRow> = db::table("sourcery_checkpoints")
        .select([
            "position",
            "revision",
            "attempts",
            "stopped",
            "building_since",
        ])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("daily"))
        .first()
        .await?;
    let (position, revision, attempts, stopped, since) = row.expect("the tenant's checkpoint");
    Ok(Checkpoint {
        position,
        revision,
        attempts,
        stopped,
        building: since.is_some(),
    })
}

/// A live checkpoint that no failure is on.
fn live(position: i64, revision: i32) -> Checkpoint {
    Checkpoint {
        position,
        revision: Some(revision),
        attempts: 0,
        stopped: false,
        building: false,
    }
}

async fn last_error(tenant: &str) -> laravel::Result<Option<String>> {
    let error: Option<Option<String>> = db::table("sourcery_checkpoints")
        .select(["last_error"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("daily"))
        .first()
        .await?;
    Ok(error.flatten())
}

async fn is_replayed(tenant: &str, last: i64) -> laravel::Result<bool> {
    Ok(checkpoint(tenant).await? == live(last, 3) && rows(tenant).await? == all(last, 3))
}

async fn signals(tenant: &str) -> laravel::Result<Vec<(bool, i32)>> {
    let rows: Vec<(i64, i32)> = db::table("sourcery_signals")
        .select(["not_before", "attempts"])
        .filter(col("tenant_id").eq(tenant))
        .get()
        .await?;
    let later = |(not_before, attempts)| (not_before > 0, attempts);
    Ok(rows.into_iter().map(later).collect())
}

fn ran(events: u64, end: Ended) -> Ran {
    Ran { events, end }
}

fn one_round() -> Limits {
    Limits::of(200, 1, Duration::from_secs(1)).expect("limits of one round")
}

/// The checkpoint may have its next attempt now.
async fn time_passes(tenant: &str) -> laravel::Result<()> {
    set(tenant, values! { next_attempt_at: None::<i64> }).await
}

#[laravel::test]
async fn readers_of_a_small_tenant_go_straight_from_the_old_rows_to_the_new_ones() {
    deployed("replay_small", async |_| {
        for (tenant, revision) in [("none", None), ("one", Some(1)), ("two", Some(2))] {
            old(tenant, 3, revision).await?;
            assert_eq!(rows(tenant).await?, all(3, 1));
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(3, Ended::Done));
            assert!(is_replayed(tenant, 3).await?, "{tenant}");
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(0, Ended::Done));
        }

        old("reads", 3, Some(1)).await?;
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        let gate = gate_at("reads", 3);
        let mut replays = laravel::task::spawn(run("daily", "reads", LIMITS));
        signalled(&gate.entered, &mut replays).await;
        assert_eq!(rows("reads").await?, all(3, 1));
        assert_eq!(
            run("daily", "reads", LIMITS).await?,
            ran(0, Ended::Held),
            "a second run leaves the replay to the first"
        );
        gate.release.notify_one();
        assert_eq!(replays.await??, ran(3, Ended::Done));
        assert!(is_replayed("reads", 3).await?);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_large_tenant_builds_after_its_first_round_and_the_builder_ends_it() {
    deployed("replay_large", async |app| {
        old("large", 450, Some(1)).await?;
        assert_eq!(
            run("daily", "large", one_round()).await?,
            ran(200, Ended::Limits)
        );
        let building = Checkpoint {
            building: true,
            ..live(200, 3)
        };
        assert_eq!(checkpoint("large").await?, building);
        assert_eq!(rows("large").await?, all(200, 3));

        poller(&app, |_| {}).await;
        slot_until(&app, "the builder ends the replay", async || {
            is_replayed("large", 450).await
        })
        .await;
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_builder_replays_each_tenant_without_traffic_whatever_failure_its_old_revision_had() {
    deployed("replay_scan", async |app| {
        old("first", 3, None).await?;
        old("large", 201, Some(2)).await?;
        old("stopped", 2, Some(2)).await?;
        let stop = values! {
            attempts: 10_i32,
            stopped: true,
            next_attempt_at: i64::MAX,
        };
        set("stopped", stop.clone()).await?;
        old("twice", 2, Some(1)).await?;
        set("twice", stop.set("failed_revision", 2_i32)).await?;
        old("current", 2, Some(3)).await?;
        old("newer", 2, Some(4)).await?;
        // `daily` was synchronous for these: a stored revision over 1,000,000,000.
        old("ready", 2, Some(1_000_000_002)).await?;
        old("ready-current", 2, Some(1_000_000_003)).await?;

        poller(&app, |_| {}).await;
        slot_until(&app, "each tenant is replayed", async || {
            Ok(checkpoint("ready").await? == live(2, 1_000_000_003)
                && is_replayed("first", 3).await?
                && is_replayed("large", 201).await?
                && is_replayed("stopped", 2).await?
                && is_replayed("twice", 2).await?)
        })
        .await;
        assert_eq!(rows("ready").await?, all(2, 3));
        for (tenant, revision) in [
            ("current", 3),
            ("newer", 4),
            ("ready-current", 1_000_000_003),
        ] {
            assert_eq!(checkpoint(tenant).await?, live(2, revision));
            assert_eq!(rows(tenant).await?, all(2, 1), "{tenant}");
        }

        let statements = common::statements();
        for _ in 0..3 {
            slot(&app, 0).await;
        }
        let sent = statements.lock().unwrap().join("\n");
        assert!(!sent.contains("failed_revision"), "nothing is left: {sent}");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_failure_of_the_first_round_keeps_the_old_rows_and_counts_from_1_for_the_new_revision() {
    deployed("replay_fails", async |_| {
        for (tenant, fault, text) in [
            ("event", Fault::Event(3), "the test fails the event"),
            ("clear", Fault::Clear, "the test fails the clear"),
            (
                "panics",
                Fault::ClearPanics,
                "the `clear` of the projector `daily` panicked: the test panics",
            ),
        ] {
            old(tenant, 4, Some(2)).await?;
            let stop = values! { attempts: 9_i32, stopped: true, next_attempt_at: i64::MAX };
            set(tenant, stop).await?;
            fail(tenant, fault, 10);
            for attempts in 1..=10 {
                let stopped = attempts == 10;
                let end = if stopped {
                    Ended::Stopped
                } else {
                    Ended::Waits
                };
                assert_eq!(
                    run("daily", tenant, LIMITS).await?,
                    ran(0, end),
                    "{tenant} {attempts}"
                );
                let failed = Checkpoint {
                    attempts,
                    stopped,
                    building: !stopped,
                    ..live(4, 2)
                };
                assert_eq!(checkpoint(tenant).await?, failed, "{tenant}");
                assert_eq!(rows(tenant).await?, all(4, 1), "{tenant}: no event commits");
                assert_eq!(
                    last_error(tenant).await?.unwrap(),
                    format!(
                        "the first round of the replay failed, so the tables stay as they were: \
                         {text}"
                    )
                );
                assert_eq!(
                    run("daily", tenant, LIMITS).await?,
                    ran(0, end),
                    "no attempt before its time"
                );
                time_passes(tenant).await?;
            }
            let of = format!("the tenant `{tenant}` at the event after position 0, after 10");
            assert_eq!(reports(&["`daily` stopped", &of, text]), 1);
            assert_eq!(reports(&["may have committed", &format!("`{tenant}`")]), 0);

            restart("daily", tenant).await?;
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(4, Ended::Done));
            assert!(is_replayed(tenant, 4).await?);
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_builder_tries_a_failed_replay_of_a_tenant_without_traffic_again() {
    deployed("replay_retries", async |app| {
        old("retries", 2, Some(1)).await?;
        fail("retries", Fault::Event(2), 1);
        poller(&app, |_| {}).await;
        slot_until(&app, "the replay fails", async || {
            Ok(checkpoint("retries").await?.attempts == 1)
        })
        .await;
        time_passes("retries").await?;
        slot_until(&app, "the next attempt replays", async || {
            is_replayed("retries", 2).await
        })
        .await;
        assert_eq!(signals("retries").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_clear_that_runs_too_long_is_stopped_and_counts_and_the_old_rows_stay() {
    deployed("replay_slow", async |app| {
        old("slow", 2, Some(1)).await?;
        fail("slow", Fault::ClearHangs, 1);
        poller(&app, |times| times.cancel = Duration::from_millis(300)).await;
        slot_until(&app, "the clear is stopped", async || {
            Ok(checkpoint("slow").await?.attempts == 1)
        })
        .await;
        assert_eq!(rows("slow").await?, all(2, 1));
        let error = last_error("slow").await?.unwrap();
        assert!(
            error.ends_with(
                "the round ran 20 s, and Sourcery stopped it: the handler, or `clear`, runs too \
                 long for one round; make it faster, or split its work"
            ),
            "{error}"
        );
        time_passes("slow").await?;
        slot_until(&app, "the next attempt", async || {
            is_replayed("slow", 2).await
        })
        .await;
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_program_that_went_back_goes_on_from_its_old_rows_whatever_the_newer_one_failed() {
    deployed("replay_back", async |_| {
        old("back", 2, Some(3)).await?;
        let stop = values! {
            attempts: 10_i32,
            stopped: true,
            next_attempt_at: i64::MAX,
            failed_revision: 4_i32,
        };
        set("back", stop).await?;
        append("back", 1).await?;
        position("back", LIMITS).await?;
        fail("back", Fault::Event(3), 1);
        assert_eq!(run("daily", "back", LIMITS).await?, ran(0, Ended::Waits));
        assert_eq!(
            checkpoint("back").await?,
            Checkpoint {
                attempts: 1,
                ..live(2, 3)
            }
        );
        assert_eq!(
            run("daily", "back", LIMITS).await?,
            ran(0, Ended::Waits),
            "the failure is its own now"
        );
        time_passes("back").await?;
        assert_eq!(run("daily", "back", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(checkpoint("back").await?, live(3, 3));
        assert_eq!(rows("back").await?, [(1, 1), (2, 1), (3, 3)]);

        db::table("sourcery_positions")
            .filter(col("tenant_id").eq("back") & col("position").eq(3_i64))
            .delete()
            .await?;
        set(
            "back",
            values! { attempts: 7_i32, stopped: true, failed_revision: 4_i32 },
        )
        .await?;
        for _ in 0..2 {
            assert_eq!(run("daily", "back", LIMITS).await?, ran(0, Ended::Stopped));
        }
        let stopped = Checkpoint {
            stopped: true,
            ..live(3, 3)
        };
        assert_eq!(checkpoint("back").await?, stopped);
        assert_eq!(reports(&["holds another event", "`back`"]), 1);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_checkpoint_of_a_newer_program_is_left_alone_reported_and_visited_again_later() {
    deployed("replay_newer", async |app| {
        old("newer", 2, Some(4)).await?;
        set("newer", values! { attempts: 3_i32, stopped: true }).await?;
        let before = checkpoint("newer").await?;
        append("newer", 1).await?;
        let poller = poller(&app, |_| {}).await;
        slot_until(&app, "a visit", async || {
            Ok(signals("newer").await? == [(true, 0)])
        })
        .await;
        assert_eq!(checkpoint("newer").await?, before);
        assert_eq!(rows("newer").await?, all(2, 1));
        poller.watch_parts_at(Instant::now());
        let report = [
            "`daily` found a checkpoint of a newer version of the program",
            "1 round of 1 tenant, as `newer` after position 2",
        ];
        assert_eq!(reports(&report), 1);

        let error =
            redhaven_tenant_contract::enter(scope("newer"), redhaven_sourcery::testing::project())
                .await
                .expect_err("a test never passes over it");
        assert!(
            error.to_string().contains("`daily` has a higher revision"),
            "{error}"
        );

        old("asked", 2, Some(3)).await?;
        db::table("sourcery_checkpoints")
            .filter(col("tenant_id").eq("asked") & col("projector").eq("plain"))
            .update(values! { revision: 0_i32 })
            .await?;
        assert_eq!(
            run("plain", "asked", LIMITS).await?,
            ran(0, Ended::NewerRevision),
            "a program without `clear` can't run the replay that another one asked for"
        );
        Ok(())
    })
    .await;
}

/// Runs `work` before the second transaction that this thread starts from now on, on a thread of its
/// own, with an application of its own.
fn before_the_second_transaction<W: Future<Output = laravel::Result<()>>>(
    deployment: &'static Deployment,
    work: impl FnOnce() -> W + Clone + Send + Sync + 'static,
) {
    let thread = std::thread::current().id();
    let started = Mutex::new(0);
    db::manager().before_starting_transaction(move |_, _| {
        if std::thread::current().id() != thread {
            return Ok(());
        }
        let mut started = started.lock().unwrap();
        *started += 1;
        if *started == 2 {
            let work = work.clone();
            let other = std::thread::spawn(move || {
                laravel::testing::__run(async move {
                    app(deployment).scope(async || work().await).await
                })
            });
            other.join().unwrap().unwrap();
        }
        Ok(())
    });
}

#[laravel::test]
async fn a_failure_of_a_replay_that_another_run_ended_since_is_never_recorded() {
    static DEPLOYMENT: std::sync::LazyLock<Deployment> =
        std::sync::LazyLock::new(|| Deployment::new("replay_overtaken"));
    let deployment: &'static Deployment = &DEPLOYMENT;
    deployed_on(deployment, async |_| {
        for (tenant, fault) in [
            ("overtaken", Fault::Event(2)),
            ("overtaken_clear", Fault::Clear),
        ] {
            old(tenant, 2, Some(1)).await?;
            fail(tenant, fault, 1);
            before_the_second_transaction(deployment, move || async move {
                assert_eq!(run("daily", tenant, LIMITS).await?, ran(2, Ended::Done));
                Ok(())
            });
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(0, Ended::Held));
            assert!(
                is_replayed(tenant, 2).await?,
                "the position is the same, and the failure isn't of the new revision's tables"
            );
            let of = format!("`{tenant}`");
            assert_eq!(reports(&["may have committed", &of]), 0, "{tenant}");
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_failure_whose_checkpoint_a_newer_program_replayed_since_is_never_recorded() {
    static DEPLOYMENT: std::sync::LazyLock<Deployment> =
        std::sync::LazyLock::new(|| Deployment::new("replay_deployed"));
    let deployment: &'static Deployment = &DEPLOYMENT;
    deployed_on(deployment, async |_| {
        old("deployed", 2, Some(3)).await?;
        append("deployed", 1).await?;
        position("deployed", LIMITS).await?;
        fail("deployed", Fault::Event(3), 1);
        before_the_second_transaction(deployment, async || {
            set("deployed", values! { revision: 4_i32 }).await
        });
        assert_eq!(run("daily", "deployed", LIMITS).await?, ran(0, Ended::Held));
        assert_eq!(checkpoint("deployed").await?, live(2, 4));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_replay_asked_for_between_a_failure_and_its_next_round_starts_with_a_whole_first_round() {
    static DEPLOYMENT: std::sync::LazyLock<Deployment> =
        std::sync::LazyLock::new(|| Deployment::new("replay_between"));
    let deployment: &'static Deployment = &DEPLOYMENT;
    deployed_on(deployment, async |_| {
        old("between", 4, Some(3)).await?;
        db::table("daily").delete().await?;
        let start = values! { position: 0_i64, event_id: None::<laravel::str::Uuid> };
        set("between", start).await?;
        fail("between", Fault::Event(3), 1);
        before_the_second_transaction(deployment, async || {
            assert!(replay("daily", "between").await?);
            Ok(())
        });
        assert_eq!(run("daily", "between", LIMITS).await?, ran(0, Ended::Held));
        assert_eq!(rows("between").await?, []);
        assert_eq!(run("daily", "between", LIMITS).await?, ran(4, Ended::Done));
        assert!(is_replayed("between", 4).await?);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_first_round_that_committed_and_returned_an_error_is_reported_and_never_runs_again() {
    deployed("replay_committed", async |_| {
        old("committed", 3, Some(1)).await?;
        fail("committed", Fault::Commit, 1);
        assert_eq!(
            run("daily", "committed", LIMITS).await?,
            ran(0, Ended::Held)
        );
        assert!(is_replayed("committed", 3).await?);
        let report = ["may have committed", "`committed` after position 0"];
        assert_eq!(reports(&report), 1);
        assert_eq!(
            run("daily", "committed", LIMITS).await?,
            ran(0, Ended::Done)
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_first_round_whose_move_fails_after_each_event_commits_none_of_them() {
    deployed("replay_move", async |_| {
        let base = common::unique_violation().await;
        for (tenant, kind, end) in [
            ("counts", ErrorKind::Other, Ended::Waits),
            ("deadlock", ErrorKind::Deadlock, Ended::Busy),
        ] {
            old(tenant, 3, Some(1)).await?;
            let number = (kind == ErrorKind::Deadlock).then_some(1213);
            let next = Mutex::new(Some(server_error(&base, kind, number)));
            db::manager().before_executing(move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if !sql.starts_with("update sourcery_checkpoints") {
                    return Ok(());
                }
                next.lock().unwrap().take().map_or(Ok(()), Err)
            });
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(0, end));
            assert_eq!(rows(tenant).await?, all(3, 1), "{tenant}");
            let attempts = i32::from(end == Ended::Waits);
            let failed = Checkpoint {
                attempts,
                building: end == Ended::Waits,
                ..live(3, 1)
            };
            assert_eq!(checkpoint(tenant).await?, failed);
            time_passes(tenant).await?;
            assert_eq!(run("daily", tenant, LIMITS).await?, ran(3, Ended::Done));
            assert!(is_replayed(tenant, 3).await?);
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_visit_replays_a_small_tenant_and_puts_a_large_one_on_the_list_of_the_builder() {
    deployed("replay_visit", async |app| {
        for (tenant, events) in [("small", 199), ("large", 200)] {
            old(tenant, events, Some(3)).await?;
        }
        poller(&app, |_| {}).await;
        for _ in 0..3 {
            slot(&app, 0).await;
        }
        for (tenant, last) in [("small", 200), ("large", 201)] {
            let stop = values! {
                revision: 2_i32,
                attempts: 10_i32,
                stopped: true,
                failed_revision: 2_i32,
            };
            set(tenant, stop).await?;
            append(tenant, 1).await?;
            slot_until(&app, "a visit", async || {
                Ok(signals(tenant).await?.is_empty())
            })
            .await;
            slot_until(&app, "the replay", async || is_replayed(tenant, last).await).await;
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_first_round_that_its_time_cut_short_commits_its_events_and_builds_on() {
    deployed("replay_cut", async |app| {
        old("cut", 3, Some(1)).await?;
        let sizes = Arc::new(Mutex::new(Vec::new()));
        db::listen({
            let sizes = Arc::clone(&sizes);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if sql.starts_with("delete from daily") {
                    sizes.lock().unwrap().push(());
                }
            }
        });
        poller(&app, |times| times.batch = Duration::ZERO).await;
        slot_until(&app, "the replay", async || is_replayed("cut", 3).await).await;
        assert_eq!(sizes.lock().unwrap().len(), 1, "it clears once");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_tenant_without_an_event_is_cleared_and_a_test_replays_too() {
    deployed("replay_test", async |_| {
        db::table("sourcery_checkpoints")
            .insert(values! {
                tenant_id: "empty",
                projector: "daily",
                position: 1_i64,
                event_id: laravel::str::uuid(),
                attempts: 0_i32,
                stopped: false,
            })
            .await?;
        db::table("daily")
            .insert(values! { tenant_id: "empty", position: 1_i64, revision: 1_i32 })
            .await?;
        assert_eq!(run("daily", "empty", LIMITS).await?, ran(0, Ended::Done));
        assert!(is_replayed("empty", 0).await?);
        let event: Option<Option<laravel::str::Uuid>> = db::table("sourcery_checkpoints")
            .select(["event_id"])
            .filter(col("tenant_id").eq("empty"))
            .first()
            .await?;
        assert_eq!(event, Some(None));

        append("new", 2).await?;
        position("new", LIMITS).await?;
        let statements = common::statements();
        assert_eq!(run("daily", "new", LIMITS).await?, ran(2, Ended::Done));
        assert!(is_replayed("new", 2).await?);
        let sent = statements.lock().unwrap().join("\n").to_lowercase();
        assert!(
            !sent.contains("delete"),
            "a new tenant has no old rows: {sent}"
        );

        old("test", 250, Some(1)).await?;
        let project = || {
            redhaven_tenant_contract::enter(scope("test"), redhaven_sourcery::testing::project())
        };
        fail("test", Fault::Event(2), 10);
        for attempts in 1..=11 {
            let error = project().await.expect_err("the handler fails").to_string();
            let expected = if attempts == 11 {
                "at the event after position 0, after 10 attempts"
            } else {
                "the test fails the event"
            };
            assert!(error.contains(expected), "{attempts}: {error}");
        }
        restart("daily", "test").await?;
        project().await?;
        assert!(is_replayed("test", 250).await?);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_replay_asked_for_during_a_round_or_a_build_starts_from_the_first_event() {
    deployed("replay_again", async |_| {
        old("again", 250, Some(3)).await?;
        assert!(replay("daily", "again").await?);
        let marked = Checkpoint {
            building: true,
            ..live(250, 0)
        };
        assert_eq!(checkpoint("again").await?, marked);
        assert_eq!(rows("again").await?, all(250, 1), "the old rows stay");
        run("daily", "again", one_round()).await?;
        assert_eq!(checkpoint("again").await?.position, 200);
        assert!(replay("daily", "again").await?);
        assert_eq!(
            run_to_the_end("daily", "again").await?,
            ran(250, Ended::Done),
            "it starts over in the middle of a build"
        );
        assert!(is_replayed("again", 250).await?);
        if driver() == Driver::Sqlite {
            return Ok(());
        }

        append("again", 1).await?;
        position("again", LIMITS).await?;
        let gate = gate_at("again", 251);
        let mut round = laravel::task::spawn(run("daily", "again", LIMITS));
        signalled(&gate.entered, &mut round).await;
        let asked = laravel::task::spawn(replay("daily", "again"));
        common::deployment::lock_waits(1).await?;
        gate.release.notify_one();
        assert_eq!(round.await??, ran(1, Ended::Done));
        assert!(bounded("the replay", "the round holds the checkpoint", asked).await??);
        assert_eq!(checkpoint("again").await?.revision, Some(0));
        assert_eq!(
            run_to_the_end("daily", "again").await?,
            ran(251, Ended::Done)
        );
        assert!(is_replayed("again", 251).await?);
        Ok(())
    })
    .await;
}

/// Runs `sourcery:replay daily`, which reads page after page of the tenants.
async fn replay_each(app: &Application) -> TestCommandResult {
    let command = async { app.command("sourcery:replay daily").await };
    bounded(
        "`sourcery:replay daily`",
        "the read of the tenants begins again after its last page",
        command,
    )
    .await
}

#[laravel::test]
async fn sourcery_replay_asks_for_a_replay_of_one_tenant_or_of_each_and_the_builder_runs_it() {
    deployed("replay_command", async |app| {
        for tenant in ["", "acme", "globex", "held"] {
            old(tenant, 2, Some(3)).await?;
        }
        let stop = values! { attempts: 10_i32, stopped: true };
        set("acme", stop).await?;
        poller(&app, |_| {}).await;
        for _ in 0..3 {
            slot(&app, 0).await;
        }
        let revisions = async || -> laravel::Result<Vec<Option<i32>>> {
            let mut found = Vec::new();
            for tenant in ["", "acme", "globex", "held"] {
                found.push(checkpoint(tenant).await?.revision);
            }
            Ok(found)
        };

        app.command("sourcery:replay daily --tenant=acme")
            .await
            .assert_successful()
            .assert_output_contains("Asked for a replay of `daily` for 1 tenants");
        assert_eq!(revisions().await?, [Some(3), Some(0), Some(3), Some(3)]);
        slot_until(&app, "the replay", async || is_replayed("acme", 2).await).await;
        app.command("sourcery:replay daily --tenant=")
            .await
            .assert_successful();
        assert_eq!(revisions().await?, [Some(0), Some(3), Some(3), Some(3)]);

        HELD.lock().unwrap().push("held".into());
        replay_each(&app)
            .await
            .assert_failed()
            .assert_error_output_contains(
                "asked for a replay of `daily` for 3 tenants, and the tenancy package couldn't run \
                 work in 1 more now; run `sourcery:replay daily --tenant=held`",
            );
        assert_eq!(revisions().await?, [Some(0), Some(0), Some(0), Some(3)]);
        app.command("sourcery:replay daily --tenant=held")
            .await
            .assert_failed()
            .assert_error_output_contains("couldn't run work in the tenant `held` now");
        HELD.lock().unwrap().retain(|held| held != "held");
        replay_each(&app)
            .await
            .assert_successful()
            .assert_output_contains("Asked for a replay of `daily` for 4 tenants");
        slot_until(&app, "each replay", async || {
            Ok(is_replayed("", 2).await?
                && is_replayed("acme", 2).await?
                && is_replayed("globex", 2).await?
                && is_replayed("held", 2).await?)
        })
        .await;
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn sourcery_replay_names_what_it_cant_replay_and_passes_over_a_tenant_that_is_gone() {
    deployed("replay_refused", async |app| {
        old("there", 1, Some(3)).await?;
        for (command, error) in [
            (
                "daily --tenant=gone",
                "the tenancy package has no tenant `gone`",
            ),
            (
                "daily --tenant=typo",
                "`daily` has no checkpoint for the tenant `typo`",
            ),
            ("plain", "the projector `plain` has no `clear`"),
            (
                "unknown",
                "no projector and no reactor of the program has the stored name `unknown`",
            ),
        ] {
            app.command(&format!("sourcery:replay {command}"))
                .await
                .assert_failed()
                .assert_error_output_contains(error);
        }
        assert_eq!(checkpoint("there").await?, live(1, 3));

        for tenant in ["deleted", "gone"] {
            db::table("sourcery_checkpoints")
                .insert(values! {
                    tenant_id: tenant,
                    projector: "daily",
                    position: 1_i64,
                    attempts: 0_i32,
                    stopped: false,
                    revision: 3_i32,
                })
                .await?;
        }
        replay_each(&app)
            .await
            .assert_successful()
            .assert_output_contains("for 1 tenants");
        assert_eq!(checkpoint("deleted").await?, live(1, 3));
        app.command("sourcery:replay daily --tenant=deleted")
            .await
            .assert_failed()
            .assert_error_output_contains("has no tenant `deleted`");
        db::table("sourcery_checkpoints")
            .filter(col("tenant_id").eq("deleted"))
            .update(values! { tenant_id: "deleting" })
            .await?;
        replay_each(&app)
            .await
            .assert_failed()
            .assert_error_output_contains("run `sourcery:replay daily --tenant=deleting`");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn sourcery_erase_needs_a_tenant_that_the_tenancy_package_has() {
    deployed("erase_command", async |app| {
        let people = async || -> laravel::Result<Vec<(String, String)>> {
            db::table("sourcery_people")
                .select(["tenant_id", "person"])
                .filter(col("erased_at").is_not_null())
                .order_by("tenant_id")
                .get()
                .await
        };
        let erase = async |arguments: &str| {
            let command = format!("sourcery:erase {arguments}");
            let run = async { app.command(&command).await };
            bounded(&command, "a batch of the erasure comes again", run).await
        };
        HELD.lock().unwrap().push("held_person".into());
        for (command, error) in [
            (
                "42",
                "name the tenant, as in `sourcery:erase 42 --tenant=acme`",
            ),
            (
                "42 --tenant=gone",
                "the tenancy package has no tenant `gone`",
            ),
            (
                "42 --tenant=held_person",
                "couldn't run work in the tenant `held_person` now; run `sourcery:erase 42 \
                 --tenant=held_person` again",
            ),
            (
                "42 --tenant=deleting",
                "is being deleted or created; the erasure of the person stopped before its end",
            ),
        ] {
            erase(command)
                .await
                .assert_failed()
                .assert_error_output_contains(error);
        }
        assert_eq!(people().await?, []);

        HELD.lock().unwrap().retain(|held| held != "held_person");
        for tenant in ["", "held_person"] {
            erase(&format!("42 --tenant={tenant}"))
                .await
                .assert_successful();
        }
        let closed = ["", "held_person"].map(|tenant| (tenant.to_owned(), "42".to_owned()));
        assert_eq!(people().await?, closed);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn sourcery_replay_goes_on_after_a_full_page_of_tenants() {
    deployed("replay_pages", async |app| {
        let tenants: Vec<_> = (0..501)
            .map(|n| {
                values! {
                    tenant_id: format!("t{n:03}"),
                    projector: "daily",
                    position: 1_i64,
                    attempts: 0_i32,
                    stopped: false,
                    revision: 3_i32,
                }
            })
            .collect();
        db::table("sourcery_checkpoints").insert(tenants).await?;
        replay_each(&app)
            .await
            .assert_successful()
            .assert_output_contains("for 501 tenants");
        let asked = db::table("sourcery_checkpoints")
            .filter(col("revision").eq(0_i32))
            .count()
            .await?;
        assert_eq!(asked, 501);
        Ok(())
    })
    .await;
}
