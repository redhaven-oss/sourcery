//! The build of a projector on a history that is there already: the builder of the poller, and the
//! visits beside it. Each test has a database of its own, as in `tests/poller.rs`, and most give
//! their poller no pause between two cycles. The tenancy package is the test's own: it runs the
//! work of each tenant in its scope, except as `REFUSED` says.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver, signalled};
use common::scoped::{position, restart, run, scope, start_over};
use common::{
    Order, OrderError, OrderPlaced, OrderShipped, Places, Plan, PlanPlaced, bounded, slot,
};
use laravel::db::{self, Driver, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{End, Ended, LIMITS, Poller, Ran, Times};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy, Work};
use tokio::sync::Notify;

const HOUR: Duration = Duration::from_hours(1);

/// What the package does for a tenant, and how many more times.
static REFUSED: Mutex<Vec<(String, Refusal, u32)>> = Mutex::new(Vec::new());

#[derive(Clone, Copy, PartialEq)]
enum Refusal {
    Later,
    Fails,
}

fn refuse(tenant: &str, refusal: Refusal, times: u32) {
    let mut refused = REFUSED.lock().unwrap();
    refused.push((tenant.to_owned(), refusal, times));
}

fn refusal(tenant: &str) -> Option<Refusal> {
    let mut refused = REFUSED.lock().unwrap();
    let (_, refusal, times) = refused
        .iter_mut()
        .find(|(of, _, times)| of == tenant && *times > 0)?;
    *times -= 1;
    Some(*refusal)
}

fn run_in(current: Current, work: Work) -> Reaching {
    let tenant = match &current {
        Current::Tenant(id) => id.to_string(),
        _ => String::new(),
    };
    Box::pin(async move {
        if tenant.starts_with("gone") {
            return Ok(Reach::Gone);
        }
        match refusal(&tenant) {
            Some(Refusal::Later) => Ok(Reach::Later),
            Some(Refusal::Fails) => Err("the package broke".into()),
            None => {
                redhaven_tenant_contract::enter(current, work).await;
                Ok(Reach::Yes)
            }
        }
    })
}

fn hold() -> Reaching {
    Box::pin(async { Ok(Reach::Yes) })
}

fn connection() -> Option<String> {
    None
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("builds").visits(run_in, hold, connection, list));

#[derive(EventSet, Debug)]
enum History {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
    Plan(PlanPlaced),
}

/// Writes a row of `built` for each event, with whether the checkpoint was building then.
#[projector(name = "builds")]
async fn builds(_: History, recorded: &Recorded) -> laravel::Result<()> {
    let tenant = recorded.tenant.as_str();
    gate(tenant, recorded.position).await;
    if tenant.starts_with("slow") {
        laravel::task::sleep(Duration::from_millis(20)).await;
    }
    db::table("built")
        .insert(values! {
            tenant_id: tenant,
            position: recorded.position,
            building: building_since(tenant).await?.is_some(),
        })
        .await?;
    if FAILING.lock().unwrap().iter().any(|of| of == tenant) {
        return Err(laravel::Error::msg("the test fails the event"));
    }
    Ok(())
}

/// The tenants whose events the handler fails on.
static FAILING: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// A handler held open at an event, inside its round, until the test releases it.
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

/// An application with `slots` slots, which keeps each error that Sourcery reports.
fn app(deployment: &Deployment, slots: usize) -> Application {
    deployment
        .configure()
        .with_env("SOURCERY_VISITS", slots.to_string())
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

/// Runs `test` with an application of 4 slots, on a new database with the table of the handler.
async fn deployed(name: &'static str, test: impl AsyncFnOnce(Application) -> laravel::Result<()>) {
    deployed_with(name, 4, test).await;
}

async fn deployed_with(
    name: &'static str,
    slots: usize,
    test: impl AsyncFnOnce(Application) -> laravel::Result<()>,
) {
    let deployment = Deployment::new(name);
    let app = app(&deployment, slots);
    deployment
        .run(app.clone(), async || {
            db::default_connection()?
                .query(
                    "CREATE TABLE built (tenant_id VARCHAR(63) NOT NULL, position BIGINT NOT \
                     NULL, building BOOLEAN NOT NULL)",
                )
                .statement()
                .await?;
            test(app).await
        })
        .await;
}

/// The poller of `app`, with the lease and the times of `change`.
async fn poller(app: &Application, change: impl FnOnce(&mut Times)) -> Poller {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller.use_times(change);
    let now = Instant::now();
    poller.lease_at(now, Duration::ZERO).await.unwrap();
    assert!(poller.holds());
    poller
}

fn without_a_pause(times: &mut Times) {
    times.pause = Duration::ZERO;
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

/// Gives each event of `tenant` its position, in 10 steps at most: on a slow machine, a step stops
/// after one full round. Returns how many events got one.
async fn step_to_the_end(tenant: &str) -> laravel::Result<u64> {
    let mut events = 0;
    for _ in 0..10 {
        let positioned = position(tenant, LIMITS).await?;
        events += positioned.events;
        match positioned.end {
            End::Done => return Ok(events),
            End::Limits => {}
            end => panic!("no other transaction runs: {end:?}"),
        }
    }
    panic!("10 steps end the order of `{tenant}`, and {events} events got positions");
}

/// Runs `builds` for `tenant` until a run ends for another reason than its limits, 10 runs at
/// most: on a slow machine, a run stops after one full round. Returns the events of all the runs,
/// and the last end.
async fn run_to_the_end(tenant: &str) -> laravel::Result<Ran> {
    let mut events = 0;
    for _ in 0..10 {
        let ran = run("builds", tenant, LIMITS).await?;
        events += ran.events;
        if ran.end != Ended::Limits {
            return Ok(Ran { events, ..ran });
        }
    }
    panic!("10 runs end the build of `{tenant}`, and they handled {events} events");
}

/// Appends `events` events of `tenant`, gives each its position, and drops the tenant's signals:
/// a tenant with a history and no traffic.
async fn history(tenant: &str, events: u64) -> laravel::Result<()> {
    append(tenant, events).await?;
    assert_eq!(step_to_the_end(tenant).await?, events);
    db::table("sourcery_signals")
        .filter(col("tenant_id").eq(tenant))
        .delete()
        .await?;
    Ok(())
}

async fn building_since(tenant: &str) -> laravel::Result<Option<i64>> {
    let since: Option<Option<i64>> = db::table("sourcery_checkpoints")
        .select(["building_since"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("builds"))
        .first()
        .await?;
    Ok(since.flatten())
}

/// The checkpoint of `tenant`: its position, its attempts, whether it is stopped, and whether it is
/// building.
async fn checkpoint(tenant: &str) -> laravel::Result<Option<(i64, i32, bool, bool)>> {
    let row: Option<(i64, i32, bool)> = db::table("sourcery_checkpoints")
        .select(["position", "attempts", "stopped"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("builds"))
        .first()
        .await?;
    let building = building_since(tenant).await?.is_some();
    Ok(row.map(|(position, attempts, stopped)| (position, attempts, stopped, building)))
}

async fn is_live_at(tenant: &str, position: i64) -> laravel::Result<bool> {
    Ok(checkpoint(tenant).await? == Some((position, 0, false, false)))
}

/// Each event that the handler handled for `tenant`: its position, and whether the checkpoint was
/// building.
async fn built(tenant: &str) -> laravel::Result<Vec<(i64, bool)>> {
    db::table("built")
        .select(["position", "building"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("position")
        .get()
        .await
}

fn all(positions: impl IntoIterator<Item = i64>, building: bool) -> Vec<(i64, bool)> {
    positions
        .into_iter()
        .map(|position| (position, building))
        .collect()
}

async fn signals(tenant: &str) -> laravel::Result<u64> {
    db::table("sourcery_signals")
        .filter(col("tenant_id").eq(tenant))
        .count()
        .await
}

/// Inserts a building checkpoint of `projector` at position 0, with the head of its tenant at
/// `head`.
async fn insert(since: i64, tenant: &str, projector: &str, head: i64) -> laravel::Result<()> {
    db::table("sourcery_heads")
        .insert_or_ignore(values! { tenant_id: tenant, position: head })
        .await?;
    db::table("sourcery_checkpoints")
        .insert(values! {
            tenant_id: tenant,
            projector: projector,
            position: 0_i64,
            attempts: 0_i32,
            stopped: false,
            building_since: since,
        })
        .await?;
    Ok(())
}

#[laravel::test]
async fn a_visit_leaves_a_long_history_to_the_builder_which_handles_each_event_once_in_order() {
    deployed("build_long", async |app| {
        append("long", 450).await?;
        poller(&app, without_a_pause).await;
        let statements = common::statements();
        slot(&app, 0).await;
        let rounds = statements
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.contains("event_id") && sql.contains("next_attempt_at"))
            .count();
        assert_eq!(rounds, 1, "it runs no round on the checkpoint it created");
        assert_eq!(
            checkpoint("long").await?,
            Some((0, 0, false, true)),
            "the visit gave the events their positions, and created the checkpoint as building"
        );
        assert_eq!(built("long").await?, []);
        assert_eq!(signals("long").await?, 0, "it asks for no next visit");

        slot_until(&app, "the builder builds it", async || {
            is_live_at("long", 450).await
        })
        .await;
        assert_eq!(built("long").await?, all(1..=450, true));
        assert_eq!(signals("long").await?, 0);

        append("long", 1).await?;
        slot_until(&app, "a visit goes on", async || {
            is_live_at("long", 451).await
        })
        .await;
        assert_eq!(built("long").await?.last(), Some(&(451, false)));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_scan_finds_each_tenant_without_traffic_and_the_events_of_no_tenant() {
    deployed("build_scan", async |app| {
        for (tenant, events) in [("", 2), ("few", 3), ("full", 400)] {
            history(tenant, events).await?;
        }
        poller(&app, without_a_pause).await;
        slot_until(&app, "each history is built", async || {
            Ok(is_live_at("", 2).await?
                && is_live_at("few", 3).await?
                && is_live_at("full", 400).await?)
        })
        .await;
        assert_eq!(built("").await?, all(1..=2, true));
        assert_eq!(built("few").await?, all(1..=3, true));
        assert_eq!(
            built("full").await?,
            all(1..=400, true),
            "a round that reads as many events as its limit doesn't end the build"
        );
        for tenant in ["", "few", "full"] {
            assert_eq!(signals(tenant).await?, 0);
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_visit_runs_a_building_checkpoint_200_events_behind_and_leaves_one_201_behind() {
    deployed("build_behind", async |app| {
        poller(&app, |_| {}).await;
        for (tenant, more) in [("near", 199), ("far", 200)] {
            append(tenant, 1).await?;
            slot_until(&app, "a visit runs", async || is_live_at(tenant, 1).await).await;
            db::table("built").delete().await?;
            start_over("builds", tenant).await?;
            append(tenant, more).await?;
            slot(&app, 0).await;
            assert_eq!(signals(tenant).await?, 0);
        }
        assert_eq!(checkpoint("near").await?, Some((200, 0, false, false)));
        assert_eq!(checkpoint("far").await?, Some((0, 0, false, true)));
        assert_eq!(built("far").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_round_that_its_time_cut_short_leaves_the_checkpoint_building() {
    deployed("build_cut", async |app| {
        history("slow", 5).await?;
        poller(&app, |times| {
            without_a_pause(times);
            times.batch = Duration::ZERO;
        })
        .await;
        slot_until(&app, "the build ends", async || is_live_at("slow", 5).await).await;
        assert_eq!(built("slow").await?, all(1..=5, true));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_run_builds_to_the_end_and_a_restart_moves_only_a_building_checkpoint_to_the_end_of_the_list()
 {
    deployed("build_run", async |_| {
        history("runs", 250).await?;
        let whole = Ran {
            events: 250,
            end: Ended::Done,
        };
        assert_eq!(run_to_the_end("runs").await?, whole);
        restart("builds", "runs").await?;
        assert_eq!(building_since("runs").await?, None);

        start_over("builds", "runs").await?;
        assert!(building_since("runs").await? > Some(1_700_000_000_000));
        db::table("sourcery_checkpoints")
            .update(values! { building_since: 5_i64 })
            .await?;
        restart("builds", "runs").await?;
        assert!(building_since("runs").await? > Some(1_700_000_000_000));
        assert_eq!(run_to_the_end("runs").await?, whole);
        assert!(is_live_at("runs", 250).await?);

        start_over("builds", "runs").await?;
        let project = redhaven_sourcery::testing::project();
        redhaven_tenant_contract::enter(scope("runs"), project).await?;
        assert!(is_live_at("runs", 250).await?, "a test has no builder");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_build_that_ends_without_an_event_ends_no_build_of_another_tenant_or_projector() {
    deployed("build_ends_alone", async |_| {
        for (tenant, projector) in [("ends", "builds"), ("ends", "other"), ("other", "builds")] {
            insert(5, tenant, projector, 0).await?;
        }
        assert_eq!(run("builds", "ends", LIMITS).await?.events, 0);
        assert!(is_live_at("ends", 0).await?);
        let building = db::table("sourcery_checkpoints")
            .filter(col("building_since").eq(5_i64))
            .count()
            .await?;
        assert_eq!(building, 2, "the others build on");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_builder_leaves_a_checkpoint_that_went_live_since_it_read_the_list() {
    deployed("build_went_live", async |app| {
        for tenant in ["a", "b"] {
            history(tenant, 3).await?;
        }
        poller(&app, without_a_pause).await;
        slot(&app, 0).await;
        assert!(is_live_at("a", 3).await?);
        assert_eq!(checkpoint("b").await?, None, "its visit is the next");
        run("builds", "b", LIMITS).await?;
        history("b", 1).await?;
        slot(&app, 0).await;
        assert!(is_live_at("b", 3).await?);
        assert_eq!(built("b").await?, all(1..=3, false));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_event_appended_during_the_last_round_of_a_build_is_handled_once_by_a_visit() {
    deployed("build_race", async |app| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        history("race", 3).await?;
        poller(&app, without_a_pause).await;
        let gate = gate_at("race", 3);
        let ticks = app.clone();
        let mut build = laravel::task::spawn(async move { slot(&ticks, 0).await });
        signalled(&gate.entered, &mut build).await;
        append("race", 1).await?;
        slot(&app, 1).await;
        assert_eq!(built("race").await?, [], "the build holds the checkpoint");
        assert_eq!(signals("race").await?, 1, "the visit asks for one soon");

        gate.release.notify_one();
        bounded("the build", "its round never ends", build).await?;
        assert!(
            is_live_at("race", 3).await?,
            "the round read before the append"
        );
        db::table("sourcery_signals")
            .update(values! { not_before: 0_i64 })
            .await?;
        slot_until(&app, "a visit goes on", async || {
            is_live_at("race", 4).await
        })
        .await;
        let positions: Vec<i64> = built("race").await?.into_iter().map(|row| row.0).collect();
        assert_eq!(positions, [1, 2, 3, 4]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_failing_handler_stops_its_build_after_10_attempts_and_a_restart_brings_it_back() {
    deployed("build_fails", async |app| {
        history("fails", 2).await?;
        FAILING.lock().unwrap().push("fails".into());
        let poller = poller(&app, without_a_pause).await;
        for attempts in 1..=10 {
            slot(&app, 0).await;
            let stopped = attempts == 10;
            let expected = Some((0, attempts, stopped, true));
            assert_eq!(checkpoint("fails").await?, expected);
            if attempts == 1 {
                slot(&app, 0).await;
                assert_eq!(checkpoint("fails").await?, expected, "it waits");
            }
            db::table("sourcery_checkpoints")
                .update(values! { next_attempt_at: None::<i64> })
                .await?;
        }
        assert_eq!(signals("fails").await?, 0);
        assert_eq!(
            reports(&["part of the visit", "`fails`"]),
            0,
            "the checkpoint counts the attempts, and the builder none"
        );

        let statements = common::statements();
        slot(&app, 0).await;
        let sent = statements.lock().unwrap().join("\n");
        assert!(!sent.contains("event_id"), "it left the list: {sent}");

        FAILING.lock().unwrap().retain(|of| of != "fails");
        restart("builds", "fails").await?;
        assert!(poller.holds());
        slot_until(&app, "the build goes on", async || {
            is_live_at("fails", 2).await
        })
        .await;
        assert_eq!(built("fails").await?, all(1..=2, true));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_tenant_that_the_scan_couldnt_reach_is_found_by_the_next_scan() {
    deployed("build_later", async |app| {
        history("later", 2).await?;
        refuse("later", Refusal::Later, 1);
        poller(&app, without_a_pause).await;
        slot(&app, 0).await;
        assert_eq!(checkpoint("later").await?, None);
        slot_until(&app, "the next scan finds it", async || {
            is_live_at("later", 2).await
        })
        .await;
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_failing_visit_of_the_builder_is_reported_at_the_5th_attempt_and_a_success_ends_the_count()
 {
    deployed("build_broken", async |app| {
        history("broken", 2).await?;
        refuse("broken", Refusal::Fails, 5);
        poller(&app, without_a_pause).await;
        for _ in 1..=4 {
            slot(&app, 0).await;
        }
        assert_eq!(reports(&["`broken`"]), 0);
        slot(&app, 0).await;
        assert_eq!(reports(&["`broken`", "the package broke"]), 1);
        assert_eq!(signals("broken").await?, 0);

        slot_until(&app, "the package works again", async || {
            is_live_at("broken", 2).await
        })
        .await;
        refuse("broken", Refusal::Fails, 4);
        start_over("builds", "broken").await?;
        slot_until(&app, "it builds again", async || {
            is_live_at("broken", 2).await
        })
        .await;
        assert_eq!(reports(&["`broken`"]), 1, "the count began again");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_scan_goes_on_after_a_full_page_of_tenants() {
    deployed("build_tenants", async |app| {
        history("last", 2).await?;
        let heads: Vec<_> = (0..500)
            .map(|n| values! { tenant_id: format!("gone{n:03}"), position: 1_i64 })
            .collect();
        db::table("sourcery_heads").insert(heads).await?;
        poller(&app, without_a_pause).await;
        slot_until(&app, "the scan passes the first page", async || {
            is_live_at("last", 2).await
        })
        .await;
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_list_of_building_checkpoints_goes_on_after_the_last_row_of_a_full_page() {
    deployed("build_pages", async |app| {
        let rows: Vec<_> = (0..500)
            .map(|n| {
                values! {
                    tenant_id: "m",
                    projector: format!("a{n:03}"),
                    position: 0_i64,
                    attempts: 0_i32,
                    stopped: false,
                    building_since: 100_i64,
                }
            })
            .collect();
        db::table("sourcery_checkpoints").insert(rows).await?;
        for (since, tenant) in [(100, "m"), (100, "n"), (200, "a")] {
            insert(since, tenant, "builds", 0).await?;
        }
        let statements = common::statements();
        poller(&app, without_a_pause).await;
        slot_until(&app, "the next page has the others", async || {
            Ok(
                is_live_at("m", 0).await?
                    && is_live_at("n", 0).await?
                    && is_live_at("a", 0).await?,
            )
        })
        .await;
        let sent = statements.lock().unwrap().join("\n").to_ascii_lowercase();
        let row_values = "(sourcery_checkpoints.building_since, sourcery_checkpoints.tenant_id, \
                          sourcery_checkpoints.projector) >";
        assert_eq!(
            sent.contains(row_values),
            matches!(driver(), Driver::Postgres | Driver::Sqlite),
            "MySQL and MariaDB read no range of an index for a comparison of rows"
        );
        Ok(())
    })
    .await;
}

/// The tenants whose first event the handler handled, in order.
async fn order_of(app: &Application, tenants: [&str; 3]) -> laravel::Result<Vec<String>> {
    let mut order: Vec<String> = Vec::new();
    for _ in 0..tenants.len() {
        slot(app, 0).await;
        for tenant in tenants {
            if !built(tenant).await?.is_empty() && !order.iter().any(|of| of == tenant) {
                order.push(tenant.to_owned());
            }
        }
    }
    Ok(order)
}

#[laravel::test]
async fn one_slot_and_sqlite_with_any_number_take_turns_between_the_build_and_the_visits() {
    let on_sqlite = std::env::var("SOURCERY_TEST_DATABASE").is_err();
    let slots = if on_sqlite { 4 } else { 1 };
    deployed_with("build_turns", slots, async |app| {
        for tenant in ["a", "b"] {
            history(tenant, 3).await?;
        }
        append("live", 1).await?;
        poller(&app, without_a_pause).await;
        assert_eq!(
            order_of(&app, ["a", "b", "live"]).await?,
            ["a", "live", "b"]
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_first_of_4_slots_builds_first_and_the_others_only_visit() {
    deployed("build_slots", async |app| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        for tenant in ["a", "b"] {
            history(tenant, 3).await?;
        }
        append("live", 1).await?;
        append("other", 1).await?;
        poller(&app, without_a_pause).await;
        let gate = gate_at("a", 1);
        let ticks = app.clone();
        let mut build = laravel::task::spawn(async move { slot(&ticks, 0).await });
        signalled(&gate.entered, &mut build).await;
        for _ in 0..3 {
            slot(&app, 1).await;
        }
        assert!(is_live_at("live", 1).await? && is_live_at("other", 1).await?);
        assert_eq!(checkpoint("b").await?, None, "the slot 1 builds nothing");
        gate.release.notify_one();
        bounded("the build", "its round never ends", build).await?;

        append("live", 1).await?;
        slot(&app, 0).await;
        assert!(is_live_at("b", 3).await?, "the slot 0 builds first");
        assert!(is_live_at("live", 1).await?);
        slot(&app, 0).await;
        assert!(is_live_at("live", 2).await?, "no build is left");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_next_holder_of_the_lease_goes_on_with_the_build_and_the_last_one_ends_its_own() {
    let deployment = Deployment::new("build_holder");
    let next = app(&deployment, 4);
    deployed("build_holder", async |app| {
        for tenant in ["a", "b", "c"] {
            history(tenant, 3).await?;
        }
        let first = poller(&app, without_a_pause).await;
        slot(&app, 0).await;
        assert!(is_live_at("a", 3).await?);

        db::table("sourcery_poller")
            .update(values! { holder: "another" })
            .await?;
        first.lease_at(Instant::now(), Duration::ZERO).await?;
        assert!(!first.holds());
        slot(&app, 0).await;
        assert_eq!(checkpoint("b").await?, None);

        db::table("sourcery_poller")
            .update(values! { holder: "" })
            .await?;
        next.scope(async || {
            poller(&next, without_a_pause).await;
            slot_until(&next, "the next holder builds the others", async || {
                Ok(is_live_at("b", 3).await? && is_live_at("c", 3).await?)
            })
            .await;
        })
        .await;
        for tenant in ["a", "b", "c"] {
            assert_eq!(built(tenant).await?, all(1..=3, true));
        }
        Ok(())
    })
    .await;
}

/// Each line of the log with the target `sourcery::build`.
static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());
static LOGS: AtomicBool = AtomicBool::new(false);

struct Log;

impl tracing::field::Visit for Log {
    fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        LINES.lock().unwrap().push(format!("{value:?}"));
    }
}

impl tracing::Subscriber for Log {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "sourcery::build" && *metadata.level() == tracing::Level::INFO
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut Self);
    }
}

#[laravel::test]
async fn each_hour_the_log_says_how_far_the_build_is_and_a_build_that_drains_nothing_is_reported() {
    deployed("build_lags", async |app| {
        if !LOGS.swap(true, Ordering::Relaxed) {
            tracing::subscriber::set_global_default(Log).expect("no other subscriber");
        }
        history("lags", 7).await?;
        FAILING.lock().unwrap().push("lags".into());
        let poller = poller(&app, |_| {}).await;
        slot(&app, 0).await;
        db::table("sourcery_checkpoints")
            .update(values! { next_attempt_at: i64::MAX, building_since: 1_i64 })
            .await?;
        poller.use_times(without_a_pause);
        for _ in 0..2 {
            slot(&app, 0).await;
        }
        assert_eq!(reports(&["doesn't end"]), 0, "the first hour isn't over");

        insert(i64::MAX, "joined", "builds", 4).await?;
        insert(1, "stopped", "builds", 1_000).await?;
        insert(1, "removed", "of_an_old_release", 1_000).await?;
        db::table("sourcery_checkpoints")
            .filter(col("tenant_id").eq("stopped"))
            .update(values! { stopped: true })
            .await?;
        db::table("sourcery_checkpoints")
            .filter(col("tenant_id").eq("joined"))
            .update(values! { next_attempt_at: i64::MAX })
            .await?;
        assert_eq!(LINES.lock().unwrap().len(), 0);
        poller.use_times(|times| times.hour = Duration::from_millis(200));
        laravel::task::sleep(Duration::from_millis(200)).await;
        slot(&app, 0).await;

        assert_eq!(
            reports(&[
                "the build of 2 checkpoints",
                "they are 11 events behind",
                "drained 0;",
                "raise `SOURCERY_VISITS`",
                "make the handler faster",
            ]),
            1
        );
        let line = LINES.lock().unwrap().first().cloned();
        let line = line.expect("the line of the first hour");
        assert!(
            line.starts_with("2 checkpoints are building, the oldest for "),
            "{line}"
        );
        assert!(
            line.ends_with(
                "they are 11 events behind, and the last hour drained 0; at this rate the build \
                 doesn't end"
            ),
            "{line}"
        );
        poller.use_times(|times| times.hour = HOUR);
        Ok(())
    })
    .await;
}
