//! Reactors, on connections of their own whose transactions commit, as in `tests/projector.rs`: the
//! rounds that write reactions, the tick that puts their jobs on the queue, and the jobs, on the
//! framework's `database` queue with its real worker. Each test has an application in the
//! `production` environment, on a database of its own, and stops the work at one step: nothing is
//! lost at any.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver, signalled, together};
use common::scoped::{position, restart, run, scope};
use common::{Order, OrderError, OrderPlaced, OrderShipped, bounded, slot, sourcery, statements};
use laravel::db::{self, Driver, col, values};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::{Timestamp, ToSpan};
use redhaven_sourcery::__private::{Ended, LIMITS, Limits, Poller, Ran, React};
use redhaven_sourcery::{
    Error, EventSet, Imported, Recorded, metadata, projector, reactor, stream,
};
use tokio::sync::Notify;

mod queue_tables {
    laravel::queue::tables!();
}

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
}

#[derive(EventSet, Debug)]
enum Orders {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

/// Each effect of `mail`, in order: the tenant and the position.
static MAILS: Mutex<Vec<(String, i64)>> = Mutex::new(Vec::new());

/// How often `mail` still fails, by tenant.
static FAILS: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// A stop of `mail` before its effect.
struct Gate {
    entered: Notify,
    release: Notify,
}

/// Where `mail` stops, by tenant.
static GATES: Mutex<Option<HashMap<String, Arc<Gate>>>> = Mutex::new(None);

fn gate_at(tenant: &str) -> Arc<Gate> {
    let gate = Arc::new(Gate {
        entered: Notify::new(),
        release: Notify::new(),
    });
    let mut gates = GATES.lock().unwrap();
    gates
        .get_or_insert_default()
        .insert(tenant.to_owned(), Arc::clone(&gate));
    gate
}

fn fail(tenant: &str, times: u32) {
    let mut fails = FAILS.lock().unwrap();
    fails
        .get_or_insert_default()
        .insert(tenant.to_owned(), times);
}

fn fails(tenant: &str) -> bool {
    let mut fails = FAILS.lock().unwrap();
    let Some(left) = fails.get_or_insert_default().get_mut(tenant) else {
        return false;
    };
    let fails = *left > 0;
    *left = left.saturating_sub(1);
    fails
}

/// Its effect is outside the database: a rollback never takes it back.
#[reactor(name = "mail")]
async fn mail(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    assert!(
        !db::in_transaction()?,
        "the handler of a reactor runs outside each transaction"
    );
    let gate = GATES
        .lock()
        .unwrap()
        .get_or_insert_default()
        .get(&recorded.tenant)
        .cloned();
    if let Some(gate) = gate {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
    assert_ne!(recorded.tenant, "panics", "the test panics");
    if fails(&recorded.tenant) {
        return Err(laravel::Error::msg("the mail server is down"));
    }
    MAILS
        .lock()
        .unwrap()
        .push((recorded.tenant.clone(), recorded.position.unwrap()));
    Ok(())
}

/// Ships each order that is placed, in the tenants `chain...`.
#[reactor(name = "ship")]
async fn ship(event: Orders, recorded: &Recorded) -> laravel::Result<()> {
    let Orders::Placed(_) = event else {
        return Ok(());
    };
    if recorded.tenant.starts_with("chain") {
        stream::<Order>(&recorded.stream_id)
            .execute(|order: &Order| order.ship())
            .await?;
    }
    Ok(())
}

#[projector(name = "sales")]
async fn sales(_: Placed, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

/// The positions whose mail `tenant` got, in order of the positions, with each repeat.
fn mails(tenant: &str) -> Vec<i64> {
    let mails = MAILS.lock().unwrap();
    let mut positions: Vec<i64> = mails
        .iter()
        .filter(|(of, _)| of == tenant)
        .map(|(_, position)| *position)
        .collect();
    positions.sort_unstable();
    positions
}

/// The errors that the applications report, as text, each with the name of its deployment.
static REPORTED: Mutex<Vec<(&str, String)>> = Mutex::new(Vec::new());

/// What the applications of `deployment` reported of the reactions that waited an hour.
fn waiting_reports(deployment: &str) -> Vec<String> {
    let reported = REPORTED.lock().unwrap();
    reported
        .iter()
        .filter(|(of, text)| {
            *of == deployment && text.contains("were put on the queue an hour ago")
        })
        .map(|(_, text)| text.clone())
        .collect()
}

fn app_on(deployment: &Deployment, queue: &'static str) -> Application {
    let name = deployment.name;
    deployment
        .configure()
        .with_config(move |config, _| config.queue.default = queue.into())
        .with_errors(move |errors, _| {
            errors.report::<Error>(move |error| {
                REPORTED.lock().unwrap().push((name, error.to_string()));
            });
        })
        .create()
}

/// Runs `test` on a new database with Sourcery's tables and the queue's, in an application whose
/// queue is `database`.
async fn deployed(name: &'static str, test: impl AsyncFnOnce(Application) -> laravel::Result<()>) {
    deployed_on(name, "database", test).await;
}

async fn deployed_on(
    name: &'static str,
    queue: &'static str,
    test: impl AsyncFnOnce(Application) -> laravel::Result<()>,
) {
    let deployment = Deployment::new(name);
    let app = app_on(&deployment, queue);
    deployment
        .run(app.clone(), async || {
            db::transaction(async |tx| queue_tables::migrate(tx).await).await?;
            test(app).await
        })
        .await;
}

async fn poller(app: &Application) -> Poller {
    Poller::clone(&*app.resolve::<Poller>().await)
}

/// Gives the reactors of the program their rows, and `app` the lease.
async fn started(app: &Application) -> laravel::Result<Poller> {
    let poller = poller(app).await;
    poller.queue_reactions_at(Instant::now()).await?;
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(poller.holds());
    Ok(poller)
}

/// Renews the lease, which holds 5 seconds, and runs the tick of the reactions.
async fn push(poller: &Poller) -> laravel::Result<()> {
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(poller.holds());
    poller.queue_reactions_at(Instant::now()).await
}

/// Appends `placed` events to the stream `id` of `tenant`, and gives them their positions.
async fn place(tenant: &str, id: &str, placed: u64) -> laravel::Result<()> {
    let events = move |_: &Order| {
        let events = (1..=placed).map(|total| OrderPlaced { total }.into());
        Ok::<_, OrderError>(events.collect())
    };
    let stream = stream::<Order>(id);
    let execute = stream.execute(events);
    redhaven_tenant_contract::enter(scope(tenant), execute).await?;
    drain(tenant).await
}

async fn drain(tenant: &str) -> laravel::Result<()> {
    for _ in 0..100 {
        match position(tenant, LIMITS).await?.end {
            redhaven_sourcery::__private::End::Done => return Ok(()),
            redhaven_sourcery::__private::End::Limits => {}
            end => panic!("no other transaction runs: {end:?}"),
        }
    }
    panic!("the step never reached the end of the order of `{tenant}`");
}

fn ran(events: u64, end: Ended) -> Ran {
    Ran { events, end }
}

/// A row of `sourcery_reactions`.
#[derive(Debug, Clone, PartialEq, db::FromRow)]
struct Row {
    reactor: String,
    event_id: Uuid,
    position: i64,
    queue_at: Option<i64>,
    claimed_until: Option<i64>,
}

/// The reactions of `mail` for `tenant`, in the order of the positions.
async fn reactions(tenant: &str) -> laravel::Result<Vec<Row>> {
    db::table("sourcery_reactions")
        .select([
            "reactor",
            "event_id",
            "position",
            "queue_at",
            "claimed_until",
        ])
        .filter(col("tenant_id").eq(tenant) & col("reactor").eq("mail"))
        .order_by("position")
        .get()
        .await
}

fn react(tenant: &str, row: &Row) -> React {
    React {
        reactor: row.reactor.clone(),
        tenant: tenant.to_owned(),
        event: row.event_id,
        position: row.position,
    }
}

/// The hour of `queue_at` and the time of the claim pass for each reaction of `tenant`.
async fn time_passes(tenant: &str) -> laravel::Result<()> {
    let of = || db::table("sourcery_reactions").filter(col("tenant_id").eq(tenant));
    of().filter(col("queue_at").gt(0_i64))
        .update(values! { queue_at: 1_i64 })
        .await?;
    of().filter(col("claimed_until").is_not_null())
        .update(values! { claimed_until: 1_i64 })
        .await?;
    Ok(())
}

async fn jobs() -> laravel::Result<u64> {
    db::table("jobs").count().await
}

/// Runs the queue's worker until the queue is empty.
async fn work(app: &Application) {
    work_on(app, "").await;
}

async fn work_on(app: &Application, options: &str) {
    let worker = format!("queue:work --stop-when-empty{options}");
    let worker = app.command(&worker).into_future();
    bounded("the worker", "a job never ends", worker)
        .await
        .assert_successful();
}

/// The database's clock, in milliseconds since 1970, as Sourcery reads it.
async fn clock() -> laravel::Result<i64> {
    let sql = match driver() {
        Driver::Postgres => "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)",
        Driver::Sqlite => "SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
        _ => {
            "SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) \
             DIV 1000 AS SIGNED)"
        }
    };
    let now = db::default_connection()?.query(sql).scalar::<i64>().await?;
    Ok(now.unwrap())
}

/// Asserts that `at` is `milliseconds` after a moment between `before` and now.
async fn assert_after(at: Option<i64>, before: i64, milliseconds: i64) -> laravel::Result<()> {
    let at = at.expect("a time") - milliseconds;
    assert!((before..=clock().await?).contains(&at), "{before} {at}");
    Ok(())
}

#[laravel::test]
async fn a_round_writes_one_reaction_for_each_event_that_the_reactor_names_and_reads_no_payload() {
    deployed("reactor_round", async |app| {
        started(&app).await?;
        place("round", "1", 2).await?;
        let order = stream::<Order>("1");
        let ships = order.execute(|order: &Order| order.ship());
        redhaven_tenant_contract::enter(scope("round"), ships).await?;
        place("round", "2", 1).await?;
        db::table("sourcery_events")
            .filter(col("tenant_id").eq("round"))
            .update(values! { payload: serde_json::json!("not an event") })
            .await?;

        assert_eq!(run("mail", "round", LIMITS).await?, ran(4, Ended::Done));
        let rows = reactions("round").await?;
        let positions: Vec<_> = rows.iter().map(|row| row.position).collect();
        assert_eq!(positions, [1, 2, 4]);
        assert!(
            rows.iter()
                .all(|row| row.queue_at == Some(0) && row.claimed_until.is_none()),
            "{rows:?}"
        );
        assert_eq!(
            mails("round"),
            [] as [i64; 0],
            "no handler ran in the round"
        );
        assert_eq!(run("mail", "round", LIMITS).await?, ran(0, Ended::Done));
        assert_eq!(reactions("round").await?, rows);

        let failed = app.job(react("round", &rows[0])).await;
        failed.assert_failed();
        let row = reactions("round").await?.remove(0);
        assert_eq!(row.claimed_until, None, "a failed job frees its reaction");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_worker_runs_each_reaction_once_after_a_stop_between_the_round_and_the_push() {
    deployed("reactor_push", async |app| {
        let poller = started(&app).await?;
        place("", "1", 2).await?;
        run("mail", "", LIMITS).await?;
        assert_eq!(jobs().await?, 0, "the process stopped before the push");

        let before = clock().await?;
        push(&poller).await?;
        assert_eq!(jobs().await?, 2);
        for row in reactions("").await? {
            assert_after(row.queue_at, before, 3_600_000).await?;
            assert_eq!(row.claimed_until, None);
        }
        push(&poller).await?;
        assert_eq!(jobs().await?, 2, "a reaction on the queue waits an hour");
        assert_eq!(mails(""), [] as [i64; 0]);

        work(&app).await;
        assert_eq!(mails(""), [1, 2]);
        assert_eq!(reactions("").await?, []);
        assert_eq!(db::table("failed_jobs").count().await?, 0);
        Ok(())
    })
    .await;
}

/// Fails each statement that starts with `start` and holds `sourcery_reactions`, while the flag is
/// set.
fn failing(start: &'static str) -> Arc<AtomicBool> {
    let fails = Arc::new(AtomicBool::new(true));
    db::manager().before_executing({
        let fails = Arc::clone(&fails);
        move |query| {
            let sql = query.sql.to_ascii_lowercase();
            if fails.load(Ordering::SeqCst)
                && sql.starts_with(start)
                && sql.contains("sourcery_reactions")
            {
                return Err(laravel::Error::msg("the database is gone"));
            }
            Ok(())
        }
    });
    fails
}

#[laravel::test]
async fn a_stop_between_the_push_and_its_record_makes_a_second_job_and_no_second_effect() {
    deployed("reactor_record", async |app| {
        let poller = started(&app).await?;
        place("record", "1", 1).await?;
        run("mail", "record", LIMITS).await?;
        let gone = failing("update");
        let error = push(&poller).await.unwrap_err();
        assert_eq!(error.to_string(), "the database is gone");
        assert_eq!(jobs().await?, 1);
        gone.store(false, Ordering::SeqCst);

        push(&poller).await?;
        assert_eq!(jobs().await?, 2);
        work(&app).await;
        assert_eq!(mails("record"), [1]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_worker_that_dies_in_the_handler_leaves_a_claim_and_the_next_job_waits_for_its_end() {
    deployed("reactor_dies", async |app| {
        started(&app).await?;
        place("dies", "1", 1).await?;
        run("mail", "dies", LIMITS).await?;
        let row = reactions("dies").await?.remove(0);

        let before = clock().await?;
        let gate = gate_at("dies");
        tokio::select! {
            () = gate.entered.notified() => {}
            done = app.job(react("dies", &row)).into_future() => panic!("it ended: {done:?}"),
        }
        let claimed = reactions("dies").await?.remove(0);
        assert_after(claimed.claimed_until, before, 90_000).await?;
        assert_after(claimed.queue_at, before, 3_600_000).await?;

        let second = app.job(react("dies", &row)).await;
        second.assert_released();
        assert_eq!(reactions("dies").await?, [claimed]);
        assert_eq!(mails("dies"), [] as [i64; 0]);

        time_passes("dies").await?;
        gate.release.notify_one();
        app.job(react("dies", &row)).await.assert_succeeded();
        assert_eq!(mails("dies"), [1]);
        assert_eq!(reactions("dies").await?, []);
        app.job(react("dies", &row)).await.assert_succeeded();
        assert_eq!(mails("dies"), [1], "a job of a reaction that is done ends");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_job_waits_for_the_whole_time_that_another_job_s_claim_has_left() {
    deployed("reactor_release", async |app| {
        started(&app).await?;
        place("release", "1", 1).await?;
        run("mail", "release", LIMITS).await?;
        let row = reactions("release").await?.remove(0);
        db::table("sourcery_reactions")
            .update(values! { claimed_until: clock().await? + 1_000_000_000 })
            .await?;
        let released = app.job(react("release", &row)).await;
        let until = clock().await? / 1_000;
        assert!(until > 0);
        released.assert_released_after(1_000_000.seconds());
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_effect_repeats_only_when_the_database_never_records_it() {
    deployed("reactor_repeats", async |app| {
        started(&app).await?;
        place("repeats", "1", 1).await?;
        run("mail", "repeats", LIMITS).await?;
        let row = reactions("repeats").await?.remove(0);

        let left = Arc::new(Mutex::new(2));
        let deleted = Arc::new(Notify::new());
        db::manager().before_executing({
            let (left, deleted) = (Arc::clone(&left), Arc::clone(&deleted));
            move |query| {
                let sql = query.sql.to_ascii_lowercase();
                let mut left = left.lock().unwrap();
                if *left > 0 && sql.starts_with("delete") && sql.contains("sourcery_reactions") {
                    *left -= 1;
                    deleted.notify_one();
                    return Err(laravel::Error::msg("the database is gone"));
                }
                Ok(())
            }
        });
        app.job(react("repeats", &row)).await.assert_succeeded();
        assert_eq!(*left.lock().unwrap(), 0);
        assert_eq!(mails("repeats"), [1], "a delete that fails runs again");
        assert_eq!(reactions("repeats").await?, []);
        deleted.notified().await;

        place("repeats", "2", 1).await?;
        run("mail", "repeats", LIMITS).await?;
        let row = reactions("repeats").await?.remove(0);
        *left.lock().unwrap() = 1;
        tokio::select! {
            () = deleted.notified() => {}
            done = app.job(react("repeats", &row)).into_future() => panic!("it ended: {done:?}"),
        }
        assert_eq!(
            mails("repeats"),
            [1, 2],
            "the process died after the effect"
        );
        assert_eq!(reactions("repeats").await?.len(), 1);
        time_passes("repeats").await?;
        app.job(react("repeats", &row)).await.assert_succeeded();
        assert_eq!(mails("repeats"), [1, 2, 2]);
        assert_eq!(reactions("repeats").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_delete_that_fails_each_time_fails_the_job_and_says_that_the_effect_repeats() {
    deployed("reactor_undeleted", async |app| {
        started(&app).await?;
        place("undeleted", "1", 1).await?;
        run("mail", "undeleted", LIMITS).await?;
        let row = reactions("undeleted").await?.remove(0);
        let gone = failing("delete");
        let job = app.job(react("undeleted", &row)).into_future();
        let failed = bounded("the job", "its loop over the deletes", job).await;
        gone.store(false, Ordering::SeqCst);
        failed.assert_failed();
        let text = format!("{failed:?}");
        assert!(
            text.contains("so the reactor handles the event again"),
            "{text}"
        );
        assert_eq!(reactions("undeleted").await?.len(), 1);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_job_that_the_queue_lost_is_queued_again_after_an_hour_and_reported_once_an_hour() {
    deployed("reactor_lost", async |app| {
        let poller = started(&app).await?;
        place("lost", "1", 3).await?;
        run("mail", "lost", LIMITS).await?;
        let now = Instant::now();
        poller.queue_reactions_at(now).await?;
        db::table("jobs").delete().await?;
        assert_eq!(waiting_reports("reactor_lost"), [] as [&str; 0]);
        assert!(poller.valid(now));

        time_passes("lost").await?;
        let deferred = reactions("lost").await?.remove(2);
        db::table("sourcery_reactions")
            .filter(col("event_id").eq(deferred.event_id))
            .update(values! { claimed_until: 1_i64 })
            .await?;
        place("lost", "2", 1).await?;
        run("mail", "lost", LIMITS).await?;
        poller.queue_reactions_at(now).await?;
        assert_eq!(jobs().await?, 4);
        let report = Error::ReactionsWaiting { reactions: 2 }.to_string();
        assert_eq!(waiting_reports("reactor_lost"), [report]);
        poller.use_times(|times| times.hour = Duration::from_millis(1));
        time_passes("lost").await?;
        poller.queue_reactions_at(now).await?;
        assert_eq!(
            waiting_reports("reactor_lost").len(),
            1,
            "at most once an hour"
        );
        time_passes("lost").await?;
        poller
            .queue_reactions_at(now + Duration::from_millis(1))
            .await?;
        assert_eq!(waiting_reports("reactor_lost").len(), 2);

        work(&app).await;
        assert_eq!(mails("lost"), [1, 2, 3, 4]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn jobs_of_one_reaction_at_the_same_moment_have_one_effect() {
    deployed("reactor_together", async |app| {
        started(&app).await?;
        place("together", "1", 1).await?;
        run("mail", "together", LIMITS).await?;
        let row = reactions("together").await?.remove(0);
        let gate = gate_at("together");
        let mut first = laravel::task::spawn({
            let (app, job) = (app.clone(), react("together", &row));
            async move { app.job(job).await }
        });
        signalled(&gate.entered, &mut first).await;
        let others = (0..5).map(|_| {
            let (app, job) = (app.clone(), react("together", &row));
            async move { app.job(job).await }
        });
        for other in together(others).await {
            other.assert_released();
        }
        gate.release.notify_one();
        first.await?.assert_succeeded();
        assert_eq!(mails("together"), [1]);

        place("moment", "1", 1).await?;
        run("mail", "moment", LIMITS).await?;
        let row = reactions("moment").await?.remove(0);
        let all = (0..6).map(|_| {
            let (app, job) = (app.clone(), react("moment", &row));
            async move { app.job(job).await }
        });
        let done = together(all).await;
        assert_eq!(done.len(), 6);
        assert_eq!(mails("moment"), [1]);
        assert_eq!(reactions("moment").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_reactor_that_fails_10_times_ends_in_the_failed_jobs_and_queue_retry_runs_it_again() {
    deployed("reactor_retry", async |app| {
        let poller = started(&app).await?;
        place("retry", "1", 1).await?;
        run("mail", "retry", LIMITS).await?;
        fail("retry", 10);
        push(&poller).await?;
        for attempt in 1..=10 {
            assert_eq!(db::table("failed_jobs").count().await?, 0, "{attempt}");
            let row = reactions("retry").await?.remove(0);
            assert!(row.queue_at.is_some_and(|at| at > 0), "{attempt}: {row:?}");
            assert_eq!(row.claimed_until, None, "{attempt}");
            db::table("jobs")
                .update(values! { available_at: Timestamp::UNIX_EPOCH })
                .await?;
            work(&app).await;
        }
        assert_eq!(db::table("failed_jobs").count().await?, 1);
        assert_eq!(jobs().await?, 0);
        let row = reactions("retry").await?.remove(0);
        assert_eq!((row.queue_at, row.claimed_until), (None, None));
        push(&poller).await?;
        assert_eq!(
            jobs().await?,
            0,
            "a reaction that failed for good stays off the queue"
        );
        assert_eq!(mails("retry"), [] as [i64; 0]);

        app.command("queue:retry all").await.assert_successful();
        work(&app).await;
        assert_eq!(mails("retry"), [1]);
        assert_eq!(reactions("retry").await?, []);
        assert_eq!(db::table("failed_jobs").count().await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_job_that_fails_for_good_leaves_the_reaction_of_another_job_alone() {
    deployed("reactor_gave_up", async |app| {
        started(&app).await?;
        place("gave_up", "1", 1).await?;
        run("mail", "gave_up", LIMITS).await?;
        let row = reactions("gave_up").await?.remove(0);
        react("gave_up", &row).dispatch().await?;
        let claimed = clock().await? + 90_000;
        db::table("sourcery_reactions")
            .update(values! { claimed_until: claimed, queue_at: claimed })
            .await?;
        db::table("jobs")
            .update(values! { attempts: 10_i32 })
            .await?;
        work(&app).await;
        assert_eq!(db::table("failed_jobs").count().await?, 1);
        let row = reactions("gave_up").await?.remove(0);
        assert_eq!(
            (row.queue_at, row.claimed_until),
            (Some(claimed), Some(claimed))
        );

        time_passes("gave_up").await?;
        app.command("queue:retry all").await.assert_successful();
        db::table("jobs")
            .update(values! { attempts: 10_i32 })
            .await?;
        work(&app).await;
        let row = reactions("gave_up").await?.remove(0);
        assert_eq!((row.queue_at, row.claimed_until), (None, None));
        db::table("sourcery_reactions").delete().await?;
        app.command("queue:retry all").await.assert_successful();
        db::table("jobs")
            .update(values! { attempts: 10_i32 })
            .await?;
        work(&app).await;
        assert_eq!(reactions("gave_up").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_panic_of_the_handler_is_an_error_of_the_job_that_names_the_reactor() {
    deployed("reactor_panics", async |app| {
        started(&app).await?;
        place("panics", "1", 1).await?;
        run("mail", "panics", LIMITS).await?;
        let row = reactions("panics").await?.remove(0);
        let failed = app.job(react("panics", &row)).await;
        failed.assert_failed();
        let text = format!("{failed:?}");
        assert!(
            text.contains(
                "the handler of the reactor `mail` panicked at the event `order.placed` at \
                 position 1:"
            ),
            "{text}"
        );
        assert_eq!(reactions("panics").await?.remove(0).claimed_until, None);
        Ok(())
    })
    .await;
}

/// Moves the time of each event of `tenant` to `new`, and up to the position `to`, a day back.
async fn age(tenant: &str, to: i64, new: Timestamp) -> laravel::Result<()> {
    let old = Timestamp::now().checked_sub(24.hours())?;
    db::table("sourcery_events")
        .filter(col("tenant_id").eq(tenant))
        .update(values! { appended_at: new })
        .await?;
    let ids: Vec<Uuid> = db::table("sourcery_positions")
        .filter(col("tenant_id").eq(tenant) & col("position").le(to))
        .pluck("event_id")
        .await?;
    for page in ids.chunks(500) {
        db::table("sourcery_events")
            .filter(col("id").is_in(page.iter().copied()))
            .update(values! { appended_at: old })
            .await?;
    }
    Ok(())
}

async fn checkpoint(tenant: &str) -> laravel::Result<(i64, Option<Uuid>, bool)> {
    let row: Option<(i64, Option<Uuid>, Option<i64>)> = db::table("sourcery_checkpoints")
        .select(["position", "event_id", "building_since"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("mail"))
        .first()
        .await?;
    let (position, event, building) = row.expect("a checkpoint");
    Ok((position, event, building.is_some()))
}

async fn event_at(tenant: &str, position: i64) -> laravel::Result<Option<Uuid>> {
    db::table("sourcery_positions")
        .filter(col("tenant_id").eq(tenant) & col("position").eq(position))
        .value("event_id")
        .await
}

#[laravel::test]
async fn a_new_reactor_starts_at_the_first_new_event_of_an_old_tenant_and_reads_few_events_to_find_it()
 {
    deployed("reactor_old", async |app| {
        let start = Timestamp::now().checked_sub(1.hour())?;
        for (tenant, events, old) in [
            ("all_old", 700, 700),
            ("few_new", 700, 695),
            ("half", 700, 350),
        ] {
            place(tenant, "1", events).await?;
            age(tenant, old, start).await?;
        }
        started(&app).await?;
        db::table("sourcery_reactors")
            .update(values! { started_at: start })
            .await?;
        let no_round = Limits::of(1, 1, Duration::ZERO).unwrap();

        assert_eq!(run("mail", "all_old", LIMITS).await?, ran(0, Ended::Done));
        assert_eq!(
            checkpoint("all_old").await?,
            (700, event_at("all_old", 700).await?, false)
        );
        assert_eq!(reactions("all_old").await?, []);

        assert_eq!(run("mail", "few_new", no_round).await?.events, 1);
        assert_eq!(checkpoint("few_new").await?.0, 501, "one page of 200 back");
        run("mail", "few_new", LIMITS).await?;
        let new: Vec<i64> = reactions("few_new")
            .await?
            .iter()
            .map(|row| row.position)
            .collect();
        assert_eq!(new, [696, 697, 698, 699, 700]);

        assert_eq!(run("mail", "half", no_round).await?.events, 1);
        assert_eq!(
            checkpoint("half").await?.0,
            101,
            "a page of 200 back, and one of 400"
        );
        for _ in 0..4 {
            run("mail", "half", LIMITS).await?;
        }
        let new = reactions("half").await?;
        assert_eq!((new.len(), new[0].position), (350, 351));

        place("all_old", "2", 1).await?;
        assert_eq!(run("mail", "all_old", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(reactions("all_old").await?[0].position, 701);

        place("later", "1", 2).await?;
        assert_eq!(run("mail", "later", LIMITS).await?, ran(2, Ended::Done));
        assert_eq!(
            reactions("later").await?[0].position,
            1,
            "the first event of a later tenant"
        );
        Ok(())
    })
    .await;
}

/// Imports `placed` events with the time `at` to the stream `id` of `tenant`.
async fn import(tenant: &str, id: &str, placed: u64, at: Timestamp) -> laravel::Result<()> {
    let events = (1..=placed).map(|total| (at, OrderPlaced { total }.into()));
    let stream = stream::<Order>(id);
    let import = stream.import(events.collect::<Vec<_>>());
    let done = redhaven_tenant_contract::enter(scope(tenant), import).await?;
    assert_eq!(done, Imported::Done);
    drain(tenant).await
}

#[laravel::test]
async fn no_reactor_handles_an_imported_event_and_a_new_one_finds_the_new_events_before_it() {
    deployed("reactor_import", async |app| {
        let old = Timestamp::now().checked_sub(24.hours())?;
        let start = Timestamp::now().checked_sub(1.hour())?;
        place("import", "1", 300).await?;
        age("import", 298, Timestamp::now()).await?;
        // More than the first page of the walk back, so that a page holds imported events alone.
        import("import", "2", 250, old).await?;
        import("import", "3", 1, Timestamp::now()).await?;
        started(&app).await?;
        db::table("sourcery_reactors")
            .update(values! { started_at: start })
            .await?;

        while run("mail", "import", LIMITS).await?.end != Ended::Done {}

        let positions = async || {
            let rows = reactions("import").await?;
            Ok::<_, laravel::Error>(rows.iter().map(|row| row.position).collect::<Vec<_>>())
        };
        assert_eq!(positions().await?, [299, 300]);

        import("import", "4", 1, Timestamp::now()).await?;
        place("import", "4", 1).await?;
        while run("mail", "import", LIMITS).await?.end != Ended::Done {}
        assert_eq!(positions().await?, [299, 300, 553]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn reactors_that_share_a_round_write_their_reactions_in_one_request() {
    deployed("reactor_shared", async |app| {
        let poller = started(&app).await?;
        place("shared", "1", 1).await?;
        for projector in ["mail", "sales", "ship"] {
            run(projector, "shared", LIMITS).await?;
        }
        assert_eq!(db::table("sourcery_reactions").count().await?, 2);

        place("shared", "1", 3).await?;
        // `ship` started after the event at position 2.
        db::table("sourcery_events")
            .filter(col("id").eq(event_at("shared", 2).await?.unwrap()))
            .update(values! { appended_at: Timestamp::now().checked_sub(24.hours())? })
            .await?;
        db::table("sourcery_reactors")
            .filter(col("reactor").eq("mail"))
            .update(values! { started_at: Timestamp::now().checked_sub(48.hours())? })
            .await?;
        poller.lease_at(Instant::now(), Duration::ZERO).await?;
        let sent = statements();
        // The first turn of a slot can be a build, and there is none.
        slot(&app, 0).await;
        slot(&app, 0).await;
        let sent = std::mem::take(&mut *sent.lock().unwrap());
        let sent: Vec<_> = sent
            .iter()
            .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
            .collect();
        let count = |start: &str, table: &str| {
            sent.iter()
                .filter(|sql| sql.starts_with(start) && sql.contains(table))
                .count()
        };
        assert_eq!(count("insert into sourcery_reactions", ""), 1, "{sent:#?}");
        assert_eq!(count("select", "from sourcery_reactors"), 1, "{sent:#?}");
        let moves = "update sourcery_checkpoints set position";
        assert_eq!(count(moves, "projector in ("), 1, "{sent:#?}");

        let written: Vec<(String, i64)> = db::table("sourcery_reactions")
            .select(["reactor", "position"])
            .order_by("reactor")
            .order_by("position")
            .get()
            .await?;
        let mail = [1, 2, 3, 4].map(|position| ("mail".to_owned(), position));
        let ship = [1, 3, 4].map(|position| ("ship".to_owned(), position));
        assert_eq!(written, [&mail[..], &ship[..]].concat());
        Ok(())
    })
    .await;
}

/// SQLite has one slot, whose first turn builds the first projector, `mail`. The visit is its second.
/// Elsewhere, slots 0 and 1 of the 8 build first, and slot 2 only visits.
#[laravel::test]
async fn a_visit_of_an_old_tenant_starts_a_new_reactor_and_leaves_nothing_to_the_builder() {
    deployed("reactor_visit", async |app| {
        place("visit", "1", 250).await?;
        age("visit", 250, Timestamp::now()).await?;
        started(&app).await?;
        if driver() == Driver::Sqlite {
            slot(&app, 0).await;
            slot(&app, 0).await;
        } else {
            slot(&app, 2).await;
        }
        let checkpoint: Option<(i64, Option<i64>)> = db::table("sourcery_checkpoints")
            .select(["position", "building_since"])
            .filter(col("projector").eq("ship"))
            .first()
            .await?;
        assert_eq!(checkpoint, Some((250, None)));
        assert_eq!(db::table("sourcery_reactions").count().await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_reactor_gets_no_checkpoint_before_its_row_and_each_process_starts_it_once() {
    deployed("reactor_starts", async |app| {
        place("starts", "1", 1).await?;
        assert_eq!(run("mail", "starts", LIMITS).await?, ran(0, Ended::Busy));
        assert_eq!(db::table("sourcery_checkpoints").count().await?, 0);

        let earliest = Timestamp::now().checked_sub(1.minute())?;
        let first = poller(&app).await;
        first.queue_reactions_at(Instant::now()).await?;
        let rows = async || {
            db::table("sourcery_reactors")
                .select(["reactor", "started_at"])
                .order_by("reactor")
                .get::<(String, Timestamp)>()
                .await
        };
        let started = rows().await?;
        let names: Vec<_> = started.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["mail", "ship"], "a projector has no row");
        assert!(
            started
                .iter()
                .all(|(_, at)| *at > earliest && *at < Timestamp::now())
        );

        let deployment = Deployment::new("reactor_starts");
        let others: Vec<_> = (0..4).map(|_| app_on(&deployment, "database")).collect();
        let starts = others.iter().cloned().map(|other| async move {
            let poller = Poller::clone(&*other.resolve::<Poller>().await);
            other
                .scope(async || poller.queue_reactions_at(Instant::now()).await)
                .await
        });
        for done in together(starts.collect::<Vec<_>>()).await {
            done?;
        }
        assert_eq!(rows().await?, started, "a later process changes no row");

        db::table("sourcery_reactors").delete().await?;
        first.queue_reactions_at(Instant::now()).await?;
        assert_eq!(rows().await?, [], "a process adds the rows once");
        let (wrote, inserts) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut other = laravel::task::spawn({
            let other = app_on(&deployment, "database");
            let (wrote, inserts) = (Arc::clone(&wrote), Arc::clone(&inserts));
            async move {
                let poller = Poller::clone(&*other.resolve::<Poller>().await);
                wrote.notified().await;
                other
                    .scope(async || {
                        db::manager().before_executing(move |query| {
                            let sql = query.sql.to_ascii_lowercase();
                            if sql.starts_with("insert") && sql.contains("sourcery_reactors") {
                                inserts.notify_one();
                            }
                            Ok(())
                        });
                        poller.queue_reactions_at(Instant::now()).await
                    })
                    .await
            }
        });
        db::transaction(async |_| {
            db::table("sourcery_reactors")
                .insert(values! { reactor: "mail", started_at: started[0].1 })
                .await?;
            wrote.notify_one();
            signalled(&inserts, &mut other).await;
            Ok(())
        })
        .await?;
        other.await??;
        assert_eq!(rows().await?[0], started[0], "the first process wins");

        db::table("sourcery_reactors")
            .filter(col("reactor").eq("ship"))
            .delete()
            .await?;
        let later = app_on(&deployment, "database");
        let poller = Poller::clone(&*later.resolve::<Poller>().await);
        later
            .scope(async || poller.queue_reactions_at(Instant::now()).await)
            .await?;
        assert_eq!(rows().await?[0], started[0], "a new reactor starts alone");
        assert_eq!(rows().await?.len(), 2);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_start_that_the_database_refuses_is_an_error_and_the_next_tick_starts_the_reactor() {
    deployed("reactor_refused", async |app| {
        let poller = poller(&app).await;
        let full = Arc::new(AtomicBool::new(true));
        let disk = Arc::clone(&full);
        db::manager().before_executing(move |query| {
            let sql = query.sql.to_ascii_lowercase();
            let starts = sql.starts_with("insert") && sql.contains("sourcery_reactors");
            if starts && disk.load(Ordering::SeqCst) {
                return Err(laravel::Error::msg("the disk is full"));
            }
            Ok(())
        });
        let error = poller.queue_reactions_at(Instant::now()).await;
        let error = error.expect_err("the insert failed");
        assert!(format!("{error:#}").contains("the disk is full"), "{error}");

        full.store(false, Ordering::SeqCst);
        poller.queue_reactions_at(Instant::now()).await?;
        assert_eq!(db::table("sourcery_reactors").count().await?, 2);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn only_the_holder_of_the_lease_queues_reactions() {
    deployed("reactor_lease", async |app| {
        let poller = poller(&app).await;
        poller.queue_reactions_at(Instant::now()).await?;
        place("lease", "1", 1).await?;
        run("mail", "lease", LIMITS).await?;
        poller.queue_reactions_at(Instant::now()).await?;
        assert_eq!(jobs().await?, 0);
        started(&app).await?;
        app.tick("sourcery:reactions").await?;
        assert_eq!(jobs().await?, 1);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_job_that_an_older_program_can_t_run_waits_a_minute_and_no_job_fails() {
    deployed("reactor_unknown", async |app| {
        let poller = started(&app).await?;
        place("unknown", "1", 1).await?;
        run("mail", "unknown", LIMITS).await?;
        let known = reactions("unknown").await?.remove(0);
        let set = async |change: laravel::db::Values| {
            db::table("sourcery_reactions").update(change).await
        };
        for reactor in ["gone", "sales"] {
            set(values! { reactor: reactor, claimed_until: None::<i64> }).await?;
            let mut row = known.clone();
            row.reactor = reactor.to_owned();
            let before = clock().await?;
            app.job(react("unknown", &row)).await.assert_succeeded();
            let left: Vec<(i64, i64)> = db::table("sourcery_reactions")
                .select(["queue_at", "claimed_until"])
                .get()
                .await?;
            assert_eq!(left.len(), 1);
            assert_after(Some(left[0].0), before, 60_000).await?;
            assert_after(Some(left[0].1), before, 60_000).await?;
        }
        set(values! { reactor: "mail", claimed_until: None::<i64> }).await?;
        let shapes = [("order.placed", 99), ("order.new", 1)];
        for (event, shape) in shapes {
            db::table("sourcery_events")
                .update(values! { event: event, shape: shape })
                .await?;
            time_passes("unknown").await?;
            app.job(react("unknown", &known)).await.assert_succeeded();
            assert_eq!(mails("unknown"), [] as [i64; 0]);
            let row = reactions("unknown").await?.remove(0);
            assert_eq!(row.queue_at, row.claimed_until);
            assert!(row.queue_at > Some(1));
        }

        db::table("sourcery_events")
            .update(values! { event: "order.placed", shape: 1 })
            .await?;
        time_passes("unknown").await?;
        push(&poller).await?;
        assert_eq!(
            waiting_reports("reactor_unknown"),
            [] as [&str; 0],
            "a job took the reaction"
        );
        work(&app).await;
        assert_eq!(mails("unknown"), [1]);
        assert_eq!(db::table("failed_jobs").count().await?, 0);

        place("unknown", "2", 1).await?;
        run("mail", "unknown", LIMITS).await?;
        let mut row = reactions("unknown").await?.remove(0);
        row.position = 1;
        let failed = app.job(react("unknown", &row)).await;
        failed.assert_failed_with::<Error>();
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_events_of_a_reactor_carry_the_correlation_and_the_causation_of_the_event() {
    deployed("reactor_causes", async |app| {
        let poller = started(&app).await?;
        metadata::add("user_id", 7);
        place("chain", "1", 1).await?;
        run("ship", "chain", LIMITS).await?;
        push(&poller).await?;
        work(&app).await;

        let events: Vec<(String, Uuid, serde_json::Value)> = db::table("sourcery_events")
            .select(["event", "id", "metadata"])
            .filter(col("tenant_id").eq("chain"))
            .order_by("version")
            .get()
            .await?;
        let [(_, placed, of_placed), (shipped, _, of_shipped)] = events.as_slice() else {
            panic!("two events: {events:?}");
        };
        assert_eq!(shipped, "order.shipped");
        assert_eq!(of_placed.get("causation_id"), None);
        assert_eq!(
            *of_shipped,
            serde_json::json!({
                "correlation_id": of_placed["correlation_id"],
                "causation_id": placed.to_string(),
            })
        );
        drain("chain").await?;
        assert_eq!(run("ship", "chain", LIMITS).await?, ran(1, Ended::Done));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_reactor_never_replays_and_restarts() {
    deployed("reactor_commands", async |app| {
        started(&app).await?;
        place("", "1", 1).await?;
        run("mail", "", LIMITS).await?;
        app.command("sourcery:replay mail").await.assert_failed();
        let error = redhaven_sourcery::__private::replay("mail")
            .await
            .unwrap_err();
        assert_eq!(
            sourcery(&error).to_string(),
            "`mail` is a reactor, and a reactor never replays: each effect of its old events, \
             such as a mail, would happen again; to handle old events once, write a command of \
             the application that reads them"
        );
        db::table("sourcery_checkpoints")
            .update(values! { stopped: true, attempts: 10_i32 })
            .await?;
        place("", "2", 1).await?;
        assert_eq!(run("mail", "", LIMITS).await?, ran(0, Ended::Stopped));
        app.command("sourcery:restart mail")
            .await
            .assert_successful();
        assert_eq!(run("mail", "", LIMITS).await?, ran(1, Ended::Done));
        restart("mail", "").await?;
        assert_eq!(reactions("").await?.len(), 2);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_event_of_no_aggregate_stops_the_reactor_after_the_events_before_it() {
    deployed("reactor_no_aggregate", async |app| {
        started(&app).await?;
        place("no_aggregate", "1", 3).await?;
        let third = event_at("no_aggregate", 3).await?.unwrap();
        db::table("sourcery_events")
            .filter(col("id").eq(third))
            .update(values! { aggregate: "cart" })
            .await?;
        assert_eq!(
            run("mail", "no_aggregate", LIMITS).await?,
            ran(2, Ended::Stopped)
        );
        assert_eq!(reactions("no_aggregate").await?.len(), 2);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn tables_without_the_reactions_are_not_migrated_and_count_no_attempt() {
    deployed("reactor_tables", async |app| {
        started(&app).await?;
        place("tables", "1", 1).await?;
        db::default_connection()?
            .query("DROP TABLE sourcery_reactions")
            .statement()
            .await?;
        let error = run("mail", "tables", LIMITS).await.unwrap_err();
        assert!(matches!(sourcery(&error), Error::NotMigrated), "{error}");
        let attempts: Option<i32> = db::table("sourcery_checkpoints").value("attempts").await?;
        assert_eq!(attempts, Some(0));
        db::default_connection()?
            .query("DROP TABLE sourcery_reactors")
            .statement()
            .await?;
        let error = run("mail", "tables", LIMITS).await.unwrap_err();
        assert!(matches!(sourcery(&error), Error::NotMigrated), "{error}");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_sync_queue_runs_the_reactions_in_the_tick_and_a_failing_one_holds_no_other_back() {
    deployed_on("reactor_sync", "sync", async |app| {
        let poller = started(&app).await?;
        place("sync", "1", 3).await?;
        run("mail", "sync", LIMITS).await?;
        fail("sync", 1);
        let before = clock().await?;
        let error = push(&poller).await.unwrap_err();
        assert!(
            error.to_string().contains("the mail server is down"),
            "{error}"
        );
        let rows = reactions("sync").await?;
        let (new, failed): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|row| row.queue_at == Some(0));
        assert_eq!(failed.len(), 1, "the tick stopped at the first failure");
        assert_after(failed[0].queue_at, before, 60_000).await?;

        push(&poller).await?;
        assert_eq!(mails("sync").len(), 2);
        assert!(new.iter().all(|row| mails("sync").contains(&row.position)));
        time_passes("sync").await?;
        push(&poller).await?;
        assert_eq!(mails("sync"), [1, 2, 3]);
        assert_eq!(reactions("sync").await?, []);

        place("sync", "2", 1).await?;
        run("mail", "sync", LIMITS).await?;
        db::table("sourcery_events")
            .update(values! { shape: 99_i32 })
            .await?;
        let before = clock().await?;
        push(&poller).await?;
        let waits = reactions("sync").await?.remove(0);
        assert_after(waits.queue_at, before, 60_000).await?;
        Ok(())
    })
    .await;
}

/// Real appends of 4 tenants, in tasks beside each other, the ticks of the poller, and a real
/// worker, all at once, with nothing that stops: each event has its effect once.
#[laravel::test]
async fn each_event_has_its_effect_once_while_appends_the_poller_and_a_worker_run_together() {
    const TENANTS: [&str; 4] = ["churn_1", "churn_2", "churn_3", "chain_churn"];
    const APPENDS: u64 = 8;
    deployed("reactor_churn", async |app| {
        let poller = started(&app).await?;
        let appends = TENANTS.into_iter().flat_map(|tenant| {
            (0..2).map(move |writer| async move {
                for n in 0..APPENDS {
                    let places = |order: &Order| order.place(n + 1);
                    let order = stream::<Order>(format!("{writer}-{n}"));
                    let execute = order.execute(places);
                    redhaven_tenant_contract::enter(scope(tenant), execute).await?;
                }
                Ok::<_, laravel::Error>(())
            })
        });
        let writers = laravel::task::spawn(together(appends.collect::<Vec<_>>()));

        let started = Instant::now();
        loop {
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            slot(&app, 0).await;
            push(&poller).await?;
            work_on(&app, " --max-jobs=20").await;
            let events = db::table("sourcery_events").count().await?;
            let unpositioned = db::table("sourcery_unpositioned").count().await?;
            let left = db::table("sourcery_reactions").count().await?;
            let signals = db::table("sourcery_signals").count().await?;
            let done = writers.is_finished() && events == 5 * 2 * APPENDS;
            if done && unpositioned == 0 && left == 0 && signals == 0 {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(120),
                "{events} events, {unpositioned} without a position, {left} reactions, and \
                 {signals} signals are left"
            );
        }
        for done in writers.await? {
            done?;
        }

        let placed: Vec<(String, i64)> = db::table("sourcery_positions")
            .join(
                "sourcery_events",
                col("sourcery_events.id").eq(col("sourcery_positions.event_id")),
            )
            .select([
                "sourcery_positions.tenant_id",
                "sourcery_positions.position",
            ])
            .filter(col("sourcery_events.event").eq("order.placed"))
            .get()
            .await?;
        assert_eq!(placed.len(), 4 * 2 * 8);
        let mut effects: BTreeMap<(String, i64), u32> = BTreeMap::new();
        for mail in MAILS.lock().unwrap().iter() {
            if TENANTS.contains(&mail.0.as_str()) {
                *effects.entry(mail.clone()).or_default() += 1;
            }
        }
        let expected: BTreeMap<_, _> = placed.into_iter().map(|placed| (placed, 1)).collect();
        assert_eq!(effects, expected);
        assert_eq!(db::table("failed_jobs").count().await?, 0);
        Ok(())
    })
    .await;
}
