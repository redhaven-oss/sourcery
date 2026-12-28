//! Several processes that visit tenants at once: each `sourcery:work`, and the holder of the lease.
//! Each test has a database of its own, as in `tests/poller.rs`, and an application for each
//! process. On SQLite, only the holder visits, so most of these tests need a server.

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::scoped::scope;
use common::{Order, OrderPlaced, OrderShipped, bounded, slot};
use laravel::db::{self, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{Claimed, Next, Poller, claim, finish, read_signals};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};
use tokio::sync::Notify;

const MS: fn(u64) -> Duration = Duration::from_millis;

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

/// A handler held open at the first event of a tenant, until the test releases it.
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

/// The tenants whose first handler waits, once.
static GATES: Mutex<Vec<(String, Arc<Gate>)>> = Mutex::new(Vec::new());

/// Each error that Sourcery reported, as text.
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn gate(tenant: &str) -> Arc<Gate> {
    let gate = Arc::new(Gate::default());
    let at = (tenant.to_owned(), Arc::clone(&gate));
    GATES.lock().unwrap().push(at);
    gate
}

async fn worked(projector: &str, recorded: &Recorded) -> laravel::Result<()> {
    let gate = {
        let mut gates = GATES.lock().unwrap();
        let at = gates.iter().position(|(of, _)| *of == recorded.tenant);
        at.map(|at| gates.remove(at).1)
    };
    if let Some(gate) = gate {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
    db::table("worked")
        .insert(values! {
            projector: projector,
            tenant_id: recorded.tenant.as_str(),
            position: recorded.position,
        })
        .await?;
    Ok(())
}

#[projector(name = "a_one")]
async fn one(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    worked("a_one", recorded).await
}

#[projector(name = "b_two")]
async fn two(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    worked("b_two", recorded).await
}

/// An application for each of `N` processes, on a new database with the table of the handlers.
async fn processes<const N: usize>(
    name: &'static str,
    test: impl AsyncFnOnce([Application; N]) -> laravel::Result<()>,
) {
    let deployment = Deployment::new(name);
    let apps = std::array::from_fn(|_| {
        deployment
            .configure()
            .with_errors(|errors, _| {
                errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
            })
            .create()
    });
    let first: &Application = &apps[0];
    deployment
        .run(first.clone(), async || {
            let id = match driver() {
                Driver::Postgres => "BIGSERIAL PRIMARY KEY",
                Driver::MySql | Driver::MariaDb => "BIGINT AUTO_INCREMENT PRIMARY KEY",
                Driver::Sqlite => "INTEGER PRIMARY KEY",
            };
            db::default_connection()?
                .query(db::AssertSqlSafe(format!(
                    "CREATE TABLE worked (id {id}, projector VARCHAR(20) NOT NULL, tenant_id \
                     VARCHAR(63) NOT NULL, position BIGINT NOT NULL)"
                )))
                .statement()
                .await?;
            test(apps).await
        })
        .await;
}

async fn poller(app: &Application) -> Poller {
    Poller::clone(&*app.resolve::<Poller>().await)
}

/// Gives `app` the free lease, or renews it.
async fn lead(app: &Application) -> laravel::Result<()> {
    let poller = poller(app).await;
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(poller.holds());
    Ok(())
}

/// Makes `app` a process of `sourcery:work`, which finds the lease held by another process.
async fn work(app: &Application) -> laravel::Result<()> {
    let poller = poller(app).await;
    poller.work(std::future::ready(())).await?;
    assert!(!poller.holds(), "another process holds the lease");
    Ok(())
}

async fn append(tenant: &str) -> laravel::Result<()> {
    let id = laravel::str::uuid().to_string();
    redhaven_tenant_contract::enter(scope(tenant), async move {
        stream::<Order>(id).execute(|order| order.place(1)).await
    })
    .await?;
    Ok(())
}

/// The positions that `projector` handled and committed for `tenant`, in the order of the writes.
async fn done(projector: &str, tenant: &str) -> laravel::Result<Vec<i64>> {
    db::table("worked")
        .filter(col("projector").eq(projector) & col("tenant_id").eq(tenant))
        .order_by("id")
        .pluck("position")
        .await
}

async fn both_did(tenant: &str) -> laravel::Result<Vec<i64>> {
    let (one, two) = (done("a_one", tenant).await?, done("b_two", tenant).await?);
    assert_eq!(one, two, "`{tenant}`");
    Ok(one)
}

/// The signals of `tenant`: each one's `not_before` and `attempts`, in the order of their IDs.
async fn signals(tenant: &str) -> laravel::Result<Vec<(i64, i32)>> {
    db::table("sourcery_signals")
        .select(["not_before", "attempts"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("id")
        .get()
        .await
}

async fn add_signals(tenant: &str, rows: usize, not_before: i64, attempts: i32) {
    let row = || values! { tenant_id: tenant, not_before: not_before, attempts: attempts };
    let rows: Vec<_> = (0..rows).map(|_| row()).collect();
    db::table("sourcery_signals").insert(rows).await.unwrap();
}

/// The database's clock, in milliseconds since 1970, as the signals store it.
async fn clock() -> laravel::Result<i64> {
    add_signals("clock", 1, 0, 0).await;
    let Claimed::Visit { continuation, .. } = claim(read_signals("clock").await?).await? else {
        panic!("the claim of one signal visits");
    };
    let not_before = signals("clock").await?[0].0;
    finish("clock", continuation, None).await?;
    Ok(not_before - 30_000)
}

/// Makes each signal that waits due now, as when its time passed.
async fn time_passes() -> laravel::Result<()> {
    db::table("sourcery_signals")
        .filter(col("not_before").gt(1_i64))
        .update(values! { not_before: 1_i64 })
        .await?;
    Ok(())
}

/// Starts a tick of slot 0 of `app`, and waits until its visit is in the handler of `gate`.
async fn visit_in_progress(app: &Application, gate: &Gate) -> tokio::task::JoinHandle<()> {
    let app = app.clone();
    let visit = laravel::task::spawn(async move { slot(&app, 0).await });
    bounded(
        "the start of the handler",
        "no visit runs it",
        gate.entered.notified(),
    )
    .await;
    visit
}

#[laravel::test]
async fn sourcery_work_visits_without_the_lease_and_no_other_process_does() {
    processes("workers_visit", async |[holder, other]| {
        lead(&holder).await?;
        append("visited").await?;
        slot(&other, 0).await;
        assert_eq!(
            both_did("visited").await?,
            [0; 0],
            "a server or a queue worker"
        );

        work(&other).await?;
        slot(&other, 0).await;
        if driver() == Driver::Sqlite {
            assert_eq!(
                both_did("visited").await?,
                [0; 0],
                "on SQLite, only the holder of the lease visits"
            );
            slot(&holder, 0).await;
        }
        assert_eq!(both_did("visited").await?, [1]);
        assert_eq!(signals("visited").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_worker_without_the_lease_never_looks_for_a_build() {
    processes("workers_build", async |[holder, worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        lead(&holder).await?;
        work(&worker).await?;
        let statements = common::statements();
        let looks = || {
            let statements = std::mem::take(&mut *statements.lock().unwrap());
            let builds = |sql: &&String| sql.to_ascii_lowercase().contains("not exists");
            statements.iter().filter(builds).count()
        };
        slot(&worker, 0).await;
        assert_eq!(looks(), 0);
        slot(&holder, 0).await;
        assert!(
            looks() > 0,
            "the holder looks for a tenant without a checkpoint"
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_worker_that_loses_the_lease_goes_on_with_its_visits() {
    processes("workers_lose", async |[app]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        let poller = poller(&app).await;
        poller.work(std::future::ready(())).await?;
        assert!(poller.holds());
        for tenant in ["lost_1", "lost_2"] {
            append(tenant).await?;
        }
        slot(&app, 0).await;
        db::table("sourcery_poller")
            .update(values! { holder: "0.7-another" })
            .await?;
        poller.lease_at(Instant::now(), Duration::ZERO).await?;
        assert!(!poller.holds());
        slot(&app, 0).await;
        assert_eq!(both_did("lost_1").await?, [1]);
        assert_eq!(both_did("lost_2").await?, [1]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_signal_that_comes_during_a_visit_waits_for_its_end_alone() {
    processes("workers_during", async |[holder, worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        lead(&holder).await?;
        work(&worker).await?;
        let gate = gate("during");
        append("during").await?;
        let visit = visit_in_progress(&worker, &gate).await;
        append("during").await?;
        let while_it_runs = signals("during").await?;
        assert!(matches!(while_it_runs[..], [(1.., 1), (0, 0)]));

        slot(&holder, 0).await;
        assert_eq!(
            signals("during").await?,
            while_it_runs,
            "the holder leaves the tenant alone"
        );
        gate.release.notify_one();
        visit.await?;
        assert_eq!(signals("during").await?, [(0, 0)]);
        slot(&holder, 0).await;
        assert_eq!(both_did("during").await?, [1, 2]);
        assert_eq!(signals("during").await?, []);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn two_visits_of_one_tenant_at_once_project_each_event_once_in_order() {
    processes("workers_twice", async |[holder, worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        lead(&holder).await?;
        work(&worker).await?;
        append("twice").await?;
        slot(&worker, 0).await;
        assert_eq!(both_did("twice").await?, [1]);
        let gate = gate("twice");
        append("twice").await?;
        let visit = visit_in_progress(&worker, &gate).await;
        append("twice").await?;
        time_passes().await?;
        slot(&holder, 0).await;
        assert_eq!(
            both_did("twice").await?,
            [1],
            "the first visit holds the checkpoints, and the second passes them"
        );
        let left = signals("twice").await?;
        assert!(
            matches!(left[..], [(1.., 1)]),
            "the second visit took the signal of the crash, and tries again: {left:?}"
        );

        gate.release.notify_one();
        visit.await?;
        assert_eq!(
            signals("twice").await?,
            left,
            "it ends its own signal alone"
        );
        time_passes().await?;
        slot(&holder, 0).await;
        assert_eq!(both_did("twice").await?, [1, 2, 3]);
        assert_eq!(signals("twice").await?, []);
        Ok(())
    })
    .await;
}

/// The name of a holder of 0.6: a plain UUID.
const OLDER: &str = "0b9f4b8e-52c5-4b7a-9d53-7f0d1c2a3e4f";

async fn held_by(holder: &str) -> laravel::Result<()> {
    db::table("sourcery_poller")
        .update(values! { holder: holder })
        .await?;
    Ok(())
}

/// A lease tick of `app`, for a process that never takes a free lease in the test.
async fn look(app: &Application) -> laravel::Result<()> {
    let poller = poller(app).await;
    poller
        .lease_at(Instant::now(), Duration::from_mins(1))
        .await
}

#[laravel::test]
async fn beside_an_older_holder_a_worker_is_a_spare_until_the_lease_is_free_or_held_by_0_7() {
    processes("workers_spare", async |[worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        held_by(OLDER).await?;
        work(&worker).await?;
        let statements = common::statements();
        for (tenant, holder) in [("spare_1", ""), ("spare_2", "0.7-another")] {
            append(tenant).await?;
            statements.lock().unwrap().clear();
            slot(&worker, 0).await;
            let mut sent = std::mem::take(&mut *statements.lock().unwrap());
            sent.retain(|sql| sql.contains("sourcery_signals"));
            assert_eq!(sent, [""; 0], "a spare neither polls nor visits");

            held_by(holder).await?;
            look(&worker).await?;
            slot(&worker, 0).await;
            assert_eq!(both_did(tenant).await?, [1], "the holder is `{holder}`");
            held_by(OLDER).await?;
            look(&worker).await?;
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_older_process_that_takes_the_lease_during_a_visit_delays_a_change_by_the_continuation_at_most()
 {
    processes("workers_older", async |[worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        held_by("0.7-another").await?;
        work(&worker).await?;
        let gate = gate("older");
        append("older").await?;
        let visit = visit_in_progress(&worker, &gate).await;
        append("older").await?;
        held_by(OLDER).await?;
        look(&worker).await?;

        let rows: Vec<(i64, i64, i32)> = db::table("sourcery_signals")
            .select(["id", "not_before", "attempts"])
            .order_by("id")
            .get()
            .await?;
        let [(continuation, until, attempts), (fresh, 0, 0)] = rows[..] else {
            panic!("the continuation of the visit, and the signal of the append: {rows:?}");
        };
        db::transaction(async |_| {
            let deleted = db::table("sourcery_signals")
                .filter(col("id").is_in([continuation, fresh]))
                .delete()
                .await?;
            assert_eq!(deleted, 2);
            let copy = values! { tenant_id: "older", not_before: until, attempts: attempts };
            db::table("sourcery_signals").insert(copy).await?;
            Ok(())
        })
        .await?;

        gate.release.notify_one();
        visit.await?;
        assert_eq!(both_did("older").await?, [1]);
        assert_eq!(
            signals("older").await?,
            [(until, attempts)],
            "the copy of 0.6 waits as long as the continuation did"
        );
        time_passes().await?;
        held_by("0.7-another").await?;
        look(&worker).await?;
        slot(&worker, 0).await;
        assert_eq!(both_did("older").await?, [1, 2]);
        assert_eq!(signals("older").await?, []);
        Ok(())
    })
    .await;
}

/// The statements and the starts of transactions from now on, each one as it tries to run.
fn begins() -> Arc<AtomicUsize> {
    let begins = Arc::new(AtomicUsize::new(0));
    db::manager().before_starting_transaction({
        let begins = Arc::clone(&begins);
        move |_, _| {
            begins.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    });
    begins
}

#[laravel::test]
async fn a_claim_that_reads_no_signal_or_a_wait_is_lost_and_opens_no_transaction() {
    processes("workers_lost", async |[_app]| {
        let later = clock().await? + 60_000;
        add_signals("lost", 1, later, 3).await;
        add_signals("lost", 2, 0, 0).await;
        let before = signals("lost").await?;

        let begins = begins();
        assert_eq!(claim(read_signals("lost").await?).await?, Claimed::Lost);
        assert_eq!(claim(read_signals("none").await?).await?, Claimed::Lost);
        assert_eq!(begins.load(Ordering::Relaxed), 0);
        assert_eq!(signals("lost").await?, before);

        time_passes().await?;
        let claimed = claim(read_signals("lost").await?).await?;
        assert!(
            matches!(claimed, Claimed::Visit { attempts: 3, .. }),
            "the wait ended, and its attempts go on: {claimed:?}"
        );
        assert!(matches!(signals("lost").await?[..], [(_, 4)]));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_poll_leaves_out_each_signal_of_a_tenant_that_waits_so_a_page_of_them_blocks_no_other() {
    processes("workers_page", async |[holder]| {
        let now = clock().await?;
        add_signals("fails", 1, now + 60_000, 3).await;
        add_signals("fails", 600, 0, 0).await;
        add_signals("fails", 600, 1, 0).await;
        add_signals("free_now", 1, 0, 0).await;
        add_signals("free_later", 1, 2, 0).await;
        add_signals("a_retry_with_no_attempts", 1, now + 60_000, 0).await;
        add_signals("a_retry_with_no_attempts", 1, 0, 0).await;
        add_signals("its_wait_ended", 1, now - 1, 3).await;
        add_signals("its_wait_ended", 1, 0, 0).await;
        add_signals("past_5_minutes", 1, now + 86_400_000, 3).await;
        add_signals("past_5_minutes", 1, 0, 0).await;
        let statements = common::statements();
        lead(&holder).await?;
        for _ in 0..5 {
            slot(&holder, 0).await;
        }

        let left: Vec<String> = db::table("sourcery_signals").pluck("tenant_id").await?;
        assert_eq!(left.len(), 1_201);
        assert!(left.iter().all(|tenant| tenant == "fails"));
        let locks = |sql: &&String| {
            let sql = sql.to_ascii_lowercase();
            sql.contains("sourcery_signals")
                && (sql.contains("for update") || sql.contains("share"))
        };
        assert_eq!(statements.lock().unwrap().iter().find(locks), None);

        time_passes().await?;
        slot(&holder, 0).await;
        assert_eq!(signals("fails").await?, [], "one claim takes each row");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn on_mysql_and_mariadb_a_poll_scans_no_table_for_the_tenants_that_wait() {
    processes("workers_plan", async |[holder]| {
        if !matches!(driver(), Driver::MySql | Driver::MariaDb) {
            return Ok(());
        }
        add_signals("fails", 1, clock().await? + 60_000, 3).await;
        for tenant in 0..2_000 {
            add_signals(&format!("due_{tenant}"), 1, 0, 0).await;
        }
        let connection = db::default_connection()?;
        connection
            .query("ANALYZE TABLE sourcery_signals")
            .select()
            .await?;
        let statements = common::statements();
        lead(&holder).await?;
        slot(&holder, 0).await;
        let mut polls = std::mem::take(&mut *statements.lock().unwrap());
        polls.retain(|sql| sql.contains("not in (select"));
        assert!(
            polls.len() >= 2,
            "each poll reads what is due, twice: {polls:?}"
        );
        for sql in polls {
            let (until, limit) = sql.rsplit_once("+ ?").expect("the end of the waits");
            let sql = format!("EXPLAIN FORMAT=JSON {until}+ 300000{limit}").replace('?', "0");
            let plan: Vec<(String,)> = connection.query(db::AssertSqlSafe(sql)).select_as().await?;
            let plan = &plan[0].0;
            assert!(
                !plan.contains(r#""access_type": "ALL""#),
                "`FORCE INDEX` keeps the subquery on the index: {plan}"
            );
        }
        Ok(())
    })
    .await;
}

/// Fails each insert into `sourcery_signals` as a deadlock, `times` times. SQLite has no deadlock:
/// there, it fails as busy.
async fn deadlocks() -> Arc<AtomicUsize> {
    let base = common::unique_violation().await;
    let left = Arc::new(AtomicUsize::new(0));
    db::manager().before_executing({
        let left = Arc::clone(&left);
        move |query| {
            let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
            let fails = sql.starts_with("insert into sourcery_signals")
                && left
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok();
            if !fails {
                return Ok(());
            }
            let kind = match query.driver {
                Driver::Sqlite => ErrorKind::Busy,
                _ => ErrorKind::Deadlock,
            };
            Err(common::server_error(&base, kind, Some(1213)))
        }
    });
    left
}

#[laravel::test]
async fn a_deadlock_loses_a_claim_and_a_finish_runs_again_twice() {
    processes("workers_deadlock", async |[_app]| {
        let deadlocks = deadlocks().await;
        add_signals("deadlock", 1, 0, 0).await;
        if driver() != Driver::Sqlite {
            deadlocks.store(1, Ordering::Relaxed);
            let claimed = claim(read_signals("deadlock").await?).await?;
            assert_eq!(claimed, Claimed::Lost, "the next poll finds the tenant");
            assert_eq!(signals("deadlock").await?, [(0, 0)]);
        }
        let claimed = claim(read_signals("deadlock").await?).await?;
        let Claimed::Visit { continuation, .. } = claimed else {
            panic!("no other claim runs: {claimed:?}");
        };
        let left = signals("deadlock").await?;

        let now = Some(Next {
            delay: 0,
            attempts: 0,
        });
        deadlocks.store(3, Ordering::Relaxed);
        let finished = finish("deadlock", continuation, now).await;
        assert!(finished.is_err(), "the third deadlock is an error");
        assert_eq!(signals("deadlock").await?, left);
        deadlocks.store(2, Ordering::Relaxed);
        finish("deadlock", continuation, now).await?;
        assert_eq!(signals("deadlock").await?, [(0, 0)]);
        Ok(())
    })
    .await;
}

/// The reports that the visits lag.
fn lags() -> usize {
    let reported = REPORTED.lock().unwrap();
    let lags = |error: &&String| error.starts_with("the visits lag");
    reported.iter().filter(lags).count()
}

#[laravel::test]
async fn the_holder_alone_reports_visits_that_lag_and_only_of_signals_that_still_wait() {
    processes("workers_lag", async |[holder, worker]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        lead(&holder).await?;
        work(&worker).await?;
        let lags_after = async |minute: Duration| {
            for app in [&holder, &worker] {
                poller(app).await.use_times(|times| times.minute = minute);
            }
        };
        let tenants = ["lag_1", "lag_2", "lag_3"];
        for tenant in tenants {
            append(tenant).await?;
        }
        for app in [&worker, &holder] {
            slot(app, 0).await;
        }
        laravel::task::sleep(MS(250)).await;
        let waits = signals_of(&tenants).await?;
        assert_eq!(waits, 1, "each process visited a tenant");
        for _ in 0..3 {
            slot(&worker, 0).await;
        }
        assert_eq!(signals_of(&tenants).await?, 0);
        append("lag_4").await?;
        lags_after(Duration::ZERO).await;
        slot(&holder, 0).await;
        assert_eq!(
            lags(),
            0,
            "another process visited what the holder's queue holds"
        );

        for tenant in tenants {
            append(tenant).await?;
        }
        slot(&worker, 0).await;
        laravel::task::sleep(MS(250)).await;
        slot(&worker, 0).await;
        assert_eq!(lags(), 0, "a worker without the lease reports none");
        for _ in 0..3 {
            slot(&worker, 0).await;
        }
        assert_eq!(signals_of(&tenants).await?, 0);
        for tenant in ["lag_5", "lag_6"] {
            append(tenant).await?;
        }
        lags_after(Duration::from_mins(1)).await;
        lead(&holder).await?;
        slot(&holder, 0).await;
        laravel::task::sleep(MS(250)).await;
        lags_after(Duration::ZERO).await;
        slot(&holder, 0).await;
        assert_eq!(lags(), 1, "the second poll still finds the newest one");
        Ok(())
    })
    .await;
}

async fn signals_of(tenants: &[&str]) -> laravel::Result<u64> {
    db::table("sourcery_signals")
        .filter(col("tenant_id").is_in(tenants.iter().copied()))
        .count()
        .await
}

const TENANTS: [&str; 5] = ["storm_1", "storm_2", "storm_3", "storm_4", "storm_5"];
const EVENTS: usize = 40;

/// Runs `step` again and again in a task of its own, until `ended`.
fn repeat<F: Future<Output = ()> + Send>(
    ended: &Arc<AtomicBool>,
    step: impl Fn() -> F + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let ended = Arc::clone(ended);
    laravel::task::spawn(async move {
        while !ended.load(Ordering::Relaxed) {
            step().await;
        }
    })
}

/// Three processes visit five tenants. Beside them, the time of each continuation passes while its
/// visit runs, so visits of one tenant overlap; a process claims and dies; and the lease moves.
#[laravel::test]
async fn any_interleaving_of_workers_and_crashes_projects_each_event_once_in_order() {
    processes("workers_storm", async |apps: [Application; 3]| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        let ended = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for app in &apps {
            poller(app).await.work(std::future::ready(())).await?;
            for n in 0..3 {
                let app = app.clone();
                tasks.push(repeat(&ended, move || {
                    let app = app.clone();
                    async move { slot(&app, n).await }
                }));
            }
        }
        let pollers = [
            poller(&apps[0]).await,
            poller(&apps[1]).await,
            poller(&apps[2]).await,
        ];
        tasks.push(repeat(&ended, move || {
            let pollers = pollers.clone();
            async move {
                for poller in &pollers {
                    laravel::task::sleep(MS(300)).await;
                    poller.release().await.unwrap();
                    for poller in &pollers {
                        let now = Instant::now();
                        poller.lease_at(now, Duration::ZERO).await.unwrap();
                    }
                }
            }
        }));
        tasks.push(repeat(&ended, || async {
            laravel::task::sleep(MS(20)).await;
            drop(time_passes().await);
        }));
        tasks.push(repeat(&ended, || async {
            for tenant in TENANTS {
                laravel::task::sleep(MS(30)).await;
                claim(read_signals(tenant).await.unwrap()).await.unwrap();
            }
        }));
        let appends = TENANTS.map(|tenant| {
            laravel::task::spawn(async move {
                for _ in 0..EVENTS {
                    append(tenant).await?;
                    laravel::task::sleep(MS(15)).await;
                }
                Ok::<_, laravel::Error>(())
            })
        });
        for append in appends {
            append.await??;
        }
        let all = TENANTS.len() * EVENTS * 2;
        let waiting = Instant::now();
        while db::table("worked").count().await? < u64::try_from(all)? {
            assert!(
                waiting.elapsed() < Duration::from_secs(40),
                "the workers project each event: {} of {all}",
                db::table("worked").count().await?
            );
            laravel::task::sleep(MS(50)).await;
        }
        ended.store(true, Ordering::Relaxed);
        for task in tasks {
            task.await?;
        }
        let each_once: Vec<i64> = (1..=i64::try_from(EVENTS)?).collect();
        for tenant in TENANTS {
            assert_eq!(both_did(tenant).await?, each_once, "`{tenant}`");
        }
        let failed: HashSet<String> = db::table("sourcery_checkpoints")
            .filter(col("last_error").is_not_null())
            .pluck("last_error")
            .await?
            .into_iter()
            .collect();
        assert_eq!(failed, HashSet::new(), "no round counts for nothing");
        Ok(())
    })
    .await;
}
