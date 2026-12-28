//! The hard stop of a part of a visit: the cancel, the kill, and a handler that hangs. Each test has
//! a database of its own, as in `tests/poller.rs`, and gives its poller short times, so that no test
//! waits 20 seconds.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::{Order, OrderPlaced, OrderShipped, bounded, slot};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{Poller, Times};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};
use redhaven_tenant_contract::Current;

const MS: fn(u64) -> Duration = Duration::from_millis;
const HOUR: Duration = Duration::from_hours(1);

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

/// Each event that a handler started: the projector, the tenant, the position, and the connection.
static STARTED: Mutex<Vec<(&str, String, i64, String)>> = Mutex::new(Vec::new());

/// Each error that Sourcery reported, as text.
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Whether the handlers of the tenants that hang may return.
static RELEASED: AtomicBool = AtomicBool::new(false);

/// How long the handler of each tenant that blocks its thread does so.
const BLOCKED: Duration = Duration::from_millis(1_800);

fn started(projector: &'static str, recorded: &Recorded) -> laravel::Result<usize> {
    let connection = db::default_connection()?.name().to_owned();
    let mut started = STARTED.lock().unwrap();
    started.push((
        projector,
        recorded.tenant.clone(),
        recorded.position.unwrap(),
        connection,
    ));
    let times = started.iter().filter(|(of, tenant, position, _)| {
        (*of, tenant, *position) == (projector, &recorded.tenant, recorded.position.unwrap())
    });
    Ok(times.count())
}

#[projector(name = "a_work")]
async fn work(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    let first_time = started("a_work", recorded)? == 1;
    let connection = db::default_connection()?;
    match (recorded.tenant.as_str(), recorded.position.unwrap()) {
        ("stop_long", 2) => {
            let sql = match connection.driver() {
                Driver::Postgres => "SELECT CAST(pg_sleep(60) AS TEXT)",
                Driver::MySql | Driver::MariaDb => "SELECT CAST(SLEEP(60) AS CHAR)",
                Driver::Sqlite => {
                    laravel::task::sleep(Duration::from_mins(1)).await;
                    return Ok(());
                }
            };
            connection.query(sql).select().await?;
        }
        ("stop_awaits" | "stop_queue" | "stop_unreached" | "stop_unanswered" | "stop_build", _) => {
            laravel::task::sleep(Duration::from_mins(1)).await;
        }
        ("stop_blocks" | "stop_unkilled" | "stop_build_blocks", _) if first_time => {
            std::thread::sleep(BLOCKED);
        }
        ("stop_ended", _) if first_time => {
            let sql = match connection.driver() {
                Driver::Postgres => "SET LOCAL idle_in_transaction_session_timeout = '200ms'",
                Driver::MySql => "SET SESSION wait_timeout = 1",
                Driver::MariaDb => "SET SESSION idle_transaction_timeout = 1",
                Driver::Sqlite => return Ok(()),
            };
            connection.query(sql).statement().await?;
            std::thread::sleep(BLOCKED);
        }
        ("stop_hangs", _) => {
            while !RELEASED.load(Ordering::Relaxed) {
                std::thread::sleep(MS(10));
            }
        }
        ("stop_batch" | "stop_batch_again", _) => laravel::task::sleep(MS(150)).await,
        ("stop_late", 2) => {
            laravel::task::sleep(MS(2100)).await;
            return Err(laravel::Error::msg("the second event fails"));
        }
        ("stop_locks", _) => return Err(lock_wait_timeout()),
        _ => {}
    }
    Ok(())
}

#[projector(name = "b_next")]
async fn next(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    started("b_next", recorded)?;
    std::future::ready(Ok(())).await
}

/// The database's error for a lock wait past its timeout.
fn lock_wait_timeout() -> laravel::Error {
    let base = LOCK_WAIT.lock().unwrap().clone().expect("the test's error");
    let mut server = base
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .expect("a database error")
        .clone();
    (server.kind, server.code, server.mysql_errno) = match driver() {
        Driver::Postgres => (ErrorKind::Other, Some("55P03".to_owned()), None),
        Driver::MySql | Driver::MariaDb => (ErrorKind::Other, None, Some(1205)),
        Driver::Sqlite => (ErrorKind::Busy, Some("5".to_owned()), None),
    };
    laravel::Error::from(DatabaseError::Database(server))
}

/// A database error that `lock_wait_timeout` changes.
static LOCK_WAIT: Mutex<Option<laravel::Error>> = Mutex::new(None);

/// The positions that `projector` started for `tenant`, in order.
fn started_by(projector: &str, tenant: &str) -> Vec<i64> {
    STARTED
        .lock()
        .unwrap()
        .iter()
        .filter(|(of, for_tenant, ..)| (*of, for_tenant.as_str()) == (projector, tenant))
        .map(|(_, _, position, _)| *position)
        .collect()
}

/// The connections that `projector` ran on for `tenant`, in order.
fn connections_of(projector: &str, tenant: &str) -> Vec<String> {
    STARTED
        .lock()
        .unwrap()
        .iter()
        .filter(|(of, for_tenant, ..)| (*of, for_tenant.as_str()) == (projector, tenant))
        .map(|(.., connection)| connection.clone())
        .collect()
}

/// The reports that hold each text of `texts`.
fn reports(texts: &[&str]) -> Vec<String> {
    REPORTED
        .lock()
        .unwrap()
        .iter()
        .filter(|report| texts.iter().all(|text| report.contains(text)))
        .cloned()
        .collect()
}

/// An application that keeps each error that Sourcery reports in `REPORTED`.
fn app(deployment: &Deployment) -> Application {
    deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

/// An application whose cancels and kills go to `port`, where no database is.
fn app_without_control(deployment: &Deployment, port: u16, wait: Duration) -> Application {
    deployment
        .configure()
        .with_config(move |config, _| {
            let scheme = match std::env::var("SOURCERY_TEST_DATABASE") {
                Ok(url) if url.starts_with("postgres") => "postgres",
                Ok(url) if url.starts_with("mariadb") => "mariadb",
                _ => "mysql",
            };
            let url = format!("{scheme}://x:y@127.0.0.1:{port}/x");
            let mut down = laravel::config::database::ConnectionConfig::new(url);
            down.acquire_timeout = wait.into();
            config.database.add_connection("sourcery_control", down);
        })
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

async fn append(tenant: &str, events: u64) -> laravel::Result<()> {
    let append = async {
        for _ in 0..events {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
        }
        Ok(())
    };
    Box::pin(redhaven_tenant_contract::enter(
        Current::Tenant(tenant.into()),
        append,
    ))
    .await
}

/// The poller of `app`, with the lease and the times of `change`.
async fn poller(app: &Application, change: impl FnOnce(&mut Times)) -> Poller {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller.use_times(change);
    poller
        .lease_at(Instant::now(), Duration::ZERO)
        .await
        .unwrap();
    assert!(poller.holds());
    poller
}

/// Runs the slot 0 once, with a watchdog tick each 20 milliseconds beside it.
async fn watched_slot(app: &Application, poller: &Poller) {
    let watchdog = watch(poller);
    slot(app, 0).await;
    watchdog.abort();
}

fn watch(poller: &Poller) -> tokio::task::JoinHandle<()> {
    let poller = poller.clone();
    laravel::task::spawn(async move {
        loop {
            poller.watch_parts_at(Instant::now());
            laravel::task::sleep(MS(20)).await;
        }
    })
}

/// Waits until `done` holds, 15 seconds at most.
async fn until(what: &str, mut done: impl AsyncFnMut() -> laravel::Result<bool>) {
    let waiting = async {
        while !done().await.unwrap() {
            laravel::task::sleep(MS(20)).await;
        }
    };
    laravel::task::timeout(Duration::from_secs(15), waiting)
        .await
        .unwrap_or_else(|_| panic!("within 15 s, {what}"));
}

/// Each checkpoint of `tenant` in the order of the projectors: its position, its attempts, its
/// error, and whether it is stopped.
async fn checkpoints(tenant: &str) -> laravel::Result<Vec<(i64, i32, String, bool)>> {
    let rows: Vec<(i64, i32, Option<String>, bool)> = db::table("sourcery_checkpoints")
        .select(["position", "attempts", "last_error", "stopped"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("projector")
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(|(position, attempts, error, stopped)| {
            (position, attempts, error.unwrap_or_default(), stopped)
        })
        .collect())
}

/// The signals of `tenant`: each one's `not_before` and `attempts`.
async fn signals(tenant: &str) -> laravel::Result<Vec<(i64, i32)>> {
    db::table("sourcery_signals")
        .select(["not_before", "attempts"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("id")
        .get()
        .await
}

/// Makes each signal and each next attempt of `tenant` due now.
async fn time_passes(tenant: &str) -> laravel::Result<()> {
    db::table("sourcery_signals")
        .filter(col("tenant_id").eq(tenant))
        .update(values! { not_before: 0_i64, attempts: 0_i32 })
        .await?;
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant))
        .update(values! { next_attempt_at: None::<i64> })
        .await?;
    Ok(())
}

async fn holder() -> laravel::Result<String> {
    Ok(db::table("sourcery_poller")
        .value("holder")
        .await?
        .unwrap_or_default())
}

/// Short times of a cancel, for a handler that yields.
fn cancels_soon(times: &mut Times) {
    times.cancel = MS(500);
    times.answer = MS(200);
}

/// Short times of a kill, for a handler that blocks its thread, which no cancel reaches.
fn kills_soon(times: &mut Times) {
    times.kill = MS(1_300);
    times.hung = Duration::from_secs(10);
}

/// A handler that is at work past the stop: its round ends, and counts once. The stop comes after the
/// 2 seconds of a visit, as in production, so the next projector runs in the next visit.
async fn is_stopped_and_counts(name: &'static str, tenant: &'static str) {
    let deployment = Deployment::new(name);
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append(tenant, 2).await?;
            let poller = poller(&app, |times| {
                cancels_soon(times);
                times.cancel = MS(2_200);
            })
            .await;
            let begun = Instant::now();
            slot(&app, 0).await;

            assert!(begun.elapsed() < Duration::from_secs(10));
            let found = checkpoints(tenant).await?;
            assert_eq!(found.len(), 1, "the visit's 2 seconds are over: {found:?}");
            assert_eq!((found[0].0, found[0].1, found[0].3), (0, 1, false));
            assert!(found[0].2.starts_with("the round ran 20 s"), "{found:?}");
            let each_once: &[i64] = if tenant == "stop_long" { &[1, 2] } else { &[1] };
            assert_eq!(
                started_by("a_work", tenant),
                each_once,
                "no round runs the events again after the stop"
            );
            assert_eq!(
                signals(tenant).await?,
                [(0, 0)],
                "the next visit is due at once"
            );

            let example = format!("`{tenant}` after position 0");
            let texts = ["`a_work` ran 20 s", "1 round of 1 tenant,", &example];
            assert_eq!(reports(&texts), [""; 0]);
            app.tick("sourcery:watchdog").await?;
            assert_eq!(reports(&texts).len(), 1, "the watchdog reports the round");

            db::table("sourcery_checkpoints")
                .filter(col("tenant_id").eq(tenant))
                .increment("next_attempt_at", 60_000_i64)
                .await?;
            poller
                .lease_at(Instant::now(), Duration::ZERO)
                .await
                .unwrap();
            slot(&app, 0).await;
            let found = checkpoints(tenant).await?;
            assert_eq!(found[0].1, 1, "the stopped projector waits for its retry");
            assert_eq!(
                (found[1].0, found[1].1),
                (2, 0),
                "the next projector runs in the next visit"
            );
            let rows = signals(tenant).await?;
            assert!(
                matches!(rows[..], [(1.., 0)]),
                "the retry is due later: {rows:?}"
            );

            time_passes(tenant).await?;
            slot(&app, 0).await;
            assert_eq!(checkpoints(tenant).await?[0].1, 2);
            poller.watch_parts_at(Instant::now());
            assert_eq!(reports(&texts).len(), 1, "one report a minute");
            poller.release().await?;
            assert_eq!(
                reports(&texts).len(),
                2,
                "a process that releases the lease reports what is left"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_long_statement_is_cancelled_and_counts_and_the_next_projector_runs_in_the_next_visit() {
    is_stopped_and_counts("stop_long", "stop_long").await;
}

#[laravel::test]
async fn a_handler_that_awaits_other_work_past_the_stop_is_ended_and_counts() {
    is_stopped_and_counts("stop_awaits", "stop_awaits").await;
}

#[laravel::test]
async fn the_count_of_a_stopped_round_waits_for_the_lock_of_its_checkpoint() {
    let deployment = Deployment::new("stop_queue");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            append("stop_queue", 1).await?;
            poller(&app, |times| {
                cancels_soon(times);
                times.cancel = MS(1_500);
            })
            .await;
            let locker = laravel::task::spawn(async {
                until("the round starts", async || {
                    Ok(!started_by("a_work", "stop_queue").is_empty())
                })
                .await;
                db::transaction(async |_| {
                    db::table("sourcery_checkpoints")
                        .select(["position"])
                        .filter(col("tenant_id").eq("stop_queue"))
                        .lock_for_update()
                        .first::<i64>()
                        .await?;
                    laravel::task::sleep(MS(700)).await;
                    Ok(())
                })
                .await
            });
            slot(&app, 0).await;
            locker.await.expect("the locker doesn't panic")?;

            assert_eq!(
                checkpoints("stop_queue").await?[0].1,
                1,
                "a transaction that got the lock at the stop held it, and the count waited"
            );
            Ok(())
        })
        .await;
}

/// A handler that blocks its thread past the kill, and then returns: its round counts once, on a
/// fresh connection, and its visit leaves the continuation of its claim.
async fn is_killed_and_counts(name: &'static str, tenant: &'static str) {
    let deployment = Deployment::new(name);
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite && tenant == "stop_ended" {
                return Ok(());
            }
            append(tenant, 1).await?;
            let poller = poller(&app, kills_soon).await;
            watched_slot(&app, &poller).await;

            let found = checkpoints(tenant).await?;
            assert_eq!(found.len(), 1, "the visit ended: {found:?}");
            assert_eq!((found[0].0, found[0].1, found[0].3), (0, 1, false));
            assert!(found[0].2.starts_with("the round ran 20 s"), "{found:?}");
            let rows = signals(tenant).await?;
            assert!(
                matches!(rows[..], [(1.., 1)]),
                "the visit wrote no finish, so the continuation of its claim is left: {rows:?}"
            );
            poller.watch_parts_at(Instant::now());
            let example = format!("`{tenant}` after position 0");
            assert_eq!(reports(&["`a_work` ran 20 s", &example]).len(), 1);
            assert_eq!(
                reports(&["within 30 s", &format!("`{tenant}`")]),
                [""; 0],
                "a handler that returned after its kill never hung"
            );

            time_passes(tenant).await?;
            poller
                .lease_at(Instant::now(), Duration::ZERO)
                .await
                .unwrap();
            watched_slot(&app, &poller).await;
            let found = checkpoints(tenant).await?;
            assert_eq!(
                found
                    .iter()
                    .map(|(position, attempts, ..)| (*position, *attempts))
                    .collect::<Vec<_>>(),
                [(1, 0), (1, 0)],
                "the kill ends no later part of the slot"
            );
            if driver() != Driver::Sqlite {
                assert_eq!(
                    connections_of("a_work", tenant),
                    ["sourcery_visit_0_0", "sourcery_visit_0_1"]
                );
            }
            assert_eq!(signals(tenant).await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_handler_that_blocks_past_the_kill_and_returns_counts_once_and_its_visit_writes_no_finish()
 {
    is_killed_and_counts("stop_blocks", "stop_blocks").await;
}

#[laravel::test]
async fn a_kill_of_a_session_that_the_database_already_ended_counts() {
    is_killed_and_counts("stop_ended", "stop_ended").await;
}

#[laravel::test]
async fn a_cancel_or_a_kill_that_reaches_no_database_counts_nothing() {
    let deployment = Deployment::new("stop_unreached");
    let app = app_without_control(&deployment, 1, MS(300));
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            append("stop_unreached", 1).await?;
            let poller = poller(&app, cancels_soon).await;
            slot(&app, 0).await;
            let found = checkpoints("stop_unreached").await?;
            assert_eq!(found, [(0, 0, String::new(), false)]);
            let rows = signals("stop_unreached").await?;
            assert!(
                matches!(rows[..], [(1.., 0)]),
                "the visit of an outage keeps the attempts: {rows:?}"
            );

            db::table("sourcery_signals").delete().await?;
            append("stop_unkilled", 1).await?;
            poller.use_times(|times| {
                times.cancel = Duration::from_secs(20);
                kills_soon(times);
            });
            watched_slot(&app, &poller).await;
            let found = checkpoints("stop_unkilled").await?;
            assert_eq!(found, [(0, 0, String::new(), false)]);
            let rows = signals("stop_unkilled").await?;
            assert!(matches!(rows[..], [(1.., 1)]), "{rows:?}");
            assert_eq!(
                connections_of("a_work", "stop_unkilled"),
                ["sourcery_visit_0_1"],
                "a cancel with no answer can still arrive, so the next part has a new session"
            );
            poller.watch_parts_at(Instant::now());
            assert_eq!(reports(&["ran 20 s", "`stop_unreached`"]), [""; 0]);
            assert_eq!(reports(&["ran 20 s", "`stop_unkilled`"]), [""; 0]);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_part_that_ended_before_the_reply_of_its_kill_is_an_outage_and_not_hung() {
    let deployment = Deployment::new("stop_unanswered");
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    let port = silent.local_addr().expect("its address").port();
    let app = app_without_control(&deployment, port, Duration::from_mins(1));
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            append("stop_unanswered", 1).await?;
            let poller = poller(&app, |times| {
                times.cancel = MS(300);
                times.reply = MS(1_000);
                times.answer = MS(100);
                times.kill = MS(1_200);
                times.hung = MS(800);
            })
            .await;
            watched_slot(&app, &poller).await;

            assert_eq!(started_by("a_work", "stop_unanswered"), [1]);
            let found = checkpoints("stop_unanswered").await?;
            assert_eq!(found, [(0, 0, String::new(), false)], "it counts nothing");
            let rows = signals("stop_unanswered").await?;
            assert!(
                matches!(rows[..], [(1.., 1)]),
                "the kill was sent, so the visit wrote no finish: {rows:?}"
            );
            assert_eq!(reports(&["`stop_unanswered`"]), [""; 0]);
            Ok(())
        })
        .await;
    drop(silent);
}

/// Fails the first `left` updates of a checkpoint on the connection that stops a hung projector.
fn fail_records(left: usize) -> Arc<AtomicUsize> {
    let failures = Arc::new(AtomicUsize::new(left));
    db::manager().before_executing({
        let failures = Arc::clone(&failures);
        move |query| {
            let sql = query.sql.to_ascii_lowercase();
            let records = query.connection == "sourcery_control"
                && sql.starts_with("update")
                && sql.contains("sourcery_checkpoints");
            let left = |left: usize| left.checked_sub(1);
            if records
                && failures
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, left)
                    .is_ok()
            {
                return Err(laravel::Error::msg("the record fails"));
            }
            Ok(())
        }
    });
    failures
}

/// What a process does while its slot 0 hangs in `a_work`: a visit of another tenant leaves out
/// `a_work`, and the process releases its lease and takes it no more.
async fn skips_the_projector_and_the_lease(
    app: &Application,
    poller: &Poller,
) -> laravel::Result<()> {
    append("stop_other", 1).await?;
    bounded(
        "the visit of another tenant",
        "the hung slot blocks the others",
        app.tick("sourcery:slot:1"),
    )
    .await?;
    assert_eq!(
        started_by("a_work", "stop_other"),
        [0; 0],
        "the process skips it"
    );
    assert_eq!(started_by("b_next", "stop_other"), [1]);
    let rows = signals("stop_other").await?;
    assert!(matches!(rows[..], [(1.., 0)]), "{rows:?}");

    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(!poller.holds());
    assert_eq!(holder().await?, "", "the lease is free");
    poller
        .lease_at(Instant::now() + HOUR, Duration::ZERO)
        .await?;
    assert!(!poller.holds(), "it takes no lease while the thread lives");

    append("stop_waits", 1).await?;
    bounded(
        "a tick of the process of `sourcery:work`",
        "a process with a hung slot waits for a tenant",
        app.tick("sourcery:slot:1"),
    )
    .await?;
    let started = started_by("b_next", "stop_waits");
    assert_eq!(started, [0; 0], "without the lease, it visits no tenant");
    assert_eq!(signals("stop_waits").await?, [(0, 0)]);
    Ok(())
}

/// What the process does once the hung handler returned.
async fn takes_the_lease_and_runs_the_projector_again(
    app: &Application,
    poller: &Poller,
) -> laravel::Result<()> {
    time_passes("stop_other").await?;
    db::table("sourcery_signals")
        .filter(col("tenant_id").eq("stop_hangs"))
        .delete()
        .await?;
    append("stop_other", 1).await?;
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(poller.holds(), "the process takes the lease again");
    until("the projector runs again", async || {
        time_passes("stop_other").await?;
        slot(app, 0).await;
        Ok(!started_by("a_work", "stop_other").is_empty())
    })
    .await;
    assert_eq!(checkpoints("stop_hangs").await?[0].0, 0);
    Ok(())
}

#[laravel::test]
async fn a_handler_that_never_returns_stops_its_projector_and_gives_the_lease_away() {
    let deployment = Deployment::new("stop_hangs");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_hangs", 1).await?;
            let on_a_server = driver() != Driver::Sqlite;
            let poller = poller(&app, |times| {
                times.kill = MS(500);
                times.hung = MS(300);
            })
            .await;
            poller.work(std::future::ready(())).await?;
            let failures = fail_records(2);
            let watchdog = watch(&poller);
            let hanging = laravel::task::spawn({
                let app = app.clone();
                async move { app.tick("sourcery:slot:0").await }
            });
            let hung = ["`a_work` stopped", "`stop_hangs`", "within 30 s"];
            until("the watchdog reports the hung handler", async || {
                Ok(!reports(&hung).is_empty())
            })
            .await;
            let report = reports(&hung).remove(0);
            for text in [
                "at the event after position 0, after 1 attempts",
                "on the event at position 1: it blocks, or it never yields to the runtime",
                "runs `a_work` for no tenant while that thread lives",
                "left its visits and the poller's lease to another process",
                "run `sourcery:restart a_work stop_hangs`",
            ] {
                assert!(report.contains(text), "{text}: {report}");
            }

            if on_a_server {
                until(
                    "a record that failed runs again until the checkpoint is stopped",
                    async || {
                        let found = checkpoints("stop_hangs").await?;
                        Ok(found[0].3 && found[0].2.contains("on the event at position 1"))
                    },
                )
                .await;
                assert_eq!(failures.load(Ordering::Relaxed), 0);

                skips_the_projector_and_the_lease(&app, &poller).await?;
            }
            assert_eq!(reports(&hung).len(), 1, "one report");
            watchdog.abort();
            assert!(watchdog.await.is_err());
            let still = ["`stop_hangs`", "its thread still runs after 1 h"];
            poller.watch_parts_at(Instant::now() + HOUR + Duration::from_secs(1));
            assert_eq!(reports(&still).len(), 1);
            poller.watch_parts_at(Instant::now() + HOUR + Duration::from_secs(1));
            assert_eq!(reports(&still).len(), 1, "one report an hour");

            RELEASED.store(true, Ordering::Relaxed);
            bounded("the hung visit", "its handler returned", hanging)
                .await
                .expect("the slot doesn't panic")?;
            assert_eq!(
                reports(&["`stop_hangs`", "it was slow, not stuck"]).len(),
                1
            );
            let rows = signals("stop_hangs").await?;
            assert!(
                matches!(rows[..], [(1.., 1)]),
                "a hung visit writes no finish: {rows:?}"
            );
            until("the checkpoint is stopped", async || {
                poller.watch_parts_at(Instant::now());
                Ok(checkpoints("stop_hangs").await?[0].3)
            })
            .await;
            assert_eq!(
                reports(&["ran 20 s", "`stop_hangs`"]),
                [""; 0],
                "the hung round is reported as hung alone"
            );

            takes_the_lease_and_runs_the_projector_again(&app, &poller).await?;
            assert_eq!(reports(&hung).len(), 1, "the record reports nothing more");
            Ok(())
        })
        .await;
}

/// Blocks the thread of the first statement that `matches`, once `armed`, for `pause`.
fn block_a_statement(
    armed: &Arc<AtomicBool>,
    matches: fn(&str) -> bool,
    pause: impl Fn() + Send + Sync + 'static,
) {
    let armed = Arc::clone(armed);
    db::manager().before_executing(move |query| {
        let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
        if matches(&sql) && armed.swap(false, Ordering::Relaxed) {
            pause();
        }
        Ok(())
    });
}

fn reads_the_waiting_events(sql: &str) -> bool {
    sql.starts_with("select") && sql.contains("sourcery_unpositioned")
}

#[laravel::test]
async fn a_step_that_runs_past_the_stop_fails_its_visit_and_starts_no_round() {
    let deployment = Deployment::new("stop_step");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_step", 1).await?;
            poller(&app, cancels_soon).await;
            db::manager().before_executing(|query| {
                let sql = query.sql.to_ascii_lowercase();
                if ["unpositioned", "heads"]
                    .iter()
                    .any(|table| sql.contains(table))
                {
                    std::thread::sleep(MS(300));
                }
                Ok(())
            });
            slot(&app, 0).await;

            let rows = signals("stop_step").await?;
            assert!(
                matches!(rows[..], [(1.., 1)]),
                "the failed step counts on the signal: {rows:?}"
            );
            assert_eq!(db::table("sourcery_positions").count().await?, 0);
            assert_eq!(started_by("a_work", "stop_step"), [0; 0]);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_that_never_returns_is_a_failing_visit_and_gives_the_lease_away() {
    let deployment = Deployment::new("stop_hung_step");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_hung_step", 1).await?;
            let poller = poller(&app, |times| {
                times.kill = MS(200);
                times.hung = MS(200);
            })
            .await;
            let armed = Arc::new(AtomicBool::new(true));
            let released = Arc::new(AtomicBool::new(false));
            block_a_statement(&armed, reads_the_waiting_events, {
                let released = Arc::clone(&released);
                move || {
                    while !released.load(Ordering::Relaxed) {
                        std::thread::sleep(MS(10));
                    }
                }
            });
            let watchdog = watch(&poller);
            let hanging = laravel::task::spawn({
                let app = app.clone();
                async move { app.tick("sourcery:slot:0").await }
            });
            let hung = [
                "`stop_hung_step` failed 1 times",
                "at the step",
                "within 30 s",
            ];
            until("the watchdog reports the hung step", async || {
                Ok(!reports(&hung).is_empty())
            })
            .await;
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            assert!(!poller.holds());
            assert_eq!(holder().await?, "");

            released.store(true, Ordering::Relaxed);
            bounded("the hung visit", "its step returned", hanging)
                .await
                .expect("the slot doesn't panic")?;
            watchdog.abort();
            assert_eq!(reports(&hung).len(), 1);
            let rows = signals("stop_hung_step").await?;
            assert!(matches!(rows[..], [(1.., 1)]), "{rows:?}");
            assert_eq!(started_by("a_work", "stop_hung_step"), [0; 0]);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_killed_read_that_the_framework_runs_again_starts_no_transaction_of_its_part() {
    let deployment = Deployment::new("stop_read_again");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_read_again", 1).await?;
            let poller = poller(&app, kills_soon).await;
            let armed = Arc::new(AtomicBool::new(true));
            let exists = |sql: &str| {
                sql.starts_with("select exists") && sql.contains("sourcery_checkpoints")
            };
            block_a_statement(&armed, exists, || std::thread::sleep(BLOCKED));
            watched_slot(&app, &poller).await;

            assert!(!armed.load(Ordering::Relaxed));
            assert_eq!(
                checkpoints("stop_read_again").await?,
                [],
                "the read ran again on a new session, and the part went no further"
            );
            let rows = signals("stop_read_again").await?;
            assert!(matches!(rows[..], [(1.., 1)]), "{rows:?}");

            time_passes("stop_read_again").await?;
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            watched_slot(&app, &poller).await;
            assert_eq!(started_by("a_work", "stop_read_again"), [1]);
            Ok(())
        })
        .await;
}

/// A batch of 10 slow events: the first visit commits a part of it, and wants a visit now.
async fn goes_on(tenant: &'static str, commit_fails: bool) {
    let deployment = Deployment::new(tenant);
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append(tenant, 10).await?;
            poller(&app, |times| times.batch = Duration::ZERO).await;
            if commit_fails {
                let failed = AtomicBool::new(false);
                db::manager().before_executing(move |query| {
                    let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                    if sql.starts_with("update sourcery_checkpoints set position")
                        && !failed.swap(true, Ordering::Relaxed)
                    {
                        return Err(laravel::Error::msg(
                            "the first round fails after its events",
                        ));
                    }
                    Ok(())
                });
            }
            slot(&app, 0).await;

            let (position, attempts, ..) = checkpoints(tenant).await?[0].clone();
            assert!(
                (1..10).contains(&position),
                "the round committed the events it had: {position}"
            );
            assert_eq!(attempts, 0);
            assert_eq!(signals(tenant).await?, [(0, 0)], "it wants a visit now");
            until("the next visits end the batch", async || {
                slot(&app, 0).await;
                Ok(checkpoints(tenant).await?[0].0 == 10)
            })
            .await;
            if !commit_fails {
                assert_eq!(
                    started_by("a_work", tenant),
                    (1..=10).collect::<Vec<_>>(),
                    "each event ran once"
                );
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_slow_batch_commits_the_events_it_handled_and_the_next_visit_goes_on() {
    goes_on("stop_batch", false).await;
}

#[laravel::test]
async fn a_slow_batch_that_runs_one_event_at_a_time_goes_on_in_the_next_visit_too() {
    goes_on("stop_batch_again", true).await;
}

#[laravel::test]
async fn a_lock_wait_past_its_timeout_is_reported_with_its_cause_when_the_lease_is_lost() {
    let deployment = Deployment::new("stop_locks");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            *LOCK_WAIT.lock().unwrap() = Some(common::unique_violation().await);
            append("stop_locks", 1).await?;
            let poller = poller(&app, |_| {}).await;
            slot(&app, 0).await;

            assert_eq!(checkpoints("stop_locks").await?[0].1, 1);
            let texts = [
                "`a_work` waited more than 10 s for a lock",
                "`stop_locks` after position 0",
                "never stops the projector",
            ];
            assert_eq!(reports(&texts), [""; 0]);
            db::table("sourcery_poller")
                .update(values! { holder: "0.7-another" })
                .await?;
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            assert!(!poller.holds());
            assert_eq!(reports(&texts).len(), 1);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_failure_late_in_a_batch_counts_after_the_events_before_it_commit() {
    let deployment = Deployment::new("stop_late");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_late", 2).await?;
            poller(&app, |times| times.batch = MS(2000)).await;
            slot(&app, 0).await;

            let (position, attempts, ..) = checkpoints("stop_late").await?[0].clone();
            assert_eq!((position, attempts), (1, 1));
            assert_eq!(started_by("a_work", "stop_late"), [1, 2, 1]);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_visit_that_panics_leaves_no_part_for_the_watchdog() {
    let deployment = Deployment::new("stop_panics");
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append("stop_panics", 1).await?;
            let poller = poller(&app, |_| {}).await;
            let armed = Arc::new(AtomicBool::new(true));
            block_a_statement(&armed, reads_the_waiting_events, || panic!("a panic"));
            slot(&app, 0).await;

            assert!(!armed.load(Ordering::Relaxed));
            for hours in 1..=2 {
                poller.watch_parts_at(Instant::now() + HOUR * hours);
                laravel::task::sleep(MS(100)).await;
            }
            assert_eq!(reports(&["`stop_panics`", "within 30 s"]), [""; 0]);
            Ok(())
        })
        .await;
}

/// A visit of the builder past the stop: its round counts on the checkpoint, which stays building,
/// and the visit writes no signal.
async fn a_build_is_stopped_and_counts(tenant: &'static str, change: fn(&mut Times)) {
    let deployment = Deployment::new(tenant);
    let app = app(&deployment);
    deployment
        .run(app.clone(), async || {
            append(tenant, 1).await?;
            common::scoped::position(tenant, redhaven_sourcery::__private::LIMITS).await?;
            db::table("sourcery_signals").delete().await?;
            let poller = poller(&app, change).await;
            watched_slot(&app, &poller).await;

            let found = checkpoints(tenant).await?;
            assert_eq!(found.len(), 1, "the builder ran one projector: {found:?}");
            assert_eq!((found[0].0, found[0].1, found[0].3), (0, 1, false));
            assert!(found[0].2.starts_with("the round ran 20 s"), "{found:?}");
            let since: Vec<Option<i64>> = db::table("sourcery_checkpoints")
                .pluck("building_since")
                .await?;
            assert!(matches!(since[..], [Some(_)]), "{since:?}");
            assert_eq!(signals(tenant).await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_cancelled_visit_of_the_builder_counts_and_signals_nothing() {
    a_build_is_stopped_and_counts("stop_build", cancels_soon).await;
}

#[laravel::test]
async fn a_killed_visit_of_the_builder_counts_and_signals_nothing() {
    a_build_is_stopped_and_counts("stop_build_blocks", kills_soon).await;
}
