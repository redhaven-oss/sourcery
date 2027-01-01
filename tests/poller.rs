//! The poller: the lease, the signals, and the visits. Each test has an application in the
//! `production` environment, on a database of its own, as in `tests/production.rs`. A test that
//! stands for two processes has two applications on one database, each with a poller of its own.
//! No test compares a clock: each passes the instants that the lease reads.

mod common;

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::{Order, OrderPlaced, OrderShipped, bounded, slot};
use laravel::db::{self, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{Claimed, Poller, Read, claim, finish, watch_at};
use redhaven_sourcery::{EventSet, Recorded, projector, stream};

const SECOND: Duration = Duration::from_secs(1);

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

/// Each handler that ran, in order: the projector, the tenant, the position, and the memo of its
/// visit's context. The handlers write nothing else.
static RAN: Mutex<Vec<(&str, String, i64, u64)>> = Mutex::new(Vec::new());

/// How long `slow` takes for each event of a tenant `in_flight…`.
const IN_FLIGHT: Duration = Duration::from_secs(3);

/// How long `slow` takes for each event of a tenant `lags_...`.
const LAGS: Duration = Duration::from_millis(300);

/// How long `slow` takes for each event of the tenant `budget`.
static SLOW: Mutex<Duration> = Mutex::new(Duration::ZERO);

/// Where each handler ran: the tenant, the thread, the name of the default connection, and, on
/// PostgreSQL, the lock timeout of its transaction.
static WHERE: Mutex<Vec<(String, std::thread::ThreadId, String, String)>> = Mutex::new(Vec::new());

async fn ran(projector: &'static str, recorded: &Recorded) -> laravel::Result<()> {
    let connection = db::default_connection()?;
    let lock_timeout = if connection.driver() == Driver::Postgres {
        connection
            .query("SELECT current_setting('lock_timeout')")
            .scalar::<String>()
            .await?
            .unwrap_or_default()
    } else {
        String::new()
    };
    WHERE.lock().unwrap().push((
        recorded.tenant.clone(),
        std::thread::current().id(),
        connection.name().to_owned(),
        lock_timeout,
    ));
    let memo = laravel::once(|| async { fastrand_u64() }).await;
    RAN.lock().unwrap().push((
        projector,
        recorded.tenant.clone(),
        recorded.position.unwrap(),
        memo,
    ));
    Ok(())
}

/// A number that differs from call to call.
fn fastrand_u64() -> u64 {
    RandomState::new().hash_one(Instant::now())
}

#[projector(name = "a_first")]
async fn first(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    match recorded.tenant.as_str() {
        "idle" => {
            laravel::task::sleep(IDLE).await;
            db::default_connection()?
                .query("SELECT 1")
                .scalar::<i64>()
                .await?;
        }
        "drives" => {
            let (entered, blocks) = tokio::sync::oneshot::channel();
            let (done, frees) = std::sync::mpsc::channel();
            let blocked = common::spawn(async move {
                entered.send(()).unwrap();
                frees.recv_timeout(SECOND * 5).is_ok()
            });
            blocks.await?;
            db::default_connection()?
                .query("SELECT 2")
                .scalar::<i64>()
                .await?;
            done.send(()).ok();
            *DROVE.lock().unwrap() = Some(blocked.await?);
        }
        "elsewhere" => {
            db::using_connection("down", async {
                db::default_connection()?
                    .query("SELECT 1")
                    .scalar::<i64>()
                    .await
            })
            .await?;
        }
        _ => {}
    }
    ran("a_first", recorded).await
}

/// Whether a statement of the handler `first` ended for the tenant `drives` while a task blocked the
/// runtime of the application, which has one thread in a test.
static DROVE: Mutex<Option<bool>> = Mutex::new(None);

/// How long `first` waits inside its round for the tenant `idle`: past the 10 seconds after which
/// the server ends a session that sits in a transaction.
const IDLE: Duration = Duration::from_secs(11);

#[projector(name = "b_slow")]
async fn slow(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    if recorded.tenant == "budget" {
        let pause = *SLOW.lock().unwrap();
        laravel::task::sleep(pause).await;
    }
    if recorded.tenant.starts_with("lags") {
        laravel::task::sleep(LAGS).await;
    }
    if recorded.tenant.starts_with("in_flight") {
        laravel::task::sleep(IN_FLIGHT).await;
    }
    ran("b_slow", recorded).await
}

#[projector(name = "c_second")]
async fn second(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    ran("c_second", recorded).await
}

/// The handlers that ran for `tenant`, in order.
fn ran_for(tenant: &str) -> Vec<(&'static str, i64, u64)> {
    RAN.lock()
        .unwrap()
        .iter()
        .filter(|(_, of, _, _)| of == tenant)
        .map(|(projector, _, position, memo)| (*projector, *position, *memo))
        .collect()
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

/// The lease's row: its holder and its beat.
async fn lease() -> laravel::Result<(String, i64)> {
    Ok(db::table("sourcery_poller")
        .select(["holder", "beat"])
        .filter(col("id").eq(1_i16))
        .first()
        .await?
        .unwrap())
}

/// The database's clock, in milliseconds since 1970, as the signals store it.
async fn clock() -> laravel::Result<i64> {
    let sql = match driver() {
        Driver::Postgres => "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)",
        Driver::MySql | Driver::MariaDb => {
            "SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) DIV \
             1000 AS SIGNED)"
        }
        Driver::Sqlite => "SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
    };
    Ok(db::default_connection()?
        .query(sql)
        .scalar()
        .await?
        .unwrap())
}

async fn poller(app: &Application) -> Poller {
    Poller::clone(&*app.resolve::<Poller>().await)
}

/// The signals of `tenant`, as a claim reads them.
async fn read_signals(tenant: &str) -> laravel::Result<Read> {
    bounded(
        format!("the read of the signals of `{tenant}`"),
        "it never leaves the loop over its pages",
        redhaven_sourcery::__private::read_signals(tenant),
    )
    .await
}

async fn take(app: &Application) {
    let poller = poller(app).await;
    poller
        .lease_at(Instant::now(), Duration::ZERO)
        .await
        .unwrap();
    assert!(
        poller.holds(),
        "the poller of the test takes the free lease"
    );
}

#[laravel::test]
async fn the_provider_adds_the_signals_and_the_lease_with_its_one_row() {
    let deployment = Deployment::new("poller_tables");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            assert_eq!(lease().await?, (String::new(), 0));
            assert_eq!(signals("").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn an_append_signals_its_tenant_in_its_own_transaction() {
    let deployment = Deployment::new("poller_signal");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            assert_eq!(signals("").await?, [(0, 0)]);

            let rolled_back = db::transaction(async |_| {
                stream::<Order>("8").execute(|order| order.place(1)).await?;
                Err::<(), _>(laravel::Error::msg("roll back"))
            })
            .await;
            let error = rolled_back.unwrap_err();
            assert_eq!(error.to_string(), "roll back", "{error:?}");
            assert_eq!(
                signals("").await?,
                [(0, 0)],
                "a rolled back append signals nothing"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn one_process_holds_the_lease_and_another_waits() {
    let deployment = Deployment::new("poller_one_holder");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start, Duration::ZERO).await?;

            assert!(first.holds());
            assert!(!second.holds());
            assert_eq!(lease().await?, (first.me(), 1));
            for beat in 1..=19 {
                let now = start + SECOND * beat;
                first.lease_at(now, Duration::ZERO).await?;
                second.lease_at(now, Duration::ZERO).await?;
                assert!(first.holds() && first.valid(now));
                assert!(!second.holds(), "a renewed lease stays with its holder");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_lease_whose_beat_stood_still_for_20_seconds_goes_to_another_process() {
    let deployment = Deployment::new("poller_takeover");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start, Duration::ZERO).await?;

            second.lease_at(start + SECOND * 19, Duration::ZERO).await?;
            assert!(!second.holds(), "19 seconds of the same beat aren't enough");
            second.lease_at(start + SECOND * 20, Duration::ZERO).await?;
            assert!(second.holds());
            assert_eq!(lease().await?.0, second.me());

            assert!(
                !first.valid(start + SECOND * 20),
                "the old holder's lease ran out 5 seconds after its last renew, long before"
            );
            first.lease_at(start + SECOND * 20, Duration::ZERO).await?;
            assert!(
                !first.holds(),
                "its renew finds another holder, and it lets go"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn two_processes_never_both_hold_a_valid_lease() {
    let deployment = Deployment::new("poller_validity");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            let renewed = start + SECOND * 3;
            first.lease_at(renewed, Duration::ZERO).await?;
            second.lease_at(renewed, Duration::ZERO).await?;
            let mut now = renewed;
            while !second.holds() {
                now += Duration::from_millis(250);
                second.lease_at(now, Duration::ZERO).await?;
                assert!(
                    !(first.valid(now) && second.valid(now)),
                    "at {:?} after the start, both leases are valid",
                    now - start
                );
            }
            assert!(now - renewed >= SECOND * 20);
            assert!(!first.valid(now));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_free_lease_goes_to_the_process_whose_wait_is_shortest() {
    let deployment = Deployment::new("poller_preference");
    let server = deployment.configure().create();
    let command = deployment.configure().create();
    deployment
        .run(server.clone(), async || {
            let start = Instant::now();
            let (server, command) = (poller(&server).await, poller(&command).await);
            server.lease_at(start, SECOND * 6).await?;
            command.lease_at(start, Duration::ZERO).await?;
            server.lease_at(start + SECOND * 6, SECOND * 6).await?;
            assert!(command.holds());
            assert!(!server.holds());
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_process_that_stops_releases_its_lease_and_the_next_takes_it_at_once() {
    let deployment = Deployment::new("poller_release");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start, Duration::ZERO).await?;
            first.release().await?;
            assert!(!first.holds());
            assert_eq!(lease().await?, (String::new(), 2));

            second.lease_at(start + SECOND, Duration::ZERO).await?;
            assert!(
                second.holds(),
                "a process with no wait takes the free lease at first sight"
            );
            first.release().await?;
            assert_eq!(
                lease().await?.0,
                second.me(),
                "a release of no lease changes nothing"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_holder_whose_poll_loop_stopped_for_30_seconds_lets_the_lease_go() {
    let deployment = Deployment::new("poller_stuck");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let start = Instant::now();
            let poller = poller(&app).await;
            poller.lease_at(start, Duration::ZERO).await?;
            poller.lease_at(start + SECOND * 29, Duration::ZERO).await?;
            assert!(poller.holds());
            poller.lease_at(start + SECOND * 30, SECOND * 6).await?;
            assert!(!poller.holds());
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_visit_runs_the_step_then_each_projector_in_the_order_of_their_names() {
    let deployment = Deployment::new("poller_visit");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("visit".into()),
                async {
                    stream::<Order>("7").execute(|order| order.place(1)).await?;
                    stream::<Order>("7").execute(Order::ship).await
                },
            )
            .await?;
            take(&app).await;
            slot(&app, 0).await;

            let ran: Vec<_> = ran_for("visit")
                .into_iter()
                .map(|(projector, position, _)| (projector, position))
                .collect();
            assert_eq!(
                ran,
                [
                    ("a_first", 1),
                    ("a_first", 2),
                    ("b_slow", 1),
                    ("b_slow", 2),
                    ("c_second", 1),
                    ("c_second", 2)
                ],
                "the step gave both events their positions, then each projector ran on them"
            );
            assert_eq!(
                signals("visit").await?,
                [],
                "a visit that ends its work leaves no signal"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn each_visit_runs_in_a_new_context_of_the_application() {
    let deployment = Deployment::new("poller_context");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let tenant = redhaven_tenant_contract::Current::Tenant("context".into());
            take(&app).await;
            for total in [1, 2] {
                redhaven_tenant_contract::enter(tenant.clone(), async {
                    stream::<Order>(total)
                        .execute(|order| order.place(total))
                        .await
                })
                .await?;
                slot(&app, 0).await;
            }

            let memos: Vec<_> = ran_for("context")
                .into_iter()
                .filter(|(projector, _, _)| *projector == "a_first")
                .map(|(_, _, memo)| memo)
                .collect();
            assert_eq!(memos.len(), 2);
            assert_ne!(
                memos.first(),
                memos.last(),
                "a `laravel::once` of one visit is gone in the next"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn no_part_starts_after_the_visit_spent_its_2_seconds_and_the_rest_wants_a_visit_now() {
    let deployment = Deployment::new("poller_budget");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            *SLOW.lock().unwrap() = Duration::from_millis(700);
            let tenant = redhaven_tenant_contract::Current::Tenant("budget".into());
            redhaven_tenant_contract::enter(tenant, async {
                for id in ["1", "2", "3"] {
                    stream::<Order>(id).execute(|order| order.place(1)).await?;
                }
                Ok::<_, laravel::Error>(())
            })
            .await?;
            take(&app).await;
            let started = Instant::now();
            slot(&app, 0).await;
            *SLOW.lock().unwrap() = Duration::ZERO;

            assert!(started.elapsed() < SECOND * 4);
            let ran: Vec<_> = ran_for("budget")
                .into_iter()
                .map(|(projector, _, _)| projector)
                .collect();
            assert_eq!(
                ran,
                [
                    "a_first", "a_first", "a_first", "b_slow", "b_slow", "b_slow"
                ],
                "`b_slow` spent the visit's 2 seconds in one round, so `c_second` didn't start"
            );
            assert_eq!(
                signals("budget").await?,
                [(0, 0)],
                "the part left wants a visit now"
            );

            slot(&app, 0).await;
            assert_eq!(ran_for("budget").len(), 9, "the next visit ends the work");
            assert_eq!(signals("budget").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn the_claim_leaves_a_continuation_30_seconds_ahead_with_one_more_attempt() {
    let deployment = Deployment::new("poller_continuation");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
            let before = clock().await?;
            let Claimed::Visit {
                continuation,
                attempts,
            } = claim(read_signals("").await?).await?
            else {
                panic!("the claim of one signal visits");
            };
            let after = clock().await?;

            assert_eq!(attempts, 0);
            let rows: Vec<(i64, i64, i32)> = db::table("sourcery_signals")
                .select(["id", "not_before", "attempts"])
                .get()
                .await?;
            let [(id, not_before, attempts)] = rows[..] else {
                panic!("one continuation replaces the signal: {rows:?}");
            };
            assert_eq!((id, attempts), (continuation, 1));
            assert!((before + 30_000..=after + 30_000).contains(&not_before));

            finish("", continuation, None).await?;
            assert_eq!(signals("").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_crash_between_the_claim_and_the_finish_visits_the_tenant_again() {
    let deployment = Deployment::new("poller_crash");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("crash".into()),
                async { stream::<Order>("7").execute(|order| order.place(1)).await },
            )
            .await?;
            let Claimed::Visit { .. } = claim(read_signals("crash").await?).await? else {
                panic!("the claim of one signal visits");
            };
            db::table("sourcery_signals")
                .update(values! { not_before: clock().await? - 1 })
                .await?;

            take(&app).await;
            slot(&app, 0).await;

            assert_eq!(
                ran_for("crash").len(),
                3,
                "the continuation came due and woke the tenant"
            );
            assert_eq!(signals("crash").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn of_two_holders_that_read_the_same_signals_one_claims_and_the_other_rolls_back() {
    let deployment = Deployment::new("poller_claims");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
            stream::<Order>("8").execute(|order| order.place(1)).await?;
            let (first, second) = (read_signals("").await?, read_signals("").await?);

            let won = claim(first).await?;
            let lost = claim(second).await?;

            let Claimed::Visit { continuation, .. } = won else {
                panic!("the first claim visits: {won:?}");
            };
            assert_eq!(lost, Claimed::Lost);
            let rows: Vec<i64> = db::table("sourcery_signals").pluck("id").await?;
            assert_eq!(rows, [continuation], "the lost claim inserted nothing");
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_signal_that_comes_after_the_read_of_a_claim_stays() {
    let deployment = Deployment::new("poller_after_the_read");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
            let read = read_signals("").await?;
            stream::<Order>("8").execute(|order| order.place(1)).await?;
            assert!(matches!(claim(read).await?, Claimed::Visit { .. }));
            assert!(matches!(signals("").await?[..], [(0, 0), (1.., 1)]));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_visit_that_fails_outside_the_projectors_counts_and_waits_longer() {
    let deployment = Deployment::new("poller_failure");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("failure".into()),
                async { stream::<Order>("7").execute(|order| order.place(1)).await },
            )
            .await?;
            db::table("sourcery_signals")
                .update(values! { attempts: 4_i32 })
                .await?;
            db::default_connection()?
                .query("DROP TABLE sourcery_unpositioned")
                .statement()
                .await?;
            let before = clock().await?;
            take(&app).await;
            slot(&app, 0).await;

            assert_eq!(
                ran_for("failure"),
                [],
                "the step failed, so no projector ran"
            );
            let rows = signals("failure").await?;
            let [(not_before, attempts)] = rows[..] else {
                panic!("the failed visit leaves one signal: {rows:?}");
            };
            assert_eq!(attempts, 5);
            assert!(
                not_before >= before + 16_000,
                "the 5th failure waits 16 seconds"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn the_poller_projects_an_append_with_no_call_of_the_test() {
    let deployment = Deployment::new("poller_serve");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let served = common::spawn(app.clone().serve("127.0.0.1:0"));
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("served".into()),
                async { stream::<Order>("7").execute(|order| order.place(1)).await },
            )
            .await?;
            let started = Instant::now();
            while ran_for("served").len() < 3 {
                assert!(
                    started.elapsed() < SECOND * 20,
                    "the server takes the free lease after 6 seconds and visits the tenant"
                );
                laravel::task::sleep(Duration::from_millis(50)).await;
            }
            served.abort();
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn without_the_provider_state_and_execute_return_no_provider_before_any_sql() {
    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(|config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", common::memory());
        })
        .create();
    app.scope(async || {
        let state = stream::<Order>("7").state().await.err().unwrap();
        let executed = stream::<Order>("7")
            .execute(|order| order.place(1))
            .await
            .unwrap_err();
        for error in [state, executed] {
            assert!(
                matches!(
                    error.downcast_ref::<redhaven_sourcery::Error>(),
                    Some(redhaven_sourcery::Error::NoProvider)
                ),
                "{error}"
            );
        }
    })
    .await;
}

#[laravel::test]
async fn a_signal_that_waits_is_not_due_until_its_time_and_one_past_5_minutes_is_due_at_once() {
    let deployment = Deployment::new("poller_due");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            for tenant in ["waits", "clamped"] {
                redhaven_tenant_contract::enter(
                    redhaven_tenant_contract::Current::Tenant(tenant.into()),
                    async { stream::<Order>("7").execute(|order| order.place(1)).await },
                )
                .await?;
            }
            let now = clock().await?;
            db::table("sourcery_signals")
                .filter(col("tenant_id").eq("waits"))
                .update(values! { not_before: now + 60_000 })
                .await?;
            db::table("sourcery_signals")
                .filter(col("tenant_id").eq("clamped"))
                .update(values! { not_before: now + 86_400_000 })
                .await?;
            take(&app).await;
            slot(&app, 0).await;
            slot(&app, 0).await;

            assert_eq!(ran_for("waits"), [], "its signal waits a minute");
            assert_eq!(signals("waits").await?, [(now + 60_000, 0)]);
            assert_eq!(
                ran_for("clamped").len(),
                3,
                "a signal more than 5 minutes ahead is due at the poll that reads from the start"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn sourcery_work_takes_a_free_lease_at_once_visits_and_leaves_the_release_to_the_shutdown() {
    let deployment = Deployment::new("poller_work");
    let app = deployment.configure().create();
    let worker = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let start = Instant::now();
            let standby = poller(&worker).await;
            standby.lease_at(start, SECOND * 3).await?;
            assert!(
                !standby.holds(),
                "a queue worker waits 3 seconds for a free lease"
            );
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("work".into()),
                async { stream::<Order>("7").execute(|order| order.place(1)).await },
            )
            .await?;

            let work = poller(&app).await;
            let mut during = None;
            work.work(async {
                let held = (work.holds(), lease().await.unwrap().0 == work.me());
                slot(&app, 0).await;
                during = Some((held, ran_for("work").len(), signals("work").await.unwrap()));
            })
            .await?;

            assert_eq!(
                during,
                Some(((true, true), 3, vec![])),
                "sourcery:work held the lease at once, and its slot visited the tenant"
            );
            assert!(
                work.holds(),
                "the lease tick of the shutdown releases the lease, once the visits in progress end"
            );
            work.release().await?;
            assert!(!work.holds());
            assert_eq!(lease().await?, (String::new(), 2));
            standby.lease_at(start + SECOND * 4, SECOND * 3).await?;
            standby.lease_at(start + SECOND * 7, SECOND * 3).await?;
            assert!(
                standby.holds(),
                "the worker takes the released lease once it saw it free for 3 seconds"
            );
            Ok(())
        })
        .await;
}

#[laravel::test(app = common::create)]
async fn project_projects_in_the_test_s_transaction_and_rolls_back_with_it() -> laravel::Result<()>
{
    redhaven_tenant_contract::enter(scope("project"), async {
        stream::<Order>("7").execute(|order| order.place(1)).await?;
        stream::<Order>("7").execute(Order::ship).await?;
        projected().await
    })
    .await?;
    let ran: Vec<_> = ran_for("project")
        .into_iter()
        .map(|(projector, position, _)| (projector, position))
        .collect();
    assert_eq!(
        ran,
        [
            ("a_first", 1),
            ("a_first", 2),
            ("b_slow", 1),
            ("b_slow", 2),
            ("c_second", 1),
            ("c_second", 2)
        ]
    );
    assert_eq!(checkpoints("project").await?, [2, 2, 2]);
    if driver() == Driver::Postgres {
        assert_eq!(
            lock_timeouts_of("project"),
            ["0"],
            "a round on the application's connection keeps the application's limits"
        );
    }

    let Some(outside) = outside_the_test().await? else {
        return Ok(());
    };
    let seen = db::using_connection(outside, async {
        let positions: Vec<i64> = db::table("sourcery_positions")
            .filter(col("tenant_id").eq("project"))
            .pluck("position")
            .await?;
        Ok::<_, laravel::Error>((checkpoints("project").await?, positions))
    })
    .await?;
    assert_eq!(
        seen,
        (vec![], vec![]),
        "no connection outside the test's transaction sees what `project` wrote, so it rolls \
         back with the test"
    );
    Ok(())
}

/// A connection to the test's database outside the test's transaction, on a server. SQLite in
/// memory has one connection alone.
async fn outside_the_test() -> laravel::Result<Option<&'static str>> {
    let Ok(url) = std::env::var("SOURCERY_TEST_DATABASE") else {
        return Ok(None);
    };
    let sql = match driver() {
        Driver::Postgres => "SELECT current_database()",
        _ => "SELECT DATABASE()",
    };
    let database: String = db::default_connection()?
        .query(sql)
        .scalar()
        .await?
        .unwrap();
    let (server, _) = url.rsplit_once('/').unwrap();
    db::manager().add_connection(
        "outside",
        laravel::config::database::ConnectionConfig::new(format!("{server}/{database}")),
    );
    Ok(Some("outside"))
}

/// The position of each checkpoint of `tenant`, in the order of the projectors' names.
async fn checkpoints(tenant: &str) -> laravel::Result<Vec<i64>> {
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant))
        .order_by("projector")
        .pluck("position")
        .await
}

/// The errors that Sourcery reported, as text, in the tests that keep them.
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[laravel::test]
async fn on_mysql_and_mariadb_a_round_on_a_session_whose_lock_wait_changed_fails_the_visit() {
    let deployment = Deployment::new("poller_session");
    let app = deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create();
    deployment
        .run(app.clone(), async || {
            if !matches!(driver(), Driver::MySql | Driver::MariaDb) {
                return Ok(());
            }
            let append = async || {
                redhaven_tenant_contract::enter(
                    redhaven_tenant_contract::Current::Tenant("session".into()),
                    async { stream::<Order>("7").execute(|order| order.place(1)).await },
                )
                .await
            };
            append().await?;
            take(&app).await;
            slot(&app, 0).await;
            assert_eq!(
                ran_for("session").len(),
                3,
                "the slot's own session runs the visit"
            );

            db::using_connection("sourcery_visit_0_0", async {
                db::default_connection()?
                    .query("SET SESSION innodb_lock_wait_timeout = 50")
                    .statement()
                    .await
            })
            .await?;
            append().await?;
            db::table("sourcery_signals")
                .update(values! { attempts: 4_i32 })
                .await?;
            slot(&app, 0).await;

            assert_eq!(
                ran_for("session").len(),
                3,
                "the step failed, so no projector ran"
            );
            let rows = signals("session").await?;
            let [(_, attempts)] = rows[..] else {
                panic!("the failed visit leaves one signal: {rows:?}");
            };
            assert_eq!(attempts, 5);
            let reported = REPORTED.lock().unwrap().clone();
            assert!(
                reported.iter().any(|error| error.contains("`session`")
                    && error.contains("a proxy that shares server sessions between clients")),
                "{reported:?}"
            );
            Ok(())
        })
        .await;
}

/// The `NoPoller` reports of `REPORTED`.
fn no_poller() -> usize {
    REPORTED
        .lock()
        .unwrap()
        .iter()
        .filter(|error| error.starts_with("no process has polled for 60 s"))
        .count()
}

#[laravel::test]
async fn an_append_checks_the_lease_and_a_beat_that_stood_still_60_seconds_reports_no_poller() {
    let deployment = Deployment::new("poller_watch");
    let reads = Arc::new(AtomicUsize::new(0));
    let app = deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create();
    deployment
        .run(app.clone(), async || {
            db::manager().before_executing({
                let reads = Arc::clone(&reads);
                move |query| {
                    let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                    if sql.starts_with("select holder, beat from sourcery_poller") {
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(())
                }
            });
            let start = Instant::now();
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("watch".into()),
                async { stream::<Order>("7").execute(|order| order.place(1)).await },
            )
            .await?;
            while reads.load(Ordering::Relaxed) == 0 {
                assert!(
                    start.elapsed() < SECOND * 5,
                    "the first append checks the lease"
                );
                laravel::task::sleep(Duration::from_millis(10)).await;
            }
            redhaven_tenant_contract::enter(
                redhaven_tenant_contract::Current::Tenant("watch".into()),
                async { stream::<Order>("7").execute(Order::ship).await },
            )
            .await?;
            laravel::task::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                reads.load(Ordering::Relaxed),
                1,
                "the second append within a minute checks nothing"
            );
            assert_eq!(no_poller(), 0, "one check alone reports nothing");

            let later = Instant::now() + SECOND * 60;
            watch_at(later).await?;
            assert_eq!(no_poller(), 1, "the beat stood still for 60 seconds");
            watch_at(later + SECOND * 59).await?;
            assert_eq!(
                reads.load(Ordering::Relaxed),
                2,
                "a check runs once a minute"
            );

            take(&app).await;
            poller(&app).await.release().await?;
            watch_at(later + SECOND * 60).await?;
            assert_eq!(
                no_poller(),
                1,
                "the handover moved the beat, so a check right after it reports nothing"
            );
            watch_at(later + SECOND * 120).await?;
            assert_eq!(
                no_poller(),
                2,
                "no process renewed the lease in the minute after its release"
            );
            Ok(())
        })
        .await;
}

#[laravel::test(app = common::create)]
async fn the_testing_environment_never_checks_the_lease() -> laravel::Result<()> {
    stream::<Order>("7").execute(|order| order.place(1)).await?;
    let error = watch_at(Instant::now()).await.unwrap_err();
    assert!(
        error.to_string().contains("Watch"),
        "the provider registers no watch in `testing`: {error}"
    );
    Ok(())
}

#[laravel::test]
async fn the_command_sourcery_work_takes_the_lease_and_ends_at_its_interrupt() {
    use laravel::console::Signal;
    use laravel::testing::MakesConsoleRequests;

    let deployment = Deployment::new("poller_command");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            app.command("sourcery:work")
                .sends_signal(Signal::Interrupt)
                .await
                .assert_successful();
            let (holder, beat) = lease().await?;
            assert_eq!(
                (holder == poller(&app).await.me(), beat),
                (true, 1),
                "the command took the free lease at once; a test runs no shutdown, whose lease \
                 tick releases it (tests/shutdown.rs)"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn sourcery_restart_clears_a_stop_in_its_tenant_and_signals_the_tenant() {
    use laravel::testing::MakesConsoleRequests;

    let deployment = Deployment::new("poller_restart");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            for tenant in ["restart", ""] {
                redhaven_tenant_contract::enter(scope(tenant), async {
                    stream::<Order>("7").execute(|order| order.place(1)).await
                })
                .await?;
            }
            take(&app).await;
            slot(&app, 0).await;
            slot(&app, 0).await;
            db::table("sourcery_checkpoints")
                .filter(col("projector").eq("b_slow"))
                .update(values! { attempts: 10_i32, last_error: "it failed", stopped: true })
                .await?;

            app.command("sourcery:restart b_slow restart")
                .await
                .assert_successful()
                .assert_output_contains("Restarted `b_slow` for the tenant `restart`");
            assert_eq!(
                stops().await?,
                [(String::new(), 10, true), ("restart".to_owned(), 0, false)]
            );
            assert_eq!(
                signals("restart").await?,
                [(0, 0)],
                "a visit runs it at once"
            );
            assert_eq!(signals("").await?, []);

            app.command("sourcery:restart b_slow")
                .await
                .assert_successful()
                .assert_output_contains("Restarted `b_slow` for no tenant");
            assert_eq!(
                stops().await?,
                [(String::new(), 0, false), ("restart".to_owned(), 0, false)]
            );
            assert_eq!(signals("").await?, [(0, 0)]);

            app.command("sourcery:restart no_such_projector restart")
                .await
                .assert_failed()
                .assert_error_output_contains("no_such_projector");
            assert_eq!(
                signals("restart").await?,
                [(0, 0)],
                "a failed restart signals nothing"
            );
            Ok(())
        })
        .await;
}

/// The scope of `tenant`: the tenant, or central for `""`.
fn scope(tenant: &str) -> redhaven_tenant_contract::Current {
    if tenant.is_empty() {
        redhaven_tenant_contract::Current::Central
    } else {
        redhaven_tenant_contract::Current::Tenant(tenant.into())
    }
}

/// The tenant, the attempts and the stop of each checkpoint of `b_slow`, in the order of the
/// tenants.
async fn stops() -> laravel::Result<Vec<(String, i32, bool)>> {
    db::table("sourcery_checkpoints")
        .select(["tenant_id", "attempts", "stopped"])
        .filter(col("projector").eq("b_slow"))
        .order_by("tenant_id")
        .get()
        .await
}

#[laravel::test]
async fn a_take_that_read_a_beat_that_moved_before_its_update_takes_nothing() {
    let deployment = Deployment::new("poller_take_race");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start, Duration::ZERO).await?;

            let (at_take, go) = (
                Arc::new(tokio::sync::Notify::new()),
                Arc::new(std::sync::Barrier::new(2)),
            );
            let armed = Arc::new(AtomicUsize::new(1));
            db::manager().before_executing({
                let (at_take, go, armed) =
                    (Arc::clone(&at_take), Arc::clone(&go), Arc::clone(&armed));
                move |query| {
                    let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                    // On MySQL and MariaDB, the framework writes the expression of `beat` first.
                    let takes = [
                        "update sourcery_poller set holder",
                        "update sourcery_poller set beat = beat + 1, holder",
                    ];
                    if takes.iter().any(|take| sql.starts_with(take))
                        && armed.swap(0, Ordering::Relaxed) == 1
                    {
                        at_take.notify_one();
                        go.wait();
                    }
                    Ok(())
                }
            });
            let context = laravel::context::Context::current().unwrap();
            let handle = tokio::runtime::Handle::current();
            let (sent, taken) = tokio::sync::oneshot::channel();
            let standby = second.clone();
            common::thread(move || {
                let done = handle
                    .block_on(context.scope(standby.lease_at(start + SECOND * 20, Duration::ZERO)));
                drop(sent.send(done.map(|()| standby.holds())));
            });
            at_take.notified().await;
            first.lease_at(start + SECOND, Duration::ZERO).await?;
            go.wait();

            assert!(
                !taken.await??,
                "the standby read the beat of 20 seconds ago, and the holder renewed it since"
            );
            assert_eq!(lease().await?, (first.me(), 2));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_release_by_a_holder_that_lost_the_lease_leaves_the_new_holder_s() {
    let deployment = Deployment::new("poller_stale_release");
    let one = deployment.configure().create();
    let two = deployment.configure().create();
    deployment
        .run(one.clone(), async || {
            let start = Instant::now();
            let (first, second) = (poller(&one).await, poller(&two).await);
            first.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start, Duration::ZERO).await?;
            second.lease_at(start + SECOND * 20, Duration::ZERO).await?;
            assert!(
                first.holds() && second.holds(),
                "the first hasn't looked since"
            );

            first.release().await?;
            assert_eq!(
                lease().await?,
                (second.me(), 2),
                "the release of a lease that another process took changes nothing"
            );
            Ok(())
        })
        .await;
}

/// The lock timeouts of the transactions of the handlers of `tenant`, each once.
fn lock_timeouts_of(tenant: &str) -> Vec<String> {
    let mut found: Vec<_> = WHERE
        .lock()
        .unwrap()
        .iter()
        .filter(|(of, _, _, _)| of == tenant)
        .map(|(_, _, _, timeout)| timeout.clone())
        .collect();
    found.dedup();
    found
}

/// The threads and the connections that the handlers of `tenant` ran on, each once.
fn where_of(tenant: &str) -> Vec<(std::thread::ThreadId, String)> {
    let mut found: Vec<_> = WHERE
        .lock()
        .unwrap()
        .iter()
        .filter(|(of, _, _, _)| of == tenant)
        .map(|(_, thread, connection, _)| (*thread, connection.clone()))
        .collect();
    found.dedup();
    found
}

#[laravel::test]
async fn a_slot_visits_one_tenant_at_a_time_on_its_own_thread_and_connection() {
    let deployment = Deployment::new("poller_slots");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            for tenant in ["slot_a", "slot_b", "slot_c"] {
                redhaven_tenant_contract::enter(scope(tenant), async {
                    stream::<Order>("7").execute(|order| order.place(1)).await
                })
                .await?;
            }
            take(&app).await;
            slot(&app, 0).await;
            assert_eq!(ran_for("slot_a").len(), 3);
            assert_eq!(
                (signals("slot_b").await?, signals("slot_c").await?),
                (vec![(0, 0)], vec![(0, 0)]),
                "the visit of one tenant claims its own signals alone"
            );
            slot(&app, 0).await;
            let (a, b) = (where_of("slot_a"), where_of("slot_b"));
            assert_eq!(
                a.len(),
                1,
                "each visit runs on one thread and one connection: {a:?}"
            );
            assert_eq!(
                a, b,
                "slot 0 runs each of its visits on its thread and its connection"
            );
            assert_ne!(a[0].0, std::thread::current().id());

            let started = Instant::now();
            slot(&app, 1).await;
            let c = where_of("slot_c");
            if driver() == Driver::Sqlite {
                assert_eq!(
                    a[0].1, "app",
                    "on SQLite, the visit runs on the application's connection"
                );
                assert_eq!(c, [], "on SQLite, one slot alone visits");
                assert!(
                    started.elapsed() >= SECOND,
                    "and the others wait a second at each tick"
                );
            } else {
                if driver() == Driver::Postgres {
                    assert_eq!(
                        lock_timeouts_of("slot_a"),
                        ["10s"],
                        "each round on a slot starts with the limits of its transaction"
                    );
                }
                assert_eq!(a[0].1, "sourcery_visit_0_0");
                assert_eq!(c.len(), 1);
                assert_ne!(c[0].0, a[0].0, "slot 1 has a thread of its own");
                assert_eq!(c[0].1, "sourcery_visit_1_0");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_slot_drives_its_connection_on_its_own_thread_while_the_application_s_runtime_is_blocked()
{
    let deployment = Deployment::new("poller_drives");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(scope("drives"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            take(&app).await;
            slot(&app, 0).await;

            assert_eq!(ran_for("drives").len(), 3);
            assert_eq!(
                *DROVE.lock().unwrap(),
                Some(true),
                "a statement of the slot ends while the application's runtime is blocked"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_slot_with_nothing_due_waits_a_second_for_a_signal_and_visits_it() {
    let deployment = Deployment::new("poller_wait");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            take(&app).await;
            let tick = common::spawn({
                let app = app.clone();
                async move { slot(&app, 0).await }
            });
            laravel::task::sleep(Duration::from_millis(300)).await;
            redhaven_tenant_contract::enter(scope("waited"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            tick.await?;
            assert_eq!(
                ran_for("waited").len(),
                3,
                "the tick polled again within its second, and visited the tenant"
            );
            Ok(())
        })
        .await;
}

/// The time between two polls counts from the end of the first. So a slot whose polls take longer
/// than that time still visits.
#[laravel::test]
async fn a_slot_whose_polls_take_longer_than_the_time_between_two_still_visits() {
    let deployment = Deployment::new("poller_slow_polls");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            append_in("slow_polls").await?;
            take(&app).await;
            db::manager().before_executing(|query| {
                let sql = query.sql.to_ascii_lowercase();
                if sql.starts_with("select") && sql.contains("sourcery_signals") {
                    std::thread::sleep(Duration::from_millis(250));
                }
                Ok(())
            });
            slot(&app, 0).await;
            assert_eq!(ran_for("slow_polls").len(), 3);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_claim_that_fails_returns_the_database_s_error_and_claims_nothing() {
    let deployment = Deployment::new("poller_claim_error");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(scope("claim_error"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            db::manager().before_executing(|query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if sql.starts_with("insert into sourcery_signals") {
                    return Err(laravel::Error::msg("the test fails the continuation"));
                }
                Ok(())
            });
            let claimed = claim(read_signals("claim_error").await?).await;
            let error = claimed.expect_err("the error, not `Lost`");
            assert!(
                error
                    .to_string()
                    .contains("the test fails the continuation"),
                "{error}"
            );
            assert_eq!(signals("claim_error").await?, [(0, 0)]);
            Ok(())
        })
        .await;
}

/// Adds `rows` signals of `tenant`, each not before `not_before`.
async fn add_signals(tenant: &str, rows: usize, not_before: i64) -> laravel::Result<()> {
    let rows: Vec<_> = (0..rows)
        .map(|_| values! { tenant_id: tenant, not_before: not_before })
        .collect();
    db::table("sourcery_signals").insert(rows).await?;
    Ok(())
}

#[laravel::test]
async fn a_poll_skips_the_signals_of_a_tenant_in_flight_so_a_page_of_them_blocks_no_other() {
    a_page_of_a_tenant_in_flight_blocks_no_other("in_flight", false).await;
}

/// The database hides the signals of a visit for 30 seconds only. A visit that takes longer is
/// skipped by the process that runs it.
#[laravel::test]
async fn a_poll_skips_a_tenant_in_flight_also_after_the_continuation_of_its_claim_is_due() {
    a_page_of_a_tenant_in_flight_blocks_no_other("in_flight_late", true).await;
}

async fn a_page_of_a_tenant_in_flight_blocks_no_other(tenant: &'static str, late: bool) {
    let deployment = Deployment::new(tenant);
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            redhaven_tenant_contract::enter(scope(tenant), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            take(&app).await;
            let visit = common::spawn({
                let app = app.clone();
                async move { slot(&app, 0).await }
            });
            while !ran_for(tenant)
                .iter()
                .any(|(projector, _, _)| *projector == "a_first")
            {
                assert!(
                    !visit.is_finished(),
                    "the visit of `{tenant}` ended before `a_first` ran: its step or its round \
                     failed, and this wait would never end"
                );
                laravel::task::sleep(Duration::from_millis(10)).await;
            }
            if late {
                let continuation = db::table("sourcery_signals")
                    .filter(col("tenant_id").eq(tenant) & col("attempts").gt(0))
                    .update(values! { not_before: 1_i64 })
                    .await?;
                assert_eq!(continuation, 1);
            }
            add_signals(tenant, 500, 0).await?;
            add_signals(tenant, 500, 1).await?;
            add_signals("free_now", 1, 0).await?;
            add_signals("free_later", 1, 2).await?;

            slot(&app, 1).await;
            slot(&app, 1).await;
            assert_eq!(
                (signals("free_now").await?, signals("free_later").await?),
                (vec![], vec![]),
                "slot 1 visited both, past the 1000 signals of the tenant in flight"
            );
            assert!(
                !visit.is_finished(),
                "the visit of `{tenant}` was in flight all along"
            );
            visit.await?;
            Ok(())
        })
        .await;
}

/// Runs `testing::project` for `tenant`.
async fn project_of(tenant: &str) -> laravel::Result<()> {
    redhaven_tenant_contract::enter(scope(tenant), projected()).await
}

/// `testing::project`. A run that never reaches an end fails the test instead of hanging it.
async fn projected() -> laravel::Result<()> {
    bounded(
        "`project`",
        "a round of a projector loops, or `project` runs a part forever",
        redhaven_sourcery::testing::project(),
    )
    .await
}

#[laravel::test]
async fn project_runs_a_busy_round_again_3_times_and_then_names_the_part_that_stayed_busy() {
    let deployment = Deployment::new("poller_project_busy");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let append = async |total| {
                redhaven_tenant_contract::enter(scope("project_busy"), async {
                    stream::<Order>("7")
                        .execute(|order| order.place(total))
                        .await
                })
                .await
            };
            append(1).await?;
            let base = common::unique_violation().await;
            let busy = Arc::new(AtomicUsize::new(0));
            db::manager().before_executing({
                let busy = Arc::clone(&busy);
                move |query| {
                    let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                    if !sql.starts_with("update sourcery_checkpoints set position") {
                        return Ok(());
                    }
                    if busy
                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                            left.checked_sub(1)
                        })
                        .is_ok()
                    {
                        // With the number 1213, the framework closes the connection without a
                        // rollback, and the next round can find its row still locked.
                        return Err(common::server_error(&base, ErrorKind::Deadlock, None));
                    }
                    Ok(())
                }
            });

            busy.store(3, Ordering::Relaxed);
            project_of("project_busy").await?;
            assert_eq!(
                checkpoints("project_busy").await?,
                [1, 1, 1],
                "3 busy rounds, then it ran"
            );

            append(2).await?;
            busy.store(10, Ordering::Relaxed);
            let error = project_of("project_busy").await.unwrap_err();
            assert_eq!(
                error.to_string(),
                "a_first stayed busy for 3 rounds in a row; another transaction of the test holds \
                 its rows"
            );
            assert_eq!(
                busy.load(Ordering::Relaxed),
                6,
                "the first round and 3 more"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn project_of_a_stopped_projector_returns_its_own_stop() {
    let deployment = Deployment::new("poller_project_stopped");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            for tenant in ["a_other", "stopped_one"] {
                redhaven_tenant_contract::enter(scope(tenant), async {
                    stream::<Order>("7").execute(|order| order.place(1)).await
                })
                .await?;
                project_of(tenant).await?;
            }
            db::table("sourcery_checkpoints")
                .filter(col("tenant_id").eq("stopped_one") & col("projector").eq("b_slow"))
                .update(values! { attempts: 7_i32, last_error: "it failed", stopped: true })
                .await?;

            let error = project_of("stopped_one").await.unwrap_err();
            assert!(
                matches!(
                    error.downcast_ref::<redhaven_sourcery::Error>(),
                    Some(redhaven_sourcery::Error::ProjectorStopped {
                        projector: "b_slow",
                        tenant,
                        position: 1,
                        attempts: 7,
                        error,
                    }) if tenant == "stopped_one" && error == "it failed"
                ),
                "{error:?}"
            );
            Ok(())
        })
        .await;
}

/// The application of `deployment`, with a connection `down` to a server that isn't there, and
/// each error that Sourcery reports in `REPORTED`.
fn with_a_connection_down(deployment: &Deployment) -> Application {
    deployment
        .configure()
        .with_config(|config, _| {
            let url = match std::env::var("SOURCERY_TEST_DATABASE") {
                Ok(url) if url.starts_with("postgres") => "postgres://x:y@127.0.0.1:1/x",
                Ok(url) if url.starts_with("mariadb") => "mariadb://x:y@127.0.0.1:1/x",
                Ok(url) if url.starts_with("mysql") => "mysql://x:y@127.0.0.1:1/x",
                _ => "sqlite:///nonexistent/directory/x.sqlite?mode=ro",
            };
            let mut down = laravel::config::database::ConnectionConfig::new(url);
            down.acquire_timeout = Duration::from_secs(2).into();
            config.database.add_connection("down", down);
        })
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create()
}

/// The attempts and the last error of the checkpoint of each projector of `tenant`, in the order
/// of their names.
async fn failures(tenant: &str) -> laravel::Result<Vec<(i32, Option<String>)>> {
    db::table("sourcery_checkpoints")
        .select(["attempts", "last_error"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("projector")
        .get()
        .await
}

#[laravel::test]
async fn a_handler_that_fails_on_another_connection_counts_and_the_visit_runs_the_next_parts() {
    let deployment = Deployment::new("poller_elsewhere");
    let app = with_a_connection_down(&deployment);
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(scope("elsewhere"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            take(&app).await;
            slot(&app, 0).await;

            let found = failures("elsewhere").await?;
            assert_eq!(found.len(), 3, "{found:?}");
            assert_eq!(found[0].0, 1, "the failure of `a_first` counts: {found:?}");
            assert!(
                found[0]
                    .1
                    .as_deref()
                    .is_some_and(|error| error.contains("`down`")),
                "{found:?}"
            );
            assert_eq!(found[1..], [(0, None), (0, None)]);
            let ran: Vec<_> = ran_for("elsewhere")
                .into_iter()
                .map(|(projector, _, _)| projector)
                .collect();
            assert_eq!(
                ran,
                ["b_slow", "c_second"],
                "the visit went on to the next projectors"
            );
            let rows = signals("elsewhere").await?;
            let [(not_before, 0)] = rows[..] else {
                panic!(
                    "the failed projector waits a second, and the signal keeps no attempt: {rows:?}"
                );
            };
            assert!(not_before > 0);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_round_that_sat_10_seconds_counts_on_its_checkpoint_and_the_tenant_is_visited_again_at_once()
 {
    let deployment = Deployment::new("poller_idle");
    let app = with_a_connection_down(&deployment);
    deployment
        .run(app.clone(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            redhaven_tenant_contract::enter(scope("idle"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            take(&app).await;
            slot(&app, 0).await;

            let found = failures("idle").await?;
            assert_eq!(found.len(), 1, "the visit spent its 2 seconds: {found:?}");
            assert_eq!(found[0].0, 1, "the idle round counts: {found:?}");
            assert!(
                found[0]
                    .1
                    .as_deref()
                    .is_some_and(|error| error.contains("sat 10 s between statements")),
                "{found:?}"
            );
            assert_eq!(
                signals("idle").await?,
                [(0, 0)],
                "the parts left want a visit now, and the signal keeps no attempt"
            );

            take(&app).await;
            slot(&app, 0).await;
            let ran: Vec<_> = ran_for("idle")
                .into_iter()
                .map(|(projector, _, _)| projector)
                .collect();
            assert_eq!(
                ran,
                ["b_slow", "c_second"],
                "the next visit, on a fresh connection, runs the next projectors"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn on_postgresql_a_poll_reads_the_scheduled_signals_up_to_the_clock_as_an_index_range() {
    let deployment = Deployment::new("poller_plan");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            if driver() != Driver::Postgres {
                return Ok(());
            }
            let sent: Arc<Mutex<Vec<String>>> = Arc::default();
            db::listen({
                let sent = Arc::clone(&sent);
                move |query| {
                    if query
                        .sql
                        .starts_with(r#"select "id", "tenant_id", "not_before" from"#)
                    {
                        sent.lock().unwrap().push(query.sql.clone());
                    }
                }
            });
            take(&app).await;
            slot(&app, 0).await;
            slot(&app, 0).await;
            let sent = sent.lock().unwrap().clone();
            assert!(
                sent.iter().any(|sql| !sql.contains(" or ")),
                "the second poll reads from its mark: {sent:?}"
            );
            let plans = db::transaction(async |_| {
                db::default_connection()?
                    .query("SET LOCAL enable_seqscan = off")
                    .statement()
                    .await?;
                let mut plans = Vec::new();
                for sql in &sent {
                    let sql = (1..=9)
                        .rev()
                        .fold(sql.clone(), |sql, n| sql.replace(&format!("${n}"), "0"));
                    let plan: Vec<(String,)> = db::default_connection()?
                        .query(common::sql(format!("EXPLAIN (COSTS OFF) {sql}")))
                        .select_as()
                        .await?;
                    plans.push(plan.into_iter().map(|(line,)| line).collect::<Vec<_>>());
                }
                Ok::<_, laravel::Error>(plans)
            })
            .await?;
            for plan in plans {
                assert!(
                    plan.iter()
                        .any(|line| line.contains("Index Cond") && line.contains("InitPlan")),
                    "the clock bounds the range of the index: {plan:#?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|line| line.contains("Filter") && line.contains("not_before")),
                    "a volatile clock is a filter on every scheduled row; read it in a scalar \
                     subquery, which runs once: {plan:#?}"
                );
            }
            Ok(())
        })
        .await;
}

/// Runs `test` with a poller whose visits lag after 100 milliseconds, and the number of reports
/// that they do. Only the slot 0 runs: it polls between two visits, so each visit that
/// takes `LAGS` makes the other tenants wait longer than that.
async fn lags(
    name: &'static str,
    test: impl AsyncFnOnce(&Application, &AtomicUsize) -> laravel::Result<()>,
) {
    let reported = Arc::new(AtomicUsize::new(0));
    let deployment = Deployment::new(name);
    let app = deployment
        .configure()
        .with_errors({
            let reported = Arc::clone(&reported);
            move |errors, _| {
                errors.report::<redhaven_sourcery::Error>(move |error| {
                    if let redhaven_sourcery::Error::VisitsLagging { .. } = error {
                        reported.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        })
        .create();
    deployment
        .run(app.clone(), async || {
            poller(&app)
                .await
                .use_times(|times| times.minute = LAGS / 3);
            test(&app, &reported).await
        })
        .await;
}

async fn append_in(tenant: &str) -> laravel::Result<()> {
    redhaven_tenant_contract::enter(scope(tenant), async {
        stream::<Order>("7").execute(|order| order.place(1)).await
    })
    .await?;
    Ok(())
}

#[laravel::test]
async fn signals_that_wait_behind_slow_visits_are_reported_once_and_a_new_holder_starts_afresh() {
    lags("poller_lags", async |app, reported| {
        for tenant in ["lags_1", "lags_2", "lags_3"] {
            append_in(tenant).await?;
        }
        take(app).await;
        slot(app, 0).await;
        assert_eq!(reported.load(Ordering::SeqCst), 0, "the first poll marks");
        slot(app, 0).await;
        assert_eq!(reported.load(Ordering::SeqCst), 1, "`lags_2` waited");
        slot(app, 0).await;
        assert_eq!(ran_for("lags_3").len(), 3);
        assert_eq!(reported.load(Ordering::SeqCst), 1, "`lags_3` still waited");

        for tenant in ["lags_1", "lags_2"] {
            append_in(tenant).await?;
        }
        poller(app).await.release().await?;
        take(app).await;
        slot(app, 0).await;
        assert_eq!(reported.load(Ordering::SeqCst), 1);
        slot(app, 0).await;
        assert_eq!(reported.load(Ordering::SeqCst), 2, "another incident");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_full_page_marks_the_greatest_signal_of_the_table_so_one_behind_the_page_lags() {
    lags("poller_lags_page", async |app, reported| {
        append_in("lags_page").await?;
        add_signals("lags_page", 499, 0).await?;
        add_signals("behind", 500, 0).await?;
        let statements = common::statements();
        take(app).await;
        slot(app, 0).await;
        assert_eq!(signals("lags_page").await?, [], "the visit took the page");
        assert_eq!(reported.load(Ordering::SeqCst), 0);
        slot(app, 0).await;
        assert_eq!(reported.load(Ordering::SeqCst), 1);
        let statements = statements.lock().unwrap();
        let greatest = |sql: &&String| {
            let sql = sql.to_ascii_lowercase();
            sql.contains("max(") && sql.contains("sourcery_signals")
        };
        assert_eq!(
            statements.iter().filter(greatest).count(),
            1,
            "the second page is full too, and the marker is there already"
        );
        Ok(())
    })
    .await;
}
