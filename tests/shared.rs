//! The rounds that the projectors of a tenant share in a visit. The program has five projectors,
//! each of which writes one row for each event. The key of the row fails a second handling of an
//! event. Each test has a database of its own, as in `tests/poller.rs`.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver, together};
use common::{Order, OrderPlaced, bounded, scoped, slot, statements};
use laravel::db::{self, Driver, col, values};
use laravel::foundation::Application;
use laravel::str::Uuid;
use redhaven_sourcery::__private::{LIMITS, Poller, Times};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy};
use tokio::sync::Notify;

const MS: fn(u64) -> Duration = Duration::from_millis;
const MINUTE: Duration = Duration::from_mins(1);
const HOUR: Duration = Duration::from_hours(1);

/// The projectors of the program, in the order of their names.
const EACH: [&str; 5] = ["a_one", "b_two", "c_three", "d_four", "e_five"];

/// What Sourcery adds to the stored revision of a checkpoint that is ready.
const READY: i32 = 1_000_000_000;

/// How long a handler that hangs waits for its test at most.
const HANGS: Duration = Duration::from_secs(15);

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
}

/// What a handler does at an event, beside its row.
#[derive(Clone, Copy, Debug)]
enum Does {
    Fails,
    FailsOnce,
    /// It sleeps, and then fails.
    FailsAfter(u64),
    Sleeps(u64),
    Blocks(u64),
    BlocksOnce(u64),
    /// It blocks its thread until `RELEASED`.
    Hangs,
    /// The commit of its round succeeds, and returns an error, once.
    LosesTheAnswerOnce,
    /// The commit of its round succeeds, and its answer takes a minute, once.
    WaitsForTheAnswerOnce,
}

/// What the handler of a projector does for a tenant.
static DOES: Mutex<Vec<(&str, &str, Does)>> = Mutex::new(Vec::new());
static RELEASED: AtomicBool = AtomicBool::new(false);
/// Each event that a handler started: the tenant, the projector, and the position.
static STARTED: Mutex<Vec<(String, &str, i64)>> = Mutex::new(Vec::new());
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn does(tenant: &'static str, projector: &'static str, what: Does) {
    heals(tenant, projector);
    DOES.lock().unwrap().push((tenant, projector, what));
}

fn heals(tenant: &str, projector: &str) {
    let other = |found: &(&str, &str, Does)| (found.0, found.1) != (tenant, projector);
    DOES.lock().unwrap().retain(other);
}

async fn work(projector: &'static str, recorded: &Recorded) -> laravel::Result<()> {
    let (tenant, position) = (recorded.tenant.as_str(), recorded.position.unwrap());
    STARTED
        .lock()
        .unwrap()
        .push((tenant.to_owned(), projector, position));
    if tenant == "beside" && position > 1 {
        let before = col("position").eq(position - 1);
        let before = db::table("handled").filter(of(tenant, projector) & before);
        if !before.exists().await? {
            return Err(laravel::Error::msg("the event before it isn't handled"));
        }
    }
    db::table("handled")
        .insert(values! { tenant_id: tenant, projector: projector, position: position })
        .await?;
    let found = DOES
        .lock()
        .unwrap()
        .iter()
        .find(|(for_tenant, of, _)| (*for_tenant, *of) == (tenant, projector))
        .map(|(.., what)| *what);
    let failed = Err(laravel::Error::msg("the handler fails"));
    match found {
        None => {}
        Some(Does::Fails) => return failed,
        Some(Does::FailsOnce) => {
            heals(tenant, projector);
            return failed;
        }
        Some(Does::FailsAfter(pause)) => {
            laravel::task::sleep(MS(pause)).await;
            return failed;
        }
        Some(Does::Sleeps(pause)) => laravel::task::sleep(MS(pause)).await,
        Some(Does::Blocks(pause)) => std::thread::sleep(MS(pause)),
        Some(Does::BlocksOnce(pause)) => {
            heals(tenant, projector);
            std::thread::sleep(MS(pause));
        }
        Some(Does::Hangs) => {
            let begun = Instant::now();
            while !RELEASED.load(Ordering::Relaxed) && begun.elapsed() < HANGS {
                std::thread::sleep(MS(10));
            }
        }
        Some(Does::LosesTheAnswerOnce) => {
            heals(tenant, projector);
            db::after_commit(|| async { Err(laravel::Error::msg("the answer is lost")) }).await?;
        }
        Some(Does::WaitsForTheAnswerOnce) => {
            heals(tenant, projector);
            db::after_commit(|| async {
                laravel::task::sleep(MINUTE).await;
                Ok(())
            })
            .await?;
        }
    }
    Ok(())
}

#[projector(name = "a_one")]
async fn one(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    work("a_one", recorded).await
}

#[projector(name = "b_two")]
async fn two(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    work("b_two", recorded).await
}

#[projector(name = "c_three", clear = clear_three)]
async fn three(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    work("c_three", recorded).await
}

async fn clear_three(tenant: &str) -> laravel::Result<()> {
    db::table("handled")
        .filter(of(tenant, "c_three"))
        .delete()
        .await?;
    Ok(())
}

#[projector(name = "d_four")]
async fn four(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    work("d_four", recorded).await
}

#[projector(name = "e_five")]
async fn five(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    work("e_five", recorded).await
}

/// What the hold gives for a tenant, when it isn't `Yes`.
static GIVES: Mutex<Option<HashMap<String, Reach>>> = Mutex::new(None);
/// The tenant of each hold that ran.
static HELD: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn run_in(current: Current, work: redhaven_tenant_contract::Work) -> Reaching {
    Box::pin(async move {
        redhaven_tenant_contract::enter(current, work).await;
        Ok(Reach::Yes)
    })
}

fn hold() -> Reaching {
    let Current::Tenant(id) = redhaven_tenant_contract::current() else {
        panic!("the seam calls the package's hold only in a tenant");
    };
    let tenant = id.to_string();
    HELD.lock().unwrap().push(tenant.clone());
    let gives = GIVES.lock().unwrap();
    let reach = gives
        .as_ref()
        .and_then(|gives| gives.get(&tenant).copied())
        .unwrap_or(Reach::Yes);
    Box::pin(async move { Ok(reach) })
}

fn connection() -> Option<String> {
    None
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("holds").visits(run_in, hold, connection, list));

fn of(tenant: &str, projector: &str) -> db::Condition {
    col("tenant_id").eq(tenant) & col("projector").eq(projector)
}

/// One test's application, the holder of the lease, and the statements that it sent.
struct Visits {
    app: Application,
    poller: Poller,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Visits {
    /// One visit of the tenant whose signal is due, and what it sent.
    async fn visit(&self) -> Vec<String> {
        self.poller
            .lease_at(Instant::now(), Duration::ZERO)
            .await
            .unwrap();
        self.sent.lock().unwrap().clear();
        slot(&self.app, 0).await;
        let sent = std::mem::take(&mut *self.sent.lock().unwrap());
        sent.iter()
            .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
            .collect()
    }

    /// How many projectors each update of a checkpoint moved in one visit, in order.
    async fn moves(&self) -> Vec<usize> {
        let sent = self.visit().await;
        let moves = sent
            .iter()
            .filter(|sql| sql.starts_with("update sourcery_checkpoints set position"));
        moves
            .map(|sql| match sql.split_once("projector in (") {
                Some((_, names)) => names.split(')').next().unwrap().split(',').count(),
                None => 1,
            })
            .collect()
    }

    /// The moves of a visit after one more event of `tenant`.
    async fn moves_of_an_event(&self, tenant: &str) -> Vec<usize> {
        append(tenant, 1).await.unwrap();
        self.moves().await
    }

    /// Runs a visit with a watchdog tick each 20 milliseconds beside it.
    async fn watched_moves(&self) -> Vec<usize> {
        let poller = self.poller.clone();
        let watchdog = laravel::task::spawn(async move {
            loop {
                poller.watch_parts_at(Instant::now());
                laravel::task::sleep(MS(20)).await;
            }
        });
        let moves = self.moves().await;
        watchdog.abort();
        moves
    }
}

/// Runs `test` on `tenant`, whose first visit created each checkpoint, at position 1.
async fn visited(
    tenant: &'static str,
    change: impl FnOnce(&mut Times),
    test: impl AsyncFnOnce(Visits) -> laravel::Result<()>,
) {
    let deployment = Deployment::new(tenant);
    let app = deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create();
    deployment
        .run(app.clone(), async || {
            db::default_connection()?
                .query(
                    "CREATE TABLE handled (tenant_id VARCHAR(50), projector VARCHAR(50), \
                     position BIGINT, PRIMARY KEY (tenant_id, projector, position))",
                )
                .statement()
                .await?;
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            let sent = statements();
            let visits = Visits { app, poller, sent };
            assert_eq!(
                visits.moves_of_an_event(tenant).await,
                [1; 5],
                "a projector without a checkpoint runs alone"
            );
            assert_eq!(checkpoints(tenant).await?, [(1, 0, false); 5]);
            visits.poller.use_times(change);
            test(visits).await
        })
        .await;
}

async fn append(tenant: &str, events: u64) -> laravel::Result<()> {
    let append = async {
        for _ in 0..events {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
        }
        Ok(())
    };
    redhaven_tenant_contract::enter(scoped::scope(tenant), append).await
}

/// The position, the attempts, and the stop of each checkpoint of `tenant`, in the order of `EACH`.
async fn checkpoints(tenant: &str) -> laravel::Result<Vec<(i64, i32, bool)>> {
    db::table("sourcery_checkpoints")
        .select(["position", "attempts", "stopped"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("projector")
        .get()
        .await
}

/// The positions that `projector` handled for `tenant`, in order. The key allows each one once.
async fn handled(tenant: &str, projector: &str) -> laravel::Result<Vec<i64>> {
    db::table("handled")
        .filter(of(tenant, projector))
        .order_by("position")
        .pluck("position")
        .await
}

/// Each projector is at the event `last` of `tenant`, without a failure, and handled each event
/// up to it once.
async fn assert_done(tenant: &str, last: i64, case: &str) -> laravel::Result<()> {
    assert_eq!(checkpoints(tenant).await?, [(last, 0, false); 5], "{case}");
    for projector in EACH {
        let expected: Vec<_> = (1..=last).collect();
        assert_eq!(handled(tenant, projector).await?, expected, "{case}");
    }
    Ok(())
}

/// How many times `projector` started the event `position` of `tenant`.
fn starts(tenant: &str, projector: &str, position: i64) -> usize {
    let started = STARTED.lock().unwrap();
    let event = (tenant.to_owned(), projector, position);
    started.iter().filter(|found| **found == event).count()
}

/// The signals of `tenant`: each one's `not_before` and `attempts`.
async fn signals(tenant: &str) -> laravel::Result<Vec<(i64, i32)>> {
    db::table("sourcery_signals")
        .select(["not_before", "attempts"])
        .filter(col("tenant_id").eq(tenant))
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

fn reports(texts: &[&str]) -> usize {
    let reported = REPORTED.lock().unwrap();
    let found = reported
        .iter()
        .filter(|report| texts.iter().all(|text| report.contains(text)));
    found.count()
}

#[laravel::test]
async fn five_projectors_share_one_round_of_six_requests_and_their_own() {
    visited(
        "shared_count",
        |_| {},
        async |visits| {
            append("shared_count", 1).await?;
            scoped::position("shared_count", LIMITS).await?;
            let sent = visits.visit().await;
            let step = |sql: &String| sql.contains("sourcery_unpositioned");
            let after = sent.iter().position(step).expect("the step reads") + 1;
            let round: Vec<_> = sent[after..]
                .iter()
                .take_while(|sql| !sql.contains("sourcery_signals"))
                .collect();
            let starts = |start: &str| round.iter().filter(|sql| sql.starts_with(start)).count();
            assert_eq!(starts("insert into handled"), 5, "{round:#?}");
            assert_eq!(starts("update sourcery_checkpoints"), 1, "{round:#?}");
            // BEGIN, the read of the session on a server, the lock, the read of the events, the
            // move, and COMMIT. The finish of the signal can start with a BEGIN of its own.
            let of_a_round = if driver() == Driver::Sqlite { 5 } else { 6 };
            let commit = round.iter().position(|sql| sql.starts_with("commit"));
            assert_eq!(commit, Some(of_a_round + 5 - 1), "{round:#?}");
            assert_done("shared_count", 2, "one round").await?;

            let without_an_event = visits.moves().await;
            assert_eq!(without_an_event, [0; 0]);
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn a_visit_that_fails_at_any_statement_handles_each_event_once() {
    visited(
        "shared_fails_at",
        |_| {},
        async |visits| {
            let tenant = "shared_fails_at";
            let left = Arc::new(AtomicI64::new(-1));
            let goes_on = Arc::new(AtomicBool::new(false));
            db::manager().before_executing({
                let (left, goes_on) = (Arc::clone(&left), Arc::clone(&goes_on));
                move |_| {
                    let now = left.load(Ordering::Relaxed);
                    if now < 0 {
                        return Ok(());
                    }
                    if now > 0 {
                        left.store(now - 1, Ordering::Relaxed);
                        return Ok(());
                    }
                    if !goes_on.load(Ordering::Relaxed) {
                        left.store(-1, Ordering::Relaxed);
                    }
                    Err(laravel::Error::msg("the test stops the visit"))
                }
            });
            let mut last = 1;
            for outage in [false, true] {
                goes_on.store(outage, Ordering::Relaxed);
                for stop in 0..100 {
                    let case = format!("outage {outage}, stopped at {stop}");
                    append(tenant, 2).await?;
                    last += 2;
                    // The time apart of the group ends, so each visit starts with a shared round.
                    visits.poller.watch_parts_at(Instant::now() + 2 * MINUTE);
                    visits
                        .poller
                        .lease_at(Instant::now(), Duration::ZERO)
                        .await?;
                    left.store(stop, Ordering::Relaxed);
                    let tick = visits.app.tick("sourcery:slot:0");
                    let ended = bounded(&case, "a round loops", tick).await;
                    let stopped = left.swap(-1, Ordering::Relaxed) <= 0;
                    if !stopped {
                        ended?;
                        assert_done(tenant, last, &case).await?;
                        assert!(stop > 15, "a visit has {stop} statements");
                        break;
                    }
                    for _ in 0..5 {
                        // A visit without a signal waits for the next poll.
                        if signals(tenant).await?.is_empty() {
                            break;
                        }
                        time_passes(tenant).await?;
                        visits.visit().await;
                    }
                    assert_done(tenant, last, &case).await?;
                    assert!(stop < 99, "a visit has more than 100 statements");
                }
            }
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn a_shared_commit_whose_answer_is_lost_handles_no_event_again() {
    visited(
        "shared_answer",
        |_| {},
        async |visits| {
            does("shared_answer", "b_two", Does::LosesTheAnswerOnce);
            assert_eq!(visits.moves_of_an_event("shared_answer").await, [5]);
            assert_done("shared_answer", 2, "the commit went through").await?;
            for projector in EACH {
                assert_eq!(starts("shared_answer", projector, 2), 1);
            }
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn a_handler_that_fails_counts_alone_and_the_others_go_on_without_it() {
    let tenant = "shared_failure";
    visited(
        tenant,
        |_| {},
        async |visits| {
            does(tenant, "c_three", Does::Fails);
            assert_eq!(visits.moves_of_an_event(tenant).await, [1; 4]);
            let (ok, failed) = ((2, 0, false), (1, 1, false));
            assert_eq!(checkpoints(tenant).await?, [ok, ok, failed, ok, ok]);
            assert_eq!(
                starts(tenant, "c_three", 2),
                2,
                "once together, once alone, and one attempt"
            );
            assert_eq!(starts(tenant, "d_four", 2), 1, "it came after the failure");

            assert_eq!(visits.moves_of_an_event(tenant).await, [4]);
            let ok = (3, 0, false);
            assert_eq!(checkpoints(tenant).await?, [ok, ok, failed, ok, ok]);

            heals(tenant, "c_three");
            time_passes(tenant).await?;
            assert_eq!(
                visits.moves().await,
                [1],
                "it has a failure, so it is alone"
            );
            assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
            assert_done(tenant, 4, "it is back").await
        },
    )
    .await;
}

#[laravel::test]
async fn a_group_that_fails_together_and_works_alone_stays_apart_for_a_minute() {
    let tenant = "shared_group";
    visited(
        tenant,
        |_| {},
        async |visits| {
            does(tenant, "c_three", Does::FailsOnce);
            assert_eq!(visits.moves_of_an_event(tenant).await, [1; 5]);
            assert_eq!(visits.moves_of_an_event(tenant).await, [1; 5]);
            visits
                .poller
                .watch_parts_at(Instant::now() + Duration::from_secs(50));
            assert_eq!(visits.moves_of_an_event(tenant).await, [1; 5]);
            visits.poller.watch_parts_at(Instant::now() + MINUTE);
            assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
            assert_done(tenant, 5, "no attempt counted").await
        },
    )
    .await;
}

#[laravel::test]
async fn a_shared_round_that_fails_late_takes_no_time_from_the_rounds_alone() {
    let tenant = "shared_late";
    visited(
        tenant,
        |_| {},
        async |visits| {
            does(tenant, "b_two", Does::FailsAfter(2_100));
            assert_eq!(visits.moves_of_an_event(tenant).await, [1]);
            assert_eq!(
                checkpoints(tenant).await?[..3],
                [(2, 0, false), (1, 1, false), (1, 0, false)],
                "the visit that shared the failure counted it too"
            );
            assert_eq!(signals(tenant).await?, [(0, 0)], "the rest is due now");
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn a_projector_whose_handler_is_slow_runs_alone_for_a_minute() {
    let tenant = "shared_slow";
    let change = |times: &mut Times| times.shared = MS(400);
    visited(tenant, change, async |visits| {
        does(tenant, "b_two", Does::Sleeps(410));
        append(tenant, 2).await?;
        assert_eq!(
            visits.moves().await,
            [5, 4, 1],
            "it leaves the group at once"
        );
        heals(tenant, "b_two");
        assert_eq!(visits.moves_of_an_event(tenant).await, [4, 1]);
        visits
            .poller
            .watch_parts_at(Instant::now() + Duration::from_secs(50));
        assert_eq!(visits.moves_of_an_event(tenant).await, [4, 1]);
        visits.poller.watch_parts_at(Instant::now() + MINUTE);
        assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
        assert_done(tenant, 6, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn two_projectors_are_enough_to_share_a_round() {
    let tenant = "shared_two";
    let change = |times: &mut Times| times.shared = MS(400);
    visited(tenant, change, async |visits| {
        for projector in ["a_one", "c_three", "e_five"] {
            does(tenant, projector, Does::Sleeps(410));
        }
        assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
        for projector in ["a_one", "c_three", "e_five"] {
            heals(tenant, projector);
        }
        assert_eq!(visits.moves_of_an_event(tenant).await, [2, 1, 1, 1]);
        assert_done(tenant, 3, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn a_shared_round_takes_no_more_events_after_its_time_and_the_next_goes_on() {
    let tenant = "shared_cut";
    let change = |times: &mut Times| times.shared = MS(500);
    visited(tenant, change, async |visits| {
        does(tenant, "b_two", Does::Sleeps(300));
        append(tenant, 5).await?;
        assert_eq!(visits.moves().await, [5, 5, 5], "2 events, 2, and 1");
        assert_done(tenant, 6, "each event once").await?;

        append(tenant, 12).await?;
        let moves = visits.moves().await;
        assert!(
            moves.len() > 1 && moves.iter().all(|moved| *moved == 5),
            "no projector runs alone after the time of the visit: {moves:?}"
        );
        let found = checkpoints(tenant).await?;
        assert!((10..18).contains(&found[0].0), "{found:?}");
        assert_eq!(found, [found[0]; 5]);
        assert_eq!(signals(tenant).await?, [(0, 0)], "it wants a visit now");
        heals(tenant, "b_two");
        visits.visit().await;
        assert_done(tenant, 18, "the next visit ends it").await
    })
    .await;
}

#[laravel::test]
async fn a_backlog_of_more_than_one_round_is_shared_to_its_end() {
    let tenant = "shared_full";
    // A round isn't cut on a slow machine.
    let change = |times: &mut Times| times.shared = MINUTE;
    visited(tenant, change, async |visits| {
        let mut events = Vec::new();
        for _ in 0..201 {
            events.push(OrderPlaced { total: 1 }.into());
        }
        let append = stream::<Order>("8");
        let append = append.execute(move |_| Ok::<_, laravel::Error>(events_of(&events)));
        redhaven_tenant_contract::enter(scoped::scope(tenant), append).await?;
        scoped::position(tenant, LIMITS).await?;
        let mut moves = Vec::new();
        for _ in 0..10 {
            moves.extend(visits.moves().await);
            time_passes(tenant).await?;
        }
        assert_eq!(moves, [5, 5]);
        assert_done(tenant, 202, "200 events, and then 1").await
    })
    .await;
}

fn events_of(events: &[common::OrderEvent]) -> Vec<common::OrderEvent> {
    events
        .iter()
        .map(|_| OrderPlaced { total: 1 }.into())
        .collect()
}

#[laravel::test]
async fn only_live_checkpoints_of_the_program_s_revision_without_a_failure_share() {
    let tenant = "shared_eligible";
    visited(
        tenant,
        |_| {},
        async |visits| {
            let cases = [
                ("attempts", values! { attempts: 1_i32 }, vec![4, 1]),
                ("a retry", values! { next_attempt_at: 1_i64 }, vec![4, 1]),
                ("a build", values! { building_since: 1_i64 }, vec![4, 1]),
                ("a replay", values! { revision: 0_i32 }, vec![4, 1]),
                ("a newer revision", values! { revision: 2_i32 }, vec![4]),
                ("no revision", values! { revision: None::<i32> }, vec![5]),
                ("a stop", values! { stopped: true }, vec![4]),
            ];
            let mut last = 1;
            for (case, change, moves) in cases {
                let three = || db::table("sourcery_checkpoints").filter(of(tenant, "c_three"));
                three().update(change).await?;
                last += 1;
                assert_eq!(visits.moves_of_an_event(tenant).await, moves, "{case}");
                three()
                    .update(values! { revision: 1_i32, stopped: false })
                    .await?;
                time_passes(tenant).await?;
                append(tenant, 1).await?;
                last += 1;
                visits.visit().await;
                assert_done(tenant, last, case).await?;
            }
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn an_order_with_a_gap_or_another_event_stops_each_projector_as_a_round_alone_does() {
    let tenant = "shared_gap";
    visited(
        tenant,
        |_| {},
        async |visits| {
            append(tenant, 2).await?;
            scoped::position(tenant, LIMITS).await?;
            db::table("sourcery_positions")
                .filter(col("tenant_id").eq(tenant) & col("position").eq(2_i64))
                .delete()
                .await?;
            assert_eq!(visits.moves().await, [0; 0]);
            assert_eq!(checkpoints(tenant).await?, [(1, 1, true); 5]);
            assert_eq!(reports(&["stopped", tenant]), 5, "one for each projector");
            Ok(())
        },
    )
    .await;
    let tenant = "shared_other_event";
    visited(
        tenant,
        |_| {},
        async |visits| {
            db::table("sourcery_checkpoints")
                .update(values! { event_id: laravel::str::uuid7() })
                .await?;
            assert_eq!(visits.moves_of_an_event(tenant).await, [0; 0]);
            let found = checkpoints(tenant).await?;
            assert_eq!(found, [(1, found[0].1, true); 5]);
            assert_eq!(handled(tenant, "a_one").await?, [1]);
            Ok(())
        },
    )
    .await;
}

/// A projector that was `sync` in an older version of the program has marks to skip.
#[laravel::test]
async fn the_marks_of_a_shared_round_take_one_read_and_one_delete() {
    let tenant = "shared_marks";
    visited(
        tenant,
        |_| {},
        async |visits| {
            let were_sync = ["c_three", "e_five"];
            db::table("sourcery_checkpoints")
                .filter(col("projector").is_in(were_sync))
                .update(values! { revision: READY + 1 })
                .await?;
            append(tenant, 2).await?;
            scoped::position(tenant, LIMITS).await?;
            let second: laravel::str::Uuid = db::table("sourcery_positions")
                .filter(col("position").eq(2_i64))
                .value("event_id")
                .await?
                .expect("the event at position 2");
            for projector in ["b_two", "c_three", "e_five"] {
                db::table("sourcery_projected")
                    .insert(values! { tenant_id: tenant, projector: projector, event_id: second })
                    .await?;
            }
            let sent = visits.visit().await;
            let of_the_marks = |start: &str| {
                let table = "from sourcery_projected";
                sent.iter()
                    .filter(|sql| sql.starts_with(start) && sql.contains(table))
                    .count()
            };
            assert_eq!((of_the_marks("select"), of_the_marks("delete")), (1, 1));
            assert_eq!(checkpoints(tenant).await?, [(3, 0, false); 5]);
            for projector in ["a_one", "b_two", "d_four"] {
                assert_eq!(handled(tenant, projector).await?, [1, 2, 3], "{projector}");
            }
            for projector in were_sync {
                assert_eq!(handled(tenant, projector).await?, [1, 3], "{projector}");
            }
            let left: Vec<String> = db::table("sourcery_projected").pluck("projector").await?;
            assert_eq!(left, ["b_two"], "a mark of no checkpoint that is ready");

            append(tenant, 1).await?;
            let sent = visits.visit().await;
            let deletes = sent
                .iter()
                .filter(|sql| sql.starts_with("delete from sourcery_projected"));
            assert_eq!(deletes.count(), 0, "no event has a mark");
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn the_largest_group_at_one_position_shares() {
    let tenant = "shared_largest";
    visited(
        tenant,
        |_| {},
        async |visits| {
            append(tenant, 1).await?;
            scoped::position(tenant, LIMITS).await?;
            for projector in ["a_one", "b_two"] {
                scoped::run(projector, tenant, LIMITS).await?;
            }
            assert_eq!(visits.moves().await, [3]);
            append(tenant, 1).await?;
            scoped::position(tenant, LIMITS).await?;
            for projector in ["a_one", "b_two", "c_three"] {
                scoped::run(projector, tenant, LIMITS).await?;
            }
            assert_eq!(visits.moves().await, [1, 1], "the group of 3 has no event");
            assert_done(tenant, 3, "each event once").await
        },
    )
    .await;
}

#[laravel::test]
async fn a_shared_round_leaves_the_checkpoints_of_another_tenant_alone() {
    let tenant = "shared_tenants";
    visited(
        tenant,
        |_| {},
        async |visits| {
            // The other tenant's rows are the older ones, so a read of both finds them first.
            let other = values! { tenant_id: "another", position: 0_i64, event_id: None::<Uuid> };
            db::table("sourcery_checkpoints").update(other).await?;
            db::table("handled").delete().await?;
            assert_eq!(visits.moves_of_an_event(tenant).await, [1; 5]);
            assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
            assert_done(tenant, 3, "each event once").await?;
            assert_eq!(checkpoints("another").await?, [(0, 0, false); 5]);
            Ok(())
        },
    )
    .await;
}

#[laravel::test]
async fn a_checkpoint_that_another_transaction_holds_stays_out_and_stops_no_other() {
    let tenant = "shared_locked";
    visited(
        tenant,
        |_| {},
        async |visits| {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            append(tenant, 1).await?;
            let (locked, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let other = laravel::task::spawn({
                let (locked, release) = (Arc::clone(&locked), Arc::clone(&release));
                async move {
                    db::transaction(async |_| {
                        db::table("sourcery_checkpoints")
                            .select(["position"])
                            .filter(of(tenant, "c_three"))
                            .lock_for_update()
                            .first::<i64>()
                            .await?;
                        locked.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                }
            });
            locked.notified().await;
            assert_eq!(visits.moves().await, [4]);
            let waits = signals(tenant).await?;
            assert!(matches!(waits[..], [(1.., 0)]), "{waits:?}");
            release.notify_one();
            other.await.expect("the other transaction doesn't panic")?;

            time_passes(tenant).await?;
            assert_eq!(visits.moves().await, [1]);
            assert_done(tenant, 2, "each event once").await
        },
    )
    .await;
}

#[laravel::test]
async fn a_hold_that_gives_later_or_gone_moves_no_projector_and_counts_nothing() {
    let tenant = "shared_hold";
    visited(
        tenant,
        |_| {},
        async |visits| {
            let gives = |reach| {
                let mut gives = GIVES.lock().unwrap();
                gives
                    .get_or_insert_default()
                    .insert(tenant.to_owned(), reach);
            };
            append(tenant, 1).await?;
            scoped::position(tenant, LIMITS).await?;
            for (reach, signal) in [(Reach::Later, 1..), (Reach::Gone, 0..)] {
                gives(reach);
                HELD.lock().unwrap().clear();
                visits.visit().await;
                assert_eq!(checkpoints(tenant).await?, [(1, 0, false); 5]);
                assert_eq!(handled(tenant, "a_one").await?, [1]);
                let held = HELD
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|of| *of == tenant)
                    .count();
                assert_eq!(held, 2, "together, and then the first alone ends the visit");
                let rows = signals(tenant).await?;
                assert!(signal.contains(&rows[0].0) && rows.len() == 1, "{rows:?}");
                time_passes(tenant).await?;
            }
            gives(Reach::Yes);
            assert_eq!(visits.moves().await, [5], "the group didn't work alone");
            assert_done(tenant, 2, "each event once").await
        },
    )
    .await;
}

#[laravel::test]
async fn the_hard_stop_sets_the_projector_at_work_apart_for_an_hour_and_counts_it_alone() {
    let tenant = "shared_stop";
    let change = |times: &mut Times| {
        times.cancel = MS(1_100);
        times.answer = MS(100);
    };
    visited(tenant, change, async |visits| {
        does(tenant, "c_three", Does::Sleeps(60_000));
        assert_eq!(visits.moves_of_an_event(tenant).await, [1; 4]);
        let (ok, failed) = ((2, 0, false), (1, 1, false));
        assert_eq!(checkpoints(tenant).await?, [ok, ok, failed, ok, ok]);
        assert_eq!(starts(tenant, "c_three", 2), 2, "together, and alone");
        visits.poller.watch_parts_at(Instant::now());
        let one_round = ["`c_three` ran 20 s", "1 round of 1 tenant"];
        assert_eq!(
            reports(&one_round),
            1,
            "the round alone is the one that counts"
        );
        assert_eq!(reports(&["ran 20 s", tenant]), 1, "no other is named");

        heals(tenant, "c_three");
        time_passes(tenant).await?;
        assert_eq!(visits.moves().await, [1]);
        visits.poller.watch_parts_at(Instant::now() + 2 * MINUTE);
        assert_eq!(visits.moves_of_an_event(tenant).await, [4, 1]);
        visits.poller.watch_parts_at(Instant::now() + HOUR);
        assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
        assert_done(tenant, 4, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn a_hard_stop_after_the_handlers_sets_no_projector_apart_for_an_hour() {
    let tenant = "shared_stop_late";
    let change = |times: &mut Times| {
        times.cancel = MS(1_100);
        times.answer = MS(100);
    };
    visited(tenant, change, async |visits| {
        does(tenant, "e_five", Does::WaitsForTheAnswerOnce);
        assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
        assert_done(tenant, 2, "the round committed").await?;
        visits.poller.watch_parts_at(Instant::now() + 2 * MINUTE);
        assert_eq!(visits.moves_of_an_event(tenant).await, [5]);
        assert_done(tenant, 3, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn a_kill_ends_the_visit_and_the_projector_that_blocked_is_alone_in_the_next() {
    let tenant = "shared_kill";
    let change = |times: &mut Times| {
        times.kill = MS(500);
        times.hung = Duration::from_secs(10);
    };
    visited(tenant, change, async |visits| {
        does(tenant, "c_three", Does::BlocksOnce(900));
        append(tenant, 1).await?;
        assert_eq!(visits.watched_moves().await, [0; 0]);
        assert_eq!(checkpoints(tenant).await?, [(1, 0, false); 5]);
        let rows = signals(tenant).await?;
        assert!(
            matches!(rows[..], [(1.., 1)]),
            "the continuation of the claim is left: {rows:?}"
        );
        assert_eq!(reports(&["within 30 s", tenant]), 0, "it returned");

        time_passes(tenant).await?;
        assert_eq!(visits.moves().await, [4, 1]);
        assert_done(tenant, 2, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn each_handler_of_a_shared_round_has_the_whole_time_of_the_kill() {
    let tenant = "shared_clock";
    let change = |times: &mut Times| {
        times.kill = MS(700);
        times.shared = MINUTE;
    };
    visited(tenant, change, async |visits| {
        for projector in ["a_one", "b_two", "c_three"] {
            does(tenant, projector, Does::Blocks(300));
        }
        append(tenant, 1).await?;
        assert_eq!(visits.watched_moves().await, [5]);
        assert_done(tenant, 2, "each event once").await
    })
    .await;
}

#[laravel::test]
async fn a_hang_in_a_shared_round_stops_the_projector_at_work_alone() {
    let tenant = "shared_hang";
    let change = |times: &mut Times| {
        times.kill = MS(300);
        times.hung = MS(300);
    };
    visited(tenant, change, async |visits| {
        does(tenant, "c_three", Does::Hangs);
        append(tenant, 1).await?;
        let releases = laravel::task::spawn({
            let poller = visits.poller.clone();
            async move {
                let begun = Instant::now();
                while begun.elapsed() < HANGS {
                    laravel::task::sleep(MS(20)).await;
                    let stopped = driver() == Driver::Sqlite
                        || checkpoints(tenant).await.unwrap()[2] == (1, 1, true);
                    if reports(&["within 30 s", tenant]) > 0 && stopped {
                        break;
                    }
                    poller.watch_parts_at(Instant::now());
                }
                RELEASED.store(true, Ordering::Relaxed);
            }
        });
        assert_eq!(visits.watched_moves().await, [0; 0]);
        releases.await.expect("the watch doesn't panic");
        // SQLite records the stop once the handler returned, so the next ticks do.
        for _ in 0..500 {
            if checkpoints(tenant).await?[2].2 {
                break;
            }
            visits.poller.watch_parts_at(Instant::now());
            laravel::task::sleep(MS(10)).await;
        }
        let (others, stopped) = ((1, 0, false), (1, 1, true));
        assert_eq!(
            checkpoints(tenant).await?,
            [others, others, stopped, others, others]
        );
        let texts = ["`c_three`", "on the event at position 2", tenant];
        assert_eq!(reports(&texts), 1);
        assert_eq!(reports(&["within 30 s", tenant]), 1, "no other is named");

        time_passes(tenant).await?;
        assert_eq!(visits.moves().await, [4]);
        Ok(())
    })
    .await;
}

/// Runs of one projector are what a process of an older version sends for a tenant.
#[laravel::test]
async fn beside_older_processes_replays_and_restarts_each_event_is_handled_once_in_order() {
    visited(
        "beside",
        |_| {},
        async |visits| {
            let tenant = "beside";
            // So a replay of it closes the gate.
            db::table("sourcery_checkpoints")
                .filter(of(tenant, "c_three"))
                .update(values! { revision: READY + 1 })
                .await?;
            let done = Arc::new(AtomicBool::new(false));
            let appends = async move {
                for _ in 0..120 {
                    append(tenant, 1).await?;
                    laravel::task::sleep(MS(15)).await;
                }
                Ok::<_, laravel::Error>(())
            };
            let older = move |projectors: [&'static str; 5], done: Arc<AtomicBool>| async move {
                while !done.load(Ordering::Relaxed) {
                    for projector in projectors {
                        scoped::run(projector, tenant, LIMITS).await?;
                    }
                    laravel::task::sleep(MS(40)).await;
                }
                Ok::<_, laravel::Error>(())
            };
            let asks = async move {
                for _ in 0..20 {
                    laravel::task::sleep(MS(90)).await;
                    scoped::replay("c_three", tenant).await?;
                    scoped::restart("d_four", tenant).await?;
                }
                Ok::<_, laravel::Error>(())
            };
            let mut backwards = EACH;
            backwards.reverse();
            let beside = laravel::task::spawn({
                let done = Arc::clone(&done);
                async move {
                    let (first, second) = (Arc::clone(&done), Arc::clone(&done));
                    let work: [std::pin::Pin<Box<dyn Future<Output = _> + Send>>; 4] = [
                        Box::pin(async move {
                            let appended = appends.await;
                            laravel::task::sleep(MS(200)).await;
                            done.store(true, Ordering::Relaxed);
                            appended
                        }),
                        Box::pin(older(EACH, first)),
                        Box::pin(older(backwards, second)),
                        Box::pin(asks),
                    ];
                    together(work).await
                }
            });
            let mut shared = 0;
            while !done.load(Ordering::Relaxed) && !beside.is_finished() {
                // A visit without a signal waits for the next poll.
                if signals(tenant).await?.is_empty() {
                    laravel::task::sleep(MS(1)).await;
                    continue;
                }
                time_passes(tenant).await?;
                shared += visits.moves().await.iter().filter(|of| **of > 1).count();
            }
            for ended in beside.await.expect("the work doesn't panic") {
                ended?;
            }
            for _ in 0..200 {
                if checkpoints(tenant).await? == [(121, 0, false); 5] {
                    break;
                }
                time_passes(tenant).await?;
                visits.poller.watch_parts_at(Instant::now() + 2 * HOUR);
                visits.visit().await;
            }
            println!("{shared} shared moves");
            assert!(shared > 0, "no round was shared");
            assert_done(tenant, 121, "each event once").await
        },
    )
    .await;
}
