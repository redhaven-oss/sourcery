//! The hold through the seam of `redhaven-tenant-contract`, with a tenancy package of the test's
//! own. Its hold gives what the test set for the tenant of the scope, and `Yes` for the others.
//! Each test has tenants of its own, so the tests of this binary run at once.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver, settled};
use common::{Order, OrderEvent, bounded, slot, sourcery, statements};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{
    End, Ended, LIMITS, Poller, position, replay, restart, run, snapshots_after,
};
use redhaven_sourcery::{Aggregate, Error, Reach, Recorded, Snapshots, Work, projector, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reaching, Tenancy};
use serde::{Deserialize, Serialize};

/// What the hold gives for a tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gives {
    Yes,
    Later,
    Gone,
    /// An error of the package that names no server error.
    Fails,
    /// The server's error that a hold at REPEATABLE READ meets after a delete: 40001 on
    /// PostgreSQL, 1020 on MySQL and MariaDB. On SQLite, which has neither, a serialization
    /// failure.
    Serialization,
    /// As `Serialization`, but MariaDB's 1020 on SQLite.
    Snapshot,
    /// `Serialization` once, and then `Yes`.
    SerializationOnce,
    /// `Snapshot` once, and then `Yes`.
    SnapshotOnce,
    /// `Serialization` once, and then `Gone`: a hold that met a delete.
    SerializationThenGone,
}

/// What the hold gives for each tenant that a test set.
static GIVES: Mutex<Vec<(String, Gives)>> = Mutex::new(Vec::new());

/// The tenant of each hold that ran, in order.
static HELD: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The tenants whose events the projector fails on.
static FAILING: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn run_in(current: Current, work: redhaven_tenant_contract::Work) -> Reaching {
    Box::pin(async move {
        redhaven_tenant_contract::enter(current, work).await;
        Ok(redhaven_tenant_contract::Reach::Yes)
    })
}

fn hold() -> Reaching {
    let Current::Tenant(id) = redhaven_tenant_contract::current() else {
        panic!("the seam calls the package's hold only in a tenant");
    };
    let tenant = id.to_string();
    Box::pin(async move {
        HELD.lock().unwrap().push(tenant.clone());
        let gives = GIVES
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(of, _)| *of == tenant)
            .map_or(Gives::Yes, |(_, gives)| *gives);
        let then = match gives {
            Gives::SerializationOnce | Gives::SnapshotOnce => Some(Gives::Yes),
            Gives::SerializationThenGone => Some(Gives::Gone),
            _ => None,
        };
        if let Some(then) = then {
            GIVES.lock().unwrap().push((tenant.clone(), then));
        }
        match gives {
            Gives::Yes => Ok(redhaven_tenant_contract::Reach::Yes),
            Gives::Later => Ok(redhaven_tenant_contract::Reach::Later),
            Gives::Gone => Ok(redhaven_tenant_contract::Reach::Gone),
            Gives::Fails => Err("the package couldn't read the gate".into()),
            Gives::Serialization | Gives::SerializationOnce | Gives::SerializationThenGone => {
                Err(conflict(None).await.into())
            }
            Gives::Snapshot | Gives::SnapshotOnce => Err(conflict(Some(1020)).await.into()),
        }
    })
}

/// The server's error of a snapshot older than a delete, as the hold meets it, boxed as itself.
/// On SQLite, an error of the database with the kind of a serialization failure, or with
/// MariaDB's `number`.
async fn conflict(number: Option<u16>) -> DatabaseError {
    let sql = match driver() {
        Driver::Postgres => {
            "DO $$ BEGIN RAISE EXCEPTION 'could not serialize access due to concurrent delete' \
             USING ERRCODE = '40001'; END $$"
        }
        Driver::Sqlite => "SELECT * FROM no_such_table",
        Driver::MySql | Driver::MariaDb => {
            "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1020, MESSAGE_TEXT = 'Record has changed \
             since last read in table ''tenant_gates'''"
        }
    };
    let connection = db::default_connection().unwrap();
    let error = connection
        .query(sql)
        .unprepared()
        .await
        .expect_err("the statement fails, unprepared: MySQL can't prepare `SIGNAL`");
    let mut server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .expect("the server's error")
        .clone();
    if driver() == Driver::Sqlite {
        server.kind = match number {
            Some(_) => ErrorKind::Other,
            None => ErrorKind::SerializationFailure,
        };
        server.mysql_errno = number;
    }
    DatabaseError::Database(server)
}

fn connection() -> Option<String> {
    None
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("holds").visits(run_in, hold, connection, list));

#[projector(name = "totals", clear = clear_totals)]
async fn totals(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    if FAILING.lock().unwrap().contains(&recorded.tenant) {
        return Err(laravel::Error::msg("the handler fails"));
    }
    statement().await
}

async fn clear_totals(_: &str) -> laravel::Result<()> {
    statement().await
}

/// A statement in the round, as a handler sends.
async fn statement() -> laravel::Result<()> {
    db::default_connection()?
        .query("SELECT 1")
        .scalar::<i64>()
        .await
        .map(drop)
}

fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
}

fn gives(tenant: &str, gives: Gives) {
    GIVES.lock().unwrap().push((tenant.to_owned(), gives));
}

/// How many holds ran in `tenant`.
fn held(tenant: &str) -> usize {
    HELD.lock()
        .unwrap()
        .iter()
        .filter(|of| *of == tenant)
        .count()
}

async fn execute(id: &str, total: u64) -> laravel::Result<()> {
    redhaven_tenant_contract::enter(tenant(id), async {
        stream::<Order>("7")
            .execute(|order| order.place(total))
            .await
            .map(drop)
    })
    .await
}

async fn in_tenant<T>(
    id: &str,
    work: impl Future<Output = laravel::Result<T>>,
) -> laravel::Result<T> {
    bounded(
        format!("the work in `{id}`"),
        "a round of a projector loops, or a restart runs its transaction more than 3 times",
        redhaven_tenant_contract::enter(tenant(id), work),
    )
    .await
}

/// The rows of `tenant` in each table of Sourcery that a delete of the tenant deletes, by name.
async fn rows(tenant: &str) -> laravel::Result<Vec<(&'static str, u64)>> {
    let mut rows = Vec::new();
    for table in common::TABLES {
        let count = db::table(table)
            .filter(col("tenant_id").eq(tenant))
            .count()
            .await?;
        rows.push((table, count));
    }
    Ok(rows)
}

/// The rows of `rows` for these counts: checkpoints, events, heads, positions, unpositioned. The
/// tenant has no gate, no person, no personal value, no mark, no reaction, and no snapshot.
fn counted(
    [checkpoints, events, heads, positions, unpositioned]: [u64; 5],
) -> Vec<(&'static str, u64)> {
    let counts = [
        checkpoints,
        events,
        0,
        heads,
        0,
        0,
        positions,
        0,
        0,
        0,
        unpositioned,
    ];
    common::TABLES.into_iter().zip(counts).collect()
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

/// The checkpoint of `totals` in `tenant`: its position, attempts and stop.
async fn checkpoint(tenant: &str) -> laravel::Result<Option<(i64, i32, bool)>> {
    db::table("sourcery_checkpoints")
        .select(["position", "attempts", "stopped"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("totals"))
        .first()
        .await
}

/// The position of the head of `tenant`.
async fn head(tenant: &str) -> laravel::Result<Option<i64>> {
    db::table("sourcery_heads")
        .select(["position"])
        .filter(col("tenant_id").eq(tenant))
        .first()
        .await
}

/// The Sourcery error in `error`, which says that the hold gave `reach` in `tenant` for `work`.
fn unreachable<'a>(error: &'a laravel::Error, tenant: &str, reach: Reach, work: Work) -> &'a Error {
    let found = sourcery(error);
    assert!(
        matches!(
            found,
            Error::TenantUnreachable { tenant: of, reach: given, work: done, .. }
                if of == tenant && *given == reach && *done == work
        ),
        "{found:?}"
    );
    found
}

#[laravel::test]
async fn an_append_whose_hold_gives_later_or_gone_rolls_back_and_says_why() {
    let deployment = Deployment::new("hold_append");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            let cases = [
                (
                    "append_later",
                    Gives::Later,
                    Reach::Later,
                    "the tenant `append_later` is being deleted or created; nothing was appended",
                ),
                (
                    "append_gone",
                    Gives::Gone,
                    Reach::Gone,
                    "the tenant `append_gone` was deleted, or its ID now names another tenant; \
                     nothing was appended",
                ),
            ];
            for (id, given, reach, text) in cases {
                gives(id, given);
                let error = execute(id, 1).await.expect_err("the append is held back");

                let found = unreachable(&error, id, reach, Work::Stream("order"));
                assert_eq!(found.to_string(), text);
                assert!(
                    std::error::Error::source(found).is_none(),
                    "the package gave a reach, not an error"
                );
                assert_eq!(error.status().as_u16(), 409);
                assert_eq!(held(id), 1, "the append doesn't run again");
                assert_eq!(rows(id).await?, counted([0; 5]));
                assert_eq!(signals(id).await?, []);
            }
            Ok(())
        })
        .await;
}

/// The state of an order that saves a snapshot at each event.
#[derive(Default, PartialEq, Serialize, Deserialize)]
struct Counted {
    events: u64,
}

impl Aggregate for Counted {
    const NAME: &'static str = "order";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = OrderEvent;

    fn apply(&mut self, _: &OrderEvent) {
        self.events += 1;
    }
}

#[laravel::test]
async fn a_save_of_a_snapshot_ends_with_the_hold_and_keeps_the_row_only_when_it_gives_yes() {
    let reported = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&reported);
    let deployment = Deployment::new("hold_snapshot");
    let app = deployment
        .configure()
        .with_errors(move |errors, _| {
            errors.report_all(move |error| kept.lock().unwrap().push(format!("{error:#}")));
        })
        .create();
    deployment
        .run(app, async || {
            for (id, given, saved) in [
                ("save_yes", Gives::Yes, 1),
                ("save_later", Gives::Later, 0),
                ("save_gone", Gives::Gone, 0),
                ("save_serialization", Gives::Serialization, 0),
                ("save_snapshot", Gives::Snapshot, 0),
                ("save_fails", Gives::Fails, 0),
            ] {
                execute(id, 1).await?;
                gives(id, given);
                let load =
                    async || in_tenant(id, async { stream::<Counted>("7").state().await }).await;
                assert_eq!(load().await?.events, 1);
                assert_eq!(held(id), 2, "the append's hold, then the save's");
                in_tenant(id, async {
                    db::transaction(async |_| stream::<Counted>("7").state().await).await
                })
                .await?;
                assert_eq!(held(id), 3 - saved, "after a commit, in the tenant too");
                let snapshots = db::table("sourcery_snapshots")
                    .filter(col("tenant_id").eq(id))
                    .count()
                    .await?;
                assert_eq!(snapshots, u64::try_from(saved)?, "{id}");
            }
            let reported = reported.lock().unwrap().clone();
            assert_eq!(reported.len(), 2, "{reported:?}");
            for report in reported {
                assert!(
                    report.contains("the package couldn't read the gate"),
                    "{report}"
                );
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_joined_append_whose_hold_gives_later_rolls_back_its_savepoint_and_the_rest_commits() {
    let deployment = Deployment::new("hold_joined");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            gives("joined_later", Gives::Later);
            db::transaction(async |_| {
                execute("joined_yes", 1).await?;
                let error = execute("joined_later", 1)
                    .await
                    .expect_err("the append is held back");
                let found =
                    unreachable(&error, "joined_later", Reach::Later, Work::Stream("order"));
                assert_eq!(
                    found.to_string(),
                    "the tenant `joined_later` is being deleted or created; nothing was appended"
                );
                execute("joined_yes", 2).await
            })
            .await?;

            assert_eq!(rows("joined_yes").await?, counted([0, 2, 0, 0, 2]));
            assert_eq!(signals("joined_yes").await?.len(), 2);
            assert_eq!(rows("joined_later").await?, counted([0; 5]));
            assert_eq!(signals("joined_later").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn an_append_whose_hold_fails_rolls_back_and_returns_the_package_s_error_once() {
    let deployment = Deployment::new("hold_fails");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            gives("append_fails", Gives::Fails);
            let error = execute("append_fails", 1)
                .await
                .expect_err("the append fails");

            assert_eq!(error.to_string(), "the package couldn't read the gate");
            assert_eq!(held("append_fails"), 1);
            assert_eq!(rows("append_fails").await?, counted([0; 5]));
            assert_eq!(signals("append_fails").await?, []);
            Ok(())
        })
        .await;
}

/// The kind and the number of the database's error in `error`, which must be one.
fn server_error(error: &laravel::Error) -> (ErrorKind, Option<u16>) {
    let server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .unwrap_or_else(|| panic!("the database's own error, not: {error:?}"));
    (server.kind, server.mysql_errno)
}

/// The kind and the number of the error that `Gives::Serialization` gives, or with `snapshot`,
/// `Gives::Snapshot`.
fn conflict_of(snapshot: bool) -> (ErrorKind, Option<u16>) {
    match driver() {
        Driver::Postgres => (ErrorKind::SerializationFailure, None),
        Driver::Sqlite if !snapshot => (ErrorKind::SerializationFailure, None),
        Driver::Sqlite | Driver::MySql | Driver::MariaDb => (ErrorKind::Other, Some(1020)),
    }
}

#[laravel::test]
async fn an_append_whose_hold_meets_40001_or_1020_runs_again_and_the_next_hold_answers() {
    let deployment = Deployment::new("hold_conflict");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            for (id, given) in [
                ("again_serialization", Gives::SerializationOnce),
                ("again_snapshot", Gives::SnapshotOnce),
            ] {
                gives(id, given);
                execute(id, 1).await?;
                assert_eq!(
                    held(id),
                    2,
                    "the server ended the append's transaction, as at SERIALIZABLE for a write \
                     skew of other work, and gave no answer: the append runs again"
                );
                assert_eq!(rows(id).await?, counted([0, 1, 0, 0, 1]), "{id}");
                assert_eq!(signals(id).await?.len(), 1, "{id}");
            }

            gives("again_and_again", Gives::Serialization);
            let error = execute("again_and_again", 1)
                .await
                .expect_err("the append ends");
            assert!(
                matches!(sourcery(&error), Error::Conflict { .. }),
                "as for 40001 in any statement of an append, 3 times: {error:?}"
            );
            assert_eq!(held("again_and_again"), 3);
            assert_eq!(rows("again_and_again").await?, counted([0; 5]));

            gives("gone_after_it", Gives::SerializationThenGone);
            let error = execute("gone_after_it", 1)
                .await
                .expect_err("the append is held back");
            unreachable(&error, "gone_after_it", Reach::Gone, Work::Stream("order"));
            assert_eq!(held("gone_after_it"), 2);
            assert_eq!(rows("gone_after_it").await?, counted([0; 5]));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_joined_append_whose_hold_meets_40001_or_1020_returns_the_server_s_error_as_itself() {
    let deployment = Deployment::new("hold_conflict_joined");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            for (id, given, snapshot) in [
                ("joined_serialization", Gives::Serialization, false),
                ("joined_snapshot", Gives::Snapshot, true),
            ] {
                gives(id, given);
                let yes = format!("{id}_yes");
                let error = db::transaction(async |_| {
                    execute(&yes, 1).await?;
                    execute(id, 1).await
                })
                .await
                .expect_err("the append is held back");

                assert_eq!(server_error(&error), conflict_of(snapshot), "{error:?}");
                assert!(
                    error.downcast_ref::<Error>().is_none(),
                    "the application's own retry of a serialization failure reads the \
                     database's error: {error:?}"
                );
                let rolled_back = conflict_of(snapshot).1 == Some(1020);
                assert_eq!(
                    error.to_string().contains(&format!(
                        "the tenancy package's hold in the tenant `{id}` failed, and the \
                         server has rolled the application's transaction back"
                    )),
                    rolled_back,
                    "{error}"
                );
                assert_eq!(held(id), 1, "{id}: the caller runs its transaction again");
                assert_eq!(rows(id).await?, counted([0; 5]));
                assert_eq!(rows(&yes).await?, counted([0; 5]));
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_a_run_and_a_restart_whose_hold_meets_40001_or_1020_end_busy_or_run_again() {
    let deployment = Deployment::new("hold_conflict_rounds");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            let id = "busy";
            execute(id, 1).await?;
            gives(id, Gives::SerializationOnce);
            let first = in_tenant(id, position(LIMITS)).await?;
            assert_eq!(first.end, End::Busy, "the create of the head: {first:?}");
            settled(id).await?;
            assert_eq!(head(id).await?, None);
            let second = in_tenant(id, position(LIMITS)).await?;
            assert_eq!((second.events, second.end), (1, End::Done));

            execute(id, 2).await?;
            gives(id, Gives::SerializationOnce);
            let round = in_tenant(id, position(LIMITS)).await?;
            assert_eq!((round.events, round.end), (0, End::Busy), "a round");
            settled(id).await?;
            assert_eq!(head(id).await?, Some(1));
            in_tenant(id, position(LIMITS)).await?;
            assert_eq!(head(id).await?, Some(2));

            gives(id, Gives::SerializationOnce);
            let created = in_tenant(id, run("totals", LIMITS)).await?;
            assert_eq!(created.end, Ended::Busy, "the create of the checkpoint");
            settled(id).await?;
            assert_eq!(checkpoint(id).await?, None);
            in_tenant(id, run("totals", LIMITS)).await?;
            assert_eq!(checkpoint(id).await?, Some((2, 0, false)));

            execute(id, 3).await?;
            in_tenant(id, position(LIMITS)).await?;
            gives(id, Gives::SnapshotOnce);
            let moved = in_tenant(id, run("totals", LIMITS)).await?;
            assert_eq!(
                moved.end,
                Ended::Busy,
                "a round of the projector: {moved:?}"
            );
            settled(id).await?;
            assert_eq!(checkpoint(id).await?, Some((2, 0, false)));

            FAILING.lock().unwrap().push(id.into());
            gives(id, Gives::SerializationOnce);
            let recorded = in_tenant(id, run("totals", LIMITS)).await?;
            assert_eq!(
                recorded.end,
                Ended::Busy,
                "the record of a failure: {recorded:?}"
            );
            settled(id).await?;
            assert_eq!(checkpoint(id).await?, Some((2, 0, false)));
            in_tenant(id, run("totals", LIMITS)).await?;
            assert_eq!(checkpoint(id).await?, Some((2, 1, false)));

            let before = held(id);
            gives(id, Gives::SnapshotOnce);
            in_tenant(id, restart("totals")).await?;
            assert_eq!(held(id), before + 2, "the restart runs again");
            assert_eq!(checkpoint(id).await?, Some((2, 0, false)));

            gives(id, Gives::Serialization);
            let before = held(id);
            let error = in_tenant(id, replay("totals"))
                .await
                .expect_err("the hold fails each time");
            assert_eq!(server_error(&error), conflict_of(false));
            assert_eq!(held(id) - before, 3, "3 runs in all");
            assert_eq!(checkpoint(id).await?, Some((2, 0, false)));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_whose_hold_gives_later_creates_no_head_and_moves_no_event() {
    let deployment = Deployment::new("hold_step");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            execute("step_later", 1).await?;
            gives("step_later", Gives::Later);
            let error = in_tenant("step_later", position(LIMITS))
                .await
                .expect_err("the head's create is held back");
            let found = unreachable(&error, "step_later", Reach::Later, Work::Order);
            assert_eq!(
                found.to_string(),
                "the tenant `step_later` is being deleted or created; the step of the order \
                 changed nothing"
            );
            assert_eq!(rows("step_later").await?, counted([0, 1, 0, 0, 1]));

            gives("step_later", Gives::Yes);
            in_tenant("step_later", position(LIMITS)).await?;
            execute("step_later", 2).await?;
            gives("step_later", Gives::Gone);
            let error = in_tenant("step_later", position(LIMITS))
                .await
                .expect_err("the round is held back");
            unreachable(&error, "step_later", Reach::Gone, Work::Order);
            assert_eq!(rows("step_later").await?, counted([0, 2, 1, 1, 1]));
            assert_eq!(head("step_later").await?, Some(1));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_step_or_a_projector_that_writes_nothing_runs_no_hold() {
    let deployment = Deployment::new("hold_nothing");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            gives("nothing", Gives::Later);
            let positioned = in_tenant("nothing", position(LIMITS)).await?;
            let ran = in_tenant("nothing", run("totals", LIMITS)).await?;
            in_tenant("nothing", restart("totals")).await?;
            assert!(!in_tenant("nothing", replay("totals")).await?);

            assert_eq!(positioned.events, 0);
            assert_eq!(
                ran.end,
                Ended::NoHead,
                "a tenant without a head gets no checkpoint"
            );
            assert_eq!(held("nothing"), 0);
            assert_eq!(rows("nothing").await?, counted([0; 5]));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_projector_whose_hold_gives_later_creates_no_checkpoint_and_moves_none() {
    let deployment = Deployment::new("hold_projector");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            execute("projector_later", 1).await?;
            in_tenant("projector_later", position(LIMITS)).await?;
            gives("projector_later", Gives::Later);
            let error = in_tenant("projector_later", run("totals", LIMITS))
                .await
                .expect_err("the checkpoint's create is held back");
            let found = unreachable(
                &error,
                "projector_later",
                Reach::Later,
                Work::Projector("totals"),
            );
            assert_eq!(
                found.to_string(),
                "the tenant `projector_later` is being deleted or created; the run of the \
                 projector `totals` changed nothing"
            );
            assert_eq!(checkpoint("projector_later").await?, None);

            gives("projector_later", Gives::Yes);
            in_tenant("projector_later", run("totals", LIMITS)).await?;
            assert_eq!(checkpoint("projector_later").await?, Some((1, 0, false)));
            execute("projector_later", 2).await?;
            in_tenant("projector_later", position(LIMITS)).await?;
            gives("projector_later", Gives::Later);
            let before = held("projector_later");
            let error = in_tenant("projector_later", run("totals", LIMITS))
                .await
                .expect_err("the round is held back");
            assert_eq!(
                held("projector_later") - before,
                1,
                "the run returns the hold's answer at once: no round of one event runs after it, \
                 and no record of a failure"
            );
            unreachable(
                &error,
                "projector_later",
                Reach::Later,
                Work::Projector("totals"),
            );
            assert_eq!(checkpoint("projector_later").await?, Some((1, 0, false)));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_failure_whose_record_the_hold_holds_back_counts_nothing_and_a_restart_clears_nothing() {
    let deployment = Deployment::new("hold_record");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            execute("record_later", 1).await?;
            in_tenant("record_later", position(LIMITS)).await?;
            in_tenant("record_later", run("totals", LIMITS)).await?;
            execute("record_later", 2).await?;
            in_tenant("record_later", position(LIMITS)).await?;
            FAILING.lock().unwrap().push("record_later".into());
            gives("record_later", Gives::Later);
            let error = in_tenant("record_later", run("totals", LIMITS))
                .await
                .expect_err("the record is held back");
            unreachable(
                &error,
                "record_later",
                Reach::Later,
                Work::Projector("totals"),
            );
            assert_eq!(checkpoint("record_later").await?, Some((1, 0, false)));

            gives("record_later", Gives::Yes);
            in_tenant("record_later", run("totals", LIMITS)).await?;
            assert_eq!(checkpoint("record_later").await?, Some((1, 1, false)));
            gives("record_later", Gives::Gone);
            let restarted = in_tenant("record_later", restart("totals")).await;
            let replayed = in_tenant("record_later", replay("totals")).await;
            for done in [restarted, replayed.map(drop)] {
                let error = done.expect_err("the update is held back");
                unreachable(
                    &error,
                    "record_later",
                    Reach::Gone,
                    Work::Projector("totals"),
                );
            }
            assert_eq!(checkpoint("record_later").await?, Some((1, 1, false)));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_build_whose_end_the_hold_holds_back_stays_building() {
    let deployment = Deployment::new("hold_built");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            execute("built_later", 1).await?;
            in_tenant("built_later", position(LIMITS)).await?;
            in_tenant("built_later", run("totals", LIMITS)).await?;
            let building = || db::table("sourcery_checkpoints").filter(col("building_since").eq(5));
            db::table("sourcery_checkpoints")
                .update(values! { building_since: 5_i64 })
                .await?;
            gives("built_later", Gives::Later);
            let error = in_tenant("built_later", run("totals", LIMITS))
                .await
                .expect_err("the end of the build is held back");
            unreachable(
                &error,
                "built_later",
                Reach::Later,
                Work::Projector("totals"),
            );
            assert_eq!(building().count().await?, 1);

            gives("built_later", Gives::Yes);
            in_tenant("built_later", run("totals", LIMITS)).await?;
            assert_eq!(building().count().await?, 0);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn project_returns_the_hold_s_error_and_writes_nothing() {
    let deployment = Deployment::new("hold_project");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            execute("project_later", 1).await?;
            gives("project_later", Gives::Later);
            let error = in_tenant("project_later", redhaven_sourcery::testing::project())
                .await
                .expect_err("the step is held back");
            unreachable(&error, "project_later", Reach::Later, Work::Order);
            assert_eq!(rows("project_later").await?, counted([0, 1, 0, 0, 1]));
            Ok(())
        })
        .await;
}

/// Takes the free lease for `app`, and runs its first slot once.
async fn visit(app: &Application) {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller
        .lease_at(Instant::now(), Duration::ZERO)
        .await
        .unwrap();
    slot(app, 0).await;
}

#[laravel::test]
async fn a_visit_of_a_program_with_one_projector_sends_no_request_for_a_shared_round() {
    let deployment = Deployment::new("hold_one");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            execute("visit_one", 1).await?;
            visit(&app).await;
            execute("visit_one", 1).await?;
            in_tenant("visit_one", position(LIMITS)).await?;
            let sent = statements();
            visit(&app).await;
            let sent = std::mem::take(&mut *sent.lock().unwrap());
            let sent: Vec<_> = sent
                .iter()
                .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
                .collect();
            assert_eq!(checkpoint("visit_one").await?, Some((2, 0, false)));
            let of_the_checkpoints = "from sourcery_checkpoints where tenant_id";
            let locks = sent.iter().filter(|sql| sql.contains(of_the_checkpoints));
            assert_eq!(locks.count(), 1, "{sent:#?}");
            assert!(!sent.iter().any(|sql| sql.contains("projector in (")));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_visit_whose_hold_gives_later_keeps_its_attempts_and_one_that_gives_gone_wants_now() {
    let deployment = Deployment::new("hold_visit");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            for (id, given) in [("visit_later", Gives::Later), ("visit_gone", Gives::Gone)] {
                execute(id, 1).await?;
                db::table("sourcery_signals")
                    .filter(col("tenant_id").eq(id))
                    .update(values! { attempts: 2_i32 })
                    .await?;
                gives(id, given);
            }
            visit(&app).await;
            visit(&app).await;

            let later = signals("visit_later").await?;
            let [(not_before, attempts)] = later[..] else {
                panic!("the held tenant keeps one signal: {later:?}");
            };
            assert!(not_before > 0, "the visit wants another a second later");
            assert_eq!(attempts, 2, "`Later` keeps the attempts");
            assert_eq!(
                signals("visit_gone").await?,
                [(0, 0)],
                "`Gone` wants a visit now, and counts no failure"
            );
            for id in ["visit_later", "visit_gone"] {
                assert_eq!(rows(id).await?, counted([0, 1, 0, 0, 1]), "{id}");
            }
            Ok(())
        })
        .await;
}
