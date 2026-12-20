//! The hold through the seam of `redhaven-tenant` 1.1, with a tenancy package of the test's own.
//! Its hold gives what the test set for the tenant of the scope, and `Yes` for the others. Each
//! test has tenants of its own, so the tests of this binary run at once.

mod common;

use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::{Order, OrderEvent, sourcery};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{Ended, LIMITS, Poller, position, restart, run, start_over};
use redhaven_sourcery::{Error, Reach, Recorded, Work, projector, stream};
use redhaven_tenant::{Current, Id, Listing, Reaching, Tenancy};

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
}

/// What the hold gives for each tenant that a test set.
static GIVES: Mutex<Vec<(String, Gives)>> = Mutex::new(Vec::new());

/// The tenant of each hold that ran, in order.
static HELD: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The tenants whose events the projector fails on.
static FAILING: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn run_in(current: Current, work: redhaven_tenant::Work) -> Reaching {
    Box::pin(async move {
        redhaven_tenant::enter(current, work).await;
        Ok(redhaven_tenant::Reach::Yes)
    })
}

fn hold() -> Reaching {
    let Current::Tenant(id) = redhaven_tenant::current() else {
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
        match gives {
            Gives::Yes => Ok(redhaven_tenant::Reach::Yes),
            Gives::Later => Ok(redhaven_tenant::Reach::Later),
            Gives::Gone => Ok(redhaven_tenant::Reach::Gone),
            Gives::Fails => Err("the package couldn't read the gate".into()),
            Gives::Serialization => Err(conflict(None).await.into()),
            Gives::Snapshot => Err(conflict(Some(1020)).await.into()),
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

redhaven_tenant::tenancy!(Tenancy::new("holds").visits(run_in, hold, connection, list));

#[projector(name = "totals")]
async fn totals(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    if FAILING.lock().unwrap().contains(&recorded.tenant) {
        return Err(laravel::Error::msg("the handler fails"));
    }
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
    redhaven_tenant::enter(tenant(id), async {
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
    redhaven_tenant::enter(tenant(id), work).await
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

/// The rows of `rows` for these counts: checkpoints, events, heads, positions, unpositioned.
fn counted(counts: [u64; 5]) -> Vec<(&'static str, u64)> {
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

/// The server's error in the source of `error`.
fn server_error(error: &Error) -> (ErrorKind, Option<u16>) {
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        if let Some(server) = error
            .downcast_ref::<DatabaseError>()
            .and_then(DatabaseError::as_server_error)
        {
            return (server.kind, server.mysql_errno);
        }
        source = error.source();
    }
    panic!("no server error in the source of: {error:?}");
}

#[laravel::test]
async fn a_serialization_failure_or_a_snapshot_conflict_in_the_hold_is_gone_with_the_server_s_error()
 {
    let deployment = Deployment::new("hold_conflict");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            let postgres = driver() == Driver::Postgres;
            gives("conflict_owned", Gives::Serialization);
            let error = execute("conflict_owned", 1)
                .await
                .expect_err("the append is held back");

            let found = unreachable(&error, "conflict_owned", Reach::Gone, Work::Stream("order"));
            assert_eq!(
                found.to_string(),
                "the tenant `conflict_owned` was deleted, or its ID now names another tenant; \
                 nothing was appended"
            );
            match driver() {
                Driver::MySql | Driver::MariaDb => assert_eq!(server_error(found).1, Some(1020)),
                _ => assert_eq!(server_error(found), (ErrorKind::SerializationFailure, None)),
            }
            assert!(matches!(
                found,
                Error::TenantUnreachable {
                    rolled_back: false,
                    ..
                }
            ));
            assert_eq!(
                held("conflict_owned"),
                1,
                "the append doesn't run again as for another writer"
            );
            assert_eq!(rows("conflict_owned").await?, counted([0; 5]));

            gives("conflict_owned_snapshot", Gives::Snapshot);
            let error = execute("conflict_owned_snapshot", 1)
                .await
                .expect_err("the append is held back");
            let found = unreachable(
                &error,
                "conflict_owned_snapshot",
                Reach::Gone,
                Work::Stream("order"),
            );
            assert!(
                matches!(
                    found,
                    Error::TenantUnreachable {
                        rolled_back: false,
                        ..
                    }
                ),
                "error 1020 in an append's own transaction rolls back no transaction of the \
                 application: {found:?}"
            );
            assert_eq!(
                found.to_string(),
                "the tenant `conflict_owned_snapshot` was deleted, or its ID now names another \
                 tenant; nothing was appended"
            );
            assert_eq!(rows("conflict_owned_snapshot").await?, counted([0; 5]));

            gives("conflict_joined", Gives::Snapshot);
            let joined = db::transaction(async |_| {
                execute("conflict_joined_yes", 1).await?;
                execute("conflict_joined", 1).await
            })
            .await
            .expect_err("the append is held back");
            let found = unreachable(
                &joined,
                "conflict_joined",
                Reach::Gone,
                Work::Stream("order"),
            );
            assert_eq!(server_error(found).1, (!postgres).then_some(1020));
            let rolled_back = if postgres {
                ""
            } else {
                "; the server has rolled the application's transaction back"
            };
            assert_eq!(
                found.to_string(),
                format!(
                    "the tenant `conflict_joined` was deleted, or its ID now names another \
                     tenant; nothing was appended{rolled_back}"
                )
            );
            let Error::TenantUnreachable { rolled_back, .. } = found else {
                panic!("{found:?}");
            };
            assert_eq!(*rolled_back, !postgres);
            assert_eq!(rows("conflict_joined").await?, counted([0; 5]));
            assert_eq!(rows("conflict_joined_yes").await?, counted([0; 5]));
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
            in_tenant("nothing", start_over("totals")).await?;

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
            let error = in_tenant("projector_later", run("totals", LIMITS))
                .await
                .expect_err("the round is held back");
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
            let started_over = in_tenant("record_later", start_over("totals")).await;
            for done in [restarted, started_over] {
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
    app.tick("sourcery:slot:0").await.unwrap();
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
