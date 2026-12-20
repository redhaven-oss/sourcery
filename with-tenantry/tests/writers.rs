//! Each writer of Sourcery against Tenantry's delete of its tenant, at each level of the server:
//! the append (W1), the step's round (W2) and its create of the head (W3), the projector's round
//! (W4), its create of the checkpoint (W5), its record of a failure (W6), `restart` and
//! `start_over` (W7), and `testing::project` (W8). The last statement of each is Tenantry's hold.
//! So a writer commits before the delete locks the tenant's gate, and the delete then deletes what
//! it wrote, or it rolls back. No row of the deleted tenant remains.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use common::*;
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{LIMITS, position, restart, round, run as project, start_over};
use redhaven_sourcery::{Error, Reach, Recorded, Work, projector, stream};
use redhaven_tenantry::{central, run, tenants};
use tokio::sync::Notify;

/// The tenants whose events `c_failing` fails on.
static FAILING: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[projector(name = "b_sales")]
async fn sales(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    db::table("projected")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            position: recorded.position,
            total: i64::try_from(placed.total)?,
        })
        .await?;
    Ok(())
}

#[projector(name = "c_failing")]
async fn failing(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    if FAILING.lock().unwrap().contains(&recorded.tenant) {
        return Err(laravel::Error::msg("the handler fails"));
    }
    statement().await
}

#[projector(name = "d_new")]
async fn new_projector(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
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

/// The tables that a delete of a tenant empties of its rows: Sourcery's, and `projected`.
const TABLES: [&str; 6] = [
    "sourcery_checkpoints",
    "sourcery_events",
    "sourcery_heads",
    "sourcery_positions",
    "sourcery_unpositioned",
    "projected",
];

/// The rows of `tenant` in each table of `TABLES`, in central.
async fn rows(tenant: &str) -> laravel::Result<Vec<(&'static str, u64)>> {
    let tenant = tenant.to_owned();
    central(move || async move {
        let mut rows = Vec::new();
        for table in TABLES {
            let count = db::table(table)
                .filter(col("tenant_id").eq(tenant.as_str()))
                .count()
                .await?;
            rows.push((table, count));
        }
        Ok(rows)
    })
    .await
}

fn none() -> Vec<(&'static str, u64)> {
    TABLES.into_iter().map(|table| (table, 0)).collect()
}

async fn create_projected() -> laravel::Result<()> {
    db::default_connection()?
        .query(
            "CREATE TABLE projected (tenant_id VARCHAR(63) NOT NULL, position BIGINT NOT NULL, \
             total BIGINT NOT NULL, PRIMARY KEY (tenant_id, position))",
        )
        .statement()
        .await?;
    Ok(())
}

async fn create(tenant: &str) -> laravel::Result<()> {
    let domain = format!("{tenant}.test");
    tenants::create()
        .id(tenant_id(tenant))
        .domain(&domain)
        .await?;
    Ok(())
}

/// Appends an event of `total` to the stream `7` of `Order` in `tenant`.
async fn append(tenant: &str, total: u64) -> laravel::Result<()> {
    run(tenant_id(tenant), move || async move {
        stream::<Order>("7").execute(placed(total)).await.map(drop)
    })
    .await
}

/// Whether a transaction of the database waits for a lock: of a row of `table`, or of anything
/// without a table. On PostgreSQL, the delete's first wait is for an advisory lock.
async fn waits(table: Option<&str>) -> laravel::Result<bool> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT CAST(query AS TEXT) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).select_as::<String>().await?;
        return Ok(waiting
            .iter()
            .any(|query| table.is_none_or(|table| query.contains(table))));
    }
    let status: Vec<(String, String, String)> = connection
        .query("SHOW ENGINE INNODB STATUS")
        .select_as()
        .await?;
    let database = connection
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    let ours = match table {
        Some(table) => format!("`{database}`.`{table}`"),
        None => format!("`{database}`."),
    };
    Ok(status.iter().any(|(.., status)| {
        let transactions = status.split("\nTRANSACTIONS\n").nth(1).unwrap_or_default();
        transactions
            .split("---TRANSACTION")
            .any(|transaction| transaction.contains("LOCK WAIT") && transaction.contains(&ours))
    }))
}

/// Waits until a transaction waits for a lock, as `waits` says, 2 seconds at most. The test fails
/// when the delete `delete` ends first.
async fn until_the_delete_waits(
    delete: &tokio::task::JoinHandle<laravel::Result<()>>,
    table: Option<&str>,
) -> laravel::Result<()> {
    for _ in 0..2_000 {
        if central(|| waits(table)).await? {
            return Ok(());
        }
        assert!(!delete.is_finished(), "the delete waits for no lock");
        laravel::task::sleep(Duration::from_millis(1)).await;
    }
    panic!("no transaction waits for a lock of {table:?}");
}

/// A transaction of central that holds the checkpoint of `a_held` of `tenant` until it is
/// released. That row is the first that the delete of the tenant deletes: so the delete waits
/// there, after it locked the tenant's gate and before it deleted anything.
async fn hold_the_first_checkpoint(
    tenant: &str,
) -> laravel::Result<(tokio::task::JoinHandle<laravel::Result<()>>, Arc<Notify>)> {
    let (holding, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let task = laravel::task::spawn({
        let (holding, release) = (Arc::clone(&holding), Arc::clone(&release));
        let tenant = tenant.to_owned();
        central(move || {
            db::transaction(async move |_| {
                db::table("sourcery_checkpoints")
                    .select(["tenant_id"])
                    .filter(col("tenant_id").eq(tenant.as_str()) & col("projector").eq("a_held"))
                    .lock_for_update()
                    .get::<(String,)>()
                    .await?;
                holding.notify_one();
                release.notified().await;
                Ok(())
            })
        })
    });
    holding.notified().await;
    Ok((task, release))
}

/// The checkpoint of `a_held`, which no projector has: the delete of `tenant` deletes it first.
async fn add_the_first_checkpoint(tenant: &str) -> laravel::Result<()> {
    let tenant = tenant.to_owned();
    central(move || async move {
        db::table("sourcery_checkpoints")
            .insert(values! {
                tenant_id: tenant.as_str(),
                projector: "a_held",
                position: 0_i64,
                attempts: 0_i32,
                stopped: false,
            })
            .await
            .map(drop)
    })
    .await
}

/// Runs `writers` in `tenant` while Tenantry deletes the tenant: after the delete locked the
/// tenant's gate, and before it deleted a row. Returns what each writer returned.
async fn during_the_delete<T>(
    tenant: &str,
    writers: impl AsyncFnOnce() -> laravel::Result<T>,
) -> laravel::Result<T> {
    let (holder, release) = hold_the_first_checkpoint(tenant).await?;
    let delete = laravel::task::spawn(tenants::delete(tenant_id(tenant)));
    until_the_delete_waits(&delete, Some("sourcery_checkpoints")).await?;
    let written = writers().await;
    release.notify_one();
    holder.await??;
    delete.await??;
    written
}

/// Says that `done` failed because Tenantry's hold gave `Later` in `tenant` for `work`.
fn held_back<T: std::fmt::Debug>(done: laravel::Result<T>, tenant: &str, work: Work) {
    let error = done.expect_err("the writer is held back");
    let found = sourcery(&error);
    assert!(
        matches!(
            found,
            Error::TenantUnreachable { tenant: of, reach: Reach::Later, work: done, .. }
                if of == tenant && *done == work
        ),
        "{found:?}"
    );
    assert!(
        found.to_string().starts_with(&format!(
            "the tenant `{tenant}` is being deleted or created; "
        )),
        "{found}"
    );
}

#[laravel::test]
async fn each_writer_during_the_delete_of_its_tenant_is_held_back_and_no_row_of_the_tenant_remains()
{
    let driver = Deployment::new("writers", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        // SQLite has one writer: the delete waits for the file, and no writer runs during it.
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("writers_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                FAILING.lock().unwrap().clear();
                central(create_projected).await?;
                for tenant in ["acme", "globex"] {
                    create(tenant).await?;
                    add_the_first_checkpoint(tenant).await?;
                    append(tenant, 1).await?;
                    run(tenant_id(tenant), || position(LIMITS)).await?;
                    for name in ["b_sales", "c_failing"] {
                        run(tenant_id(tenant), || project(name, LIMITS)).await?;
                    }
                    append(tenant, 2).await?;
                    run(tenant_id(tenant), || position(LIMITS)).await?;
                    append(tenant, 3).await?;
                }
                FAILING.lock().unwrap().push("acme".into());
                central(|| async {
                    db::table("sourcery_checkpoints")
                        .filter(col("tenant_id").eq("acme") & col("projector").eq("c_failing"))
                        .update(values! { attempts: 3_i32, last_error: "failed before" })
                        .await
                })
                .await?;
                let globex = rows("globex").await?;

                during_the_delete("acme", async || {
                    let acme = || tenant_id("acme");
                    let order = Work::Projector;
                    held_back(append("acme", 4).await, "acme", Work::Stream("order"));
                    held_back(run(acme(), || position(LIMITS)).await, "acme", Work::Order);
                    held_back(
                        run(acme(), || project("b_sales", LIMITS)).await,
                        "acme",
                        order("b_sales"),
                    );
                    held_back(
                        run(acme(), || project("d_new", LIMITS)).await,
                        "acme",
                        order("d_new"),
                    );
                    held_back(
                        run(acme(), || project("c_failing", LIMITS)).await,
                        "acme",
                        order("c_failing"),
                    );
                    held_back(
                        run(acme(), || restart("c_failing")).await,
                        "acme",
                        order("c_failing"),
                    );
                    held_back(
                        run(acme(), || start_over("b_sales")).await,
                        "acme",
                        order("b_sales"),
                    );
                    held_back(
                        run(acme(), redhaven_sourcery::testing::project).await,
                        "acme",
                        Work::Order,
                    );
                    Ok(())
                })
                .await?;

                assert_eq!(rows("acme").await?, none(), "{level:?}");
                assert_eq!(
                    rows("globex").await?,
                    globex,
                    "the delete of acme keeps globex's rows"
                );
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn the_create_of_the_head_during_the_delete_of_its_tenant_is_held_back_and_no_row_remains() {
    let driver = Deployment::new("head", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("head_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                create("acme").await?;
                add_the_first_checkpoint("acme").await?;
                append("acme", 1).await?;

                during_the_delete("acme", async || {
                    held_back(
                        run(tenant_id("acme"), || position(LIMITS)).await,
                        "acme",
                        Work::Order,
                    );
                    Ok(())
                })
                .await?;

                assert_eq!(rows("acme").await?, none(), "{level:?}");
                Ok(())
            })
            .await;
    }
}

/// An open transaction of the application in `acme` that appended and ran a round of the step,
/// each with its hold, and that commits when it is released.
async fn append_and_step_and_stay_open() -> (
    tokio::task::JoinHandle<laravel::Result<redhaven_sourcery::__private::Round>>,
    Arc<Notify>,
) {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let task = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        run(tenant_id("acme"), move || {
            db::transaction(async move |_| {
                stream::<Order>("7").execute(placed(3)).await?;
                let moved = round(LIMITS).await?;
                held.notify_one();
                release.notified().await;
                Ok(moved)
            })
        })
    });
    held.notified().await;
    (task, release)
}

#[laravel::test]
async fn the_delete_waits_for_a_joined_writer_that_held_and_then_deletes_its_rows() {
    let driver = Deployment::new("joined", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("joined_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                run(tenant_id("acme"), || position(LIMITS)).await?;
                append("acme", 2).await?;

                let (writer, release) = append_and_step_and_stay_open().await;
                let delete = laravel::task::spawn(tenants::delete(tenant_id("acme")));
                until_the_delete_waits(&delete, None).await?;
                release.notify_one();
                let round = writer.await??;
                delete.await??;

                assert!(
                    matches!(
                        round,
                        redhaven_sourcery::__private::Round::Moved { events: 2, .. }
                    ),
                    "{round:?}"
                );
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                Ok(())
            })
            .await;
    }
}

/// The kind and the number of the database's error that `error` is.
fn server_error(error: &laravel::Error) -> Option<(ErrorKind, Option<u16>)> {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .map(|server| (server.kind, server.mysql_errno))
}

#[laravel::test]
async fn a_joined_append_whose_snapshot_is_older_than_the_delete_returns_the_server_s_error_or_gone()
 {
    let driver = Deployment::new("snapshot", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("snapshot_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                let (read, deleted) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let writer = laravel::task::spawn({
                    let (read, deleted) = (Arc::clone(&read), Arc::clone(&deleted));
                    run(tenant_id("acme"), move || async move {
                        db::transaction(async |_| {
                            stream::<Order>("7").state().await?;
                            read.notify_one();
                            deleted.notified().await;
                            stream::<Order>("7").execute(placed(2)).await
                        })
                        .await
                    })
                });
                read.notified().await;
                tenants::delete(tenant_id("acme")).await?;
                deleted.notify_one();
                let error = writer.await?.expect_err("the append is held back");

                match level {
                    Level::RepeatableRead if driver == Driver::Postgres => assert_eq!(
                        server_error(&error),
                        Some((ErrorKind::SerializationFailure, None)),
                        "the application's retry of a serialization failure runs it again: \
                         {error:?}"
                    ),
                    Level::Snapshot => {
                        assert_eq!(server_error(&error), Some((ErrorKind::Other, Some(1020))));
                        assert!(
                            error.to_string().starts_with(
                                "the tenancy package's hold in the tenant `acme` failed, and the \
                                 server has rolled the application's transaction back"
                            ),
                            "{error}"
                        );
                    }
                    _ => {
                        let found = sourcery(&error);
                        assert!(
                            matches!(
                                found,
                                Error::TenantUnreachable {
                                    reach: Reach::Gone,
                                    ..
                                }
                            ),
                            "{level:?}: {found:?}"
                        );
                    }
                }
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                Ok(())
            })
            .await;
    }
}

/// Runs `work` in `app`, on a thread of its own with a runtime of its own, and waits for it. A
/// test calls it from a statement of a writer, which runs no other task while it waits.
fn on_another_thread(
    app: &Application,
    work: impl AsyncFnOnce() -> laravel::Result<()> + Send + 'static,
) -> laravel::Result<()> {
    let app = app.clone();
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(app.scope(work))
    })
    .join()
    .expect("the thread ends")
}

#[laravel::test]
async fn an_append_whose_snapshot_is_older_than_the_delete_runs_again_and_gives_gone() {
    let driver = Deployment::new("owned_snapshot", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("owned_snapshot_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        let other = deployment.app_at(level);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                let commands = Arc::new(AtomicUsize::new(0));
                let command = {
                    let commands = Arc::clone(&commands);
                    move |order: &Order| {
                        if commands.fetch_add(1, Ordering::Relaxed) == 0 {
                            on_another_thread(&other, async || {
                                tenants::delete(tenant_id("acme")).await
                            })?;
                        }
                        placed(2)(order)
                    }
                };
                let error = run(tenant_id("acme"), || async {
                    stream::<Order>("7").execute(&command).await.map(drop)
                })
                .await
                .expect_err("the append is held back");

                let found = sourcery(&error);
                assert!(
                    matches!(
                        found,
                        Error::TenantUnreachable {
                            reach: Reach::Gone,
                            ..
                        }
                    ),
                    "{level:?}: {found:?}"
                );
                let again = matches!(level, Level::Snapshot)
                    || (level == Level::RepeatableRead && driver == Driver::Postgres);
                assert_eq!(
                    commands.load(Ordering::Relaxed),
                    if again { 2 } else { 1 },
                    "{level:?}: a hold at an older snapshot than the delete gives no answer, and \
                     the append runs again"
                );
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                Ok(())
            })
            .await;
    }
}

/// A transaction of central at SERIALIZABLE, on a thread of its own in an application of its own.
/// It runs each statement that `run` sends it, and commits at `commit`.
struct Beside {
    statements: mpsc::Sender<&'static str>,
    ran: mpsc::Receiver<laravel::Result<()>>,
}

impl Beside {
    fn start(app: Application) -> Self {
        let (statements, to_run) = mpsc::channel::<&'static str>();
        let (done, ran) = mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(app.scope(async move || {
                let ended = db::transaction(async |_| {
                    while let Ok(sql) = to_run.recv() {
                        if sql.is_empty() {
                            break;
                        }
                        let statement = db::default_connection()?
                            .query(db::AssertSqlSafe(sql.to_owned()))
                            .statement()
                            .await
                            .map(drop);
                        let failed = statement.as_ref().err().map(ToString::to_string);
                        done.send(statement).unwrap();
                        if let Some(failed) = failed {
                            return Err(laravel::Error::msg(failed));
                        }
                    }
                    Ok(())
                })
                .await;
                let _ = done.send(ended);
            }));
        });
        Self { statements, ran }
    }

    /// Runs `sql`, and waits for it.
    fn run(&self, sql: &'static str) -> laravel::Result<()> {
        self.statements.send(sql).unwrap();
        self.ran.recv().unwrap()
    }

    /// Commits, and waits for the commit.
    fn commit(&self) -> laravel::Result<()> {
        self.run("")
    }
}

/// Runs the write skew of `Beside` against an append of `acme`, at SERIALIZABLE: `beside` reads
/// the rows of acme in `sourcery_unpositioned`, which the append inserts, and updates its row of
/// `sourcery_events`, which the append read, and commits before the append's hold. So PostgreSQL
/// ends the append's transaction at its hold, though no delete touched the tenant's gate. Returns
/// how many holds ran and how many of them ran without an error.
fn write_skew(beside: Beside) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let (holds, held) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    beside
        .run("SELECT COUNT(*) FROM sourcery_unpositioned WHERE tenant_id = 'acme'")
        .unwrap();
    let beside = Mutex::new(Some(beside));
    let manager = db::manager();
    manager.before_executing({
        let holds = Arc::clone(&holds);
        move |query| {
            let insert = query.sql.to_ascii_uppercase().starts_with("INSERT");
            if insert
                && query.sql.contains("sourcery_events")
                && let Some(beside) = &*beside.lock().unwrap()
            {
                beside.run(
                    "UPDATE sourcery_events SET payload = payload \
                     WHERE tenant_id = 'acme' AND stream_id = '7'",
                )?;
            }
            if query.sql.contains("pg_try_advisory_xact_lock_shared") {
                holds.fetch_add(1, Ordering::Relaxed);
                if let Some(beside) = beside.lock().unwrap().take() {
                    beside.commit()?;
                }
            }
            Ok(())
        }
    });
    manager.listen({
        let held = Arc::clone(&held);
        move |query| {
            if query.sql.contains("pg_try_advisory_xact_lock_shared") {
                held.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    (holds, held)
}

#[laravel::test]
async fn a_hold_that_a_write_skew_ends_at_serializable_runs_the_append_again_or_returns_40001() {
    let deployment = Deployment::new("write_skew", Mode::OneDatabase);
    if deployment.driver() != Driver::Postgres {
        // PostgreSQL alone ends a transaction for a write skew of other rows, at SERIALIZABLE.
        return;
    }
    for joined in [false, true] {
        let name = format!("write_skew_{joined}");
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        let beside = deployment.app_at(Level::Serializable);
        deployment
            .run(deployment.app_at(Level::Serializable), async || {
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                let (holds, held) = write_skew(Beside::start(beside));

                let appended = run(tenant_id("acme"), || async {
                    if joined {
                        db::transaction(async |_| {
                            stream::<Order>("7").execute(placed(2)).await.map(drop)
                        })
                        .await
                    } else {
                        stream::<Order>("7").execute(placed(2)).await.map(drop)
                    }
                })
                .await;

                let held = (holds.load(Ordering::Relaxed), held.load(Ordering::Relaxed));
                if joined {
                    let error = appended.expect_err("the server ended the transaction");
                    assert_eq!(
                        server_error(&error),
                        Some((ErrorKind::SerializationFailure, None)),
                        "the application's own retry of a serialization failure reads the \
                         database's error: {error:?}"
                    );
                    assert_eq!(held, (1, 0), "the hold failed");
                    assert_eq!(rows("acme").await?[1], ("sourcery_events", 1));
                } else {
                    appended.expect("the append runs again, and the next hold gives `Yes`");
                    assert_eq!(held, (2, 1), "the first hold failed, and the second held");
                    assert_eq!(rows("acme").await?[1], ("sourcery_events", 2));
                }
                Ok(())
            })
            .await;
    }
}
