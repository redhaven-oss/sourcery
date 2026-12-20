//! Each writer of Sourcery against Tenantry's delete of its tenant, at each level of the server:
//! the append (W1), the step's round (W2) and its create of the head (W3), the projector's round
//! (W4), its create of the checkpoint (W5), its record of a failure (W6), `restart` and
//! `start_over` (W7), and `testing::project` (W8). The last statement of each is Tenantry's hold.
//! So a writer commits before the delete locks the tenant's gate, and the delete then deletes what
//! it wrote, or it rolls back. No row of the deleted tenant remains.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use laravel::db::{self, Driver, col, values};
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

#[laravel::test]
async fn a_joined_append_whose_snapshot_is_older_than_the_delete_gives_gone_and_leaves_no_row() {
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

                let found = sourcery(&error);
                let Error::TenantUnreachable {
                    reach, rolled_back, ..
                } = found
                else {
                    panic!("{found:?}");
                };
                assert_eq!(*reach, Reach::Gone, "{level:?}: {found}");
                let server = std::error::Error::source(found).map(ToString::to_string);
                match level {
                    Level::RepeatableRead if driver == Driver::Postgres => {
                        let server = server.expect("PostgreSQL's error");
                        assert!(server.contains("could not serialize access"), "{server}");
                    }
                    Level::Snapshot => {
                        let server = server.expect("MariaDB's error");
                        assert!(
                            server.contains("Record has changed since last read"),
                            "{server}"
                        );
                        assert!(*rolled_back);
                        assert!(found.to_string().ends_with(
                            "nothing was appended; the server has rolled the application's \
                             transaction back"
                        ));
                    }
                    _ => assert!(!*rolled_back, "{level:?}: {found}"),
                }
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                Ok(())
            })
            .await;
    }
}
