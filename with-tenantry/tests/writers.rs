//! Each writer of Sourcery against Tenantry's delete of its tenant, at each level of the server:
//! the append (W1), the step's round (W2) and its create of the head (W3), the projector's round
//! (W4), its create of the checkpoint (W5), its record of a failure (W6), `restart` and
//! `replay` (W7), `testing::project` (W8), and the save of a snapshot (W9). The last statement of each is Tenantry's hold.
//! So a writer commits before the delete locks the tenant's gate, and the delete then deletes what
//! it wrote, or it rolls back. No row of the deleted tenant remains.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use common::*;
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{
    End, Ended, LIMITS, position, replay, restart, run as project, snapshots_after,
};
use redhaven_sourcery::personal::erase;
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, Personal, Reach, Recorded, Snapshots, Work, projector,
    stream,
};
use redhaven_tenantry::{central, run, tenants};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

/// The tenants whose events `c_failing` fails on.
static FAILING: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[projector(name = "b_sales", clear = clear_sales)]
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

async fn clear_sales(tenant: &str) -> laravel::Result<()> {
    db::table("projected")
        .filter(col("tenant_id").eq(tenant))
        .delete()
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

#[projector(name = "e_children")]
async fn children(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    db::table("projected_children")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            position: recorded.position,
        })
        .await?;
    Ok(())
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
const TABLES: [&str; 12] = [
    "sourcery_checkpoints",
    "sourcery_events",
    "sourcery_gates",
    "sourcery_heads",
    "sourcery_people",
    "sourcery_personal_values",
    "sourcery_positions",
    "sourcery_projected",
    "sourcery_reactions",
    "sourcery_snapshots",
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

/// A transaction of central that holds the domain of `tenant` until it is released. The delete
/// of the tenant deletes its domains last of its tables: so the delete waits there, after it
/// locked the tenant's gate and deleted the rest of the tenant's rows.
async fn hold_the_domain(
    tenant: &str,
) -> laravel::Result<(tokio::task::JoinHandle<laravel::Result<()>>, Arc<Notify>)> {
    let (holding, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let task = redhaven_tenantry::spawn({
        let (holding, release) = (Arc::clone(&holding), Arc::clone(&release));
        let tenant = tenant.to_owned();
        central(move || {
            db::transaction(async move |_| {
                db::table("domains")
                    .select(["tenant_id"])
                    .filter(col("tenant_id").eq(tenant.as_str()))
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

/// Runs `writers` in `tenant` while Tenantry deletes the tenant: after the delete locked the
/// tenant's gate and deleted its rows of Sourcery and `projected`, and before it commits. A
/// writer that committed then without its hold would leave its rows. Returns what the writers
/// returned.
async fn during_the_delete<T>(
    tenant: &str,
    writers: impl AsyncFnOnce() -> laravel::Result<T>,
) -> laravel::Result<T> {
    let (holder, release) = hold_the_domain(tenant).await?;
    let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id(tenant)));
    let waits = central(|| until_a_lock_waits(&delete)).await?;
    let domains = match db::default_connection()?.driver() {
        Driver::Postgres => "transactionid",
        _ => "domains",
    };
    assert_eq!(waits, BTreeSet::from([domains.to_owned()]));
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

/// The state of an order that saves a snapshot at each event.
#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Counted {
    total: u64,
}

impl Aggregate for Counted {
    const NAME: &'static str = "order";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = OrderEvent;

    fn apply(&mut self, OrderEvent::Placed(placed): &OrderEvent) {
        self.total += placed.total;
    }
}

/// The total of the stream `7` in `tenant`, from its snapshot when it has one.
async fn total(tenant: &str) -> laravel::Result<u64> {
    let load = || async { stream::<Counted>("7").state().await };
    Ok(run(tenant_id(tenant), load).await?.total)
}

/// How many snapshots `tenant` has.
async fn snapshots(tenant: &str) -> laravel::Result<u64> {
    let table = rows(tenant).await?;
    let found = table.iter().find(|(name, _)| *name == "sourcery_snapshots");
    Ok(found.map_or(0, |(_, count)| *count))
}

#[laravel::test]
async fn a_save_during_the_delete_of_its_tenant_leaves_no_snapshot() {
    let driver = Deployment::new("saves", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        // SQLite has one writer: the save waits for the file, and never runs beside the delete.
        return;
    }
    for &level in Level::each(driver) {
        for saved in [false, true] {
            let name = format!("saves_{}_{saved}", level.suffix());
            let deployment = Deployment::new(&name, Mode::OneDatabase);
            deployment
                .run(deployment.app_at(level), async || {
                    central(create_projected).await?;
                    create("acme").await?;
                    append("acme", 1).await?;
                    if saved {
                        assert_eq!(total("acme").await?, 1);
                        assert_eq!(snapshots("acme").await?, 1);
                        append("acme", 2).await?;
                    }
                    let found = during_the_delete("acme", async || total("acme").await).await?;
                    assert_eq!(found, if saved { 3 } else { 1 });
                    assert_eq!(rows("acme").await?, none());
                    Ok(())
                })
                .await;
        }
    }
}

#[laravel::test]
async fn a_save_after_the_delete_of_its_tenant_leaves_no_snapshot_for_a_new_tenant_of_its_id() {
    for created in [false, true] {
        let deployment = Deployment::new(&format!("reborn_{created}"), Mode::OneDatabase);
        deployment
            .run(deployment.app(|app| app), async || {
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                let work = async move || {
                    db::transaction(async |_| {
                        db::after_commit(move || async move {
                            tenants::delete(tenant_id("acme")).await?;
                            if created {
                                create("acme").await?;
                                append("acme", 5).await?;
                            }
                            Ok(())
                        })
                        .await?;
                        stream::<Counted>("7").state().await
                    })
                    .await
                };
                assert_eq!(run(tenant_id("acme"), work).await?.total, 1);

                assert_eq!(snapshots("acme").await?, 0);
                if created {
                    assert_eq!(total("acme").await?, 5);
                    assert_eq!(snapshots("acme").await?, 1);
                }
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn each_writer_during_the_delete_of_its_tenant_writes_nothing_and_no_row_of_the_tenant_remains()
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

                let clears = during_the_delete("acme", async || {
                    let acme = || tenant_id("acme");
                    let order = Work::Projector;
                    held_back(append("acme", 4).await, "acme", Work::Stream("order"));
                    held_back(
                        run(acme(), || project("d_new", LIMITS)).await,
                        "acme",
                        order("d_new"),
                    );
                    let positioned = run(acme(), || position(LIMITS)).await?;
                    assert_eq!(
                        (positioned.events, positioned.end),
                        (0, End::Held),
                        "the delete holds the head"
                    );
                    for name in ["b_sales", "c_failing"] {
                        let ran = run(acme(), || project(name, LIMITS)).await?;
                        assert_eq!(
                            (ran.events, ran.end),
                            (0, Ended::Held),
                            "the delete holds the checkpoint of {name}"
                        );
                    }
                    let error = run(acme(), redhaven_sourcery::testing::project)
                        .await
                        .expect_err("the delete holds the head");
                    assert!(error.to_string().contains("stayed busy"), "{error}");
                    let clears = [
                        redhaven_tenantry::spawn(run(acme(), || restart("c_failing"))),
                        redhaven_tenantry::spawn(run(acme(), async || {
                            replay("b_sales").await.map(drop)
                        })),
                    ];
                    Ok(clears)
                })
                .await?;
                for clear in clears {
                    clear.await?.expect(
                        "a restart waits for the delete of its checkpoint, and then changes no \
                         row and runs no hold",
                    );
                }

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

#[laravel::test]
async fn the_delete_waits_at_the_gate_for_a_joined_append_that_held_and_then_deletes_its_rows() {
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

                let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let writer = redhaven_tenantry::spawn({
                    let (held, release) = (Arc::clone(&held), Arc::clone(&release));
                    run(tenant_id("acme"), move || {
                        db::transaction(async move |_| {
                            stream::<Order>("7").execute(placed(2)).await?;
                            held.notify_one();
                            release.notified().await;
                            Ok(())
                        })
                    })
                });
                held.notified().await;
                let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
                let waits = central(|| until_a_lock_waits(&delete)).await?;
                release.notify_one();
                writer.await??;
                delete.await??;

                assert_eq!(
                    waits,
                    the_gate(driver),
                    "{level:?}: the append's hold holds the gate, and no row of the append holds \
                     the delete"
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
                let writer = redhaven_tenantry::spawn({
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
    common::thread(move || {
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

/// An event with a personal value.
#[derive(Event, Serialize, Deserialize)]
#[event(name = "guest.named")]
struct Named {
    name: Personal<String>,
}

#[derive(EventSet)]
enum GuestEvent {
    Named(Named),
}

#[derive(Default)]
struct Guest;

impl Aggregate for Guest {
    const NAME: &'static str = "guest";
    type Event = GuestEvent;

    fn apply(&mut self, _: &GuestEvent) {}
}

/// Appends a personal value of `person` in `tenant`.
async fn name(tenant: &str, person: &'static str) -> laravel::Result<()> {
    run(tenant_id(tenant), move || async move {
        let command = |_: &Guest| {
            let name = Personal::new(person, "secret".to_owned());
            Ok::<_, laravel::Error>(vec![Named { name }.into()])
        };
        stream::<Guest>("7").execute(command).await.map(drop)
    })
    .await
}

/// How many people and how many rows of personal values `tenant` has.
async fn personal(tenant: &str) -> laravel::Result<[u64; 2]> {
    let rows = rows(tenant).await?;
    let of = |table| rows.iter().find(|(name, _)| *name == table).unwrap().1;
    Ok([of("sourcery_people"), of("sourcery_personal_values")])
}

#[laravel::test]
async fn an_append_of_a_personal_value_against_the_delete_of_its_tenant_leaves_no_row() {
    let driver = Deployment::new("personal", Mode::OneDatabase).driver();
    for &level in Level::each(driver) {
        let name_of = format!("personal_{}", level.suffix());
        let deployment = Deployment::new(&name_of, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                for tenant in ["acme", "globex"] {
                    create(tenant).await?;
                    name(tenant, "ann").await?;
                    assert_eq!(personal(tenant).await?, [1, 1]);
                }
                if driver == Driver::Sqlite {
                    tenants::delete(tenant_id("acme")).await?;
                } else {
                    during_the_delete("acme", async || {
                        held_back(name("acme", "bob").await, "acme", Work::Stream("guest"));
                        Ok(())
                    })
                    .await?;
                }
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                assert_eq!(personal("globex").await?, [1, 1], "{level:?}");
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn an_erasure_against_the_delete_of_its_tenant_leaves_no_row() {
    let driver = Deployment::new("erasure", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    let erase = |person| run(tenant_id("acme"), move || erase(person));
    for &level in Level::each(driver) {
        let name_of = format!("erasure_{}", level.suffix());
        let deployment = Deployment::new(&name_of, Mode::OneDatabase);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                for tenant in ["acme", "globex"] {
                    create(tenant).await?;
                    name(tenant, "ann").await?;
                }
                let of_ann = during_the_delete("acme", async || {
                    held_back(erase("new").await, "acme", Work::Erasure);
                    Ok(redhaven_tenantry::spawn(erase("ann")))
                })
                .await?;
                // It waits for the delete of the person's row, or it reads after the delete.
                let error = of_ann.await?.expect_err("the tenant is gone");
                assert!(
                    matches!(
                        sourcery(&error),
                        Error::TenantUnreachable {
                            reach: Reach::Gone,
                            work: Work::Erasure,
                            ..
                        }
                    ),
                    "{level:?}: {error:?}"
                );
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                assert_eq!(personal("globex").await?, [1, 1], "{level:?}");
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn the_delete_waits_for_an_append_that_locked_its_person_before_it_holds_any_other_row() {
    let driver = Deployment::new("person", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name_of = format!("person_{}", level.suffix());
        let deployment = Deployment::new(&name_of, Mode::OneDatabase);
        let other = deployment.app_at(level);
        deployment
            .run(deployment.app_at(level), async || {
                central(create_projected).await?;
                create("acme").await?;
                name("acme", "ann").await?;
                let deleting = Arc::new(Mutex::new(None));
                db::manager().before_executing({
                    let deleting = Arc::clone(&deleting);
                    move |query| {
                        let sql = query.sql.to_ascii_lowercase();
                        let mut deleting = deleting.lock().unwrap();
                        let insert = sql.starts_with("insert") && sql.contains("sourcery_events");
                        if !insert || deleting.is_some() {
                            return Ok(());
                        }
                        let (waits, waiting) = mpsc::channel();
                        let app = other.clone();
                        *deleting = Some(common::thread(move || {
                            on_another_thread(&app, async move || {
                                let deletes = Arc::new(Mutex::new(Vec::new()));
                                db::manager().before_executing({
                                    let deletes = Arc::clone(&deletes);
                                    move |query| {
                                        let sql = query.sql.to_ascii_lowercase();
                                        if sql.starts_with("delete") {
                                            deletes.lock().unwrap().push(sql);
                                        }
                                        Ok(())
                                    }
                                });
                                let delete =
                                    redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
                                let of = central(|| until_a_lock_waits(&delete)).await?;
                                let deletes = std::mem::take(&mut *deletes.lock().unwrap());
                                waits.send((of, deletes)).unwrap();
                                delete.await?
                            })
                        }));
                        let (waits, deletes) =
                            waiting.recv_timeout(Duration::from_secs(20)).unwrap();
                        let of = match driver {
                            Driver::Postgres => "transactionid",
                            _ => "sourcery_people",
                        };
                        assert_eq!(waits, BTreeSet::from([of.to_owned()]));
                        let first = [
                            "sourcery_checkpoints",
                            "sourcery_gates",
                            "sourcery_heads",
                            "sourcery_people",
                        ];
                        let marked = |sql: &String| first.iter().any(|table| sql.contains(table));
                        assert!(deletes.iter().all(marked), "{deletes:?}");
                        assert!(
                            deletes.iter().any(|sql| sql.contains("sourcery_people")),
                            "{deletes:?}"
                        );
                        Ok(())
                    }
                });

                held_back(name("acme", "ann").await, "acme", Work::Stream("guest"));
                let delete = deleting.lock().unwrap().take().expect("the delete ran");
                delete.join().expect("the thread ends")?;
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
        common::thread(move || {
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
                            .query(common::sql(sql.to_owned()))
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

/// A transaction of central that holds the checkpoint of `a_held` of `tenant` until it is
/// released. That row is the first that the delete of the tenant deletes: so the delete waits
/// there, after it locked the tenant's gate and before it deleted anything.
async fn hold_the_first_checkpoint(
    tenant: &str,
) -> laravel::Result<(tokio::task::JoinHandle<laravel::Result<()>>, Arc<Notify>)> {
    let tenant = tenant.to_owned();
    central({
        let tenant = tenant.clone();
        move || async move {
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
        }
    })
    .await?;
    let (holding, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let task = redhaven_tenantry::spawn({
        let (holding, release) = (Arc::clone(&holding), Arc::clone(&release));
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

#[laravel::test]
async fn a_checkpoint_created_after_the_gate_lock_is_held_back_before_its_round_writes_a_child() {
    let driver = Deployment::new("foreign_key", Mode::OneDatabase).driver();
    if driver == Driver::Sqlite {
        return;
    }
    for &level in Level::each(driver) {
        let name = format!("foreign_key_{}", level.suffix());
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        let app = deployment.app_starting(
            &["projected", "projected_children"],
            level.statements(driver),
        );
        deployment
            .run(app, async || {
                central(create_projected).await?;
                central(|| async {
                    db::default_connection()?
                        .query(
                            "CREATE TABLE projected_children (tenant_id VARCHAR(255) NOT NULL, position \
                             BIGINT NOT NULL, PRIMARY KEY (tenant_id, position), FOREIGN KEY \
                             (tenant_id) REFERENCES tenants (id))",
                        )
                        .statement()
                        .await
                        .map(drop)
                })
                .await?;
                create("acme").await?;
                append("acme", 1).await?;
                run(tenant_id("acme"), || position(LIMITS)).await?;

                let (holder, release) = hold_the_first_checkpoint("acme").await?;
                let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
                let waits = central(|| until_a_lock_waits(&delete)).await?;
                let checkpoints = match driver {
                    Driver::Postgres => "transactionid",
                    _ => "sourcery_checkpoints",
                };
                assert_eq!(waits, BTreeSet::from([checkpoints.to_owned()]));
                let first = run(tenant_id("acme"), || project("e_children", LIMITS)).await;
                release.notify_one();
                holder.await??;
                delete.await?.expect(
                    "the delete ends: no round of the new checkpoint holds a child of the \
                     tenant's row",
                );

                held_back(first, "acme", Work::Projector("e_children"));
                assert_eq!(rows("acme").await?, none(), "{level:?}");
                let children = central(|| db::table("projected_children").count()).await?;
                assert_eq!(children, 0, "{level:?}");
                Ok(())
            })
            .await;
    }
}

/// Whether the delete of a tenant runs at REPEATABLE READ on the application's sessions: MySQL
/// and MariaDB refuse a write at READ COMMITTED when the binary log takes statements, so
/// Tenantry keeps the level of the session then.
async fn the_delete_keeps_repeatable_read() -> laravel::Result<bool> {
    let kept = db::default_connection()?
        .query(
            "SELECT CAST(@@SESSION.sql_log_bin AND @@GLOBAL.log_bin AND \
             @@SESSION.binlog_format = 'STATEMENT' AS SIGNED)",
        )
        .scalar::<i64>()
        .await?;
    Ok(kept == Some(1))
}

/// Says that the writer `done` changed nothing: it moved no event, or the hold held it back.
fn changed_nothing(writer: &str, done: laravel::Result<u64>) {
    match done {
        Ok(moved) => assert_eq!(moved, 0, "{writer}"),
        Err(error) => assert!(
            matches!(
                error.downcast_ref::<Error>(),
                Some(Error::TenantUnreachable { tenant, .. }) if tenant == "acme"
            ),
            "{writer}: {error:?}"
        ),
    }
}

#[laravel::test]
async fn writers_at_repeatable_read_against_the_delete_at_repeatable_read_leave_no_row() {
    let deployment = Deployment::new("statement_binlog", Mode::OneDatabase);
    let driver = deployment.driver();
    if !matches!(driver, Driver::MySql | Driver::MariaDb) {
        return;
    }
    let mut statements = Level::RepeatableRead.statements(driver);
    statements.push("SET SESSION binlog_format = 'STATEMENT'");
    deployment
        .run(
            deployment.app_starting(&["projected"], statements),
            async || {
                if !central(the_delete_keeps_repeatable_read).await? {
                    // Without the binary log, Tenantry's delete runs at READ COMMITTED, as the
                    // other tests of this file run it. The server has no delete at REPEATABLE READ.
                    return Ok(());
                }
                FAILING.lock().unwrap().clear();
                central(create_projected).await?;
                create("acme").await?;
                append("acme", 1).await?;
                run(tenant_id("acme"), || position(LIMITS)).await?;
                for name in ["b_sales", "c_failing"] {
                    run(tenant_id("acme"), || project(name, LIMITS)).await?;
                }
                append("acme", 2).await?;
                run(tenant_id("acme"), || position(LIMITS)).await?;
                append("acme", 3).await?;
                FAILING.lock().unwrap().push("acme".into());

                let writers = during_the_delete("acme", async || {
                    let acme = || tenant_id("acme");
                    let writers = [
                        (
                            "append",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                stream::<Order>("7").execute(placed(4)).await.map(|_| 0)
                            })),
                        ),
                        (
                            "step",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                position(LIMITS).await.map(|positioned| positioned.events)
                            })),
                        ),
                        (
                            "b_sales",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                project("b_sales", LIMITS).await.map(|ran| ran.events)
                            })),
                        ),
                        (
                            "d_new",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                project("d_new", LIMITS).await.map(|ran| ran.events)
                            })),
                        ),
                        (
                            "c_failing",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                project("c_failing", LIMITS).await.map(|ran| ran.events)
                            })),
                        ),
                        (
                            "restart",
                            redhaven_tenantry::spawn(run(acme(), || async {
                                restart("c_failing").await.map(|()| 0)
                            })),
                        ),
                    ];
                    laravel::task::sleep(Duration::from_millis(200)).await;
                    Ok(writers)
                })
                .await?;
                for (writer, done) in writers {
                    changed_nothing(writer, done.await?);
                }

                assert_eq!(rows("acme").await?, none());
                Ok(())
            },
        )
        .await;
}

#[laravel::test]
async fn on_sqlite_writers_against_the_delete_leave_no_row_in_wal_and_in_rollback_journal_mode() {
    let deployment = Deployment::new("sqlite_journal", Mode::OneDatabase);
    if deployment.driver() != Driver::Sqlite {
        return;
    }
    for journal in ["wal", "delete"] {
        let name = format!("sqlite_journal_{journal}");
        let deployment = Deployment::new(&name, Mode::OneDatabase);
        let url = format!(
            "{}&journal_mode={journal}",
            deployment.url(&deployment.central())
        );
        let app = deployment.app(move |app| {
            app.with_config(move |config, _| {
                config
                    .database
                    .add_connection("app", ConnectionConfig::new(url.clone()));
            })
        });
        deployment
            .run(app, async || {
                let mode = central(|| async {
                    db::default_connection()?
                        .query("PRAGMA journal_mode")
                        .scalar::<String>()
                        .await
                })
                .await?;
                assert_eq!(mode.as_deref(), Some(journal));
                central(create_projected).await?;
                for round in 0..10 {
                    for delete_first in [false, true] {
                        let tenant = format!("t{round}_{delete_first}");
                        create(&tenant).await?;
                        append(&tenant, 1).await?;
                        run(tenant_id(&tenant), || position(LIMITS)).await?;
                        run(tenant_id(&tenant), || project("b_sales", LIMITS)).await?;
                        append(&tenant, 2).await?;

                        let delete = tenants::delete(tenant_id(&tenant));
                        let writers = async {
                            let id = || tenant_id(&tenant);
                            let appended = run(id(), || async {
                                stream::<Order>("7").execute(placed(3)).await.map(drop)
                            })
                            .await;
                            let positioned = run(id(), || position(LIMITS)).await;
                            let ran = run(id(), || project("b_sales", LIMITS)).await;
                            (appended, positioned.map(drop), ran.map(drop))
                        };
                        let (deleted, (appended, positioned, ran)) = if delete_first {
                            tokio::join!(delete, writers)
                        } else {
                            let (written, deleted) = tokio::join!(writers, delete);
                            (deleted, written)
                        };
                        deleted?;
                        for (writer, done) in
                            [("append", appended), ("step", positioned), ("run", ran)]
                        {
                            if let Err(error) = done {
                                assert!(
                                    matches!(
                                        error.downcast_ref::<Error>(),
                                        Some(Error::TenantUnreachable { .. })
                                    ),
                                    "{journal} {tenant} {writer}: {error:?}"
                                );
                            }
                        }
                        assert_eq!(rows(&tenant).await?, none(), "{journal} {tenant}");
                    }
                }
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn a_signal_that_the_delete_of_its_tenant_left_is_visited_and_writes_nothing() {
    let deployment = Deployment::new("left_signal", Mode::OneDatabase);
    let app = deployment.app_at(Level::each(deployment.driver())[0]);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            central(create_projected).await?;
            create("acme").await?;
            append("acme", 1).await?;
            tenants::delete(tenant_id("acme")).await?;
            let signals = || async {
                db::table("sourcery_signals")
                    .filter(col("tenant_id").eq("acme"))
                    .count()
                    .await
            };
            assert_eq!(
                signals().await?,
                1,
                "the delete leaves the signal of its append"
            );

            let poller = redhaven_sourcery::__private::Poller::clone(
                &*ticks
                    .resolve::<redhaven_sourcery::__private::Poller>()
                    .await,
            );
            poller
                .lease_at(std::time::Instant::now(), Duration::ZERO)
                .await?;
            ticks.tick("sourcery:slot:0").await?;

            assert_eq!(
                signals().await?,
                0,
                "the visit of a deleted tenant wants no other"
            );
            assert_eq!(rows("acme").await?, none());
            Ok(())
        })
        .await;
}
