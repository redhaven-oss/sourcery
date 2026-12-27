//! Projectors with Tenantry: a run in a tenant, and runs during the delete of their tenant. The
//! read table `projected` is a tenant table of the application.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use laravel::db::{self, Driver, col, values};
use redhaven_sourcery::__private::{Ended, LIMITS, Ran, position, run as project};
use redhaven_sourcery::{Recorded, projector, stream};
use redhaven_tenantry::{central, run, tenants};
use tokio::sync::Notify;

/// Whether the handler of the tenant `stuck` blocks its thread.
static STUCK: AtomicBool = AtomicBool::new(false);

/// Whether the handler of the tenant `stuck` may return.
static FREED: AtomicBool = AtomicBool::new(false);

/// Writes a row of `projected` for each placed order.
#[projector(name = "sales", clear = clear_sales)]
async fn sales(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    match recorded.tenant.as_str() {
        "slow" => laravel::task::sleep(Duration::from_mins(1)).await,
        "stuck" => {
            STUCK.store(true, Ordering::SeqCst);
            for _ in 0..1_000 {
                if FREED.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        _ => {}
    }
    gate(
        &database().await?,
        &recorded.tenant,
        recorded.position.unwrap(),
    )
    .await;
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

/// A handler held open at an event, inside its round, until the test releases it.
struct Gate {
    entered: Notify,
    release: Notify,
}

/// The events at which the handler waits: the database, the tenant and the position. Each test
/// has a database of its own, and the tests that run at once use the same tenant IDs.
static GATES: Mutex<Vec<GateAt>> = Mutex::new(Vec::new());

/// A gate, at its database, tenant and position.
type GateAt = (String, String, i64, Arc<Gate>);

/// How long a test waits for a handler at its gate, and a handler for its release.
const GATE_WAIT: Duration = Duration::from_secs(30);

/// The name of the database of the default connection: the test's own. The tests with gates
/// skip SQLite, so there it is empty.
async fn database() -> laravel::Result<String> {
    let connection = db::default_connection()?;
    let sql = match connection.driver() {
        Driver::Sqlite => return Ok(String::new()),
        Driver::Postgres => "SELECT CAST(current_database() AS TEXT)",
        _ => "SELECT DATABASE()",
    };
    Ok(connection
        .query(sql)
        .scalar::<String>()
        .await?
        .unwrap_or_default())
}

async fn gate(database: &str, tenant: &str, position: i64) {
    let gate = {
        let mut gates = GATES.lock().unwrap();
        let at = gates
            .iter()
            .position(|(d, t, p, _)| d == database && t == tenant && *p == position);
        at.map(|at| gates.remove(at).3)
    };
    if let Some(gate) = gate {
        gate.entered.notify_one();
        tokio::select! {
            () = gate.release.notified() => {}
            () = laravel::task::sleep(GATE_WAIT) => {
                panic!("the test never released the handler at {tenant} {position}")
            }
        }
    }
}

async fn gate_at(tenant: &str, position: i64) -> laravel::Result<Arc<Gate>> {
    let gate = Arc::new(Gate {
        entered: Notify::new(),
        release: Notify::new(),
    });
    let database = database().await?;
    GATES
        .lock()
        .unwrap()
        .push((database, tenant.to_owned(), position, Arc::clone(&gate)));
    Ok(gate)
}

/// Creates `projected` on the default connection.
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

/// Creates the tenant `tenant`, with `projected` in its database.
async fn create(tenant: &str, mode: Mode) -> laravel::Result<()> {
    let domain = format!("{tenant}.test");
    tenants::create()
        .id(tenant_id(tenant))
        .domain(&domain)
        .await?;
    if mode == Mode::DatabaseForEachTenant {
        run(tenant_id(tenant), create_projected).await?;
    }
    Ok(())
}

/// Appends `events` events to the stream `id` of `order` in `tenant`, and gives them positions.
async fn append(tenant: &str, id: &str, events: u64) -> laravel::Result<()> {
    for total in 1..=events {
        let id = id.to_owned();
        run(tenant_id(tenant), async move || {
            stream::<Order>(id).execute(placed(total)).await
        })
        .await?;
    }
    let positioned = run(tenant_id(tenant), || position(LIMITS)).await?;
    assert_eq!(positioned.events, events);
    Ok(())
}

type Rows = (Vec<(String, i64)>, Vec<(String, String, i64)>);

/// Each row of `projected` and of `sourcery_checkpoints` on the default connection, in central.
async fn rows() -> laravel::Result<Rows> {
    central(|| rows_where(None)).await
}

/// The rows of `projected` and of `sourcery_checkpoints` of `tenant`, in the tenant.
async fn rows_of(tenant: &str) -> laravel::Result<Rows> {
    run(tenant_id(tenant), || rows_where(Some(tenant))).await
}

async fn rows_where(tenant: Option<&str>) -> laravel::Result<Rows> {
    let mut projected = db::table("projected").select(["tenant_id", "position"]);
    let mut checkpoints =
        db::table("sourcery_checkpoints").select(["tenant_id", "projector", "position"]);
    if let Some(tenant) = tenant {
        projected = projected.filter(col("tenant_id").eq(tenant));
        checkpoints = checkpoints.filter(col("tenant_id").eq(tenant));
    }
    let projected = projected
        .order_by("tenant_id")
        .order_by("position")
        .get()
        .await?;
    let checkpoints = checkpoints.order_by("tenant_id").get().await?;
    Ok((projected, checkpoints))
}

fn projected(tenant: &str, positions: impl IntoIterator<Item = i64>) -> Vec<(String, i64)> {
    positions
        .into_iter()
        .map(|position| (tenant.to_owned(), position))
        .collect()
}

fn checkpoint(tenant: &str, position: i64) -> (String, String, i64) {
    (tenant.to_owned(), "sales".to_owned(), position)
}

#[laravel::test]
async fn a_run_in_a_tenant_writes_its_rows_and_the_delete_of_the_tenant_deletes_its_checkpoints() {
    for mode in MODES {
        let deployment = Deployment::new("projector", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                central(create_projected).await?;
                for tenant in ["acme", "globex"] {
                    create(tenant, mode).await?;
                }
                append("acme", "7", 2).await?;
                append("globex", "7", 1).await?;

                for (tenant, events) in [("acme", 2), ("globex", 1)] {
                    let ran = run(tenant_id(tenant), || project("sales", LIMITS)).await?;
                    assert_eq!(
                        ran,
                        Ran {
                            events,
                            end: Ended::Done
                        },
                        "{mode:?}"
                    );
                }
                let (acme, globex) = (rows_of("acme").await?, rows_of("globex").await?);
                assert_eq!(
                    acme,
                    (projected("acme", [1, 2]), vec![checkpoint("acme", 2)])
                );
                assert_eq!(
                    globex,
                    (projected("globex", [1]), vec![checkpoint("globex", 1)])
                );
                let all = rows().await?;
                if mode == Mode::OneDatabase {
                    let both: Vec<_> = acme.0.into_iter().chain(globex.0).collect();
                    assert_eq!(all, (both, acme.1.into_iter().chain(globex.1).collect()));
                } else {
                    assert_eq!(
                        all,
                        (vec![], vec![]),
                        "each tenant's rows are in its database"
                    );
                }

                tenants::delete(tenant_id("acme")).await?;
                let left = rows().await?;
                if mode == Mode::OneDatabase {
                    assert_eq!(
                        left,
                        (projected("globex", [1]), vec![checkpoint("globex", 1)])
                    );
                } else {
                    assert_eq!(left, (vec![], vec![]));
                    assert!(!deployment.tenant_has_events("acme").await?);
                }

                create("acme", mode).await?;
                append("acme", "8", 1).await?;
                let ran = run(tenant_id("acme"), || project("sales", LIMITS)).await?;
                assert_eq!(
                    ran,
                    Ran {
                        events: 1,
                        end: Ended::Done
                    },
                    "{mode:?}"
                );
                let acme = rows_of("acme").await?;
                assert_eq!(acme, (projected("acme", [1]), vec![checkpoint("acme", 1)]));
                Ok(())
            })
            .await;
    }
}

/// Holds a round of `acme` at the position `at`, then deletes `acme`, and releases the round
/// when the delete waits for its checkpoint. `earlier` events of `acme` already have their rows of
/// `projected`. Returns what the run returned, and the end of the delete.
async fn delete_during_a_round(
    earlier: u64,
    at: i64,
) -> laravel::Result<(laravel::Result<Ran>, String)> {
    central(create_projected).await?;
    create("acme", Mode::OneDatabase).await?;
    create("globex", Mode::OneDatabase).await?;
    append("globex", "7", 1).await?;
    run(tenant_id("globex"), || project("sales", LIMITS)).await?;
    if earlier > 0 {
        append("acme", "7", earlier).await?;
    }
    run(tenant_id("acme"), || project("sales", LIMITS)).await?;
    append("acme", "7", 2).await?;

    let gate = gate_at("acme", at).await?;
    let round = laravel::task::spawn(run(tenant_id("acme"), || project("sales", LIMITS)));
    tokio::select! {
        () = gate.entered.notified() => {}
        () = laravel::task::sleep(GATE_WAIT) => panic!("the round never reached {at}: {round:?}"),
    }
    let delete = laravel::task::spawn(tenants::delete(tenant_id("acme")));
    until_a_transaction_waits(&delete, "sourcery_checkpoints").await?;
    gate.release.notify_one();
    let ran = round.await?;
    let deleted = match delete.await? {
        Ok(()) => "deleted".to_owned(),
        Err(error) => error.to_string(),
    };
    Ok((ran, deleted))
}

/// Says that the run `ran` rolled back because Tenantry's hold gave `Later` in `acme`.
fn held_back(ran: laravel::Result<Ran>) {
    let error = ran.expect_err("the round is held back");
    assert!(
        matches!(
            sourcery(&error),
            redhaven_sourcery::Error::TenantUnreachable {
                tenant,
                reach: redhaven_sourcery::Reach::Later,
                ..
            } if tenant == "acme"
        ),
        "{error}"
    );
}

#[laravel::test]
async fn the_delete_of_a_tenant_during_a_round_that_holds_its_checkpoint_leaves_no_row() {
    for (earlier, at) in [(3, 4), (0, 1)] {
        let deployment = Deployment::new(
            if earlier > 0 {
                "projector_held"
            } else {
                "projector_held_first"
            },
            Mode::OneDatabase,
        );
        deployment
            .run(deployment.app(|app| app), async || {
                if deployment.server.is_none() {
                    return Ok(());
                }
                let (ran, deleted) = delete_during_a_round(earlier, at).await?;
                assert_eq!(deleted, "deleted", "{earlier} earlier events: {ran:?}");

                held_back(ran);
                assert_eq!(
                    rows().await?,
                    (projected("globex", [1]), vec![checkpoint("globex", 1)]),
                    "\nThe delete locks the tenant's gate first, then waits for the round's \
                     checkpoint. The round's last statement is the hold, which finds the gate \
                     locked: so the round rolls back, with the rows that its handler wrote, and \
                     the delete deletes the rest.\n"
                );
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn a_first_run_during_the_delete_of_its_tenant_leaves_no_checkpoint_that_skips_an_event() {
    static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let deployment = Deployment::new("projector_first", Mode::OneDatabase);
    let app = deployment.app(|app| {
        app.with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
    });
    deployment
        .run(app, async || {
            if deployment.server.is_none() {
                return Ok(());
            }
            let (ran, waited) = first_run_during_the_delete().await?;

            assert!(!waited, "the run waits for no lock of the delete");
            held_back(ran);
            assert_eq!(
                rows().await?,
                (vec![], vec![]),
                "\nThe run read the head that the delete hadn't committed the delete of, and \
                 created the checkpoint. Its hold found the gate locked, so it rolled back.\n"
            );
            create("acme", Mode::OneDatabase).await?;
            append("acme", "8", 4).await?;
            let again = run(tenant_id("acme"), || project("sales", LIMITS)).await?;
            assert_eq!(
                again,
                Ran {
                    events: 4,
                    end: Ended::Done,
                }
            );
            assert!(REPORTED.lock().unwrap().is_empty());
            assert_eq!(
                rows().await?,
                (projected("acme", [1, 2, 3, 4]), vec![checkpoint("acme", 4)])
            );
            Ok(())
        })
        .await;
}

/// Creates the tenant `acme` with 3 events, and runs `sales` for it for the first time while
/// Tenantry deletes it. Returns what the run returned, and whether it waited for the delete.
async fn first_run_during_the_delete() -> laravel::Result<(laravel::Result<Ran>, bool)> {
    central(create_projected).await?;
    create("acme", Mode::OneDatabase).await?;
    append("acme", "7", 3).await?;
    let (holding, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let domain = laravel::task::spawn({
        let (holding, release) = (Arc::clone(&holding), Arc::clone(&release));
        central(move || {
            db::transaction(async move |_| {
                db::table("domains")
                    .select(["tenant_id"])
                    .filter(col("tenant_id").eq("acme"))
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
    let delete = laravel::task::spawn(tenants::delete(tenant_id("acme")));
    until_a_transaction_waits(&delete, "domains").await?;

    let mut during = laravel::task::spawn(run(tenant_id("acme"), || project("sales", LIMITS)));
    let ended_during_the_delete = tokio::select! {
        ran = &mut during => Some(ran?),
        () = laravel::task::sleep(Duration::from_millis(500)) => None,
    };
    release.notify_one();
    domain.await??;
    delete.await??;
    let waited = ended_during_the_delete.is_none();
    let ran = match ended_during_the_delete {
        Some(ran) => ran,
        None => during.await?,
    };
    Ok((ran, waited))
}

/// Waits until a transaction of the database waits for a lock of a row of `table`. The test fails
/// when the delete `delete` ends first.
async fn until_a_transaction_waits(
    delete: &tokio::task::JoinHandle<laravel::Result<()>>,
    table: &str,
) -> laravel::Result<()> {
    for _ in 0..1_000 {
        if waits(table).await? {
            return Ok(());
        }
        assert!(!delete.is_finished(), "the delete waits for no lock");
        laravel::task::sleep(Duration::from_millis(1)).await;
    }
    panic!("no transaction waits for a lock");
}

async fn waits(table: &str) -> laravel::Result<bool> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT CAST(query AS TEXT) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).select_as::<String>().await?;
        return Ok(waiting.iter().any(|query| query.contains(table)));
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
    let ours = format!("`{database}`.");
    Ok(status.iter().any(|(.., status)| {
        let transactions = status.split("\nTRANSACTIONS\n").nth(1).unwrap_or_default();
        transactions.split("---TRANSACTION").any(|transaction| {
            transaction.contains("LOCK WAIT") && transaction.contains(&format!("{ours}`{table}`"))
        })
    }))
}

#[laravel::test]
async fn a_run_works_for_the_tenant_of_its_scope_and_nothing_outside_a_scope() {
    for mode in MODES {
        let deployment = Deployment::new("projector_scope", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                central(create_projected).await?;
                for (tenant, events) in [("acme", 3), ("globex", 2)] {
                    create(tenant, mode).await?;
                    append(tenant, "1", events).await?;
                }

                let in_globex = run(tenant_id("globex"), || project("sales", LIMITS)).await?;
                assert_eq!(
                    in_globex,
                    Ran {
                        events: 2,
                        end: Ended::Done
                    },
                    "{mode:?}"
                );
                assert_eq!(
                    rows_of("acme").await?,
                    (vec![], vec![]),
                    "{mode:?}: the run in globex's scope is globex's alone"
                );
                assert_eq!(
                    rows_of("globex").await?,
                    (projected("globex", [1, 2]), vec![checkpoint("globex", 2)])
                );

                let in_central = central(|| project("sales", LIMITS)).await?;
                assert_eq!(
                    in_central,
                    Ran {
                        events: 0,
                        end: Ended::NoHead
                    },
                    "{mode:?}: central has no event, so no head and no checkpoint"
                );
                let central_rows = central(|| rows_where(Some(""))).await?;
                assert_eq!(central_rows, (vec![], vec![]), "{mode:?}");

                for outside in [
                    project("sales", LIMITS).await.map(|_| ()),
                    position(LIMITS).await.map(|_| ()),
                ] {
                    let error = outside.expect_err("work outside a scope has no tenant");
                    let error = error.downcast_ref::<redhaven_sourcery::Error>();
                    assert!(
                        matches!(error, Some(redhaven_sourcery::Error::Outside { .. })),
                        "{mode:?}: {error:?}"
                    );
                }

                let in_acme = run(tenant_id("acme"), || project("sales", LIMITS)).await?;
                assert_eq!(
                    in_acme,
                    Ran {
                        events: 3,
                        end: Ended::Done
                    }
                );
                assert_eq!(
                    rows_of("acme").await?,
                    (projected("acme", [1, 2, 3]), vec![checkpoint("acme", 3)])
                );
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn with_the_checkpoints_named_by_the_application_a_delete_during_a_round_leaves_no_row() {
    for (earlier, at) in [(3, 4), (0, 1)] {
        let deployment = Deployment::new(
            if earlier > 0 {
                "projector_held_named"
            } else {
                "projector_held_named_first"
            },
            Mode::OneDatabase,
        );
        let app = deployment.app_naming(&["projected", "sourcery_checkpoints"], |app| app);
        deployment
            .run(app, async || {
                if deployment.server.is_none() {
                    return Ok(());
                }
                let (ran, deleted) = delete_during_a_round(earlier, at).await?;
                assert_eq!(deleted, "deleted", "{earlier} earlier events: {ran:?}");

                held_back(ran);
                assert_eq!(
                    rows().await?,
                    (projected("globex", [1]), vec![checkpoint("globex", 1)]),
                    "\nAn application that names `sourcery_checkpoints` to Tenantry keeps its \
                     mark: the delete locks the gate, then deletes the checkpoints first.\n"
                );
                Ok(())
            })
            .await;
    }
}

/// The attempts and the stop of the checkpoint of `tenant`.
async fn checkpoint_of(tenant: &str) -> laravel::Result<(i32, bool)> {
    let tenant = tenant.to_owned();
    let row = central(async move || {
        db::table("sourcery_checkpoints")
            .select(["attempts", "stopped"])
            .filter(col("tenant_id").eq(tenant.as_str()))
            .first::<(i32, bool)>()
            .await
    })
    .await?;
    Ok(row.expect("the visit made the checkpoint"))
}

#[laravel::test]
async fn the_hard_stop_of_a_visit_records_it_in_the_tenant() {
    let deployment = Deployment::new("hard_stop", Mode::OneDatabase);
    let app = deployment.app(|app| app);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            central(create_projected).await?;
            for tenant in ["slow", "stuck"] {
                create(tenant, Mode::OneDatabase).await?;
            }
            let poller = redhaven_sourcery::__private::Poller::clone(
                &*ticks
                    .resolve::<redhaven_sourcery::__private::Poller>()
                    .await,
            );
            let now = std::time::Instant::now;
            poller.use_times(|times| {
                times.cancel = Duration::from_millis(400);
                times.answer = Duration::from_millis(200);
            });
            append("slow", "7", 1).await?;
            poller.lease_at(now(), Duration::ZERO).await?;
            ticks.tick("sourcery:slot:0").await?;
            assert_eq!(checkpoint_of("slow").await?, (1, false));

            central(async || {
                db::table("sourcery_signals").delete().await?;
                db::table("sourcery_checkpoints")
                    .update(values! { stopped: true })
                    .await
            })
            .await?;
            poller.use_times(|times| times.cancel = Duration::from_secs(20));
            append("stuck", "7", 1).await?;
            poller.lease_at(now(), Duration::ZERO).await?;
            let visit = async {
                while !STUCK.load(Ordering::SeqCst) {
                    ticks.tick("sourcery:slot:0").await?;
                }
                Ok::<_, laravel::Error>(())
            };
            let watchdog = async {
                while !STUCK.load(Ordering::SeqCst) {
                    laravel::task::sleep(Duration::from_millis(5)).await;
                }
                poller.watch_parts_at(now() + Duration::from_mins(1));
                poller.watch_parts_at(now() + Duration::from_mins(2));
                FREED.store(true, Ordering::SeqCst);
                while !checkpoint_of("stuck").await?.1 {
                    poller.watch_parts_at(now());
                    laravel::task::sleep(Duration::from_millis(20)).await;
                }
                Ok(())
            };
            let stopped = async { tokio::try_join!(visit, watchdog) };
            laravel::task::timeout(Duration::from_secs(15), stopped)
                .await
                .expect("the hung handler stops its projector")?;
            assert_eq!(rows().await?.0, [], "neither round committed");
            Ok(())
        })
        .await;
}

/// The poller of the application of `ticks`, with the lease.
async fn with_the_lease(ticks: &laravel::testing::prelude::Application) -> laravel::Result<()> {
    central(async || db::table("sourcery_signals").delete().await).await?;
    let poller = ticks
        .resolve::<redhaven_sourcery::__private::Poller>()
        .await;
    poller.use_times(|times| times.pause = Duration::ZERO);
    let now = std::time::Instant::now();
    poller.lease_at(now, Duration::ZERO).await
}

#[laravel::test]
async fn the_builder_finds_each_tenant_across_the_tenants_and_builds_in_its_scope() {
    let deployment = Deployment::new("build", Mode::OneDatabase);
    let app = deployment.app(|app| app);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            central(create_projected).await?;
            for (tenant, events) in [("acme", 3), ("globex", 2), ("initech", 1)] {
                create(tenant, Mode::OneDatabase).await?;
                append(tenant, "7", events).await?;
            }
            with_the_lease(&ticks).await?;
            for _ in 0..3 {
                ticks.tick("sourcery:slot:0").await?;
            }
            let built: Vec<_> = [
                projected("acme", 1..=3),
                projected("globex", 1..=2),
                projected("initech", 1..=1),
            ]
            .concat();
            let checkpoints = vec![
                checkpoint("acme", 3),
                checkpoint("globex", 2),
                checkpoint("initech", 1),
            ];
            assert_eq!(rows().await?, (built, checkpoints));

            run(tenant_id("globex"), || {
                redhaven_sourcery::__private::replay("sales")
            })
            .await?;
            central(async || db::table("projected").delete().await).await?;
            let replayed = async {
                while rows().await?.0 != projected("globex", 1..=2) {
                    ticks.tick("sourcery:slot:0").await?;
                }
                Ok::<_, laravel::Error>(())
            };
            laravel::task::timeout(Duration::from_secs(15), replayed)
                .await
                .expect("the list of building checkpoints has the replay")?;
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn the_delete_of_a_tenant_during_its_build_leaves_no_row() {
    let deployment = Deployment::new("build_deleted", Mode::OneDatabase);
    let app = deployment.app(|app| app);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            if deployment.server.is_none() {
                return Ok(());
            }
            central(create_projected).await?;
            create("acme", Mode::OneDatabase).await?;
            append("acme", "7", 3).await?;
            with_the_lease(&ticks).await?;
            let gate = gate_at("acme", 2).await?;
            let build = laravel::task::spawn(async move { ticks.tick("sourcery:slot:0").await });
            tokio::select! {
                () = gate.entered.notified() => {}
                () = laravel::task::sleep(GATE_WAIT) => panic!("the build never began: {build:?}"),
            }
            let delete = laravel::task::spawn(tenants::delete(tenant_id("acme")));
            until_a_transaction_waits(&delete, "sourcery_checkpoints").await?;
            gate.release.notify_one();
            build.await??;
            delete.await??;
            assert_eq!(rows().await?, (vec![], vec![]));
            Ok(())
        })
        .await;
}
