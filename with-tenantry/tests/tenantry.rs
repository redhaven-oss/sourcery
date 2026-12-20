//! Sourcery with Tenantry, in each of Tenantry's two modes: one database for all tenants, and a
//! database for each tenant.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use laravel::db::{self, Driver, col};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{End, LIMITS, Round, position, read, round};
use redhaven_sourcery::{Aggregate, Executed, stream};
use redhaven_tenantry::{TenantId, central, in_tenant, run, tenants};
use tokio::sync::Notify;

/// Appends an event of `total` to the stream `7` of `A`.
async fn execute<A: Places>(total: u64) -> laravel::Result<Executed> {
    stream::<A>("7").execute(placed(total)).await
}

/// The state of the stream `7` of `A`.
async fn state<A: Aggregate>() -> laravel::Result<A> {
    stream::<A>("7").state().await
}

/// The tenant and the version of each event of the stream `7` of `aggregate`: in the application's
/// database, and in the default database of each tenant of `of`. With one database for all
/// tenants, the tenants' lists are those of the application's database.
async fn everywhere(
    aggregate: &'static str,
    of: &[&str],
) -> laravel::Result<(Vec<(String, i64)>, Vec<Vec<(String, i64)>>)> {
    let in_the_application = central(|| rows(aggregate)).await?;
    let mut in_the_tenants = Vec::new();
    for tenant in of {
        in_the_tenants.push(run(tenant_id(tenant), || rows(aggregate)).await?);
    }
    Ok((in_the_application, in_the_tenants))
}

async fn create_acme_and_globex() -> laravel::Result<()> {
    for tenant in ["acme", "globex"] {
        let domain = format!("{tenant}.test");
        tenants::create()
            .id(tenant_id(tenant))
            .domain(&domain)
            .await?;
    }
    Ok(())
}

#[laravel::test]
async fn run_as_two_tenants_gives_two_streams_and_central_gives_a_central_one() {
    for mode in MODES {
        let deployment = Deployment::new("runs", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;
                run(tenant_id("acme"), || execute::<Order>(100)).await?;
                run(tenant_id("acme"), || execute::<Order>(200)).await?;
                run(tenant_id("globex"), || execute::<Order>(7)).await?;
                central(|| execute::<Plan>(20)).await?;

                let acme = run(tenant_id("acme"), state::<Order>).await?;
                let globex = run(tenant_id("globex"), state::<Order>).await?;
                let plan = central(state::<Plan>).await?;
                assert_eq!((acme.total, globex.total, plan.total), (300, 7, 20));

                let orders = everywhere("order", &["acme", "globex"]).await?;
                let plans = everywhere("plan", &["acme"]).await?;
                if mode == Mode::OneDatabase {
                    let all = vec![row("acme", 1), row("acme", 2), row("globex", 1)];
                    assert_eq!(orders, (all.clone(), vec![all.clone(), all]));
                    assert_eq!(plans, (vec![row("", 1)], vec![vec![row("", 1)]]));
                } else {
                    let acme = vec![row("acme", 1), row("acme", 2)];
                    assert_eq!(orders, (vec![], vec![acme, vec![row("globex", 1)]]));
                    assert_eq!(plans, (vec![row("", 1)], vec![vec![]]));
                }
                Ok(())
            })
            .await;
    }
}

/// The outcome of an `execute`: `placed`, or the Sourcery error.
fn outcome(done: laravel::Result<Executed>) -> String {
    match done {
        Ok(_) => "placed".to_owned(),
        Err(error) => format!("{:?}", sourcery(&error)),
    }
}

async fn place_order() -> String {
    outcome(stream::<Order>("7").execute(placed(1)).await)
}

async fn place_plan() -> String {
    outcome(stream::<Plan>("7").execute(placed(1)).await)
}

fn with_routes(
    app: laravel::foundation::ApplicationBuilder,
) -> laravel::foundation::ApplicationBuilder {
    app.with_routing(|routing, _| {
        routing.api(|route| {
            route.get("/orders", place_order);
            route.get("/plans", place_plan);
        });
    })
}

#[laravel::test]
async fn a_request_that_names_no_tenant_runs_in_central_where_only_a_central_aggregate_works() {
    for mode in MODES {
        let deployment = Deployment::new("requests", mode);
        let app = deployment.app(with_routes);
        let client = app.clone();
        deployment
            .run(app, async || {
                create_acme_and_globex().await?;

                let acme = client.get("http://acme.test/api/orders").await;
                assert_eq!(acme.assert_ok().text(), "placed");
                let central_order = client.get("http://app.test/api/orders").await;
                assert_eq!(
                    central_order.assert_ok().text(),
                    "TenantInCentral { aggregate: \"order\" }"
                );
                let central_plan = client.get("http://app.test/api/plans").await;
                assert_eq!(central_plan.assert_ok().text(), "placed");
                let acme_plan = client.get("http://acme.test/api/plans").await;
                assert_eq!(
                    acme_plan.assert_ok().text(),
                    "CentralInTenant { aggregate: \"plan\" }"
                );

                let orders = everywhere("order", &["acme"]).await?;
                let plans = everywhere("plan", &["acme"]).await?;
                if mode == Mode::OneDatabase {
                    assert_eq!(orders, (vec![row("acme", 1)], vec![vec![row("acme", 1)]]));
                } else {
                    assert_eq!(orders, (vec![], vec![vec![row("acme", 1)]]));
                }
                assert_eq!(plans.0, [row("", 1)]);
                Ok(())
            })
            .await;
    }
}

/// What each job saw: the outcome of its `execute`.
static OUTCOMES: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// A job that appends to the stream `7` of `Order`, in its tenant when it carries one.
#[derive(Queueable)]
struct PlaceOrder {
    label: String,
    tenant_id: Option<TenantId>,
}

#[job]
impl PlaceOrder {
    fn middleware(&self) -> impl IntoMiddleware {
        self.tenant_id.clone().map(in_tenant)
    }

    async fn handle(self) -> laravel::Result<()> {
        let done = stream::<Order>("7").execute(placed(1)).await;
        OUTCOMES.lock().unwrap().push((self.label, outcome(done)));
        Ok(())
    }
}

fn outcomes_of(label: &str) -> Vec<String> {
    let outcomes = OUTCOMES.lock().unwrap();
    let of_the_label = outcomes.iter().filter(|(of, _)| of == label);
    of_the_label.map(|(_, outcome)| outcome.clone()).collect()
}

#[laravel::test]
async fn a_job_with_in_tenant_appends_to_its_tenant_and_a_job_without_it_is_outside() {
    for mode in MODES {
        let deployment = Deployment::new("jobs", mode);
        let app = deployment.app(|app| app);
        let worker = app.clone();
        deployment
            .run(app, async || {
                create_acme_and_globex().await?;
                let carried = format!("carried {mode:?}");
                let lost = format!("lost {mode:?}");

                let job = PlaceOrder {
                    label: carried.clone(),
                    tenant_id: Some(tenant_id("acme")),
                };
                worker.job(job).await.assert_succeeded();
                let job = PlaceOrder {
                    label: lost.clone(),
                    tenant_id: None,
                };
                worker.job(job).await.assert_succeeded();

                assert_eq!(outcomes_of(&carried), ["placed"]);
                assert_eq!(outcomes_of(&lost), ["Outside { work: Stream(\"order\") }"]);
                let (_, in_acme) = everywhere("order", &["acme"]).await?;
                assert_eq!(in_acme, [vec![row("acme", 1)]]);
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn tenantrys_spawn_keeps_the_tenant_and_the_framework_s_spawn_loses_it() {
    for mode in MODES {
        let deployment = Deployment::new("spawns", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;

                let (kept, lost) = run(tenant_id("acme"), || async {
                    let kept = redhaven_tenantry::spawn(async {
                        stream::<Order>("7").execute(placed(1)).await
                    });
                    let lost = laravel::task::spawn(async {
                        stream::<Order>("7").execute(placed(2)).await
                    });
                    Ok::<_, laravel::Error>((kept.await, lost.await))
                })
                .await?;

                assert_eq!(outcome(kept?), "placed");
                assert_eq!(outcome(lost?), "Outside { work: Stream(\"order\") }");
                let (_, in_acme) = everywhere("order", &["acme"]).await?;
                assert_eq!(in_acme, [vec![row("acme", 1)]]);
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn the_delete_of_a_tenant_deletes_its_events_and_keeps_the_others() {
    for mode in MODES {
        let deployment = Deployment::new("deletes", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;
                for tenant in ["acme", "globex"] {
                    run(tenant_id(tenant), || execute::<Order>(1)).await?;
                }
                central(|| execute::<Plan>(1)).await?;
                let each = mode == Mode::DatabaseForEachTenant;
                assert_eq!(deployment.tenant_has_events("acme").await?, each);

                tenants::delete(tenant_id("acme")).await?;

                assert!(!deployment.tenant_has_events("acme").await?);
                let (in_the_application, in_globex) = everywhere("order", &["globex"]).await?;
                assert_eq!(in_globex, [vec![row("globex", 1)]]);
                if each {
                    assert_eq!(in_the_application, NONE);
                    assert!(deployment.tenant_has_events("globex").await?);
                } else {
                    assert_eq!(in_the_application, [row("globex", 1)]);
                }
                assert_eq!(central(|| rows("plan")).await?, [row("", 1)]);
                Ok(())
            })
            .await;
    }
}

/// The position of each event of `tenant` and of no tenant, and the rows of `tenant` in the
/// tables of the order, on the default connection.
async fn order_rows(tenant: &str) -> laravel::Result<(Vec<i64>, usize)> {
    let positions: Vec<i64> = db::table("sourcery_positions")
        .select(["position"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("position")
        .get()
        .await?;
    let mut rows = positions.len();
    for table in ["sourcery_unpositioned", "sourcery_heads"] {
        let ids: Vec<String> = db::table(table)
            .select(["tenant_id"])
            .filter(col("tenant_id").eq(tenant))
            .get()
            .await?;
        rows += ids.len();
    }
    Ok((positions, rows))
}

#[laravel::test]
async fn a_step_in_a_tenant_gives_its_events_positions_from_1_and_its_delete_deletes_them() {
    for mode in MODES {
        let deployment = Deployment::new("order", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;
                for tenant in ["acme", "globex"] {
                    for total in [1, 2] {
                        run(tenant_id(tenant), || execute::<Order>(total)).await?;
                    }
                }

                for tenant in ["acme", "globex"] {
                    let positioned = run(tenant_id(tenant), || position(LIMITS)).await?;
                    let read = run(tenant_id(tenant), || read(0, 10)).await?;

                    assert_eq!(positioned.events, 2, "{mode:?}");
                    let order: Vec<(i64, i64)> = read
                        .iter()
                        .map(|event| (event.position, event.version))
                        .collect();
                    assert_eq!(order, [(1, 1), (2, 2)], "{mode:?}");
                }
                run(tenant_id("acme"), || execute::<Order>(3)).await?;
                let before = run(tenant_id("acme"), || order_rows("acme")).await?;
                tenants::delete(tenant_id("acme")).await?;

                assert_eq!(before, (vec![1, 2], 4), "{mode:?}");
                assert_eq!(central(|| order_rows("acme")).await?, (vec![], 0));
                let globex = run(tenant_id("globex"), || order_rows("globex")).await?;
                assert_eq!(globex, (vec![1, 2], 3), "{mode:?}");
                Ok(())
            })
            .await;
    }
}

/// Whether a transaction on the database of the default connection waits for a lock that another
/// holds. The tests run at once, each on databases of its own.
async fn a_transaction_waits() -> laravel::Result<bool> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT count(*) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).scalar::<i64>().await?;
        return Ok(waiting.unwrap_or(0) > 0);
    }
    let database = connection
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    let status: Vec<(String, String, String)> = connection
        .query("SHOW ENGINE INNODB STATUS")
        .select_as()
        .await?;
    let ours = format!("`{database}`.");
    Ok(status.iter().any(|(.., status)| {
        status
            .split("---TRANSACTION")
            .any(|transaction| transaction.contains("LOCK WAIT") && transaction.contains(&ours))
    }))
}

/// Waits until a transaction of the database waits for a lock, a second at most. The test fails
/// when the delete `delete` ends first.
async fn until_the_delete_waits(
    delete: &tokio::task::JoinHandle<laravel::Result<()>>,
) -> laravel::Result<()> {
    for _ in 0..1_000 {
        if a_transaction_waits().await? {
            return Ok(());
        }
        assert!(!delete.is_finished(), "the delete waits for no lock");
        laravel::task::sleep(Duration::from_millis(1)).await;
    }
    panic!("no transaction waits for a lock");
}

/// A round of a step of acme in its own transaction, held open after its statements until it is
/// released.
async fn hold_a_round_of_acme() -> (tokio::task::JoinHandle<laravel::Result<Round>>, Arc<Notify>) {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let task = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            run(tenant_id("acme"), || {
                db::transaction(async |_| {
                    let moved = round(LIMITS).await?;
                    held.notify_one();
                    release.notified().await;
                    Ok(moved)
                })
            })
            .await
        }
    });
    held.notified().await;
    (task, release)
}

#[laravel::test]
async fn the_delete_of_a_tenant_waits_for_a_round_of_its_step_and_then_deletes_its_rows() {
    for mode in MODES {
        let deployment = Deployment::new("order_delete", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                if deployment.server.is_none() {
                    // SQLite has one writer, so the delete waits for the file.
                    return Ok(());
                }
                create_acme_and_globex().await?;
                for tenant in ["acme", "globex"] {
                    run(tenant_id(tenant), || execute::<Order>(1)).await?;
                    run(tenant_id(tenant), || position(LIMITS)).await?;
                    run(tenant_id(tenant), || execute::<Order>(2)).await?;
                }
                let (step, release) = hold_a_round_of_acme().await;

                let delete = laravel::task::spawn(tenants::delete(tenant_id("acme")));
                laravel::task::sleep(Duration::from_millis(200)).await;
                let waited = !delete.is_finished();
                release.notify_one();
                let step = step.await?;
                let deleted = delete.await?;

                if mode == Mode::OneDatabase && snapshot_isolation().await? {
                    let error = deleted.expect_err("MariaDB stops the delete");
                    assert!(
                        error
                            .to_string()
                            .contains("Record has changed since last read"),
                        "\nTenantry 0.12.1 reads the tenant's generation without a lock before it \
                         deletes the tenant's rows. That read gives its transaction a snapshot, so \
                         MariaDB, with snapshot isolation, stops the delete of a row that another \
                         transaction changed since: here the head of the open round. A Tenantry \
                         that reads the generation with a lock gives no snapshot, and its delete \
                         waits for the round. Then expect the delete to succeed here.\n{error}\n"
                    );
                    tenants::delete(tenant_id("acme")).await?;
                } else {
                    deleted.unwrap_or_else(|error| panic!("{mode:?}: {error}"));
                    assert!(waited, "the delete waits for the round: {mode:?}");
                }

                if mode == Mode::OneDatabase {
                    assert_eq!(
                        step?,
                        Round::Moved {
                            events: 1,
                            removed: 0,
                            full: false
                        }
                    );
                    assert_eq!(central(|| order_rows("acme")).await?, (vec![], 0));
                }
                let globex = run(tenant_id("globex"), || order_rows("globex")).await?;
                assert_eq!(globex, (vec![1], 3), "{mode:?}");
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn a_step_during_the_delete_of_its_tenant_ends_at_once_and_the_delete_never_fails() {
    let deployment = Deployment::new("order_during_delete", Mode::OneDatabase);
    deployment
        .run(deployment.app(|app| app), async || {
            if deployment.server.is_none() {
                return Ok(());
            }
            create_acme_and_globex().await?;
            for total in [1, 2] {
                run(tenant_id("acme"), || execute::<Order>(total)).await?;
            }
            run(tenant_id("acme"), || position(LIMITS)).await?;
            run(tenant_id("acme"), || execute::<Order>(3)).await?;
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
            until_the_delete_waits(&delete).await?;
            let during = tokio::select! {
                during = run(tenant_id("acme"), || position(LIMITS)) => during?,
                () = laravel::task::sleep(Duration::from_secs(5)) => panic!("the step waits"),
            };
            release.notify_one();
            domain.await??;
            delete.await??;

            assert_eq!(during.end, End::Held, "{during:?}");
            assert_eq!(central(|| order_rows("acme")).await?, (vec![], 0));
            Ok(())
        })
        .await;
}

/// Whether MariaDB checks each row that a transaction writes against its snapshot, as it does from
/// 11.6.2 unless `innodb_snapshot_isolation` is off.
async fn snapshot_isolation() -> laravel::Result<bool> {
    let connection = db::default_connection()?;
    if connection.driver() != Driver::MariaDb {
        return Ok(false);
    }
    let on = connection
        .query("SELECT @@innodb_snapshot_isolation")
        .scalar::<i64>()
        .await?;
    Ok(on == Some(1))
}

/// Tenantry 0.12.1 has no `visits`, so the poller can't run work in its tenants. A visit fails
/// with `NoVisits`, counts as a failed visit, and waits longer before the next. The 5th failure in
/// a row is reported as `VisitFailing`, which names the package.
#[laravel::test]
async fn with_tenantry_0_12_a_visit_of_a_tenant_fails_with_no_visits_and_counts() {
    static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let deployment = Deployment::new("visits", Mode::OneDatabase);
    let app = deployment.app(|app| {
        app.with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
    });
    let ticks = app.clone();
    deployment
        .run(app, async || {
            create_acme_and_globex().await?;
            run(tenant_id("acme"), || execute::<Order>(100)).await?;
            db::table("sourcery_signals")
                .update(laravel::db::values! { attempts: 4_i32 })
                .await?;
            let poller = redhaven_sourcery::__private::Poller::clone(
                &*ticks
                    .resolve::<redhaven_sourcery::__private::Poller>()
                    .await,
            );
            poller
                .lease_at(std::time::Instant::now(), Duration::ZERO)
                .await?;
            ticks.tick("sourcery:slot:0").await?;

            let signals: Vec<(i64, i32)> = db::table("sourcery_signals")
                .select(["not_before", "attempts"])
                .filter(col("tenant_id").eq("acme"))
                .get()
                .await?;
            let [(not_before, attempts)] = signals[..] else {
                panic!("the failed visit leaves one signal: {signals:?}");
            };
            assert_eq!(attempts, 5);
            assert!(not_before > 0);
            let reported = REPORTED.lock().unwrap().clone();
            assert!(
                reported
                    .iter()
                    .any(|error| error.contains("the tenant `acme` failed 5 times")
                        && error.contains("can't run background work in its tenants")),
                "{reported:?}"
            );
            Ok(())
        })
        .await;
}

/// Tenantry 0.12.1 runs a tenant with a database of its own on another connection, and its
/// `redhaven_tenant::connection()` is `None`. So Sourcery refuses the append because it runs on
/// another connection than the application's default, before any SQL.
#[laravel::test]
async fn with_tenantry_0_12_an_append_in_a_tenant_with_a_database_of_its_own_is_refused() {
    let deployment = Deployment::new("refused", Mode::DatabaseForEachTenant);
    deployment
        .run(deployment.app(|app| app), async || {
            create_acme_and_globex().await?;
            let refused = run(tenant_id("acme"), || execute::<Order>(100)).await;

            let error = refused.unwrap_err();
            assert!(
                matches!(
                    sourcery(&error),
                    redhaven_sourcery::Error::OtherConnection { tenant, expected, own_database: false, .. }
                        if tenant == "acme" && expected == "app"
                ),
                "{error}"
            );
            assert!(
                sourcery(&error).to_string().ends_with(
                    "run it outside `using_connection`, and if the tenancy package runs the tenant \
                     `acme` on a database of its own, as Tenantry before 0.13 does, a database for \
                     each tenant needs a later release of Sourcery"
                ),
                "{error}"
            );
            assert_eq!(run(tenant_id("acme"), || rows("order")).await?, NONE);
            assert_eq!(central(|| rows("order")).await?, NONE);
            let signals: Vec<String> = db::table("sourcery_signals").pluck("tenant_id").await?;
            assert!(signals.is_empty(), "the refused append signals nothing");
            assert_eq!(run(tenant_id("acme"), state::<Order>).await?.total, 0);
            central(|| execute::<Plan>(20)).await?;
            assert_eq!(central(|| rows("plan")).await?, [row("", 1)]);
            Ok(())
        })
        .await;
}
