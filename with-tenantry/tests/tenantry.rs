//! Sourcery with Tenantry, in each of Tenantry's two modes: one database for all tenants, and a
//! database for each tenant.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use laravel::db::{self, Driver, col, values};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{End, LIMITS, Round, position, read, round};
use redhaven_sourcery::{Aggregate, Executed, metadata, stream};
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

/// The metadata of each event of the tenant `tenant`, in the order of the events' IDs.
async fn metadata_of(tenant: &str) -> laravel::Result<Vec<serde_json::Value>> {
    db::table("sourcery_events")
        .select(["metadata"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("id")
        .get()
        .await
}

#[laravel::test]
async fn the_metadata_of_a_request_reaches_the_events_of_its_tenant_and_of_its_job() {
    let deployment = Deployment::new("metadata", Mode::OneDatabase);
    deployment
        .run(deployment.app(|app| app), async || {
            create_acme_and_globex().await?;
            metadata::add("user_id", 7);
            run(tenant_id("acme"), || async {
                execute::<Order>(1).await?;
                PlaceOrder {
                    label: "metadata".to_owned(),
                    tenant_id: Some(tenant_id("acme")),
                }
                .dispatch()
                .on_connection("sync")
                .await
            })
            .await?;
            central(|| execute::<Plan>(1)).await?;

            assert_eq!(outcomes_of("metadata"), ["placed"]);
            let acme = metadata_of("acme").await?;
            assert_eq!((acme.len(), &acme[0]["user_id"]), (2, &7.into()));
            assert_eq!(acme[1], acme[0]);
            assert_eq!(metadata_of("").await?, acme[..1]);
            Ok(())
        })
        .await;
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
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the test shows that the framework's spawn loses the tenant"
                    )]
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

/// The tenants of the rows of `sourcery_reactions`, `sourcery_snapshots`, `sourcery_people`,
/// `sourcery_personal_values`, `sourcery_projected`, and `sourcery_gates`.
async fn tenants_of_the_later_tables() -> laravel::Result<[Vec<String>; 6]> {
    let tenants = async |table: &str| {
        db::table(table)
            .select(["tenant_id"])
            .order_by("tenant_id")
            .get()
            .await
    };
    Ok([
        tenants("sourcery_reactions").await?,
        tenants("sourcery_snapshots").await?,
        tenants("sourcery_people").await?,
        tenants("sourcery_personal_values").await?,
        tenants("sourcery_projected").await?,
        tenants("sourcery_gates").await?,
    ])
}

#[laravel::test]
async fn the_delete_of_a_tenant_deletes_its_rows_of_the_later_tables_and_needs_no_such_table() {
    let deployment = Deployment::new("reactions", Mode::OneDatabase);
    deployment
        .run(deployment.app(|app| app), async || {
            create_acme_and_globex().await?;
            run(tenant_id("globex"), || execute::<Order>(1)).await?;
            central(|| async {
                for tenant in ["acme", "globex"] {
                    db::table("sourcery_reactions")
                        .insert(values! {
                            tenant_id: tenant,
                            reactor: "mail",
                            event_id: laravel::str::uuid7(),
                            position: 1_i64,
                        })
                        .await?;
                    db::table("sourcery_snapshots")
                        .insert(values! {
                            tenant_id: tenant,
                            aggregate: "order",
                            stream_id: "7",
                            version: 1_i64,
                            build: "1",
                            state: "{}",
                        })
                        .await?;
                    db::table("sourcery_people")
                        .insert(values! { tenant_id: tenant, person: "ann" })
                        .await?;
                    db::table("sourcery_personal_values")
                        .insert(values! {
                            tenant_id: tenant,
                            person: "ann",
                            event_id: laravel::str::uuid7(),
                            data: "[]",
                        })
                        .await?;
                    db::table("sourcery_projected")
                        .insert(values! {
                            tenant_id: tenant,
                            projector: "sales",
                            event_id: laravel::str::uuid7(),
                        })
                        .await?;
                    db::table("sourcery_gates")
                        .insert(values! { tenant_id: tenant, cleared: 0_i64 })
                        .await?;
                }
                Ok::<_, laravel::Error>(())
            })
            .await?;

            tenants::delete(tenant_id("acme")).await?;
            let left = central(tenants_of_the_later_tables).await?;
            assert_eq!(left, [["globex"]; 6]);

            central(|| async {
                let later = [
                    "reactors",
                    "reactions",
                    "snapshots",
                    "people",
                    "personal_values",
                    "projected",
                    "gates",
                ];
                for table in later {
                    let table = format!("sourcery_{table}");
                    db::default_connection()?.schema().drop(&table).await?;
                }
                Ok::<_, laravel::Error>(())
            })
            .await?;
            tenants::delete(tenant_id("globex")).await?;
            assert_eq!(central(|| rows("order")).await?, NONE);
            Ok(())
        })
        .await;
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
    let task = redhaven_tenantry::spawn({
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

                let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
                let waits = central(|| until_a_lock_waits(&delete)).await?;
                release.notify_one();
                let step = step.await?;
                let deleted = delete.await?;

                deleted.unwrap_or_else(|error| panic!("{mode:?}: {error}"));
                assert_eq!(
                    waits,
                    the_gate(deployment.driver()),
                    "the round's hold holds the tenant's gate, so the delete waits for it there, \
                     and not at the head that the round locked: {mode:?}"
                );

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
            let domain = redhaven_tenantry::spawn({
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

            let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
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

/// Tenantry has `visits`: the poller visits a tenant through it, and the visit's step gives
/// the tenant's events their positions.
#[laravel::test]
async fn the_poller_visits_a_tenant_through_tenantry() {
    let deployment = Deployment::new("visits", Mode::OneDatabase);
    let app = deployment.app(|app| app);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            create_acme_and_globex().await?;
            run(tenant_id("acme"), || execute::<Order>(100)).await?;
            let poller = redhaven_sourcery::__private::Poller::clone(
                &*ticks
                    .resolve::<redhaven_sourcery::__private::Poller>()
                    .await,
            );
            poller
                .lease_at(std::time::Instant::now(), Duration::ZERO)
                .await?;
            ticks.tick("sourcery:slot:0").await?;

            let signals: Vec<String> = db::table("sourcery_signals").pluck("tenant_id").await?;
            assert_eq!(signals, Vec::<String>::new(), "the visit wants no other");
            assert_eq!(central(|| order_rows("acme")).await?, (vec![1], 2));
            Ok(())
        })
        .await;
}

/// Tenantry runs a tenant with a database of its own on another connection, and its
/// `redhaven_tenant_contract::connection()` names it. So Sourcery refuses the append before any
/// SQL.
#[laravel::test]
async fn an_append_in_a_tenant_with_a_database_of_its_own_is_refused() {
    let deployment = Deployment::new("refused", Mode::DatabaseForEachTenant);
    deployment
        .run(deployment.app(|app| app), async || {
            create_acme_and_globex().await?;
            let refused = run(tenant_id("acme"), || execute::<Order>(100)).await;

            let error = refused.unwrap_err();
            assert!(
                matches!(
                    sourcery(&error),
                    redhaven_sourcery::Error::OtherConnection { tenant, found, own_database: true, .. }
                        if tenant == "acme" && found == "tenant_acme"
                ),
                "{error}"
            );
            assert!(
                sourcery(&error).to_string().ends_with(
                    "the tenant `acme` has a database of its own on the connection \
                     `tenant_acme`; a database for each tenant needs a later release of Sourcery"
                ),
                "{error}"
            );
            assert_eq!(central(|| rows("order")).await?, NONE);
            let signals: Vec<String> = db::table("sourcery_signals").pluck("tenant_id").await?;
            assert!(signals.is_empty(), "the refused append signals nothing");
            central(|| execute::<Plan>(20)).await?;
            assert_eq!(central(|| rows("plan")).await?, [row("", 1)]);
            Ok(())
        })
        .await;
}
