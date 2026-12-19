//! Sourcery with Tenantry, in each of Tenantry's two modes: one database for all tenants, and a
//! database for each tenant.

mod common;

use std::sync::Mutex;

use common::*;
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::prelude::*;
use redhaven_sourcery::{Aggregate, Executed, stream};
use redhaven_tenantry::{TenantId, central, in_tenant, run, tenants};

/// Appends an event of `total` to the stream `7` of `A`.
async fn execute<A: Aggregate<Event = OrderEvent>>(total: u64) -> laravel::Result<Executed> {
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
                assert_eq!(outcomes_of(&lost), ["Outside { aggregate: \"order\" }"]);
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
                assert_eq!(outcome(lost?), "Outside { aggregate: \"order\" }");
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
