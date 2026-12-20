//! A tenancy package built on `redhaven-tenant` without `Tenancy::visits`, as Tenantry 0.12 is: it
//! can't run background work in its tenants, so a visit fails and names it.

mod common;

use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::Order;
use common::deployment::Deployment;
use laravel::db::{self, col, values};
use redhaven_sourcery::__private::Poller;
use redhaven_sourcery::stream;
use redhaven_tenant::{Current, Id, Tenancy};

redhaven_tenant::tenancy!(Tenancy::new("no_visits"));

static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[laravel::test]
async fn a_visit_through_a_package_without_visits_fails_with_no_visits_and_counts() {
    let deployment = Deployment::new("no_visits");
    let app = deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant::enter(Current::Tenant(Id::from("acme")), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            db::table("sourcery_signals")
                .update(values! { attempts: 4_i32 })
                .await?;
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            app.tick("sourcery:slot:0").await?;

            let signals: Vec<i32> = db::table("sourcery_signals")
                .filter(col("tenant_id").eq("acme"))
                .pluck("attempts")
                .await?;
            assert_eq!(signals, [5], "the failed visit counts on its signal");
            let reported = REPORTED.lock().unwrap().clone();
            assert!(
                reported.iter().any(|error| {
                    error.contains("the tenant `acme` failed 5 times")
                    && error.contains(
                        "the tenancy package `no_visits` can't run background work in its tenants"
                    )
                }),
                "{reported:?}"
            );
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_failing_visit_whose_finish_fails_still_reports_it() {
    let deployment = Deployment::new("no_visits_finish");
    let app = deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<redhaven_sourcery::Error>(|error| {
                REPORTED.lock().unwrap().push(error.to_string());
            });
        })
        .create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant::enter(Current::Tenant(Id::from("globex")), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            db::table("sourcery_signals")
                .update(values! { attempts: 4_i32 })
                .await?;
            db::manager().before_executing(|query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if sql.starts_with("delete from sourcery_signals where id = ") {
                    return Err(laravel::Error::msg("the test fails the finish"));
                }
                Ok(())
            });
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            let error = app
                .tick("sourcery:slot:0")
                .await
                .expect_err("the finish fails");
            assert!(
                error.to_string().contains("the test fails the finish"),
                "{error}"
            );

            let reported = REPORTED.lock().unwrap().clone();
            assert!(
                reported
                    .iter()
                    .any(|error| error.contains("the tenant `globex` failed 5 times")),
                "the visit reports its failure though its finish failed: {reported:?}"
            );
            Ok(())
        })
        .await;
}
