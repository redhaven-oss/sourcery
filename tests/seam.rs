//! Visits through the seam of `redhaven-tenant-contract`, with a tenancy package of the test's own.
//! The package runs the work of each tenant in its scope, except that the tenant `later` is held
//! by other work, the tenant `gone` isn't there, and the tenant `own` has a database of its own.

mod common;

use std::time::{Duration, Instant};

use common::Order;
use common::deployment::Deployment;
use laravel::db::{self, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::Poller;
use redhaven_sourcery::{Error, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy, Work};

fn run(current: Current, work: Work) -> Reaching {
    let tenant = match &current {
        Current::Tenant(id) => id.to_string(),
        _ => String::new(),
    };
    Box::pin(async move {
        match tenant.as_str() {
            "later" => Ok(Reach::Later),
            "gone" => Ok(Reach::Gone),
            _ => {
                redhaven_tenant_contract::enter(current, work).await;
                Ok(Reach::Yes)
            }
        }
    })
}

fn hold() -> Reaching {
    Box::pin(async { Ok(Reach::Yes) })
}

fn connection() -> Option<String> {
    match redhaven_tenant_contract::current() {
        Current::Tenant(id) if id.to_string() == "own" => Some("own_database".to_owned()),
        _ => None,
    }
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("fake").visits(run, hold, connection, list));

fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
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

/// Takes the free lease for `app`, and runs its first slot once.
async fn visit(app: &Application) {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller
        .lease_at(Instant::now(), Duration::ZERO)
        .await
        .unwrap();
    app.tick("sourcery:slot:0").await.unwrap();
}

async fn positions(id: &str) -> laravel::Result<i64> {
    db::table("sourcery_positions")
        .filter(col("tenant_id").eq(id))
        .count()
        .await
        .map(|count| i64::try_from(count).unwrap())
}

#[laravel::test]
async fn a_visit_runs_in_the_tenant_through_the_tenancy_package() {
    let deployment = Deployment::new("seam_yes");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            redhaven_tenant_contract::enter(tenant("here"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await?;
            visit(&app).await;

            assert_eq!(positions("here").await?, 1);
            assert_eq!(signals("here").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_tenant_that_other_work_holds_is_visited_again_a_second_later_with_its_attempts() {
    let deployment = Deployment::new("seam_later");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            db::table("sourcery_signals")
                .insert(values! { tenant_id: "later", attempts: 2_i32 })
                .await?;
            visit(&app).await;

            let rows = signals("later").await?;
            let [(not_before, attempts)] = rows[..] else {
                panic!("the held tenant keeps one signal: {rows:?}");
            };
            assert_eq!(attempts, 2);
            assert!(not_before > 0);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_tenant_that_is_gone_keeps_no_signal() {
    let deployment = Deployment::new("seam_gone");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            db::table("sourcery_signals")
                .insert(values! { tenant_id: "gone" })
                .await?;
            visit(&app).await;

            assert_eq!(signals("gone").await?, []);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_tenant_with_a_database_of_its_own_is_refused_in_every_scope() {
    let deployment = Deployment::new("seam_own");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let executed = redhaven_tenant_contract::enter(tenant("own"), async {
                stream::<Order>("7").execute(|order| order.place(1)).await
            })
            .await;
            let state = redhaven_tenant_contract::enter(tenant("own"), async {
                stream::<Order>("7").state().await
            })
            .await;
            for error in [executed.unwrap_err(), state.err().unwrap()] {
                assert!(
                    matches!(
                        error.downcast_ref::<Error>(),
                        Some(Error::OtherConnection { tenant, found, own_database: true, .. })
                            if tenant == "own" && found == "own_database"
                    ),
                    "{error}"
                );
                assert!(
                    error.to_string().contains(
                        "the tenant `own` has a database of its own on the connection \
                         `own_database`; a database for each tenant needs a later release"
                    ),
                    "{error}"
                );
            }

            db::table("sourcery_signals")
                .insert(values! { tenant_id: "own" })
                .await?;
            visit(&app).await;
            let rows = signals("own").await?;
            let [(_, attempts)] = rows[..] else {
                panic!("the refused visit leaves one signal: {rows:?}");
            };
            assert_eq!(attempts, 1, "the refused visit counts as a failed visit");
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn sourcery_restart_of_a_tenant_that_is_held_or_gone_fails_and_signals_nothing() {
    use laravel::testing::MakesConsoleRequests;

    let deployment = Deployment::new("seam_restart");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            app.command("sourcery:restart sales later")
                .await
                .assert_failed()
                .assert_error_output_contains(
                    "couldn't run work in the tenant `later` now; run `sourcery:restart sales \
                     later` again",
                );
            app.command("sourcery:restart sales gone")
                .await
                .assert_failed()
                .assert_error_output_contains("the tenancy package has no tenant `gone`");
            assert_eq!(signals("later").await?, []);
            assert_eq!(signals("gone").await?, []);
            Ok(())
        })
        .await;
}
