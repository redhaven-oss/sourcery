//! Reactors with Tenantry: the round, the tick and the job pass its guard, and the delete of a
//! tenant takes its reactions with it.

mod common;

use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::*;
use laravel::db::{self, col};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{LIMITS, Poller, position, run as project};
use redhaven_sourcery::{Recorded, reactor, stream};
use redhaven_tenantry::{central, run, tenants};

mod queue_tables {
    laravel::queue::tables!();
}

/// The tenant and the stream of each event that the reactor handled.
static HANDLED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// Places a second order for each first one, in the tenant of the event.
#[reactor(name = "again")]
async fn again(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let handled = (recorded.tenant.clone(), recorded.stream_id.clone());
    HANDLED.lock().unwrap().push(handled);
    if recorded.stream_id == "first" {
        stream::<Order>("second").execute(placed(2)).await?;
    }
    Ok(())
}

/// Gives the new events of `tenant` their positions, and runs a round of the reactor.
async fn round(tenant: &str) -> laravel::Result<()> {
    run(tenant_id(tenant), || async {
        position(LIMITS).await?;
        project("again", LIMITS).await
    })
    .await?;
    Ok(())
}

/// The tenants of the reactions, read in central.
async fn reactions() -> laravel::Result<Vec<String>> {
    central(async || {
        db::table("sourcery_reactions")
            .order_by("tenant_id")
            .pluck("tenant_id")
            .await
    })
    .await
}

async fn work(app: &Application) {
    app.command("queue:work --stop-when-empty")
        .await
        .assert_successful();
}

#[laravel::test]
async fn a_reactor_appends_in_the_tenant_of_the_event_and_a_deleted_tenant_leaves_no_reaction() {
    let deployment = Deployment::new("reactors", Mode::OneDatabase);
    let app =
        deployment.app(|app| app.with_config(|config, _| config.queue.default = "database".into()));
    deployment
        .run(app.clone(), async || {
            central(async || db::transaction(async |tx| queue_tables::migrate(tx).await).await)
                .await?;
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            poller.queue_reactions_at(Instant::now()).await?;
            for tenant in ["acme", "globex", "initech"] {
                let domain = format!("{tenant}.test");
                tenants::create()
                    .id(tenant_id(tenant))
                    .domain(&domain)
                    .await?;
                run(tenant_id(tenant), || async {
                    stream::<Order>("first").execute(placed(1)).await
                })
                .await?;
                round(tenant).await?;
            }
            assert_eq!(reactions().await?, ["acme", "globex", "initech"]);

            tenants::delete(tenant_id("acme")).await?;
            assert_eq!(reactions().await?, ["globex", "initech"]);
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            poller.queue_reactions_at(Instant::now()).await?;
            tenants::delete(tenant_id("globex")).await?;
            assert_eq!(reactions().await?, ["initech"]);
            work(&app).await;
            assert_eq!(reactions().await?, [] as [&str; 0]);
            round("initech").await?;
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            poller.queue_reactions_at(Instant::now()).await?;
            work(&app).await;

            let handled = ["first", "second"].map(|id| ("initech".to_owned(), id.to_owned()));
            assert_eq!(*HANDLED.lock().unwrap(), handled);
            let left: (u64, u64, u64) = central(async || {
                let events = db::table("sourcery_events").filter(col("tenant_id").ne("initech"));
                Ok::<_, laravel::Error>((
                    db::table("jobs").count().await?,
                    db::table("failed_jobs").count().await?,
                    events.count().await?,
                ))
            })
            .await?;
            assert_eq!(left, (0, 0, 0), "the jobs of the deleted tenant ended");
            Ok(())
        })
        .await;
}
