//! A round that two projectors share in a visit, during the delete of its tenant.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::*;
use laravel::db;
use redhaven_sourcery::__private::{LIMITS, Poller, position, run as project};
use redhaven_sourcery::{Recorded, projector, stream};
use redhaven_tenantry::{central, run, tenants};
use tokio::sync::Notify;

/// The handler of `second` at position 2 is in its round.
static ENTERED: Notify = Notify::const_new();
/// It may return.
static RELEASE: Notify = Notify::const_new();
/// How many times the handler of `first` ran at position 2.
static RUNS: AtomicUsize = AtomicUsize::new(0);

const WAIT: Duration = Duration::from_secs(15);

#[projector(name = "first")]
async fn first(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    if recorded.position == Some(2) {
        RUNS.fetch_add(1, Ordering::Relaxed);
    }
    std::future::ready(Ok(())).await
}

#[projector(name = "second")]
async fn second(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    if recorded.position == Some(2) {
        ENTERED.notify_one();
        laravel::task::timeout(WAIT, RELEASE.notified()).await?;
    }
    Ok(())
}

async fn append(id: &'static str) -> laravel::Result<()> {
    run(tenant_id("acme"), async move || {
        stream::<Order>(id).execute(placed(1)).await?;
        position(LIMITS).await
    })
    .await?;
    Ok(())
}

#[laravel::test]
async fn the_delete_of_a_tenant_during_a_shared_round_leaves_no_row() {
    let deployment = Deployment::new("shared_delete", Mode::OneDatabase);
    let app = deployment.app(|app| app);
    let ticks = app.clone();
    deployment
        .run(app, async || {
            if deployment.server.is_none() {
                return Ok(());
            }
            tenants::create()
                .id(tenant_id("acme"))
                .domain("acme.test")
                .await?;
            append("1").await?;
            for projector in ["first", "second"] {
                run(tenant_id("acme"), async move || {
                    project(projector, LIMITS).await
                })
                .await?;
            }
            append("2").await?;
            let poller = Poller::clone(&*ticks.resolve::<Poller>().await);
            poller.lease_at(Instant::now(), Duration::ZERO).await?;

            let visit = redhaven_tenantry::spawn(async move {
                // The first turn of a slot can be a build, and there is none.
                ticks.tick("sourcery:slot:0").await?;
                ticks.tick("sourcery:slot:0").await
            });
            laravel::task::timeout(WAIT, ENTERED.notified())
                .await
                .expect("the visit runs the handler");
            assert_eq!(RUNS.load(Ordering::Relaxed), 1, "the round is a shared one");
            let delete = redhaven_tenantry::spawn(tenants::delete(tenant_id("acme")));
            until_a_transaction_waits(&delete, "sourcery_checkpoints").await?;
            RELEASE.notify_one();
            visit.await??;
            delete.await??;

            for table in ["events", "checkpoints", "heads", "positions"] {
                let table = format!("sourcery_{table}");
                let left = central(async || db::table(table.as_str()).count().await).await?;
                assert_eq!(left, 0, "{table}");
            }
            assert_eq!(RUNS.load(Ordering::Relaxed), 1, "the hold ends the visit");
            Ok(())
        })
        .await;
}
