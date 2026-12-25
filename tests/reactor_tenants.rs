//! Reactors with a tenancy package that leaves a tenant out, as Tenantry does while it deletes one.

mod common;

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Instant;

use common::deployment::Deployment;
use common::scoped::{position, run, scope};
use common::{Order, OrderPlaced};
use laravel::db::{self, col, values};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{LIMITS, Poller, React};
use redhaven_sourcery::{EventSet, Recorded, reactor, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy, Work};

/// The tenants that the package deletes now, and those that it deleted.
static DELETING: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
static DELETED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fn run_in(current: Current, work: Work) -> Reaching {
    Box::pin(async move {
        if let Current::Tenant(id) = &current {
            let tenant = id.to_string();
            if DELETING.lock().unwrap().contains(&tenant) {
                return Ok(Reach::Later);
            }
            if DELETED.lock().unwrap().contains(&tenant) {
                return Ok(Reach::Gone);
            }
        }
        redhaven_tenant_contract::enter(current, work).await;
        Ok(Reach::Yes)
    })
}

fn hold() -> Reaching {
    Box::pin(async { Ok(Reach::Yes) })
}

fn connection() -> Option<String> {
    None
}

fn list(_: Option<Id>, _: u32) -> Listing {
    Box::pin(async { Ok(Vec::new()) })
}

redhaven_tenant_contract::tenancy!(Tenancy::new("reactors").visits(run_in, hold, connection, list));

#[derive(EventSet)]
enum Placed {
    Placed(OrderPlaced),
}

/// The tenant of each event that the reactor handled, and the scope that it ran in.
static MAILS: Mutex<Vec<(String, Current)>> = Mutex::new(Vec::new());

#[reactor(name = "mail")]
async fn mail(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    let scope = redhaven_tenant_contract::current();
    MAILS.lock().unwrap().push((recorded.tenant.clone(), scope));
    std::future::ready(Ok(())).await
}

fn mails(tenant: &str) -> Vec<Current> {
    let mails = MAILS.lock().unwrap();
    let of = mails.iter().filter(|(of, _)| of == tenant);
    of.map(|(_, scope)| scope.clone()).collect()
}

/// A job of `mail` for the one reaction of `tenant`, after an append and a round there.
async fn reaction(tenant: &str) -> laravel::Result<React> {
    let order = stream::<Order>("1");
    let place = order.execute(|order: &Order| order.place(1));
    redhaven_tenant_contract::enter(scope(tenant), place).await?;
    position(tenant, LIMITS).await?;
    run("mail", tenant, LIMITS).await?;
    let event: Option<Uuid> = db::table("sourcery_reactions")
        .filter(col("tenant_id").eq(tenant))
        .value("event_id")
        .await?;
    Ok(React {
        reactor: "mail".to_owned(),
        tenant: tenant.to_owned(),
        event: event.expect("a reaction"),
        position: 1,
    })
}

#[laravel::test]
async fn a_job_runs_in_its_tenant_waits_while_the_tenant_is_deleted_and_ends_when_it_is_gone() {
    let deployment = Deployment::new("reactor_tenants");
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let poller = app.resolve::<Poller>().await;
            poller.queue_reactions_at(Instant::now()).await?;

            let job = reaction("acme").await?;
            app.job(job).await.assert_succeeded();
            assert_eq!(mails("acme"), [scope("acme")]);

            let job = reaction("deleting").await?;
            DELETING.lock().unwrap().insert("deleting".to_owned());
            app.job(job.clone()).await.assert_succeeded();
            assert_eq!(mails("deleting"), []);
            let row = || db::table("sourcery_reactions").filter(col("tenant_id").eq("deleting"));
            let left: Vec<(i64, i64)> = row().select(["queue_at", "claimed_until"]).get().await?;
            assert_eq!(left.len(), 1);
            assert_eq!(left[0].0, left[0].1, "it waits a minute, off the queue");
            app.job(job.clone()).await.assert_released();

            row().update(values! { claimed_until: 1_i64 }).await?;
            DELETING.lock().unwrap().clear();
            app.job(job).await.assert_succeeded();
            assert_eq!(mails("deleting"), [scope("deleting")]);

            let job = reaction("deleted").await?;
            DELETED.lock().unwrap().insert("deleted".to_owned());
            app.job(job.clone()).await.assert_succeeded();
            db::table("sourcery_reactions").delete().await?;
            app.job(job).await.assert_succeeded();
            assert_eq!(mails("deleted"), []);
            Ok(())
        })
        .await;
}
