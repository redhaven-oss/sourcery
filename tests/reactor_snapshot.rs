//! A reactor whose command reads its state from a snapshot, on the framework's `database` queue
//! with its real worker: a repeated reaction still finds what the first one appended.

mod common;

use std::time::{Duration, Instant};

use common::deployment::Deployment;
use common::{Order, OrderPlaced, bounded};
use laravel::db::{self, col, values};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{LIMITS, Poller, snapshots_after};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, Snapshots, reactor, stream};
use serde::{Deserialize, Serialize};

mod queue_tables {
    laravel::queue::tables!();
}

#[derive(EventSet)]
enum Placed {
    Placed(OrderPlaced),
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "ledger.booked")]
struct Booked {
    order: String,
}

#[derive(EventSet)]
enum LedgerEvent {
    Booked(Booked),
}

#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Ledger {
    orders: Vec<String>,
}

impl Aggregate for Ledger {
    const NAME: &'static str = "ledger";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(2);
    type Event = LedgerEvent;

    fn apply(&mut self, LedgerEvent::Booked(booked): &LedgerEvent) {
        self.orders.push(booked.order.clone());
    }
}

/// Books each placed order once, in one ledger.
#[reactor(name = "book")]
async fn book(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    let order = recorded.stream_id.clone();
    let books = |ledger: &Ledger| {
        let new = !ledger.orders.contains(&order);
        let events = new.then(|| {
            Booked {
                order: order.clone(),
            }
            .into()
        });
        Ok::<_, redhaven_sourcery::Error>(events.into_iter().collect::<Vec<_>>())
    };
    stream::<Ledger>("all").execute(books).await?;
    Ok(())
}

async fn work(app: &Application, poller: &Poller) -> laravel::Result<()> {
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    assert!(poller.holds());
    poller.queue_reactions_at(Instant::now()).await?;
    let worker = app.command("queue:work --stop-when-empty").into_future();
    bounded("the worker", "a job never ends", worker)
        .await
        .assert_successful();
    assert_eq!(db::table("failed_jobs").count().await?, 0);
    assert_eq!(db::table("sourcery_reactions").count().await?, 0);
    Ok(())
}

#[laravel::test]
async fn a_repeated_reaction_finds_in_the_snapshot_what_the_first_one_appended() {
    let deployment = Deployment::new("reactor_snapshot");
    let app = deployment
        .configure()
        .with_config(|config, _| config.queue.default = "database".into())
        .create();
    let test = async || {
        db::transaction(async |tx| queue_tables::migrate(tx).await).await?;
        let poller = Poller::clone(&*app.resolve::<Poller>().await);
        poller.queue_reactions_at(Instant::now()).await?;
        for order in ["1", "2", "3", "4", "5"] {
            let placed = stream::<Order>(order);
            placed.execute(|order: &Order| order.place(1)).await?;
        }
        common::scoped::position("", LIMITS).await?;
        common::scoped::run("book", "", LIMITS).await?;
        let reactions: Vec<(laravel::str::Uuid, i64)> = db::table("sourcery_reactions")
            .select(["event_id", "position"])
            .get()
            .await?;
        assert_eq!(reactions.len(), 5);
        work(&app, &poller).await?;

        let saved: Option<i64> = db::table("sourcery_snapshots")
            .filter(col("aggregate").eq("ledger"))
            .value("version")
            .await?;
        let saved = saved.expect("a job saved a snapshot");
        assert!((2..=5).contains(&saved), "{saved}");
        let mut orders = stream::<Ledger>("all").state().await?.orders;
        orders.sort();
        assert_eq!(orders, ["1", "2", "3", "4", "5"]);

        for (event, position) in reactions {
            db::table("sourcery_reactions")
                .insert(values! {
                    tenant_id: "",
                    reactor: "book",
                    event_id: event,
                    position: position,
                    queue_at: 0_i64,
                })
                .await?;
        }
        work(&app, &poller).await?;
        let booked = db::table("sourcery_events").filter(col("aggregate").eq("ledger"));
        assert_eq!(booked.count().await?, 5, "no order is booked twice");
        Ok(())
    };
    deployment.run(app.clone(), test).await;
}
