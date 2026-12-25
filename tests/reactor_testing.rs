//! `testing::react`, in tests as an application writes them: one transaction for each test, no
//! queue, and no worker.

mod common;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use common::{Order, OrderPlaced, OrderShipped, Plan, PlanEvent, bounded, create, placed};
use laravel::db::{self, col, values};
use laravel::time::{Timestamp, ToSpan};
use redhaven_sourcery::testing::{project, react};
use redhaven_sourcery::{EventSet, Recorded, metadata, projector, reactor, stream};

#[derive(EventSet)]
enum Orders {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

/// Each handler that ran, in order: its name, the stream, and the event's version there. Each test
/// has streams of its own.
static RAN: Mutex<Vec<(&str, String, i64)>> = Mutex::new(Vec::new());

fn ran(what: &'static str, recorded: &Recorded) {
    let stream = recorded.stream_id.clone();
    RAN.lock().unwrap().push((what, stream, recorded.version));
}

/// The versions of the events of `stream` that `what` ran on, in the order of its runs.
fn runs(what: &str, stream: &str) -> Vec<i64> {
    let ran = RAN.lock().unwrap();
    ran.iter()
        .filter(|(by, of, _)| *by == what && of == stream)
        .map(|(.., version)| *version)
        .collect()
}

/// Whether the carrier of the stream `down` is down.
static DOWN: AtomicBool = AtomicBool::new(true);

/// Ships an order of less than 100.
#[reactor(name = "b_ship")]
async fn ship(event: Orders, recorded: &Recorded) -> laravel::Result<()> {
    ran("ship", recorded);
    if recorded.stream_id == "down" && DOWN.load(Ordering::SeqCst) {
        return Err(laravel::Error::msg("the carrier is down"));
    }
    if let Orders::Placed(OrderPlaced { total: ..100 }) = event {
        stream::<Order>(&recorded.stream_id)
            .execute(|order: &Order| order.ship())
            .await?;
    }
    Ok(())
}

#[projector(name = "a_sales")]
async fn sales(_: Orders, recorded: &Recorded) -> laravel::Result<()> {
    ran("sales", recorded);
    std::future::ready(Ok(())).await
}

static ENDLESS: AtomicU32 = AtomicU32::new(0);

/// Appends an event that it handles itself, each time.
#[reactor(name = "c_endless")]
async fn endless(_: PlanEvent, _: &Recorded) -> laravel::Result<()> {
    ENDLESS.fetch_add(1, Ordering::SeqCst);
    stream::<Plan>("endless").execute(placed::<Plan>(1)).await?;
    Ok(())
}

async fn place(id: &str, total: u64) -> laravel::Result<()> {
    stream::<Order>(id)
        .execute(|order: &Order| order.place(total))
        .await?;
    Ok(())
}

async fn left() -> laravel::Result<u64> {
    db::table("sourcery_reactions").count().await
}

#[laravel::test(app = create)]
async fn react_runs_the_reactors_on_each_event_and_on_the_events_that_they_append()
-> laravel::Result<()> {
    metadata::add("user_id", 7);
    place("ships", 1).await?;
    for (tenant, queue_at) in [("another", Some(0_i64)), ("", None)] {
        db::table("sourcery_reactions")
            .insert(values! {
                tenant_id: tenant,
                reactor: "b_ship",
                event_id: laravel::str::uuid7(),
                position: 1_i64,
                queue_at: queue_at,
            })
            .await?;
    }
    project().await?;
    assert_eq!(runs("sales", "ships"), [1]);
    assert_eq!(
        runs("ship", "ships"),
        [] as [i64; 0],
        "`project` runs no reactor"
    );
    assert_eq!(
        left().await?,
        2,
        "of another tenant, and one that failed for good"
    );

    react().await?;
    assert_eq!(runs("ship", "ships"), [1, 2]);
    assert_eq!(runs("sales", "ships"), [1], "`react` runs no projector");
    assert_eq!(
        left().await?,
        2,
        "of another tenant, and one that failed for good"
    );
    react().await?;
    assert_eq!(runs("ship", "ships"), [1, 2]);

    place("after", 100).await?;
    let carried: Vec<serde_json::Value> = db::table("sourcery_events")
        .filter(col("stream_id").eq("after"))
        .pluck("metadata")
        .await?;
    assert_eq!(carried[0]["user_id"], 7, "the test keeps its own metadata");
    assert_eq!(carried[0].get("causation_id"), None);
    Ok(())
}

#[laravel::test(app = create)]
async fn a_reactor_leaves_no_metadata_in_a_test_that_added_none() -> laravel::Result<()> {
    common::write_row(
        "order",
        "plain",
        1,
        "order.placed",
        serde_json::json!({ "total": 100 }),
    )
    .await?;
    let id: laravel::str::Uuid = db::table("sourcery_events").value("id").await?.unwrap();
    db::table("sourcery_unpositioned")
        .insert(values! { tenant_id: "", event_id: id })
        .await?;
    react().await?;
    assert_eq!(runs("ship", "plain"), [1]);
    place("plain_after", 100).await?;
    let carried: Vec<serde_json::Value> = db::table("sourcery_events")
        .filter(col("stream_id").eq("plain_after"))
        .pluck("metadata")
        .await?;
    assert_eq!(carried[0].get("causation_id"), None);
    Ok(())
}

#[laravel::test(app = create)]
async fn react_returns_the_error_of_a_handler_and_the_next_call_runs_it_again()
-> laravel::Result<()> {
    place("before", 100).await?;
    place("down", 100).await?;
    let error = react().await.unwrap_err();
    assert_eq!(error.to_string(), "the carrier is down");
    assert_eq!(runs("ship", "before"), [1]);
    assert_eq!(left().await?, 1);
    DOWN.store(false, Ordering::SeqCst);
    react().await?;
    assert_eq!(runs("ship", "down"), [1, 1]);
    assert_eq!(left().await?, 0);
    Ok(())
}

#[laravel::test(app = create)]
async fn react_says_so_when_the_reactors_never_come_to_an_end() -> laravel::Result<()> {
    stream::<Plan>("endless").execute(placed::<Plan>(1)).await?;
    let done = bounded("`testing::react`", "its loop over the passes", react()).await;
    let error = done.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("the reactors still have events to handle after 100 passes"),
        "{error}"
    );
    assert_eq!(ENDLESS.load(Ordering::SeqCst), 100);
    Ok(())
}

#[laravel::test(app = create)]
async fn react_says_why_it_can_t_run_a_reaction() -> laravel::Result<()> {
    place("newer", 100).await?;
    db::table("sourcery_events")
        .update(values! { shape: 99_i32 })
        .await?;
    let error = react().await.unwrap_err().to_string();
    assert!(
        error.starts_with("the reactor `b_ship` can't handle the event "),
        "{error}"
    );
    assert!(error.contains("has the shape 99"), "{error}");

    let claimed: i64 = 9_000_000_000_000;
    db::table("sourcery_reactions")
        .update(values! { claimed_until: claimed })
        .await?;
    let error = react().await.unwrap_err().to_string();
    assert!(
        error.starts_with("a job has the reaction of `b_ship`"),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = create)]
async fn react_leaves_out_the_events_before_the_start_that_a_test_gives_a_reactor()
-> laravel::Result<()> {
    let day = Timestamp::now().checked_add(24.hours())?;
    db::table("sourcery_reactors")
        .insert(values! { reactor: "b_ship", started_at: day })
        .await?;
    place("old", 1).await?;
    react().await?;
    assert_eq!(runs("ship", "old"), [] as [i64; 0]);
    Ok(())
}
