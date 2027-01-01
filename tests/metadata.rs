//! The metadata of an event: what `metadata::add` says once, and each later event of the work
//! carries.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Barrier, Mutex};

use common::deployment::{Deployment, together};
use common::*;
use laravel::console::{Console, clap};
use laravel::context;
use laravel::db::{self, col, values};
use laravel::foundation::ApplicationBuilder;
use laravel::queue::{Queueable, job};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use redhaven_sourcery::testing::project;
use redhaven_sourcery::{Error, EventSet, Recorded, metadata, projector, stream};
use serde_json::{Value, json};

/// The metadata of each event of the stream of `order` with the ID `id`, in the order of the
/// versions.
async fn carried(id: &str) -> laravel::Result<Vec<Option<Value>>> {
    let rows: Vec<(Option<Value>,)> = db::table("sourcery_events")
        .select(["metadata"])
        .filter(col("aggregate").eq("order") & col("stream_id").eq(id))
        .order_by("version")
        .get()
        .await?;
    Ok(rows.into_iter().map(|(metadata,)| metadata).collect())
}

/// The metadata of the one event of the stream `id`.
async fn only(id: &str) -> laravel::Result<Value> {
    let carried = carried(id).await?;
    let [Some(metadata)] = &carried[..] else {
        panic!("one event with metadata: {carried:?}");
    };
    Ok(metadata.clone())
}

/// The metadata that the context holds now.
fn held() -> Option<Value> {
    context::get_hidden("sourcery.metadata")
}

async fn place(id: &str) -> laravel::Result<()> {
    stream::<Order>(id).execute(|order| order.place(1)).await?;
    Ok(())
}

#[derive(EventSet)]
enum Placed {
    Placed(OrderPlaced),
}

/// What `readers` read of each event, by its stream.
#[derive(Debug, PartialEq)]
struct Seen {
    user: Option<i64>,
    user_as_text: Option<String>,
    absent: Option<i64>,
    correlation: Option<String>,
}

static SEEN: Mutex<BTreeMap<String, Seen>> = Mutex::new(BTreeMap::new());

#[projector(name = "readers")]
async fn readers(_: Placed, recorded: &Recorded) -> laravel::Result<()> {
    assert_eq!(recorded, &recorded.clone());
    let seen = Seen {
        user: recorded.metadata("user_id"),
        user_as_text: recorded.metadata("user_id"),
        absent: recorded.metadata("absent"),
        correlation: recorded.metadata("correlation_id"),
    };
    let stream = recorded.stream_id.clone();
    SEEN.lock().unwrap().insert(stream, seen);
    std::future::ready(Ok(())).await
}

fn seen(id: &str) -> Seen {
    SEEN.lock().unwrap().remove(id).expect("projected")
}

#[laravel::test(app = common::create)]
async fn each_event_carries_the_values_that_were_there_when_it_was_appended() -> laravel::Result<()>
{
    metadata::add("correlation_id", "r-1");
    metadata::add("user_id", 1);
    stream::<Order>("carries")
        .execute(|_| {
            Ok::<_, OrderError>(vec![OrderPlaced { total: 1 }.into(), OrderShipped.into()])
        })
        .await?;
    metadata::add("user_id", 2);
    metadata::add("reason", json!({ "code": "refund" }));
    stream::<Order>("carries")
        .execute(|_| Ok::<_, OrderError>(vec![OrderShipped.into()]))
        .await?;

    let first = json!({ "correlation_id": "r-1", "user_id": 1 });
    let second = json!({ "correlation_id": "r-1", "user_id": 2, "reason": { "code": "refund" } });
    assert_eq!(
        carried("carries").await?,
        [Some(first.clone()), Some(first), Some(second)]
    );
    assert!(context::all().is_empty(), "no log line carries them");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_projector_reads_a_value_by_its_key_and_type() -> laravel::Result<()> {
    metadata::add("user_id", 7);
    place("reads").await?;
    project().await?;

    let made = only("reads").await?["correlation_id"]
        .as_str()
        .map(str::to_owned);
    assert!(made.is_some());
    let expected = Seen {
        user: Some(7),
        user_as_text: None,
        absent: None,
        correlation: made,
    };
    assert_eq!(seen("reads"), expected);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_event_without_metadata_gives_a_projector_none() -> laravel::Result<()> {
    write_row("order", "old", 1, "order.placed", json!({ "total": 1 })).await?;
    let id: Option<Uuid> = db::table("sourcery_events").select(["id"]).first().await?;
    db::table("sourcery_unpositioned")
        .insert(values! { tenant_id: "", event_id: id.unwrap() })
        .await?;
    project().await?;

    assert_eq!(carried("old").await?, [None]);
    let nothing = Seen {
        user: None,
        user_as_text: None,
        absent: None,
        correlation: None,
    };
    assert_eq!(seen("old"), nothing);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_first_append_makes_a_correlation_id_that_the_later_ones_share() -> laravel::Result<()>
{
    stream::<Order>("none")
        .execute(|_| Ok::<_, OrderError>(Vec::new()))
        .await?;
    assert_eq!(held(), None, "a command without events makes no ID");

    place("first").await?;
    metadata::add("user_id", 7);
    place("second").await?;

    let first = only("first").await?;
    let id: Uuid = first["correlation_id"].as_str().unwrap().parse()?;
    assert_eq!(id.get_version_num(), 7);
    assert_eq!(first, json!({ "correlation_id": id.to_string() }));
    let second = json!({ "correlation_id": id.to_string(), "user_id": 7 });
    assert_eq!(only("second").await?, second);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_correlation_id_of_none_counts_as_no_id() -> laravel::Result<()> {
    metadata::add("correlation_id", None::<String>);
    place("null").await?;

    let made = &only("null").await?["correlation_id"];
    assert!(made.is_string(), "{made}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_append_that_runs_again_after_a_conflict_keeps_its_correlation_id() -> laravel::Result<()>
{
    fail_appends([unique_violation().await]);
    let held_at_each_run = Mutex::new(Vec::new());

    stream::<Order>("again")
        .execute(|order| {
            held_at_each_run.lock().unwrap().push(held());
            order.place(1)
        })
        .await?;

    let stored = only("again").await?;
    assert_eq!(held_at_each_run.into_inner().unwrap(), [None, Some(stored)]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_transaction_of_the_caller_keeps_the_values_when_it_rolls_back() -> laravel::Result<()> {
    metadata::add("user_id", 7);
    let rolled_back = db::transaction(async |_| {
        place("inside").await?;
        let inside = only("inside").await?;
        assert_eq!(Some(&inside), held().as_ref());
        Err::<(), _>(laravel::Error::msg("no"))
    })
    .await;
    assert_eq!(rolled_back.unwrap_err().to_string(), "no");
    assert_eq!(carried("inside").await?, []);

    db::transaction(async |_| place("inside").await).await?;
    let inside = only("inside").await?;
    assert_eq!(inside["user_id"], 7);
    assert_eq!(Some(inside), held());
    Ok(())
}

static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn reporting() -> Application {
    configure()
        .refresh_database()
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

#[laravel::test(app = reporting)]
async fn a_value_that_does_not_serialize_is_reported_and_changes_nothing() -> laravel::Result<()> {
    metadata::add("cells", 1);
    metadata::add("cells", BTreeMap::from([((1, 2), true)]));
    place("cells").await?;

    assert_eq!(only("cells").await?["cells"], 1);
    assert_eq!(
        *REPORTED.lock().unwrap(),
        [
            "the metadata `cells` doesn't serialize to JSON: key must be a string, so no event \
             carries it; add a value that serializes to JSON, with text as the keys of each map"
        ],
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn two_tasks_that_add_at_the_same_moment_keep_each_value_and_agree_on_one_id()
-> laravel::Result<()> {
    const TASKS: usize = 4;
    const ROUNDS: usize = 200;
    for round in 0..ROUNDS {
        context::forget_hidden("sourcery.metadata");
        let start = Arc::new(Barrier::new(TASKS));
        let tasks: Vec<_> = (0..TASKS)
            .map(|task| {
                let start = Arc::clone(&start);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the metadata is the application's, and of no tenant"
                )]
                laravel::task::spawn_blocking(move || {
                    start.wait();
                    metadata::add(&task.to_string(), task);
                    held().unwrap()["correlation_id"].clone()
                })
            })
            .collect();
        let mut ids = BTreeSet::new();
        for task in tasks {
            ids.insert(task.await?.to_string());
        }
        assert_eq!(ids.len(), 1, "round {round}: {ids:?}");
        let held = held().unwrap();
        assert_eq!(
            held.as_object().unwrap().len(),
            TASKS + 1,
            "{round}: {held}"
        );
    }
    Ok(())
}

#[laravel::test]
async fn two_appends_at_the_same_moment_in_one_request_share_one_correlation_id() {
    let deployment = Deployment::new("metadata_together");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            let ids = ["1", "2", "3", "4"];
            for done in Box::pin(together(ids.map(place))).await {
                done?;
            }
            let mut carried = BTreeSet::new();
            for id in ids {
                carried.insert(only(id).await?.to_string());
            }
            assert_eq!(carried.len(), 1, "{carried:?}");
            Ok(())
        })
        .await;
}

/// A job that appends to the stream `stream`, then dispatches a job for the stream `next`.
#[derive(Queueable)]
struct PlaceOrder {
    stream: String,
    next: Option<String>,
}

#[job]
impl PlaceOrder {
    async fn handle(self) -> laravel::Result<()> {
        if let Some(stream) = self.next {
            PlaceOrder { stream, next: None }
                .dispatch()
                .on_connection("database")
                .await?;
        }
        place(&self.stream).await
    }
}

fn job(stream: &str, next: Option<&str>) -> PlaceOrder {
    PlaceOrder {
        stream: stream.to_owned(),
        next: next.map(str::to_owned),
    }
}

/// The tables of the framework's queue.
async fn create_queue_tables() -> laravel::Result<()> {
    db::transaction(async |tx| {
        tx.schema()
            .create("jobs", |table| {
                table.big_integer("id").auto_increment();
                table.string("queue");
                table.long_text("payload");
                table.integer("attempts");
                table.timestamp("reserved_at").nullable();
                table.timestamp("available_at");
                table.timestamp("created_at");
            })
            .await
    })
    .await
}

#[laravel::test]
async fn a_job_on_a_worker_carries_the_values_of_the_code_that_dispatched_it() {
    let deployment = Deployment::new("metadata_jobs");
    let app = deployment.configure().create();
    let worker = app.clone();
    deployment
        .run(app, async || {
            create_queue_tables().await?;
            job("before", None)
                .dispatch()
                .on_connection("database")
                .await?;
            metadata::add("user_id", 7);
            job("added", Some("next"))
                .dispatch()
                .on_connection("database")
                .await?;
            let at_the_dispatch = held().unwrap();
            metadata::add("user_id", 8);
            place("request").await?;

            bounded(
                "the worker",
                "a job never ends",
                worker
                    .command("queue:work database --stop-when-empty")
                    .into_future(),
            )
            .await
            .assert_successful();

            assert_eq!(only("added").await?, at_the_dispatch);
            assert_eq!(only("next").await?, at_the_dispatch, "a job of the job");
            let request = only("request").await?;
            assert_eq!(request["user_id"], 8);
            assert_eq!(request["correlation_id"], at_the_dispatch["correlation_id"]);

            let before = only("before").await?;
            assert_eq!(before.as_object().unwrap().len(), 1, "{before}");
            assert_ne!(before["correlation_id"], request["correlation_id"]);
            Ok(())
        })
        .await;
}

/// Places the order of the stream `command`.
#[derive(clap::Parser)]
#[command(name = "orders:place")]
struct PlaceCommand;

#[laravel::console::command]
impl PlaceCommand {
    async fn handle(self, _: &mut Console) -> laravel::Result<()> {
        metadata::add("command", "orders:place");
        place("command").await
    }
}

async fn place_in_a_request() -> laravel::Result<&'static str> {
    metadata::add("user_id", 7);
    stream::<Order>("requests")
        .execute(|_| Ok::<_, OrderError>(vec![OrderPlaced { total: 1 }.into()]))
        .await?;
    Ok("placed")
}

fn with_a_command_and_a_route() -> Application {
    let app: ApplicationBuilder = configure().refresh_database();
    app.with_commands(|commands, _| {
        commands.add::<PlaceCommand>();
    })
    .with_routing(|routing, _| {
        routing.api(|route| {
            route.get("/place", place_in_a_request);
        });
    })
    .create()
}

#[laravel::test(app = with_a_command_and_a_route)]
async fn a_command_and_each_request_have_values_of_their_own(
    app: Application,
) -> laravel::Result<()> {
    app.command("orders:place").await.assert_successful();
    app.get("/api/place").await.assert_ok();
    app.get("/api/place").await.assert_ok();

    let command = only("command").await?;
    assert_eq!(command["command"], "orders:place");
    assert_eq!(command["user_id"], Value::Null);
    let requests = carried("requests").await?;
    let mut ids = BTreeSet::from([command["correlation_id"].to_string()]);
    for request in requests.into_iter().flatten() {
        assert_eq!(
            (&request["user_id"], &request["command"]),
            (&json!(7), &Value::Null)
        );
        ids.insert(request["correlation_id"].to_string());
    }
    assert_eq!(ids.len(), 3, "{ids:?}");
    assert_eq!(held(), None, "the test's own context holds nothing");
    Ok(())
}
