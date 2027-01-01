//! Projectors, on connections of their own whose transactions commit, as in `tests/production.rs`:
//! runs of a projector for a tenant, beside appends and steps of the order. Each test has an
//! application in the `production` environment, on a database of its own. The program has no
//! tenancy package, so work in a tenant has the tenant's streams and order.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::deployment::{
    Deployment, connection_id, driver, lock_waits, settled, signalled, snapshot_isolation,
    tables_locked_by, together,
};
use common::scoped::{position, replay, restart, round, run};
use common::{
    Order, OrderError, OrderEvent, OrderPlaced, OrderShipped, attempts, server_error, sourcery,
};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{Ended, LIMITS, Limits, Ran, Round};
use redhaven_sourcery::{Aggregate, Error, Event, EventSet, Recorded, projector, stream};
use redhaven_tenant_contract::{Current, Id};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// A second aggregate of each tenant, with the events of `Order`.
#[derive(Default)]
struct Cart;

impl Aggregate for Cart {
    const NAME: &'static str = "cart";
    type Event = CartEvent;

    fn apply(&mut self, _: &CartEvent) {}
}

#[derive(Event, Serialize, Deserialize, Debug)]
#[event(name = "cart.placed")]
struct CartPlaced {
    total: u64,
}

#[derive(EventSet, Debug)]
enum CartEvent {
    Placed(CartPlaced),
}

#[derive(EventSet, Debug)]
enum Sales {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
    CartPlaced(CartPlaced),
}

/// Writes a row of `projected` for each event of `order` and of `cart`.
#[projector(name = "sales", clear = clear_sales)]
async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let total = match event {
        Sales::Placed(OrderPlaced { total }) | Sales::CartPlaced(CartPlaced { total }) => total,
        Sales::Shipped(OrderShipped) => 0,
    };
    project("sales", recorded, total).await
}

async fn clear_sales(tenant: &str) -> laravel::Result<()> {
    db::table("projected")
        .filter(col("tenant_id").eq(tenant) & col("projector").eq("sales"))
        .delete()
        .await?;
    Ok(())
}

#[derive(EventSet, Debug)]
enum Shipments {
    Shipped(OrderShipped),
}

/// Writes a row of `projected` for each shipment, and skips each other event.
#[projector(name = "shipments")]
async fn shipments(event: Shipments, recorded: &Recorded) -> laravel::Result<()> {
    let Shipments::Shipped(OrderShipped) = event;
    project("shipments", recorded, 0).await
}

/// The event `order.placed`, read as a struct whose total is text: no payload of `order.placed`
/// deserializes into it.
#[derive(Event, Serialize, Deserialize, Debug)]
#[event(name = "order.placed")]
struct PlacedAsText {
    total: String,
}

#[derive(EventSet, Debug)]
enum Strict {
    Placed(PlacedAsText),
}

#[projector(name = "strict")]
async fn strict(event: Strict, recorded: &Recorded) -> laravel::Result<()> {
    let Strict::Placed(PlacedAsText { total }) = event;
    project("strict", recorded, total.len() as u64).await
}

/// Adds each placed total to the tenant's row of `counters`, which the test inserts.
#[projector(name = "counts")]
async fn counts(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let Sales::Placed(placed) = event else {
        return Ok(());
    };
    gate(&recorded.tenant, recorded.position.unwrap()).await?;
    let total = i64::try_from(placed.total)?;
    db::table("counters")
        .filter(col("tenant_id").eq(recorded.tenant.as_str()))
        .increment("total", total)
        .await?;
    Ok(())
}

/// The handler of `sales`, with a savepoint around the writes of each event.
#[projector(name = "saved")]
async fn saved(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let total = match event {
        Sales::Placed(OrderPlaced { total }) | Sales::CartPlaced(CartPlaced { total }) => total,
        Sales::Shipped(OrderShipped) => 0,
    };
    db::transaction(async |_| project("saved", recorded, total).await).await
}

/// Writes the row of the event of `recorded` in `projected`, then fails when the test fails the
/// event. So a failing event has writes that its round rolls back.
async fn project(projector: &'static str, recorded: &Recorded, total: u64) -> laravel::Result<()> {
    gate(&recorded.tenant, recorded.position.unwrap()).await?;
    db::table("projected")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            projector: projector,
            position: recorded.position,
            aggregate: recorded.aggregate.as_str(),
            stream_id: recorded.stream_id.as_str(),
            version: recorded.version,
            total: i64::try_from(total)?,
            appended_at: recorded.appended_at.as_second(),
            event_id: recorded.id.to_string(),
        })
        .await?;
    fault(projector, recorded)
}

/// The events at which a handler fails: the tenant, the projector, the position, and how many
/// more times it fails there. Each test has tenants of its own.
static FAULTS: Mutex<Vec<(String, &str, i64, u32)>> = Mutex::new(Vec::new());

/// Fails the handler of `projector` at the event at `position` of `tenant`, the next `times`
/// times.
fn fail(tenant: &str, projector: &'static str, position: i64, times: u32) {
    let mut faults = FAULTS.lock().unwrap();
    faults.retain(|(t, p, at, _)| (t.as_str(), *p, *at) != (tenant, projector, position));
    faults.push((tenant.to_owned(), projector, position, times));
}

fn fault(projector: &str, recorded: &Recorded) -> laravel::Result<()> {
    let mut faults = FAULTS.lock().unwrap();
    let found = faults.iter_mut().find(|(tenant, of, at, times)| {
        *tenant == recorded.tenant
            && *of == projector
            && *at == recorded.position.unwrap()
            && *times > 0
    });
    let Some((_, _, _, times)) = found else {
        return Ok(());
    };
    *times -= 1;
    Err(laravel::Error::msg(format!(
        "the test fails `{projector}` at position {}",
        recorded.position.unwrap()
    )))
}

/// A handler held open at an event, inside its round, until the test releases it.
struct Gate {
    entered: Notify,
    release: Notify,
    connection: Mutex<i64>,
}

/// The events at which a handler waits: the tenant and the position.
static GATES: Mutex<Vec<(String, i64, Arc<Gate>)>> = Mutex::new(Vec::new());

/// Holds the handler at the event at `position` of `tenant`, once, before its writes.
async fn gate(tenant: &str, position: i64) -> laravel::Result<()> {
    let gate = {
        let mut gates = GATES.lock().unwrap();
        let at = gates
            .iter()
            .position(|(t, p, _)| t == tenant && *p == position);
        at.map(|at| gates.remove(at).2)
    };
    if let Some(gate) = gate {
        *gate.connection.lock().unwrap() = connection_id().await?;
        gate.entered.notify_one();
        gate.release.notified().await;
    }
    Ok(())
}

/// A run of a projector whose round is held open at an event, after the lock of its checkpoint
/// and the read of its batch.
struct HeldRun {
    task: JoinHandle<laravel::Result<Ran>>,
    gate: Arc<Gate>,
    /// The ID of the connection of the round.
    connection: i64,
}

async fn hold_run(projector: &'static str, tenant: &'static str, position: i64) -> HeldRun {
    let gate = Arc::new(Gate {
        entered: Notify::new(),
        release: Notify::new(),
        connection: Mutex::new(0),
    });
    GATES
        .lock()
        .unwrap()
        .push((tenant.to_owned(), position, Arc::clone(&gate)));
    let mut task = common::spawn(run(projector, tenant, LIMITS));
    signalled(&gate.entered, &mut task).await;
    let connection = *gate.connection.lock().unwrap();

    HeldRun {
        task,
        gate,
        connection,
    }
}

impl HeldRun {
    async fn commit(self) -> laravel::Result<Ran> {
        self.gate.release.notify_one();
        self.task.await?
    }
}

/// The errors that Sourcery reports, as text.
static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The application of `deployment`, which keeps each error that Sourcery reports.
fn app(deployment: &Deployment) -> Application {
    deployment
        .configure()
        .with_errors(|errors, _| {
            errors.report::<Error>(|error| REPORTED.lock().unwrap().push(error.to_string()));
        })
        .create()
}

/// Each error that Sourcery reported for `tenant`.
fn reported(tenant: &str) -> Vec<String> {
    let of = format!("the tenant `{tenant}`");
    let reported = REPORTED.lock().unwrap();
    reported
        .iter()
        .filter(|error| error.contains(&of))
        .cloned()
        .collect()
}

/// The table that the projectors of the tests write, and the counters of `counts`.
async fn create_read_tables() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    connection
        .query(
            "CREATE TABLE projected (tenant_id VARCHAR(63) NOT NULL, \
             projector VARCHAR(128) NOT NULL, position BIGINT NOT NULL, \
             aggregate VARCHAR(128) NOT NULL, stream_id VARCHAR(255) NOT NULL, \
             version BIGINT NOT NULL, total BIGINT NOT NULL, appended_at BIGINT NOT NULL, \
             event_id VARCHAR(36) NOT NULL, PRIMARY KEY (tenant_id, projector, position))",
        )
        .statement()
        .await?;
    connection
        .query(
            "CREATE TABLE counters (tenant_id VARCHAR(63) NOT NULL, total BIGINT NOT NULL, \
             PRIMARY KEY (tenant_id))",
        )
        .statement()
        .await?;
    Ok(())
}

/// Runs `test` on a new database with Sourcery's tables and the read tables.
async fn deployed(name: &'static str, test: impl AsyncFnOnce() -> laravel::Result<()>) {
    let deployment = Deployment::new(name);
    deployment
        .run(app(&deployment), async || {
            create_read_tables().await?;
            test().await
        })
        .await;
}

/// The scope of the work of `tenant`: the tenant, or no tenant for `""`.
fn scope(tenant: &str) -> Current {
    if tenant.is_empty() {
        Current::Outside
    } else {
        Current::Tenant(Id::from(tenant))
    }
}

/// Appends `placed` placed events to the stream `id` of `A` in the tenant `of`, then a shipment
/// when `shipped`.
async fn append<A: Aggregate<Event = OrderEvent>>(
    of: &str,
    id: &str,
    placed: u64,
    shipped: bool,
) -> laravel::Result<()> {
    let events = move |_: &A| -> Result<Vec<OrderEvent>, OrderError> {
        let mut events: Vec<OrderEvent> = (1..=placed)
            .map(|total| OrderPlaced { total }.into())
            .collect();
        if shipped {
            events.push(OrderShipped.into());
        }
        Ok(events)
    };
    let id = id.to_owned();
    let execute = async move { stream::<A>(id).execute(events).await };
    Box::pin(redhaven_tenant_contract::enter(scope(of), execute)).await?;
    Ok(())
}

/// Runs steps of `tenant` until no event of it waits for a position.
async fn drain(tenant: &str) -> laravel::Result<()> {
    let started = Instant::now();
    loop {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the step reached the end of the order of `{tenant}` within 15 seconds"
        );
        match position(tenant, LIMITS).await?.end {
            redhaven_sourcery::__private::End::Done => return Ok(()),
            redhaven_sourcery::__private::End::Limits => {}
            end => panic!("no other transaction runs: {end:?}"),
        }
    }
}

fn ran(events: u64, end: Ended) -> Ran {
    Ran { events, end }
}

/// Limits of `rounds` rounds of `events` events, and of no time: a slow machine runs each round too.
fn limits(events: u64, rounds: u32) -> Limits {
    Limits::of(events, rounds, Duration::MAX).unwrap()
}

/// The position, the aggregate, the stream, and the version of each row of `projected` of
/// `projector` in `tenant`, in the order of the positions.
async fn projected(
    tenant: &str,
    projector: &str,
) -> laravel::Result<Vec<(i64, String, String, i64)>> {
    db::table("projected")
        .select(["position", "aggregate", "stream_id", "version"])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .order_by("position")
        .get()
        .await
}

/// The positions of the rows of `projected` of `projector` in `tenant`.
async fn positions(tenant: &str, projector: &str) -> laravel::Result<Vec<i64>> {
    let rows = projected(tenant, projector).await?;
    Ok(rows.into_iter().map(|(position, ..)| position).collect())
}

fn from_1(last: i64) -> Vec<i64> {
    (1..=last).collect()
}

/// The checkpoint of `projector` for `tenant`, as its row holds it.
#[derive(Debug, PartialEq, db::FromRow)]
struct Checkpoint {
    position: i64,
    attempts: i32,
    last_error: Option<String>,
    next_attempt_at: Option<i64>,
    stopped: bool,
}

impl Checkpoint {
    fn at(position: i64) -> Self {
        Self {
            position,
            attempts: 0,
            last_error: None,
            next_attempt_at: None,
            stopped: false,
        }
    }
}

async fn checkpoint(tenant: &str, projector: &str) -> laravel::Result<Option<Checkpoint>> {
    db::table("sourcery_checkpoints")
        .select([
            "position",
            "attempts",
            "last_error",
            "next_attempt_at",
            "stopped",
        ])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .first()
        .await
}

/// The checkpoint of `projector` for `tenant`, which exists.
async fn checkpoint_of(tenant: &str, projector: &str) -> laravel::Result<Checkpoint> {
    Ok(checkpoint(tenant, projector).await?.expect("a checkpoint"))
}

/// The database's clock, in milliseconds since 1970, as Sourcery reads it.
async fn clock() -> laravel::Result<i64> {
    let sql = match driver() {
        Driver::Postgres => "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)",
        Driver::Sqlite => "SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
        _ => {
            "SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) \
             DIV 1000 AS SIGNED)"
        }
    };
    let now = db::default_connection()?.query(sql).scalar::<i64>().await?;
    Ok(now.unwrap())
}

/// Moves the next attempt of `projector` for `tenant` to the past, as the time of its wait passing
/// does.
async fn time_passes(tenant: &str, projector: &str) -> laravel::Result<()> {
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .update(values! { next_attempt_at: 0_i64 })
        .await?;
    Ok(())
}

/// Runs `work`, and fails the test when a transaction waits for a lock before it ends.
async fn at_once<T>(work: impl Future<Output = laravel::Result<T>>) -> laravel::Result<T> {
    tokio::select! {
        done = work => done,
        waited = lock_waits(1) => panic!("the work waits for a lock: {waited:?}"),
    }
}

#[laravel::test]
async fn each_event_reaches_its_projector_once_in_order_with_where_it_was_recorded() {
    deployed("projector_order", async || {
        append::<Order>("order", "1", 2, true).await?;
        let placed = |_: &Cart| Ok::<_, OrderError>(vec![CartPlaced { total: 1 }.into()]);
        redhaven_tenant_contract::enter(scope("order"), stream::<Cart>("9").execute(placed))
            .await?;
        append::<Order>("order", "2", 1, false).await?;
        append::<Order>("order_2", "1", 1, false).await?;
        drain("order").await?;
        drain("order_2").await?;
        let before = laravel::now().timestamp().as_second();

        assert_eq!(run("sales", "order", LIMITS).await?, ran(5, Ended::Done));
        let row = |position, aggregate: &str, stream: &str, version| {
            (position, aggregate.to_owned(), stream.to_owned(), version)
        };
        assert_eq!(
            projected("order", "sales").await?,
            [
                row(1, "order", "1", 1),
                row(2, "order", "1", 2),
                row(3, "order", "1", 3),
                row(4, "cart", "9", 1),
                row(5, "order", "2", 1),
            ]
        );
        let ids: Vec<String> = db::table("projected")
            .select(["event_id"])
            .filter(col("tenant_id").eq("order"))
            .order_by("position")
            .get()
            .await?;
        let events: Vec<laravel::str::Uuid> = db::table("sourcery_positions")
            .select(["event_id"])
            .filter(col("tenant_id").eq("order"))
            .order_by("position")
            .get()
            .await?;
        let events: Vec<String> = events.iter().map(ToString::to_string).collect();
        assert_eq!(ids, events);
        let appended: Vec<i64> = db::table("projected")
            .select(["appended_at"])
            .filter(col("tenant_id").eq("order"))
            .get()
            .await?;
        assert!(
            appended
                .iter()
                .all(|at| (before - 60..=before).contains(at))
        );
        assert_eq!(checkpoint_of("order", "sales").await?, Checkpoint::at(5));
        assert_eq!(run("sales", "order", LIMITS).await?, ran(0, Ended::Done));
        assert_eq!(positions("order_2", "sales").await?, [] as [i64; 0]);

        append::<Order>("order", "1", 1, false).await?;
        drain("order").await?;
        assert_eq!(run("sales", "order", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(positions("order", "sales").await?, from_1(6));
        assert_eq!(run("sales", "order_2", LIMITS).await?, ran(1, Ended::Done));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_run_creates_the_checkpoint_only_for_a_tenant_with_a_head_and_one_with_no_event_reads_nothing()
 {
    deployed("projector_create", async || {
        assert_eq!(checkpoint("create", "sales").await?, None);
        assert_eq!(
            run("sales", "create", LIMITS).await?,
            ran(0, Ended::NoHead),
            "a tenant without a head has no event in the order, and gets no checkpoint"
        );
        assert_eq!(checkpoint("create", "sales").await?, None);
        append::<Order>("create", "1", 1, false).await?;
        drain("create").await?;
        assert_eq!(run("sales", "create", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(checkpoint_of("create", "sales").await?, Checkpoint::at(1));
        assert_eq!(run("sales", "create", LIMITS).await?, ran(0, Ended::Done));
        assert_eq!(checkpoint("create", "shipments").await?, None);
        assert_eq!(checkpoint("create_2", "sales").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_run_reads_full_rounds_up_to_its_limits_and_says_when_events_can_follow() {
    deployed("projector_limits", async || {
        append::<Order>("limits", "1", 7, false).await?;
        drain("limits").await?;

        assert_eq!(
            run("sales", "limits", limits(2, 2)).await?,
            ran(4, Ended::Limits)
        );
        assert_eq!(checkpoint_of("limits", "sales").await?, Checkpoint::at(4));
        assert_eq!(
            run("sales", "limits", limits(3, 5)).await?,
            ran(3, Ended::Done)
        );
        assert_eq!(positions("limits", "sales").await?, from_1(7));
        let limits = Limits::of(1, 100, Duration::ZERO).unwrap();
        append::<Order>("limits", "1", 2, false).await?;
        drain("limits").await?;
        assert_eq!(run("sales", "limits", limits).await?, ran(1, Ended::Limits));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_event_that_the_projector_doesnt_name_moves_its_checkpoint_without_its_handler() {
    deployed("projector_skip", async || {
        append::<Order>("skip", "1", 2, true).await?;
        append::<Order>("skip", "2", 1, false).await?;
        drain("skip").await?;

        assert_eq!(run("shipments", "skip", LIMITS).await?, ran(4, Ended::Done));
        assert_eq!(positions("skip", "shipments").await?, [3]);
        assert_eq!(checkpoint_of("skip", "shipments").await?, Checkpoint::at(4));
        Ok(())
    })
    .await;
}

/// Sourcery asks a handler for the names of its events with an empty name.
#[laravel::test]
async fn an_event_of_an_empty_name_that_another_writer_wrote_is_one_that_no_projector_names() {
    deployed("projector_empty_name", async || {
        append::<Order>("unnamed", "1", 1, false).await?;
        drain("unnamed").await?;
        db::table("sourcery_events")
            .filter(col("tenant_id").eq("unnamed"))
            .update(values! { event: "" })
            .await?;

        assert_eq!(run("sales", "unnamed", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(positions("unnamed", "sales").await?, [] as [i64; 0]);
        assert_eq!(checkpoint_of("unnamed", "sales").await?, Checkpoint::at(1));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_payload_that_doesnt_deserialize_is_a_failure_of_the_projector_at_its_event() {
    deployed("projector_payload", async || {
        append::<Order>("payload", "1", 0, true).await?;
        append::<Order>("payload", "2", 1, false).await?;
        drain("payload").await?;

        assert_eq!(
            run("strict", "payload", LIMITS).await?,
            ran(1, Ended::Waits)
        );
        let checkpoint = checkpoint_of("payload", "strict").await?;
        assert_eq!((checkpoint.position, checkpoint.attempts), (1, 1));
        let error = checkpoint.last_error.unwrap();
        assert!(
            error.starts_with(
                "the projector `strict` reads the event `order.placed` at position 2, and its \
                 payload of shape 1 doesn't deserialize into the struct of that shape: invalid type: integer `1`"
            ),
            "{error}"
        );
        assert_eq!(positions("payload", "strict").await?, [] as [i64; 0]);
        assert_eq!(
            run("shipments", "payload", LIMITS).await?,
            ran(2, Ended::Done)
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_events_before_a_failing_event_commit_and_its_next_attempt_waits_a_second() {
    deployed("projector_once", async || {
        append::<Order>("once", "1", 5, false).await?;
        drain("once").await?;
        fail("once", "sales", 3, 1);

        let before = clock().await?;
        assert_eq!(run("sales", "once", LIMITS).await?, ran(2, Ended::Waits));
        let after = clock().await?;
        let failed = checkpoint_of("once", "sales").await?;
        assert_eq!(positions("once", "sales").await?, [1, 2]);
        assert_eq!(
            (failed.position, failed.attempts, failed.stopped),
            (2, 1, false)
        );
        assert_eq!(
            failed.last_error.as_deref(),
            Some("the test fails `sales` at position 3")
        );
        let next = failed.next_attempt_at.unwrap();
        assert!(
            (before + 1_000..=after + 1_000).contains(&next),
            "{before} {next}"
        );
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        assert!(
            now.abs_diff(u128::try_from(before)?) < 5_000,
            "{now} {before}"
        );

        assert_eq!(run("sales", "once", LIMITS).await?, ran(0, Ended::Waits));
        assert_eq!(checkpoint_of("once", "sales").await?, failed);
        time_passes("once", "sales").await?;
        assert_eq!(run("sales", "once", LIMITS).await?, ran(3, Ended::Done));
        assert_eq!(positions("once", "sales").await?, from_1(5));
        assert_eq!(checkpoint_of("once", "sales").await?, Checkpoint::at(5));
        Ok(())
    })
    .await;
}

/// The reads of `sourcery_positions` in `sent`, each with its limit alone.
fn limits_of_the_reads(sent: &Mutex<Vec<String>>) -> Vec<String> {
    std::mem::take(&mut *sent.lock().unwrap())
        .iter()
        .filter(|sql| sql.starts_with("select") && sql.contains("sourcery_positions"))
        .map(|sql| sql.rsplit(' ').next().unwrap().to_owned())
        .collect()
}

#[laravel::test]
async fn a_round_reads_the_checkpoint_s_event_and_its_batch_at_once_and_one_that_waits_reads_no_batch()
 {
    deployed("projector_one_read", async || {
        append::<Order>("one_read", "1", 3, false).await?;
        drain("one_read").await?;
        let sent = attempts();
        assert_eq!(
            run("sales", "one_read", limits(2, 1)).await?,
            ran(2, Ended::Limits)
        );
        assert_eq!(limits_of_the_reads(&sent), ["2"]);
        fail("one_read", "sales", 3, 1);
        assert_eq!(
            run("sales", "one_read", LIMITS).await?,
            ran(0, Ended::Waits)
        );
        assert_eq!(limits_of_the_reads(&sent), ["201"]);
        assert_eq!(
            run("sales", "one_read", LIMITS).await?,
            ran(0, Ended::Waits)
        );
        assert_eq!(limits_of_the_reads(&sent), ["1"]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_checkpoint_whose_event_lost_its_row_and_kept_its_position_goes_on_with_the_next_event() {
    deployed("projector_lost_row", async || {
        append::<Order>("lost_row", "1", 4, false).await?;
        drain("lost_row").await?;
        assert_eq!(
            run("sales", "lost_row", limits(2, 1)).await?,
            ran(2, Ended::Limits)
        );
        db::table("sourcery_events")
            .filter(col("tenant_id").eq("lost_row") & col("version").eq(2_i64))
            .delete()
            .await?;

        assert_eq!(
            run("sales", "lost_row", limits(1, 1)).await?,
            ran(1, Ended::Limits)
        );
        assert_eq!(positions("lost_row", "sales").await?, from_1(3));
        assert_eq!(run("sales", "lost_row", LIMITS).await?, ran(1, Ended::Done));
        assert_eq!(reported("lost_row"), [] as [String; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_poison_event_waits_twice_as_long_each_time_then_stops_reported_once_until_restarted() {
    deployed("projector_poison", async || {
        append::<Order>("poison", "1", 3, false).await?;
        append::<Order>("healthy", "1", 3, false).await?;
        drain("poison").await?;
        drain("healthy").await?;
        fail("poison", "sales", 2, u32::MAX);
        assert_eq!(run("sales", "healthy", LIMITS).await?, ran(3, Ended::Done));
        let healthy = checkpoint_of("healthy", "sales").await?;

        let mut waits = Vec::new();
        for attempt in 1..=10_i32 {
            let before = clock().await?;
            let done = run("sales", "poison", LIMITS).await?;
            let after = clock().await?;
            let end = if attempt < 10 {
                Ended::Waits
            } else {
                Ended::Stopped
            };
            assert_eq!(
                done,
                ran(u64::from(attempt == 1), end),
                "attempt {attempt}: {waits:?}"
            );
            let failed = checkpoint_of("poison", "sales").await?;
            assert_eq!((failed.position, failed.attempts), (1, attempt));
            assert_eq!(failed.stopped, attempt == 10);
            let next = failed.next_attempt_at.unwrap();
            let wait = (1_000_i64 << (attempt - 1)).min(300_000);
            waits.push(next - before);
            assert!((before + wait..=after + wait).contains(&next), "{waits:?}");
            time_passes("poison", "sales").await?;
        }
        assert_eq!(checkpoint_of("healthy", "sales").await?, healthy);
        let reports = reported("poison");
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(
            reports[0],
            "the projector `sales` stopped for the tenant `poison` at the event after position 1, \
             after 10 attempts: the test fails `sales` at position 2; fix the handler or the \
             event, then restart the projector for the tenant"
        );

        assert_eq!(
            run("sales", "poison", LIMITS).await?,
            ran(0, Ended::Stopped)
        );
        assert_eq!(reported("poison").len(), 1);
        assert_eq!(positions("poison", "sales").await?, [1]);
        assert_eq!(
            run("shipments", "poison", LIMITS).await?,
            ran(3, Ended::Done)
        );

        fail("healthy", "sales", 4, 1);
        append::<Order>("healthy", "1", 1, false).await?;
        drain("healthy").await?;
        assert_eq!(run("sales", "healthy", LIMITS).await?, ran(0, Ended::Waits));
        let healthy = checkpoint_of("healthy", "sales").await?;
        restart("sales", "poison").await?;
        assert_eq!(checkpoint_of("poison", "sales").await?, Checkpoint::at(1));
        assert_eq!(checkpoint_of("healthy", "sales").await?, healthy);
        assert_eq!(run("sales", "poison", LIMITS).await?, ran(0, Ended::Waits));
        assert_eq!(checkpoint_of("poison", "sales").await?.attempts, 1);
        fail("poison", "sales", 2, 0);
        time_passes("poison", "sales").await?;
        assert_eq!(run("sales", "poison", LIMITS).await?, ran(2, Ended::Done));
        assert_eq!(positions("poison", "sales").await?, from_1(3));
        assert_eq!(reported("poison").len(), 1);

        restart("sales", "nobody").await?;
        assert_eq!(checkpoint("nobody", "sales").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_gap_in_the_order_stops_the_projector_and_is_reported_once() {
    deployed("projector_gap", async || {
        append::<Order>("gap", "1", 3, false).await?;
        drain("gap").await?;
        db::table("sourcery_positions")
            .filter(col("tenant_id").eq("gap") & col("position").eq(2_i64))
            .delete()
            .await?;

        assert_eq!(run("sales", "gap", LIMITS).await?, ran(0, Ended::Stopped));
        let stopped = checkpoint_of("gap", "sales").await?;
        assert_eq!(
            (stopped.position, stopped.attempts, stopped.stopped),
            (0, 1, true)
        );
        assert!(
            stopped
                .last_error
                .unwrap()
                .contains("has no event at position 2")
        );
        assert_eq!(run("sales", "gap", LIMITS).await?, ran(0, Ended::Stopped));
        let reports = reported("gap");
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0].starts_with(
            "the projector `sales` stopped for the tenant `gap` at the event after position 0, \
             after 1 attempts: the order of the tenant `gap` has no event at position 2"
        ));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_checkpoint_whose_event_left_its_position_stops_the_projector_and_is_reported_once() {
    deployed("projector_reused", async || {
        append::<Order>("reused", "1", 2, false).await?;
        append::<Order>("reused_2", "1", 1, false).await?;
        drain("reused").await?;
        drain("reused_2").await?;
        assert_eq!(run("sales", "reused", LIMITS).await?, ran(2, Ended::Done));
        assert_eq!(run("sales", "reused_2", LIMITS).await?, ran(1, Ended::Done));
        for table in ["sourcery_events", "sourcery_positions", "sourcery_heads"] {
            db::table(table)
                .filter(col("tenant_id").eq("reused"))
                .delete()
                .await?;
        }
        append::<Order>("reused", "2", 3, false).await?;
        drain("reused").await?;

        assert_eq!(
            run("sales", "reused", LIMITS).await?,
            ran(0, Ended::Stopped)
        );
        let message = "the checkpoint of the projector `sales` for the tenant `reused` is at \
                       position 2, but the tenant's order holds another event there, or none: a \
                       run raced the delete of a tenant with this ID, or a writer other than \
                       Sourcery changed `sourcery_positions`; give the projector a `clear`, then \
                       run `sourcery:replay sales --tenant=reused`; a reactor never replays, so \
                       give its checkpoint the `position` and the `event_id` of the last event \
                       that it handled, then run `sourcery:restart sales reused`";
        assert_eq!(reported("reused"), [message]);
        let stopped = Checkpoint {
            last_error: Some(message.to_owned()),
            stopped: true,
            ..Checkpoint::at(2)
        };
        assert_eq!(checkpoint_of("reused", "sales").await?, stopped);
        assert_eq!(
            run("sales", "reused", LIMITS).await?,
            ran(0, Ended::Stopped)
        );
        assert_eq!(reported("reused").len(), 1);
        assert_eq!(checkpoint_of("reused_2", "sales").await?, Checkpoint::at(1));
        let streams = async || -> laravel::Result<Vec<String>> {
            let rows = projected("reused", "sales").await?;
            Ok(rows.into_iter().map(|(_, _, stream, _)| stream).collect())
        };
        assert_eq!(streams().await?, ["1", "1"]);

        assert!(replay("sales", "reused").await?);
        assert_eq!(checkpoint_of("reused", "sales").await?, Checkpoint::at(2));
        assert_eq!(run("sales", "reused", LIMITS).await?, ran(3, Ended::Done));
        assert_eq!(positions("reused", "sales").await?, from_1(3));
        assert_eq!(streams().await?, ["2", "2", "2"]);

        db::table("sourcery_positions")
            .filter(col("tenant_id").eq("reused_2") & col("position").eq(1_i64))
            .delete()
            .await?;
        assert_eq!(
            run("sales", "reused_2", LIMITS).await?,
            ran(0, Ended::Stopped)
        );
        let reports = reported("reused_2");
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0].contains("is at position 1, but"), "{reports:?}");
        assert_eq!(checkpoint_of("reused", "sales").await?, Checkpoint::at(3));

        assert!(!replay("sales", "nobody_else").await?);
        assert_eq!(checkpoint("nobody_else", "sales").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_deadlock_a_serialization_failure_and_mariadb_s_1020_end_the_round_as_busy() {
    deployed("projector_busy", async || {
        append::<Order>("busy", "1", 3, false).await?;
        drain("busy").await?;
        let base = common::unique_violation().await;
        let next: Arc<Mutex<Option<laravel::Error>>> = Arc::new(Mutex::new(None));
        db::manager().before_executing({
            let next = Arc::clone(&next);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if !sql.starts_with("insert into projected") {
                    return Ok(());
                }
                next.lock().unwrap().take().map_or(Ok(()), Err)
            }
        });

        for (kind, number) in [
            (ErrorKind::Deadlock, Some(1213)),
            (ErrorKind::Deadlock, None),
            (ErrorKind::SerializationFailure, None),
            (ErrorKind::Other, Some(1020)),
        ] {
            *next.lock().unwrap() = Some(server_error(&base, kind, number));
            assert_eq!(run("sales", "busy", LIMITS).await?, ran(0, Ended::Busy));
            settled("busy").await?;
            assert_eq!(checkpoint_of("busy", "sales").await?, Checkpoint::at(0));
            assert_eq!(positions("busy", "sales").await?, [] as [i64; 0]);
        }

        let lost = server_error(&base, ErrorKind::LostConnection, None);
        *next.lock().unwrap() = Some(lost);
        let error = run("sales", "busy", LIMITS).await.unwrap_err();
        settled("busy").await?;
        assert!(error.downcast_ref::<DatabaseError>().is_some(), "{error}");
        assert_eq!(checkpoint_of("busy", "sales").await?, Checkpoint::at(0));

        let timeout = server_error(&base, ErrorKind::Other, Some(1205));
        *next.lock().unwrap() = Some(timeout);
        assert_eq!(run("sales", "busy", LIMITS).await?, ran(0, Ended::Waits));
        assert_eq!(checkpoint_of("busy", "sales").await?.attempts, 1);
        time_passes("busy", "sales").await?;
        assert_eq!(run("sales", "busy", LIMITS).await?, ran(3, Ended::Done));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_lock_wait_past_the_timeout_counts_on_the_checkpoint_and_never_stops_the_projector() {
    deployed("projector_lock_wait", async || {
        append::<Order>("lock_wait", "1", 3, false).await?;
        drain("lock_wait").await?;
        let base = common::unique_violation().await;
        let timeout = || {
            let mut server = base
                .downcast_ref::<DatabaseError>()
                .and_then(DatabaseError::as_server_error)
                .expect("a database error")
                .clone();
            (server.kind, server.code, server.mysql_errno) = match driver() {
                Driver::Postgres => (ErrorKind::Other, Some("55P03".to_owned()), None),
                Driver::MySql | Driver::MariaDb => {
                    (ErrorKind::Other, Some("HY000".to_owned()), Some(1205))
                }
                Driver::Sqlite => (ErrorKind::Busy, Some("5".to_owned()), None),
            };
            laravel::Error::from(DatabaseError::Database(server))
        };
        let next: Arc<Mutex<Option<laravel::Error>>> = Arc::new(Mutex::new(None));
        db::manager().before_executing({
            let next = Arc::clone(&next);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if !sql.starts_with("insert into projected") {
                    return Ok(());
                }
                next.lock().unwrap().take().map_or(Ok(()), Err)
            }
        });

        for attempt in 1..=12 {
            *next.lock().unwrap() = Some(timeout());
            assert_eq!(
                run("sales", "lock_wait", LIMITS).await?,
                ran(0, Ended::Waits)
            );
            let checkpoint = checkpoint_of("lock_wait", "sales").await?;
            assert_eq!(
                (checkpoint.attempts, checkpoint.stopped),
                (attempt, false),
                "attempt {attempt}: a lock wait counts and never stops the projector"
            );
            time_passes("lock_wait", "sales").await?;
        }
        assert_eq!(
            run("sales", "lock_wait", LIMITS).await?,
            ran(3, Ended::Done)
        );
        assert_eq!(reported("lock_wait"), [] as [String; 0]);
        Ok(())
    })
    .await;
}

/// The SQLSTATE, or SQLite's code, and the error number of MySQL and MariaDB, of an error.
type Failed = (&'static str, Option<u16>);

#[laravel::test]
async fn a_full_disk_or_no_memory_returns_the_error_and_a_cancelled_statement_counts() {
    deployed("projector_environment", async || {
        append::<Order>("environment", "1", 3, false).await?;
        drain("environment").await?;
        let base = common::unique_violation().await;
        let failed = |code: &str, number: Option<u16>| {
            let mut server = base
                .downcast_ref::<DatabaseError>()
                .and_then(DatabaseError::as_server_error)
                .expect("a database error")
                .clone();
            server.kind = ErrorKind::Other;
            server.code = Some(code.to_owned());
            server.mysql_errno = number;
            laravel::Error::from(DatabaseError::Database(server))
        };
        let next: Arc<Mutex<Option<laravel::Error>>> = Arc::new(Mutex::new(None));
        db::manager().before_executing({
            let next = Arc::clone(&next);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if !sql.starts_with("insert into projected") {
                    return Ok(());
                }
                next.lock().unwrap().take().map_or(Ok(()), Err)
            }
        });
        let (environment, counts): (&[Failed], &[Failed]) = match driver() {
            Driver::Postgres => (
                &[("53100", None), ("53200", None), ("58030", None)],
                &[("57014", None)],
            ),
            Driver::MySql => (
                &[
                    ("HY000", Some(1021)),
                    ("HY001", Some(1041)),
                    ("HY000", Some(1114)),
                ],
                &[("70100", Some(1317)), ("HY000", Some(3024))],
            ),
            Driver::MariaDb => (
                &[
                    ("HY000", Some(1021)),
                    ("HY001", Some(1041)),
                    ("HY000", Some(1114)),
                    ("70100", Some(1927)),
                ],
                &[("70100", Some(1317)), ("HY000", Some(1969))],
            ),
            Driver::Sqlite => (&[("13", None), ("266", None), ("7", None)], &[("9", None)]),
        };

        for (code, number) in environment {
            *next.lock().unwrap() = Some(failed(code, *number));
            let error = run("sales", "environment", LIMITS).await.unwrap_err();
            assert!(
                error.downcast_ref::<DatabaseError>().is_some(),
                "{code} {number:?}: {error}"
            );
            assert_eq!(
                checkpoint_of("environment", "sales").await?,
                Checkpoint::at(0),
                "{code} {number:?}"
            );
            assert_eq!(positions("environment", "sales").await?, [] as [i64; 0]);
        }
        for (attempts, (code, number)) in (1..).zip(counts) {
            *next.lock().unwrap() = Some(failed(code, *number));
            assert_eq!(
                run("sales", "environment", LIMITS).await?,
                ran(0, Ended::Waits),
                "{code} {number:?}"
            );
            assert_eq!(
                checkpoint_of("environment", "sales").await?.attempts,
                attempts
            );
            time_passes("environment", "sales").await?;
        }
        assert_eq!(
            run("sales", "environment", LIMITS).await?,
            ran(3, Ended::Done)
        );
        Ok(())
    })
    .await;
}

/// Whether the next event of `killed` kills its own connection.
static KILL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Kills its own connection at the first event after the test sets `KILL`, and returns the error
/// of the kill. Each other event writes its row of `projected`.
#[projector(name = "killed")]
async fn killed(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    if KILL.swap(false, std::sync::atomic::Ordering::SeqCst) {
        let sql = match driver() {
            Driver::Postgres => "SELECT pg_terminate_backend(pg_backend_pid())".to_owned(),
            _ => format!("KILL {}", connection_id().await?),
        };
        db::default_connection()?
            .query(common::sql(sql))
            .statement()
            .await?;
    }
    project("killed", recorded, 0).await
}

#[laravel::test]
async fn a_handler_that_kills_its_own_connection_returns_the_error_and_counts_no_attempt() {
    deployed("projector_killed", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        append::<Order>("killed", "1", 3, false).await?;
        drain("killed").await?;
        KILL.store(true, std::sync::atomic::Ordering::SeqCst);

        let error = run("killed", "killed", LIMITS).await.unwrap_err();
        assert!(error.downcast_ref::<DatabaseError>().is_some(), "{error}");
        settled("killed").await?;
        assert_eq!(checkpoint_of("killed", "killed").await?, Checkpoint::at(0));
        assert_eq!(run("killed", "killed", LIMITS).await?, ran(3, Ended::Done));
        assert_eq!(positions("killed", "killed").await?, from_1(3));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn on_mariadb_a_handler_that_writes_a_row_changed_after_its_snapshot_is_busy_and_retried() {
    deployed("projector_snapshot", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        db::table("counters")
            .insert(values! { tenant_id: "snap", total: 0_i64 })
            .await?;
        append::<Order>("snap", "1", 2, false).await?;
        drain("snap").await?;
        let held = hold_run("counts", "snap", 1).await;
        db::table("counters")
            .filter(col("tenant_id").eq("snap"))
            .update(values! { total: 100_i64 })
            .await?;

        let busy = snapshot_isolation().await?;
        let first = held.commit().await?;
        if busy {
            assert_eq!(first, ran(0, Ended::Busy));
            assert_eq!(checkpoint_of("snap", "counts").await?, Checkpoint::at(0));
            assert_eq!(run("counts", "snap", LIMITS).await?, ran(2, Ended::Done));
        } else {
            assert_eq!(first, ran(2, Ended::Done));
        }
        let total: Option<i64> = db::table("counters")
            .select(["total"])
            .filter(col("tenant_id").eq("snap"))
            .first()
            .await?;
        assert_eq!(total, Some(103));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn two_runs_at_once_one_moves_and_the_other_leaves_at_once_as_held() {
    deployed("projector_two_runs", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        append::<Order>("two_runs", "1", 3, false).await?;
        drain("two_runs").await?;
        let held = hold_run("sales", "two_runs", 2).await;

        assert_eq!(
            at_once(run("sales", "two_runs", LIMITS)).await?,
            ran(0, Ended::Held)
        );
        assert_eq!(
            at_once(run("shipments", "two_runs", LIMITS)).await?,
            ran(3, Ended::Done)
        );
        assert_eq!(held.commit().await?, ran(3, Ended::Done));
        assert_eq!(positions("two_runs", "sales").await?, from_1(3));
        assert_eq!(checkpoint_of("two_runs", "sales").await?, Checkpoint::at(3));
        Ok(())
    })
    .await;
}

/// The tables that the transaction of `connection` locks, and how. The tables of the order hold
/// no lock but the `AccessShareLock` of PostgreSQL's plain reads.
async fn assert_locks_only_its_checkpoint_and_its_writes(connection: i64) -> laravel::Result<()> {
    let locked = tables_locked_by(connection).await?;
    let order = [
        "sourcery_events",
        "sourcery_heads",
        "sourcery_positions",
        "sourcery_unpositioned",
    ];
    for (table, mode) in &locked {
        let read = driver() == Driver::Postgres && mode == "AccessShareLock";
        assert!(
            !order.contains(&table.as_str()) || read,
            "the round locks `{table}`: {locked:?}"
        );
        assert!(
            ["sourcery_checkpoints", "projected"].contains(&table.as_str()) || read,
            "{locked:?}"
        );
    }
    let checkpoint = locked
        .iter()
        .any(|(table, _)| table == "sourcery_checkpoints");
    assert!(checkpoint || driver() == Driver::Sqlite, "{locked:?}");
    Ok(())
}

/// A round of a step of `tenant`, held open after its statements until it is released.
struct HeldStep {
    task: JoinHandle<laravel::Result<Round>>,
    release: Arc<Notify>,
}

async fn hold_step(tenant: &'static str) -> HeldStep {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut task = common::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            db::transaction(async |_| {
                let moved = round(tenant, LIMITS).await?;
                held.notify_one();
                release.notified().await;
                Ok(moved)
            })
            .await
        }
    });
    signalled(&held, &mut task).await;
    HeldStep { task, release }
}

/// An append of `tenant` held open after its statements until it is released.
async fn hold_append(tenant: &'static str) -> HeldStep {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut task = common::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            db::transaction(async |_| {
                append::<Order>(tenant, "open", 1, false).await?;
                held.notify_one();
                release.notified().await;
                Ok(Round::Held)
            })
            .await
        }
    });
    signalled(&held, &mut task).await;
    HeldStep { task, release }
}

impl HeldStep {
    async fn commit(self) -> laravel::Result<Round> {
        self.release.notify_one();
        self.task.await?
    }
}

#[laravel::test]
async fn a_run_locks_no_row_of_the_order_and_waits_for_no_append_or_step_nor_they_for_it() {
    deployed("projector_locks", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        append::<Order>("locks", "1", 3, false).await?;
        drain("locks").await?;
        let held = hold_run("sales", "locks", 2).await;

        assert_locks_only_its_checkpoint_and_its_writes(held.connection).await?;
        at_once(append::<Order>("locks", "1", 1, false)).await?;
        at_once(append::<Order>("locks", "2", 1, false)).await?;
        let step = at_once(position("locks", LIMITS)).await?;
        assert_eq!(step.events, 2);
        assert_eq!(held.commit().await?, ran(3, Ended::Done));

        append::<Order>("locks", "3", 1, false).await?;
        let step = hold_step("locks").await;
        let append = hold_append("locks").await;
        assert_eq!(
            at_once(run("sales", "locks", LIMITS)).await?,
            ran(2, Ended::Done)
        );
        append.commit().await?;
        step.commit().await?;
        drain("locks").await?;
        assert_eq!(run("sales", "locks", LIMITS).await?, ran(2, Ended::Done));
        assert_eq!(positions("locks", "sales").await?, from_1(7));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_first_statement_of_each_transaction_of_a_run_is_the_lock_of_its_checkpoint() {
    deployed("projector_statements", async || {
        append::<Order>("statements", "1", 3, false).await?;
        drain("statements").await?;
        fail("statements", "sales", 3, 1);
        let attempts = common::attempts();

        run("sales", "statements", LIMITS).await?;
        let sent = attempts.lock().unwrap().clone();
        let lock = match driver() {
            Driver::Sqlite => {
                "select position, event_id, attempts, next_attempt_at, stopped, building_since, \
                 revision, failed_revision, \
                 cast((julianday('now') - 2440587.5) * 86400000 as integer) as clock from sourcery_checkpoints where \
                 tenant_id = ? and projector = ? limit 1"
            }
            Driver::Postgres => {
                "select position, event_id, attempts, next_attempt_at, stopped, building_since, \
                 revision, failed_revision, \
                 cast(extract(epoch from clock_timestamp()) * 1000 as bigint) as clock from sourcery_checkpoints \
                 where tenant_id = $1 and projector = $2 limit 1 for update skip locked"
            }
            _ => {
                "select position, event_id, attempts, next_attempt_at, stopped, building_since, \
                 revision, failed_revision, \
                 cast(timestampdiff(microsecond, '1970-01-01 00:00:00', utc_timestamp(6)) div \
                 1000 as signed) as clock from sourcery_checkpoints where tenant_id = ? and \
                 projector = ? limit 1 for update skip locked"
            }
        };
        let normalized: Vec<String> = sent
            .iter()
            .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
            .collect();
        let transactions: Vec<usize> = (0..normalized.len())
            .filter(|at| normalized[*at].starts_with("a transaction of"))
            .collect();
        assert_eq!(
            transactions.len(),
            5,
            "the round that finds no checkpoint, the create of the checkpoint, the round, its \
             cut, the failure: {sent:#?}"
        );
        let head = match driver() {
            Driver::Postgres => "select position from sourcery_heads where tenant_id = $1 limit 1",
            _ => "select position from sourcery_heads where tenant_id = ? limit 1",
        };
        for (n, at) in transactions.into_iter().enumerate() {
            let first = if n == 1 { head } else { lock };
            assert_eq!(
                normalized[at + 1],
                first,
                "the create of the checkpoint reads the head first, and each round locks its \
                 checkpoint first: {sent:#?}"
            );
        }
        assert!(!normalized.iter().any(|sql| sql.contains("nowait")));
        let order_locks = normalized.iter().filter(|sql| {
            sql.contains("for update") && !sql.contains("from sourcery_checkpoints")
        });
        assert_eq!(order_locks.count(), 0, "{sent:#?}");

        attempts.lock().unwrap().clear();
        run("sales", "statements", LIMITS).await?;
        let again = attempts.lock().unwrap().clone();
        assert!(
            !again.iter().any(|sql| sql.contains("exists")),
            "a run whose checkpoint exists reads no `exists` before its round: {again:#?}"
        );
        assert_eq!(
            again
                .iter()
                .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
                .nth(1)
                .as_deref(),
            Some(lock),
            "{again:#?}"
        );
        Ok(())
    })
    .await;
}

/// Whether `sql` is a statement of a run: it names a table of Sourcery other than the lease's. An
/// append checks the lease in the background, so that read can come during a run.
fn of_a_run(sql: &str) -> bool {
    sql.contains("sourcery_") && !sql.contains("sourcery_poller")
}

/// Fails the statement of Sourcery after the next `next` of them, once: the statements of a run.
fn fail_after(next: &Arc<Mutex<Option<usize>>>) {
    let next = Arc::clone(next);
    db::manager().before_executing(move |query| {
        if !of_a_run(&query.sql) {
            return Ok(());
        }
        let mut next = next.lock().unwrap();
        match *next {
            Some(0) => {
                *next = None;
                let start: String = query.sql.chars().take(60).collect();
                Err(laravel::Error::msg(format!("the test fails `{start}`")))
            }
            Some(later) => {
                *next = Some(later - 1);
                Ok(())
            }
            None => Ok(()),
        }
    });
}

#[laravel::test]
async fn a_run_that_fails_at_any_statement_of_sourcery_changes_nothing_it_did_not_commit() {
    deployed("projector_crash", async || {
        append::<Order>("crash", "1", 3, false).await?;
        append::<Order>("crash_2", "1", 3, false).await?;
        drain("crash").await?;
        drain("crash_2").await?;
        let statements = common::statements();
        let begun = Arc::new(Mutex::new(0_usize));
        db::manager().before_starting_transaction({
            let begun = Arc::clone(&begun);
            move |_, _| {
                *begun.lock().unwrap() += 1;
                Ok(())
            }
        });
        fail("crash_2", "sales", 3, 1);
        run("sales", "crash_2", LIMITS).await?;
        let sent = statements.lock().unwrap().split_off(0);
        let count = sent.iter().filter(|sql| of_a_run(sql)).count();
        assert_eq!(
            count, 11,
            "the round that finds no checkpoint, the check, the read of the head and the insert \
             of the checkpoint, 2 rounds, the failure"
        );
        let begins = std::mem::take(&mut *begun.lock().unwrap());
        assert_eq!(
            begins, 5,
            "3 rounds, the create of the checkpoint, and the failure"
        );

        let next = Arc::new(Mutex::new(None));
        fail_after(&next);
        let next_begin = Arc::new(Mutex::new(None));
        fail_begin_after(&next_begin);
        let failures = (0..count)
            .map(|statement| (Some(statement), None))
            .chain((0..begins).map(|begin| (None, Some(begin))));
        for (statement, begin) in failures {
            for table in ["sourcery_checkpoints", "projected"] {
                db::table(table)
                    .filter(col("tenant_id").eq("crash"))
                    .delete()
                    .await?;
            }
            fail("crash", "sales", 3, 1);
            *next.lock().unwrap() = statement;
            *next_begin.lock().unwrap() = begin;
            let done = run("sales", "crash", LIMITS).await;
            let at = format!("statement {statement:?}, begin {begin:?}: {done:?}");
            assert_eq!(*next.lock().unwrap(), None, "{at}");
            assert_eq!(*next_begin.lock().unwrap(), None, "{at}");
            if let Err(error) = &done {
                assert!(error.to_string().starts_with("the test fails"), "{at}");
            }
            let passed = checkpoint("crash", "sales")
                .await?
                .map_or(0, |checkpoint| checkpoint.position);
            assert_eq!(
                positions("crash", "sales").await?,
                from_1(passed),
                "{at}: each row that the run committed has its checkpoint, and no other"
            );
            fail("crash", "sales", 3, 0);
            time_passes("crash", "sales").await?;
            let done = run("sales", "crash", LIMITS).await?;
            assert_eq!(done.end, Ended::Done, "{at}");
            assert_eq!(positions("crash", "sales").await?, from_1(3));
            let finished = checkpoint_of("crash", "sales").await?;
            assert_eq!(
                (finished.position, finished.attempts, finished.stopped),
                (3, 0, false),
                "{at}"
            );
        }
        Ok(())
    })
    .await;
}

/// How the move of a checkpoint fails in `a_failure_of_no_event_...`: not at all, once, or each
/// time.
#[derive(Clone, Copy, PartialEq)]
enum Moves {
    Pass,
    FailOnce,
    Fail,
}

#[laravel::test]
async fn a_failure_of_no_event_is_found_one_event_at_a_time_up_to_the_limits_and_counts_once() {
    deployed("projector_one_at_a_time", async || {
        let tenant = "one_at_a_time";
        append::<Order>(tenant, "1", 6, false).await?;
        drain(tenant).await?;
        let moves = Arc::new(Mutex::new(Moves::FailOnce));
        db::manager().before_executing({
            let moves = Arc::clone(&moves);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                let mut moves = moves.lock().unwrap();
                if !sql.starts_with("update sourcery_checkpoints set position")
                    || *moves == Moves::Pass
                {
                    return Ok(());
                }
                if *moves == Moves::FailOnce {
                    *moves = Moves::Pass;
                }
                Err(laravel::Error::msg(
                    "the test fails the move of the checkpoint",
                ))
            }
        });
        let begun = Arc::new(Mutex::new(0_usize));
        db::manager().before_starting_transaction({
            let begun = Arc::clone(&begun);
            move |_, _| {
                *begun.lock().unwrap() += 1;
                Ok(())
            }
        });

        assert_eq!(
            run("sales", tenant, limits(2, 1)).await?,
            ran(2, Ended::Limits),
            "the failure belonged to no event, and the rounds of one event stop at the limits"
        );
        assert!(*moves.lock().unwrap() == Moves::Pass);
        assert_eq!(checkpoint_of(tenant, "sales").await?, Checkpoint::at(2));
        assert_eq!(positions(tenant, "sales").await?, from_1(2));

        fail(tenant, "sales", 3, 1);
        *begun.lock().unwrap() = 0;
        assert_eq!(
            run("sales", tenant, limits(2, 1)).await?,
            ran(0, Ended::Waits)
        );
        assert_eq!(
            *begun.lock().unwrap(),
            2,
            "a failure at the first event of the round: the round, then the failure"
        );
        assert_eq!(checkpoint_of(tenant, "sales").await?.attempts, 1);
        time_passes(tenant, "sales").await?;

        *moves.lock().unwrap() = Moves::Fail;
        assert_eq!(
            run("sales", tenant, limits(2, 1)).await?,
            ran(0, Ended::Waits),
            "the round of the first event alone fails too, so the failure is that event's"
        );
        let failed = checkpoint_of(tenant, "sales").await?;
        assert_eq!((failed.position, failed.attempts), (2, 2));
        let last_error = failed.last_error.unwrap_or_default();
        assert!(
            last_error.contains("the test fails the move"),
            "{last_error}"
        );

        *moves.lock().unwrap() = Moves::Pass;
        time_passes(tenant, "sales").await?;
        assert_eq!(run("sales", tenant, LIMITS).await?, ran(4, Ended::Done));
        assert_eq!(positions(tenant, "sales").await?, from_1(6));
        Ok(())
    })
    .await;
}

/// Fails the start of the transaction after `next` more starts, once.
fn fail_begin_after(next: &Arc<Mutex<Option<usize>>>) {
    let next = Arc::clone(next);
    db::manager().before_starting_transaction(move |_, _| {
        let mut next = next.lock().unwrap();
        match *next {
            Some(0) => {
                *next = None;
                Err(laravel::Error::msg(
                    "the test fails the start of a transaction",
                ))
            }
            Some(later) => {
                *next = Some(later - 1);
                Ok(())
            }
            None => Ok(()),
        }
    });
}

#[laravel::test]
async fn a_run_or_a_restart_inside_a_transaction_or_of_an_unknown_projector_is_an_error_before_sql()
{
    deployed("projector_refused", async || {
        let statements = common::statements();
        let inside = db::transaction(async |_| run("sales", "refused", LIMITS).await).await;
        assert!(matches!(
            sourcery(&inside.unwrap_err()),
            Error::ProjectorInTransaction
        ));
        let inside = db::transaction(async |_| restart("sales", "refused").await).await;
        assert!(matches!(
            sourcery(&inside.unwrap_err()),
            Error::ProjectorInTransaction
        ));
        let unknown = run("nobody", "refused", LIMITS).await.unwrap_err();
        assert_eq!(
            unknown.to_string(),
            "no projector and no reactor of the program has the stored name `nobody`; add \
             `#[projector(name = \"nobody\")]` or `#[reactor(name = \"nobody\")]` to an `async fn` of a crate that the program uses"
        );
        assert!(restart("nobody", "refused").await.is_err());
        let statements = statements.lock().unwrap();
        let sourcery = statements.iter().filter(|sql| of_a_run(sql));
        assert_eq!(sourcery.count(), 0, "{statements:?}");
        Ok(())
    })
    .await;
}

/// Appends, steps, and runs of two projectors at once, for `seconds` seconds, in two tenants.
/// Then each event reached each projector once, in the order of the positions.
#[laravel::test]
async fn runs_steps_and_appends_at_once_for_seconds_give_each_event_to_each_projector_once() {
    deployed("projector_load", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        let until = Instant::now() + Duration::from_secs(4);
        let mut work: Vec<std::pin::Pin<Box<dyn Future<Output = laravel::Result<u64>> + Send>>> =
            Vec::new();
        for tenant in ["load", "load_2"] {
            for writer in 0..3 {
                work.push(Box::pin(async move {
                    let mut appended = 0;
                    while Instant::now() < until {
                        let id = format!("{writer}-{}", appended % 4);
                        append::<Order>(tenant, &id, 2, false).await?;
                        appended += 2;
                    }
                    Ok(appended)
                }));
            }
            work.push(Box::pin(async move {
                while Instant::now() < until {
                    position(tenant, LIMITS).await?;
                }
                Ok(0)
            }));
            for projector in ["sales", "sales", "shipments"] {
                work.push(Box::pin(async move {
                    let mut runs = 0;
                    while Instant::now() < until {
                        let done = run(projector, tenant, limits(7, 3)).await?;
                        assert!(
                            matches!(
                                done.end,
                                Ended::Done
                                    | Ended::Limits
                                    | Ended::Held
                                    | Ended::Busy
                                    | Ended::NoHead
                            ),
                            "{done:?}: before the first step of the tenant, it has no head"
                        );
                        runs += 1;
                    }
                    assert!(runs > 0);
                    Ok(0)
                }));
            }
        }
        let done = together(work).await;
        let appended: u64 = done.into_iter().map(Result::unwrap).sum();
        assert!(appended > 0);
        for tenant in ["load", "load_2"] {
            drain(tenant).await?;
            while run("sales", tenant, LIMITS).await?.end != Ended::Done {}
            let events: u64 = db::table("sourcery_events")
                .filter(col("tenant_id").eq(tenant))
                .count()
                .await?;
            assert_eq!(
                positions(tenant, "sales").await?,
                from_1(i64::try_from(events)?)
            );
            let checkpoint = checkpoint_of(tenant, "sales").await?;
            assert_eq!(checkpoint, Checkpoint::at(i64::try_from(events)?));
        }
        Ok(())
    })
    .await;
}

/// Prints what a run of 200 events costs with no savepoint, and with a savepoint around the
/// writes of each event. `cargo test --test projector -- --ignored --nocapture` runs it.
#[laravel::test]
#[ignore = "a measurement, not a check"]
async fn the_cost_of_a_savepoint_around_the_writes_of_each_event() {
    deployed("projector_cost", async || {
        for stream in 0..20 {
            append::<Order>("cost", &stream.to_string(), 10, false).await?;
        }
        drain("cost").await?;
        let mut costs = Vec::new();
        for projector in ["sales", "saved", "sales", "saved"] {
            db::table("sourcery_checkpoints").delete().await?;
            db::table("projected").delete().await?;
            let started = Instant::now();
            let limits = limits(LIMITS.events(), 2);
            assert_eq!(run(projector, "cost", limits).await?, ran(200, Ended::Done));
            costs.push((projector, started.elapsed()));
        }
        println!("{:?}: {costs:?}", driver());
        Ok(())
    })
    .await;
}

/// Runs `sales` for `tenant` while another run of it waits between its transactions: the
/// `between`-th transaction of this thread waits until a run on another thread, with an
/// application of its own, ends.
async fn run_with_another_between(
    deployment: &'static Deployment,
    tenant: &'static str,
    between: usize,
) -> laravel::Result<Ran> {
    let started = Arc::new(Mutex::new(0));
    let thread = std::thread::current().id();
    db::manager().before_starting_transaction(move |_, _| {
        if std::thread::current().id() != thread {
            return Ok(());
        }
        let mut started = started.lock().unwrap();
        *started += 1;
        if *started == between {
            run_to_the_end_elsewhere(deployment, tenant);
        }
        Ok(())
    });
    run("sales", tenant, LIMITS).await
}

/// Runs `sales` for `tenant` to its end on a thread of its own, with an application of its own.
fn run_to_the_end_elsewhere(deployment: &'static Deployment, tenant: &'static str) {
    let other = common::thread(move || {
        laravel::testing::__run(async move {
            let other = app(deployment);
            other
                .scope(async || run("sales", tenant, LIMITS).await)
                .await
        })
    });
    let ran = other.join().unwrap().unwrap();
    assert_eq!(ran.end, Ended::Done, "{ran:?}");
}

#[laravel::test]
async fn a_first_run_whose_checkpoint_another_run_creates_at_the_same_moment_goes_on() {
    static DEPLOYMENT: std::sync::LazyLock<Deployment> =
        std::sync::LazyLock::new(|| Deployment::new("projector_created"));
    let deployment: &'static Deployment = &DEPLOYMENT;
    deployment
        .run(app(deployment), async || {
            create_read_tables().await?;
            append::<Order>("created", "1", 3, false).await?;
            drain("created").await?;
            let thread = std::thread::current().id();
            let checked = Arc::new(Mutex::new(false));
            let raced = Arc::new(Mutex::new(false));
            db::manager().before_executing({
                let checked = Arc::clone(&checked);
                move |query| {
                    let sql = query.sql.to_lowercase();
                    if sql.starts_with("select exists") && sql.contains("sourcery_checkpoints") {
                        *checked.lock().unwrap() = std::thread::current().id() == thread;
                    }
                    Ok(())
                }
            });
            db::manager().before_starting_transaction({
                let raced = Arc::clone(&raced);
                move |_, _| {
                    let mut raced = raced.lock().unwrap();
                    if *checked.lock().unwrap() && !*raced && std::thread::current().id() == thread
                    {
                        *raced = true;
                        run_to_the_end_elsewhere(deployment, "created");
                    }
                    Ok(())
                }
            });

            assert_eq!(run("sales", "created", LIMITS).await?, ran(0, Ended::Done));
            assert!(*raced.lock().unwrap());
            assert_eq!(checkpoint_of("created", "sales").await?, Checkpoint::at(3));
            assert_eq!(positions("created", "sales").await?, from_1(3));
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_failure_whose_checkpoint_another_run_moved_since_is_never_recorded() {
    static DEPLOYMENT: std::sync::LazyLock<Deployment> =
        std::sync::LazyLock::new(|| Deployment::new("projector_moved"));
    let deployment: &'static Deployment = &DEPLOYMENT;
    deployment
        .run(app(deployment), async || {
            create_read_tables().await?;
            let cases = [
                ("moved_before_the_record", 1, 4, 0),
                ("moved_before_the_cut", 3, 4, 0),
                ("moved_after_the_cut", 3, 5, 2),
            ];
            for (tenant, at, between, cut) in cases {
                append::<Order>(tenant, "1", 4, false).await?;
                drain(tenant).await?;
                fail(tenant, "sales", at, 1);

                let done = run_with_another_between(deployment, tenant, between).await?;

                assert_eq!(done, ran(cut, Ended::Held), "{tenant}");
                assert_eq!(checkpoint_of(tenant, "sales").await?, Checkpoint::at(4));
                assert_eq!(positions(tenant, "sales").await?, from_1(4));
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_run_works_for_the_tenant_of_its_scope_and_for_no_tenant_outside_one() {
    deployed("projector_scope", async || {
        append::<Order>("alpha", "1", 2, false).await?;
        append::<Order>("beta", "1", 1, false).await?;
        append::<Order>("", "1", 1, false).await?;
        drain("alpha").await?;
        drain("beta").await?;
        drain("").await?;

        let in_beta = run("sales", "beta", LIMITS).await?;
        assert_eq!(in_beta, ran(1, Ended::Done));
        assert_eq!(checkpoint("alpha", "sales").await?, None);
        assert_eq!(positions("beta", "sales").await?, [1]);

        let outside = common::bounded(
            "the run of `sales` outside a tenant",
            "a round of the projector loops",
            redhaven_sourcery::__private::run("sales", LIMITS),
        )
        .await?;
        assert_eq!(outside, ran(1, Ended::Done));
        assert_eq!(positions("", "sales").await?, [1]);
        assert_eq!(checkpoint("alpha", "sales").await?, None);
        Ok(())
    })
    .await;
}

/// Reads the tenant's ID from `counters` as a number, which its text never decodes into.
#[projector(name = "decodes")]
async fn decodes(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let _: Option<i64> = db::table("counters")
        .select(["tenant_id"])
        .filter(col("tenant_id").eq(recorded.tenant.as_str()))
        .first()
        .await?;
    Ok(())
}

/// Inserts the tenant's row of `counters` twice, and ignores the error of the second insert.
#[projector(name = "swallows")]
async fn swallows(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let row = || values! { tenant_id: recorded.tenant.as_str(), total: recorded.position.unwrap() };
    let _ = db::table("counters").insert(row()).await;
    let _ = db::table("counters").insert(row()).await;
    Ok(())
}

/// Inserts a row for the event into `checked`, whose key the database checks at the commit: on
/// PostgreSQL a unique key of the parity of the position, which the second event of one parity
/// breaks, and on SQLite a foreign key to `allowed`, which holds no row for position 3.
#[projector(name = "deferred")]
async fn deferred(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let k = match driver() {
        Driver::Postgres => recorded.position.unwrap() % 2,
        _ => recorded.position.unwrap(),
    };
    db::table("checked").insert(values! { k: k }).await?;
    Ok(())
}

/// Writes the row of the event in `projected`, then panics at position 2. So the panicking event
/// has a write that its round rolls back.
#[projector(name = "panics")]
async fn panics(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    project("panics", recorded, 0).await?;
    assert_ne!(
        recorded.position.unwrap(),
        2,
        "the handler panics at position 2"
    );
    Ok(())
}

/// Runs `projector` for `tenant` 10 times, with its waits passed, and checks that it stops at the
/// 10th, at the checkpoint `at`, with an error that holds `error`, reported once.
async fn stops_after_10_attempts(
    projector: &'static str,
    tenant: &str,
    at: i64,
    error: &str,
) -> laravel::Result<()> {
    for attempt in 1..=10 {
        let done = run(projector, tenant, LIMITS).await?;
        let end = if attempt < 10 {
            Ended::Waits
        } else {
            Ended::Stopped
        };
        assert_eq!(done.end, end, "`{projector}`, attempt {attempt}: {done:?}");
        time_passes(tenant, projector).await?;
    }
    let stopped = checkpoint_of(tenant, projector).await?;
    assert_eq!(
        (stopped.position, stopped.attempts, stopped.stopped),
        (at, 10, true),
        "`{projector}`: {stopped:?}"
    );
    let last_error = stopped.last_error.unwrap_or_default();
    assert!(last_error.contains(error), "`{projector}`: {last_error}");
    let reports = reported(tenant);
    assert_eq!(reports.len(), 1, "`{projector}`: {reports:?}");
    assert!(reports[0].contains(error), "`{projector}`: {reports:?}");
    assert_eq!(run(projector, tenant, LIMITS).await?.end, Ended::Stopped);
    Ok(())
}

#[laravel::test]
async fn a_handler_whose_own_query_fails_to_decode_stops_after_10_attempts() {
    deployed("projector_decodes", async || {
        append::<Order>("decodes", "1", 2, false).await?;
        drain("decodes").await?;
        db::table("counters")
            .insert(values! { tenant_id: "decodes", total: 0_i64 })
            .await?;
        stops_after_10_attempts("decodes", "decodes", 0, "decoding column").await
    })
    .await;
}

#[laravel::test]
async fn an_event_of_a_newer_shape_never_stops_its_projector_and_another_projector_passes_it() {
    deployed("projector_newer_shape", async || {
        append::<Order>("newer_shape", "1", 3, false).await?;
        drain("newer_shape").await?;
        db::table("sourcery_events")
            .filter(col("version").eq(2_i64))
            .update(values! { shape: 2_i32, payload: serde_json::json!({ "sum": 2 }) })
            .await?;

        for attempt in 1..=12 {
            let events = u64::from(attempt == 1);
            assert_eq!(
                run("sales", "newer_shape", LIMITS).await?,
                ran(events, Ended::Waits)
            );
            let checkpoint = checkpoint_of("newer_shape", "sales").await?;
            assert_eq!(
                (checkpoint.position, checkpoint.attempts, checkpoint.stopped),
                (1, attempt, false),
                "a newer shape counts and never stops the projector"
            );
            assert!(checkpoint.next_attempt_at.is_some());
            let error = checkpoint.last_error.unwrap();
            assert!(
                error.starts_with("an event `order.placed` of `order` has the shape 2"),
                "{error}"
            );
            time_passes("newer_shape", "sales").await?;
        }
        assert_eq!(
            run("shipments", "newer_shape", LIMITS).await?,
            ran(3, Ended::Done)
        );
        assert_eq!(reported("newer_shape"), [] as [String; 0]);

        db::table("sourcery_events")
            .filter(col("version").eq(2_i64))
            .update(values! { shape: 1_i32, payload: serde_json::json!({ "total": 2 }) })
            .await?;
        assert_eq!(
            run("sales", "newer_shape", LIMITS).await?,
            ran(2, Ended::Done)
        );
        assert_eq!(positions("newer_shape", "sales").await?, from_1(3));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_handler_that_panics_stops_after_10_attempts_and_only_the_events_before_it_commit() {
    deployed("projector_panics", async || {
        append::<Order>("panics", "1", 3, false).await?;
        drain("panics").await?;
        stops_after_10_attempts("panics", "panics", 1, "the handler panics at position 2").await?;
        assert_eq!(
            positions("panics", "panics").await?,
            [1],
            "the round rolled back the write of the event that panicked"
        );
        let report = &reported("panics")[0];
        assert!(
            report.contains("panicked at the event `order.placed` at position 2"),
            "{report}"
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_handler_that_ignores_a_failed_statement_on_postgresql_stops_after_10_attempts() {
    deployed("projector_swallows", async || {
        if driver() != Driver::Postgres {
            return Ok(());
        }
        append::<Order>("swallows", "1", 2, false).await?;
        drain("swallows").await?;
        stops_after_10_attempts("swallows", "swallows", 0, "rejects further statements").await
    })
    .await;
}

#[laravel::test]
async fn a_key_that_fails_at_the_commit_stops_the_projector_at_its_event_on_postgresql_and_sqlite()
{
    deployed("projector_deferred", async || {
        let connection = db::default_connection()?;
        let failure = match driver() {
            Driver::Postgres => {
                connection
                    .query(
                        "CREATE TABLE checked (k BIGINT NOT NULL, CONSTRAINT checked_at_commit \
                         UNIQUE (k) DEFERRABLE INITIALLY DEFERRED)",
                    )
                    .statement()
                    .await?;
                "checked_at_commit"
            }
            Driver::Sqlite => {
                connection
                    .query("CREATE TABLE allowed (k BIGINT PRIMARY KEY)")
                    .statement()
                    .await?;
                connection
                    .query(
                        "CREATE TABLE checked (k BIGINT NOT NULL REFERENCES allowed (k) \
                         DEFERRABLE INITIALLY DEFERRED)",
                    )
                    .statement()
                    .await?;
                for k in [1_i64, 2, 4] {
                    db::table("allowed").insert(values! { k: k }).await?;
                }
                "FOREIGN KEY"
            }
            Driver::MySql | Driver::MariaDb => return Ok(()),
        };
        append::<Order>("deferred", "1", 4, false).await?;
        drain("deferred").await?;
        stops_after_10_attempts("deferred", "deferred", 2, failure).await?;
        let checked: Vec<(i64,)> = db::table("checked")
            .select(["k"])
            .order_by("k")
            .get()
            .await?;
        let committed = if driver() == Driver::Postgres {
            [(0,), (1,)]
        } else {
            [(1,), (2,)]
        };
        assert_eq!(
            checked, committed,
            "the events before the failing one committed"
        );
        Ok(())
    })
    .await;
}

/// The tenants whose next event of `committed` fails the work after the commit of its round.
static AFTER_COMMIT: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Writes the row of each event in `projected`. At the first event of a tenant of
/// `AFTER_COMMIT`, it adds work after the commit of its round, which fails. So the round commits,
/// and its transaction returns an error, as a commit that the database made and then failed.
#[projector(name = "committed")]
async fn committed(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let fails = {
        let mut tenants = AFTER_COMMIT.lock().unwrap();
        let before = tenants.len();
        tenants.retain(|tenant| *tenant != recorded.tenant);
        tenants.len() < before
    };
    if fails {
        db::after_commit(|| async { Err(laravel::Error::msg("the test fails after the commit")) })
            .await?;
    }
    project("committed", recorded, 0).await
}

#[laravel::test]
async fn a_round_that_committed_and_returned_an_error_ends_as_held_and_is_reported_once() {
    deployed("projector_committed", async || {
        for (tenant, limits) in [("committed", LIMITS), ("committed_1", limits(1, 10))] {
            append::<Order>(tenant, "1", 3, false).await?;
            drain(tenant).await?;
            AFTER_COMMIT.lock().unwrap().push(tenant.to_owned());

            let done = run("committed", tenant, limits).await?;
            assert_eq!(done.end, Ended::Held, "{tenant}: {done:?}");
            let at = if tenant == "committed" { 3 } else { 1 };
            assert_eq!(
                checkpoint_of(tenant, "committed").await?,
                Checkpoint::at(at),
                "{tenant}"
            );
            let reports = reported(tenant);
            assert_eq!(reports.len(), 1, "{tenant}: {reports:?}");
            assert!(
                reports[0].starts_with(&format!(
                    "the round of the projector `committed` for the tenant `{tenant}` after \
                     position 0 failed after its handler ran on each event: "
                )),
                "{reports:?}"
            );
            assert!(reports[0].contains("after-commit"), "{reports:?}");

            assert_eq!(run("committed", tenant, LIMITS).await?.end, Ended::Done);
            assert_eq!(positions(tenant, "committed").await?, from_1(3));
            assert_eq!(reported(tenant).len(), 1, "{tenant}");
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_deadlock_at_the_insert_of_a_checkpoint_ends_the_run_as_busy() {
    deployed("projector_create_deadlock", async || {
        append::<Order>("created_busy", "1", 2, false).await?;
        drain("created_busy").await?;
        let base = common::unique_violation().await;
        let deadlock = Mutex::new(Some(server_error(&base, ErrorKind::Deadlock, Some(1213))));
        db::manager().before_executing(move |query| {
            let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
            if !sql.starts_with("insert into sourcery_checkpoints") {
                return Ok(());
            }
            deadlock.lock().unwrap().take().map_or(Ok(()), Err)
        });

        assert_eq!(
            run("sales", "created_busy", LIMITS).await?,
            ran(0, Ended::Busy)
        );
        assert_eq!(checkpoint("created_busy", "sales").await?, None);
        assert_eq!(
            run("sales", "created_busy", LIMITS).await?,
            ran(2, Ended::Done)
        );
        assert_eq!(positions("created_busy", "sales").await?, from_1(2));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_event_that_another_writer_gave_to_another_aggregate_stops_the_projector_at_once() {
    deployed("projector_foreign", async || {
        append::<Order>("foreign", "1", 3, false).await?;
        drain("foreign").await?;
        let (event,): (laravel::str::Uuid,) = db::table("sourcery_positions")
            .select(["event_id"])
            .filter(col("tenant_id").eq("foreign") & col("position").eq(2_i64))
            .first()
            .await?
            .expect("the event at position 2");
        db::table("sourcery_events")
            .filter(col("id").eq(event))
            .update(values! { aggregate: "customer" })
            .await?;

        assert_eq!(
            run("sales", "foreign", LIMITS).await?,
            ran(1, Ended::Stopped)
        );
        let stopped = checkpoint_of("foreign", "sales").await?;
        assert_eq!(
            (stopped.position, stopped.attempts, stopped.stopped),
            (1, 1, true)
        );
        let last_error = stopped.last_error.unwrap_or_default();
        assert!(
            last_error.contains("a writer other than Sourcery wrote it"),
            "{last_error}"
        );
        assert_eq!(positions("foreign", "sales").await?, [1]);
        assert_eq!(
            run("sales", "foreign", LIMITS).await?,
            ran(0, Ended::Stopped)
        );
        let reports = reported("foreign");
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(
            reports[0].contains(
                "reads the event `order.placed` of the aggregate `customer` at position 2"
            ),
            "{reports:?}"
        );
        Ok(())
    })
    .await;
}

/// The handlers of `crossed` that wait for each other once their first row is locked: 2 at first,
/// then none.
static CROSSING: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
static CROSSED: std::sync::LazyLock<tokio::sync::Barrier> =
    std::sync::LazyLock::new(|| tokio::sync::Barrier::new(2));

/// Adds 1 to the rows `a` and `b` of `crossed`: `a` first in the tenant `left`, `b` first in any
/// other. The first two handlers wait for each other between the two rows, so their rounds
/// deadlock.
#[projector(name = "crossed")]
async fn crossed(_: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let keys = if recorded.tenant == "left" {
        ["a", "b"]
    } else {
        ["b", "a"]
    };
    for (i, key) in keys.into_iter().enumerate() {
        if i == 1 && CROSSING.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
            CROSSED.wait().await;
        }
        db::table("crossed")
            .filter(col("k").eq(key))
            .increment("n", 1)
            .await?;
    }
    Ok(())
}

#[laravel::test]
async fn a_deadlock_between_two_rounds_ends_one_run_as_busy_and_counts_no_attempt() {
    deployed("projector_real_deadlock", async || {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        db::default_connection()?
            .query("CREATE TABLE crossed (k VARCHAR(8) NOT NULL PRIMARY KEY, n BIGINT NOT NULL)")
            .statement()
            .await?;
        for k in ["a", "b"] {
            db::table("crossed")
                .insert(values! { k: k, n: 0_i64 })
                .await?;
        }
        for tenant in ["left", "right"] {
            append::<Order>(tenant, "1", 1, false).await?;
            drain(tenant).await?;
        }

        let ends = together(
            ["left", "right"].map(|tenant| async move { run("crossed", tenant, LIMITS).await }),
        )
        .await;
        let ends: Vec<Ran> = ends.into_iter().collect::<laravel::Result<_>>()?;
        let busy: Vec<&str> = ["left", "right"]
            .into_iter()
            .zip(&ends)
            .filter(|(_, ran)| ran.end == Ended::Busy)
            .map(|(tenant, _)| tenant)
            .collect();
        for end in &ends {
            assert!(
                *end == ran(0, Ended::Busy) || *end == ran(1, Ended::Done),
                "{ends:?}"
            );
        }
        if snapshot_isolation().await? {
            assert!(
                !busy.is_empty(),
                "on MariaDB with `innodb_snapshot_isolation`, a round that meets the other's lock \
                 gets error 1020 at once, and its run ends as busy: {ends:?}"
            );
        } else {
            assert_eq!(
                busy.len(),
                1,
                "the database ends one round of a deadlock, and the run of that round ends as \
                 busy: {ends:?}"
            );
        }
        for victim in busy {
            let checkpoint = checkpoint_of(victim, "crossed").await?;
            assert_eq!(
                (
                    checkpoint.position,
                    checkpoint.attempts,
                    checkpoint.last_error
                ),
                (0, 0, None),
                "a deadlock is the environment's, and counts no attempt",
            );
            assert_eq!(run("crossed", victim, LIMITS).await?, ran(1, Ended::Done));
        }
        let rows: Vec<(String, i64)> = db::table("crossed")
            .select(["k", "n"])
            .order_by("k")
            .get()
            .await?;
        assert_eq!(rows, [("a".to_owned(), 2), ("b".to_owned(), 2)]);
        Ok(())
    })
    .await;
}
