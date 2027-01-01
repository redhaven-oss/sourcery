#![allow(
    dead_code,
    unused_imports,
    reason = "each test file uses a part of this module"
)]

use std::fmt::Display;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, DatabaseError, ErrorKind, col, values};
use laravel::errors::Status;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_sourcery::{Aggregate, Event, EventSet};
use serde::{Deserialize, Serialize};

pub mod deployment;

laravel::db::migrations!(pub fn migrations = "tests/migrations");

/// An application with one database, which has Sourcery's table.
pub fn create() -> Application {
    configure().refresh_database().create()
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(redhaven_sourcery::SourceryServiceProvider);
        })
        .with_migrations(migrations())
        .with_config(|config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", database());
        })
}

/// The database of the application. `SOURCERY_TEST_DATABASE` holds the URL of a PostgreSQL, MySQL,
/// or MariaDB database. Without it, the connection gets a new, empty SQLite database.
pub fn database() -> ConnectionConfig {
    match std::env::var("SOURCERY_TEST_DATABASE") {
        Ok(url) if url.starts_with("mariadb:") => {
            ConnectionConfig::new(url).initialize(AFTER_THE_LAST_CLAIM)
        }
        Ok(url) => ConnectionConfig::new(url),
        Err(_) => memory(),
    }
}

/// Waits, on MariaDB, until the test before has ended its claim of the test database. A test of
/// `refresh_database` claims its database by deleting the row of `refreshed_database` in its
/// transaction, which never commits. When the test ends, the framework frees the database for
/// the next test at once, but the server ends the transaction only once it sees the connection
/// close. A claim that reads the row and deletes it while that transaction still holds the row
/// fails with MariaDB's error 1020 under `innodb_snapshot_isolation`, and the application doesn't
/// boot. So each connection first takes a shared lock of the table, outside any transaction,
/// which waits for that transaction to end. A database with no such table yet passes at once.
pub const AFTER_THE_LAST_CLAIM: &str = "BEGIN NOT ATOMIC \
    DECLARE CONTINUE HANDLER FOR 1146 BEGIN END; \
    SELECT COUNT(*) INTO @claims FROM refreshed_database LOCK IN SHARE MODE; \
    END";

/// A new, empty SQLite database in memory. Each connection of a pool would have its own, so the
/// pool has one.
pub fn memory() -> ConnectionConfig {
    let mut connection = ConnectionConfig::new("sqlite::memory:");
    connection.max_connections = 1;
    connection
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
pub struct OrderPlaced {
    pub total: u64,
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.shipped")]
pub struct OrderShipped;

#[derive(EventSet, Debug, PartialEq)]
pub enum OrderEvent {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

#[derive(Default, Debug, PartialEq)]
pub struct Order {
    pub total: u64,
    pub shipped: bool,
    /// How many events the state folds.
    pub events: usize,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        self.events += 1;
        match event {
            OrderEvent::Placed(placed) => self.total += placed.total,
            OrderEvent::Shipped(_) => self.shipped = true,
        }
    }
}

#[derive(Debug, PartialEq, thiserror::Error, Status)]
pub enum OrderError {
    #[error("the order isn't placed")]
    #[status(422)]
    NotPlaced,
    #[error("the order is shipped")]
    #[status(409)]
    AlreadyShipped,
}

impl Order {
    pub fn place(&self, total: u64) -> Result<Vec<OrderEvent>, OrderError> {
        if self.shipped {
            return Err(OrderError::AlreadyShipped);
        }
        Ok(vec![OrderPlaced { total }.into()])
    }

    pub fn ship(&self) -> Result<Vec<OrderEvent>, OrderError> {
        if self.total == 0 {
            return Err(OrderError::NotPlaced);
        }
        if self.shipped {
            return Err(OrderError::AlreadyShipped);
        }
        Ok(vec![OrderShipped.into()])
    }
}

/// A central aggregate, which belongs to the platform and to no tenant. It has the events of
/// `Order`.
#[derive(Default, Debug, PartialEq)]
pub struct Plan {
    pub total: u64,
    /// How many events the state folds.
    pub events: usize,
}

impl Aggregate for Plan {
    const NAME: &'static str = "plan";
    const CENTRAL: bool = true;
    type Event = PlanEvent;

    fn apply(&mut self, PlanEvent::Placed(placed): &PlanEvent) {
        self.events += 1;
        self.total += placed.total;
    }
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "plan.placed")]
pub struct PlanPlaced {
    pub total: u64,
}

#[derive(EventSet, Debug, PartialEq)]
pub enum PlanEvent {
    Placed(PlanPlaced),
}

/// An aggregate with an event that places a total.
pub trait Places: Aggregate {
    /// The event that places `total`.
    fn placed(total: u64) -> Self::Event;
}

impl Places for Order {
    fn placed(total: u64) -> OrderEvent {
        OrderPlaced { total }.into()
    }
}

impl Places for Plan {
    fn placed(total: u64) -> PlanEvent {
        PlanPlaced { total }.into()
    }
}

/// A command of either aggregate: it places `total`.
pub fn placed<A: Places>(total: u64) -> impl Fn(&A) -> Result<Vec<A::Event>, OrderError> {
    move |_| Ok(vec![A::placed(total)])
}

/// Each table of Sourcery that holds rows of tenants, by name.
pub const TABLES: [&str; 11] = [
    "sourcery_checkpoints",
    "sourcery_events",
    "sourcery_gates",
    "sourcery_heads",
    "sourcery_people",
    "sourcery_personal_values",
    "sourcery_positions",
    "sourcery_projected",
    "sourcery_reactions",
    "sourcery_snapshots",
    "sourcery_unpositioned",
];

/// Each tenant table that the program submits, with its tenant column, by name.
pub fn tenant_tables() -> Vec<(&'static str, &'static str)> {
    let mut tables: Vec<_> = redhaven_tenant_contract::tenant_tables()
        .map(|table| (table.table(), table.column()))
        .collect();
    tables.sort_unstable();
    tables
}

/// Each table of `TABLES`, with its tenant column.
pub fn each_table_with_its_tenant() -> Vec<(&'static str, &'static str)> {
    TABLES.iter().map(|table| (*table, "tenant_id")).collect()
}

/// The tenant and the version of each event of the stream of `aggregate` with the ID `id`, in
/// each tenant. They are in the order of the tenants, then of the versions. `""` is no tenant.
pub async fn tenant_rows(aggregate: &str, id: &str) -> laravel::Result<Vec<(String, i64)>> {
    db::table("sourcery_events")
        .select(["tenant_id", "version"])
        .filter(col("aggregate").eq(aggregate) & col("stream_id").eq(id))
        .order_by("tenant_id")
        .order_by("version")
        .get()
        .await
}

/// A row of `tenant_rows`.
pub fn row(tenant: &str, version: i64) -> (String, i64) {
    (tenant.to_owned(), version)
}

/// No rows of `stored`.
pub const NONE: [(i64, String); 0] = [];

/// The version and the stored name of each event of the stream of `order` with the ID `id`, in
/// the order of the versions.
pub async fn stored(id: &str) -> laravel::Result<Vec<(i64, String)>> {
    db::table("sourcery_events")
        .select(["version", "event"])
        .filter(col("aggregate").eq("order") & col("stream_id").eq(id))
        .order_by("version")
        .get()
        .await
}

/// The number of events of the aggregate `aggregate`.
pub async fn stored_of(aggregate: &str) -> laravel::Result<u64> {
    db::table("sourcery_events")
        .filter(col("aggregate").eq(aggregate))
        .count()
        .await
}

/// Writes a row of `sourcery_events` of no tenant by hand, as a writer that isn't Sourcery does.
pub async fn write_row(
    aggregate: &str,
    id: &str,
    version: i64,
    event: &str,
    payload: serde_json::Value,
) -> laravel::Result<u64> {
    write_tenant_row("", aggregate, id, version, event, payload).await
}

/// Writes a row of `sourcery_events` of the tenant `tenant` by hand. `""` is no tenant.
pub async fn write_tenant_row(
    tenant: &str,
    aggregate: &str,
    id: &str,
    version: i64,
    event: &str,
    payload: serde_json::Value,
) -> laravel::Result<u64> {
    db::table("sourcery_events")
        .insert(values! {
            id: laravel::str::uuid7(),
            tenant_id: tenant,
            aggregate: aggregate,
            stream_id: id,
            version: version,
            event: event,
            payload: payload,
            appended_at: laravel::now().timestamp(),
        })
        .await
}

/// The SQL of each statement that reaches the database from now on.
pub fn statements() -> Arc<Mutex<Vec<String>>> {
    let statements = Arc::new(Mutex::new(Vec::new()));
    db::listen({
        let statements = Arc::clone(&statements);
        move |query| statements.lock().unwrap().push(query.sql.clone())
    });
    statements
}

/// The SQL of each statement that tries to reach the database from now on, and each transaction
/// or savepoint that tries to start. The hooks run before the database, so a statement that fails
/// is here too.
pub fn attempts() -> Arc<Mutex<Vec<String>>> {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    db::manager().before_executing({
        let attempts = Arc::clone(&attempts);
        move |query| {
            attempts.lock().unwrap().push(query.sql.clone());
            Ok(())
        }
    });
    db::manager().before_starting_transaction({
        let attempts = Arc::clone(&attempts);
        move |connection, level| {
            let transaction = format!("a transaction of `{connection}` at level {level}");
            attempts.lock().unwrap().push(transaction);
            Ok(())
        }
    });
    attempts
}

/// Whether `sql` is the insert of an append.
pub fn appends(sql: &str) -> bool {
    let sql = sql.to_ascii_lowercase();
    sql.starts_with("insert") && sql.contains("sourcery_events")
}

/// The database's error for a second row of one version of a stream: the unique violation that
/// a second writer of the version gets. It writes the stream `scratch` of `order`.
pub async fn unique_violation() -> laravel::Error {
    let payload = serde_json::json!({ "total": 1 });
    write_row("order", "scratch", 1, "order.placed", payload.clone())
        .await
        .unwrap();
    let second =
        db::transaction(async |_| write_row("order", "scratch", 1, "order.placed", payload).await)
            .await;

    let error = second.expect_err("the unique index stops a second row of one version");
    assert!(db::is_unique_violation(&error), "{error}");
    error
}

/// A database error such as `base`, with the kind and the MySQL error number of another one, as
/// a deadlock or a serialization failure.
pub fn server_error(base: &laravel::Error, kind: ErrorKind, number: Option<u16>) -> laravel::Error {
    let mut server = base
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .expect("a database error")
        .clone();
    server.kind = kind;
    server.mysql_errno = number;
    laravel::Error::from(DatabaseError::Database(server))
}

/// Stops the next appends before they reach the database, each with the next error of `errors`,
/// as a second writer that appended first does. Later appends reach the database.
pub fn fail_appends(errors: impl IntoIterator<Item = laravel::Error>) {
    let errors = Mutex::new(errors.into_iter().collect::<Vec<_>>());
    db::manager().before_executing(move |query| {
        let mut errors = errors.lock().unwrap();
        if !appends(&query.sql) || errors.is_empty() {
            return Ok(());
        }
        Err(errors.remove(0))
    });
}

/// The Sourcery error in `error`.
pub fn sourcery(error: &laravel::Error) -> &redhaven_sourcery::Error {
    error
        .downcast_ref::<redhaven_sourcery::Error>()
        .unwrap_or_else(|| panic!("a Sourcery error, not: {error}"))
}

/// Spawns `work` as a task in the scope of the caller, as the spawn of a tenancy package does.
#[expect(
    clippy::disallowed_methods,
    reason = "this is the spawn that carries the tenant"
)]
pub fn spawn<F>(work: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let scope = redhaven_tenant_contract::current();
    laravel::task::spawn(redhaven_tenant_contract::enter(scope, work))
}

/// Runs `work` on a thread of its own, outside each application and each tenant. So `work` enters
/// them itself.
#[expect(
    clippy::disallowed_methods,
    reason = "a thread can't carry a scope, and its work enters one itself"
)]
pub fn thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    std::thread::spawn(work)
}

/// Marks the SQL that a test wrote as safe to send.
#[expect(
    clippy::disallowed_types,
    reason = "the test writes the whole text, and no value of a user is in it"
)]
pub fn sql(text: impl Into<String>) -> db::AssertSqlSafe<String> {
    db::AssertSqlSafe(text.into())
}

/// How long one call of the library may take. The longest call of a healthy test takes 11 seconds:
/// a visit in `tests/poller.rs` whose handler sleeps that long. On SQLite, a run under the load of
/// `tests/load.rs` takes 4 seconds, most of them for the lock of the file.
const PATIENCE: Duration = Duration::from_secs(20);

/// What `work` returns. Work that never ends fails the test, instead of hanging it, and the failure
/// names `work` and `cause`, what in the library never ends then.
pub async fn bounded<T>(work: impl Display, cause: &str, done: impl Future<Output = T>) -> T {
    tokio::time::timeout(PATIENCE, Box::pin(done))
        .await
        .unwrap_or_else(|_| panic!("{work} did not end within {PATIENCE:?}: {cause}"))
}

/// Runs the slot `n` of `app` once: it polls if it is time, and visits one tenant.
pub async fn slot(app: &Application, n: usize) {
    bounded(
        format!("the tick of slot {n}"),
        "the claim's read of the signals, or a round of the visit, loops",
        app.tick(&format!("sourcery:slot:{n}")),
    )
    .await
    .unwrap();
}

/// The calls of Sourcery that take their tenant from the scope that they run in, each with the
/// tenant as its first argument, in the tenant's scope: central for `""`.
pub mod scoped {
    use redhaven_sourcery::__private::{
        self as sourcery, Ended, Limits, Ordered, Positioned, Ran, Round,
    };
    use redhaven_tenant_contract::{Current, Id};

    /// The scope of the work of `tenant`: the tenant, or central for `""`.
    pub fn scope(tenant: &str) -> Current {
        if tenant.is_empty() {
            Current::Central
        } else {
            Current::Tenant(Id::from(tenant))
        }
    }

    pub async fn position(tenant: &str, limits: Limits) -> laravel::Result<Positioned> {
        redhaven_tenant_contract::enter(scope(tenant), sourcery::position(limits)).await
    }

    pub async fn round(tenant: &str, limits: Limits) -> laravel::Result<Round> {
        redhaven_tenant_contract::enter(scope(tenant), sourcery::round(limits)).await
    }

    pub async fn read(tenant: &str, after: i64, limit: u64) -> laravel::Result<Vec<Ordered>> {
        redhaven_tenant_contract::enter(scope(tenant), sourcery::read(after, limit)).await
    }

    pub async fn run(projector: &str, tenant: &str, limits: Limits) -> laravel::Result<Ran> {
        super::bounded(
            format!("the run of `{projector}` for `{tenant}`"),
            "a round of the projector loops",
            redhaven_tenant_contract::enter(scope(tenant), sourcery::run(projector, limits)),
        )
        .await
    }

    /// Runs of `projector` for `tenant` until one doesn't end at its limits. A slow machine reaches
    /// the time limit of [`sourcery::LIMITS`] after the first 200 events. The events are of each.
    pub async fn run_to_the_end(projector: &str, tenant: &str) -> laravel::Result<Ran> {
        let mut events = 0;
        for _ in 0..10 {
            let ran = run(projector, tenant, sourcery::LIMITS).await?;
            events += ran.events;
            if ran.end != Ended::Limits {
                return Ok(Ran { events, ..ran });
            }
        }
        panic!("10 runs of `{projector}` for `{tenant}` ended at their limits");
    }

    pub async fn restart(projector: &str, tenant: &str) -> laravel::Result<()> {
        redhaven_tenant_contract::enter(scope(tenant), sourcery::restart(projector)).await
    }

    pub async fn replay(projector: &str, tenant: &str) -> laravel::Result<bool> {
        redhaven_tenant_contract::enter(scope(tenant), sourcery::replay(projector)).await
    }
}
