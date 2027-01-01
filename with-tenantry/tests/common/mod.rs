#![allow(dead_code, reason = "each test file uses a part of this module")]

use std::collections::BTreeSet;

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Connection, Driver, col};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_sourcery::{Aggregate, Event, EventSet};
use redhaven_tenantry::TenantId;
use serde::{Deserialize, Serialize};

laravel::db::migrations!(pub fn app_migrations = "tests/migrations/app");
redhaven_tenantry::tenant_migrations!(pub fn tenant_migrations = "tests/migrations/tenant");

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

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
pub struct OrderPlaced {
    pub total: u64,
}

#[derive(EventSet, Debug, PartialEq)]
pub enum OrderEvent {
    Placed(OrderPlaced),
}

/// An aggregate of a tenant.
#[derive(Default, Debug)]
pub struct Order {
    pub total: u64,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, OrderEvent::Placed(placed): &OrderEvent) {
        self.total += placed.total;
    }
}

/// A central aggregate, of the platform and of no tenant.
#[derive(Default, Debug)]
pub struct Plan {
    pub total: u64,
}

impl Aggregate for Plan {
    const NAME: &'static str = "plan";
    const CENTRAL: bool = true;
    type Event = PlanEvent;

    fn apply(&mut self, PlanEvent::Placed(placed): &PlanEvent) {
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
pub fn placed<A: Places>(total: u64) -> impl Fn(&A) -> laravel::Result<Vec<A::Event>> {
    move |_| Ok(vec![A::placed(total)])
}

/// The tenant and the version of each event of the stream `7` of `aggregate`, on the default
/// connection, in the order of the tenants, then of the versions. `""` is no tenant.
pub async fn rows(aggregate: &str) -> laravel::Result<Vec<(String, i64)>> {
    db::table("sourcery_events")
        .select(["tenant_id", "version"])
        .filter(col("aggregate").eq(aggregate) & col("stream_id").eq("7"))
        .order_by("tenant_id")
        .order_by("version")
        .get()
        .await
}

/// A row of `rows`.
pub fn row(tenant: &str, version: i64) -> (String, i64) {
    (tenant.to_owned(), version)
}

/// No rows of `rows`.
pub const NONE: [(String, i64); 0] = [];

/// Waits until a transaction of the database waits for a lock of a row of `table`. The test fails
/// when the delete `delete` ends first.
pub async fn until_a_transaction_waits(
    delete: &tokio::task::JoinHandle<laravel::Result<()>>,
    table: &str,
) -> laravel::Result<()> {
    for _ in 0..1_000 {
        if waits(table).await? {
            return Ok(());
        }
        assert!(!delete.is_finished(), "the delete waits for no lock");
        laravel::task::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("no transaction waits for a lock");
}

async fn waits(table: &str) -> laravel::Result<bool> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT CAST(query AS TEXT) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).select_as::<String>().await?;
        return Ok(waiting.iter().any(|query| query.contains(table)));
    }
    let status: Vec<(String, String, String)> = connection
        .query("SHOW ENGINE INNODB STATUS")
        .select_as()
        .await?;
    let database = connection
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    let ours = format!("`{database}`.");
    Ok(status.iter().any(|(.., status)| {
        let transactions = status.split("\nTRANSACTIONS\n").nth(1).unwrap_or_default();
        transactions.split("---TRANSACTION").any(|transaction| {
            transaction.contains("LOCK WAIT") && transaction.contains(&format!("{ours}`{table}`"))
        })
    }))
}

/// The Sourcery error in `error`.
pub fn sourcery(error: &laravel::Error) -> &redhaven_sourcery::Error {
    error
        .downcast_ref::<redhaven_sourcery::Error>()
        .unwrap_or_else(|| panic!("a Sourcery error, not: {error}"))
}

pub fn tenant_id(text: &str) -> TenantId {
    text.parse().unwrap()
}

/// The two ways that Tenantry keeps a tenant's data.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    /// The tenants share the application's database.
    OneDatabase,
    /// Each tenant has a database of its own.
    DatabaseForEachTenant,
}

/// The modes whose tenants append. Sourcery refuses an append in a tenant with a database of its
/// own, with `Error::OtherConnection`, so the tests of appends run with one database for all
/// tenants. `tests/tenantry.rs` tests the refusal.
pub const MODES: [Mode; 1] = [Mode::OneDatabase];

/// The databases of one test in one mode: on the server of `SOURCERY_TEST_DATABASE`, or SQLite
/// files. Each test has its own, so the tests run at the same time. The application is in the
/// `production` environment: it commits, and a delete drops the tenant's database.
pub struct Deployment {
    name: String,
    pub mode: Mode,
    pub server: Option<String>,
}

impl Deployment {
    pub fn new(name: &str, mode: Mode) -> Self {
        let suffix = match mode {
            Mode::OneDatabase => "one",
            Mode::DatabaseForEachTenant => "each",
        };
        let server = std::env::var("SOURCERY_TEST_DATABASE").ok();

        Self {
            name: format!("{name}_{suffix}_{}", std::process::id()),
            mode,
            server,
        }
    }

    /// The application's database. Its name holds the process's ID, so two processes that run
    /// one test at once each have databases of their own.
    pub fn central(&self) -> String {
        format!("sourcery_wt_{}", self.name)
    }

    /// A tenant's database is this prefix, then the tenant's ID.
    pub fn prefix(&self) -> String {
        format!("{}_", self.central())
    }

    pub fn directory(&self) -> String {
        format!(
            "{}/with_tenantry/{}",
            env!("CARGO_TARGET_TMPDIR"),
            self.name
        )
    }

    /// The URL of the database `database`.
    pub fn url(&self, database: &str) -> String {
        let Some(url) = &self.server else {
            let directory = self.directory();
            return format!("sqlite://{directory}/{database}.sqlite?mode=rwc&busy_timeout=60000");
        };

        format!("{}{database}", &url[..=url.rfind('/').unwrap()])
    }

    /// The application, with Tenantry in the deployment's mode, as `configure` gives it.
    pub fn app(
        &self,
        configure: impl FnOnce(ApplicationBuilder) -> ApplicationBuilder,
    ) -> Application {
        self.app_naming(&["projected"], configure)
    }

    /// The application, as `app` gives it, with the tenant tables `tables` named to Tenantry in
    /// that order. Tenantry deletes the rows of the last first.
    pub fn app_naming(
        &self,
        tables: &[&'static str],
        configure: impl FnOnce(ApplicationBuilder) -> ApplicationBuilder,
    ) -> Application {
        let provider = tables.iter().fold(
            redhaven_tenantry::TenantryServiceProvider::new()
                .identify(redhaven_tenantry::by::domain()),
            |provider, table| provider.tenant_table(*table),
        );
        let provider = match self.mode {
            Mode::OneDatabase => provider,
            Mode::DatabaseForEachTenant => provider.tenant_database(tenant_migrations()),
        };
        let central = self.url(&self.central());
        let builder = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_providers(|providers| {
                providers.add(redhaven_sourcery::SourceryServiceProvider);
            })
            .with_env("APP_ENV", "production")
            .with_env("CENTRAL_DOMAINS", "app.test")
            .with_env("TENANT_DATABASE_PREFIX", self.prefix())
            .with_migrations(app_migrations())
            .with_config(move |config, _| {
                config.database.default = "app".into();
                config
                    .database
                    .add_connection("app", ConnectionConfig::new(central.clone()));
            })
            .with_providers(|providers| {
                providers.add(provider);
            });

        configure(builder).create()
    }

    /// The application, as `app` gives it, whose sessions on the application's database start at
    /// `level`.
    pub fn app_at(&self, level: Level) -> Application {
        self.app_starting(&["projected"], level.statements(self.driver()))
    }

    /// The application, as `app_naming` gives it with `tables`, whose sessions on the
    /// application's database start with `statements`.
    pub fn app_starting(
        &self,
        tables: &[&'static str],
        statements: Vec<&'static str>,
    ) -> Application {
        self.app_naming(tables, move |app| {
            app.with_config(move |config, _| {
                let app = config.database.connections.get_mut("app").unwrap();
                for statement in &statements {
                    *app = app.clone().initialize(*statement);
                }
            })
        })
    }

    /// The server's driver: SQLite without a server.
    pub fn driver(&self) -> Driver {
        match self.server.as_deref().and_then(|url| url.split(':').next()) {
            Some("postgres") => Driver::Postgres,
            Some("mysql") => Driver::MySql,
            Some("mariadb") => Driver::MariaDb,
            _ => Driver::Sqlite,
        }
    }

    /// Runs `test` in `app`, on new databases, after the application's migrations. The databases
    /// are migrated before `app` boots: Tenantry records its tenant tables at boot, and without
    /// its table `tenant_tables` it tries again each second, during the test. So another
    /// application migrates. It is in `testing`, where Tenantry records nothing.
    pub async fn run(&self, app: Application, test: impl AsyncFnOnce() -> laravel::Result<()>) {
        let migrator = self.app(|app| app.with_env("APP_ENV", "testing"));
        migrator
            .scope(async || {
                self.reset().await.unwrap();
                migrator
                    .command("migrate --force")
                    .await
                    .assert_successful();
                // SQLite changes a file's journal mode only when no other connection is open.
                db::default_connection().unwrap().close().await;
            })
            .await;
        app.scope(async || test().await.unwrap()).await;
    }

    /// Removes the databases that an earlier run of the test left.
    async fn reset(&self) -> laravel::Result<()> {
        let Some(server) = self.server() else {
            let _ = std::fs::remove_dir_all(self.directory());
            std::fs::create_dir_all(self.directory())?;
            return Ok(());
        };
        let left = self.databases(&server).await?;
        for database in left.iter().chain([&self.central()]) {
            let force = match server.driver() {
                Driver::Postgres => " WITH (FORCE)",
                _ => "",
            };
            let drop = format!("DROP DATABASE IF EXISTS {database}{force}");
            server.query(sql(drop)).statement().await?;
        }
        let create = format!("CREATE DATABASE {}", self.central());
        server.query(sql(create)).statement().await?;
        server.close().await;

        Ok(())
    }

    /// A connection to the server, on the database that always exists.
    fn server(&self) -> Option<Connection> {
        let mut server = ConnectionConfig::new(self.server.clone()?);
        server.max_connections = 1;

        Some(db::manager().connect(server).unwrap())
    }

    /// The tenants' databases that the server has.
    async fn databases(&self, server: &Connection) -> laravel::Result<BTreeSet<String>> {
        let names = match server.driver() {
            Driver::Postgres => "SELECT datname::text FROM pg_database",
            _ => "SELECT CAST(schema_name AS CHAR) FROM information_schema.schemata",
        };
        let names = server.query(names).select_as::<String>().await?;
        let prefix = self.prefix();

        Ok(names
            .into_iter()
            .filter(|name| name.starts_with(&prefix))
            .collect())
    }

    /// Whether the database of the tenant `id` has `sourcery_events`. On a server, the database
    /// goes with the tenant's delete. A SQLite file stays, without its tables.
    pub async fn tenant_has_events(&self, id: &str) -> laravel::Result<bool> {
        let database = format!("{}{id}", self.prefix());
        if let Some(server) = self.server() {
            let databases = self.databases(&server).await?;
            server.close().await;
            if !databases.contains(&database) {
                return Ok(false);
            }
        }
        let mut tenant = ConnectionConfig::new(self.url(&database));
        tenant.max_connections = 1;
        let tenant = db::manager().connect(tenant)?;
        let has = tenant.schema().has_table("sourcery_events").await?;
        tenant.close().await;

        Ok(has)
    }
}

/// The isolation of the application's sessions, and of their transactions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// SQLite's one level, and PostgreSQL's SERIALIZABLE.
    Serializable,
    ReadCommitted,
    RepeatableRead,
    /// MariaDB at REPEATABLE READ with `innodb_snapshot_isolation`: a write of a row that another
    /// transaction changed after the read view fails with error 1020.
    Snapshot,
}

impl Level {
    /// Each level of `driver`.
    pub fn each(driver: Driver) -> &'static [Self] {
        match driver {
            Driver::Sqlite => &[Self::Serializable],
            Driver::MariaDb => &[Self::ReadCommitted, Self::RepeatableRead, Self::Snapshot],
            _ => &[Self::ReadCommitted, Self::RepeatableRead],
        }
    }

    /// The statements that start a session at the level. Each lock wait ends after 5 seconds, so a
    /// test whose writer waits for the delete fails at once.
    pub fn statements(self, driver: Driver) -> Vec<&'static str> {
        let read_committed = self == Self::ReadCommitted;
        match driver {
            Driver::Sqlite => Vec::new(),
            Driver::Postgres => vec![
                match self {
                    Self::ReadCommitted => {
                        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"
                    }
                    Self::Serializable => {
                        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                    }
                    Self::RepeatableRead | Self::Snapshot => {
                        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                    }
                },
                "SET lock_timeout = '5s'",
            ],
            Driver::MySql | Driver::MariaDb => {
                let mut statements = vec![
                    if read_committed {
                        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"
                    } else {
                        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                    },
                    "SET SESSION innodb_lock_wait_timeout = 5",
                ];
                if driver == Driver::MariaDb {
                    statements.push(if self == Self::Snapshot {
                        "SET SESSION innodb_snapshot_isolation = ON"
                    } else {
                        "SET SESSION innodb_snapshot_isolation = OFF"
                    });
                }
                statements
            }
        }
    }

    /// A name for the databases of a test at the level.
    pub fn suffix(self) -> &'static str {
        match self {
            Self::Serializable => "sqlite",
            Self::ReadCommitted => "rc",
            Self::RepeatableRead => "rr",
            Self::Snapshot => "snapshot",
        }
    }
}

/// The locks that the transactions of the application's database wait for: on PostgreSQL, the
/// `wait_event` of each, such as `advisory` or `tuple`; on MySQL and MariaDB, the table of each.
pub async fn lock_waits() -> laravel::Result<BTreeSet<String>> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT CAST(wait_event AS TEXT) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).select_as::<String>().await?;
        return Ok(waiting.into_iter().collect());
    }
    let status: Vec<(String, String, String)> = connection
        .query("SHOW ENGINE INNODB STATUS")
        .select_as()
        .await?;
    let database = connection
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    let ours = format!("table `{database}`.`");
    let mut tables = BTreeSet::new();
    for (.., status) in &status {
        let transactions = status.split("\nTRANSACTIONS\n").nth(1).unwrap_or_default();
        for transaction in transactions.split("---TRANSACTION") {
            let Some((_, waiting)) = transaction.split_once("FOR THIS LOCK TO BE GRANTED") else {
                continue;
            };
            if let Some((_, table)) = waiting.split_once(&ours) {
                tables.insert(table.split('`').next().unwrap_or_default().to_owned());
            }
        }
    }
    Ok(tables)
}

/// What a transaction waits for while it waits for the gate of a tenant: an advisory lock on
/// PostgreSQL, a row of `tenant_gates` on MySQL and MariaDB.
pub fn the_gate(driver: Driver) -> BTreeSet<String> {
    let lock = match driver {
        Driver::Postgres => "advisory",
        _ => "tenant_gates",
    };
    BTreeSet::from([lock.to_owned()])
}

/// Waits until a transaction waits for a lock, 2 seconds at most, and returns what the
/// transactions wait for, as `lock_waits` says. The test fails when `delete` ends first.
pub async fn until_a_lock_waits(
    delete: &tokio::task::JoinHandle<laravel::Result<()>>,
) -> laravel::Result<BTreeSet<String>> {
    for _ in 0..2_000 {
        let waits = lock_waits().await?;
        if !waits.is_empty() {
            return Ok(waits);
        }
        assert!(!delete.is_finished(), "the delete waits for no lock");
        laravel::task::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("no transaction waits for a lock");
}
