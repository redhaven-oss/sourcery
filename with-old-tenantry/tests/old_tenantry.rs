//! An application with Tenantry 0.12.0, from crates.io. That Tenantry says nothing through
//! `redhaven-tenant-contract`, so Sourcery sees no tenancy package. Its provider sets the config
//! section `redhaven_tenantry::Tenancy`, and Sourcery tells it by that.

use std::sync::{Arc, Mutex};

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, col};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_sourcery::__private::{LIMITS, position, restart, run, start_over};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, Work, projector, stream};
use redhaven_tenantry::{TenantId, TenantryServiceProvider};
use serde::{Deserialize, Serialize};

laravel::db::migrations!(fn migrations = "tests/migrations");

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: u64,
}

#[derive(EventSet, Debug, PartialEq)]
enum OrderEvent {
    Placed(OrderPlaced),
}

#[derive(Default, Debug)]
struct Order {
    total: u64,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, OrderEvent::Placed(placed): &OrderEvent) {
        self.total += placed.total;
    }
}

/// A projector, whose runs Sourcery stops before its handler.
#[projector(name = "sales")]
async fn sales(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(()).await;
    Ok(())
}

fn place(total: u64) -> impl Fn(&Order) -> laravel::Result<Vec<OrderEvent>> {
    move |_| Ok(vec![OrderPlaced { total }.into()])
}

/// Waits, on MariaDB, until the test before has ended its claim of the test database, as
/// `AFTER_THE_LAST_CLAIM` of Sourcery's own tests does, in `tests/common/mod.rs`: a claim that
/// meets the transaction of the test before fails with error 1020, and the application doesn't
/// boot.
const AFTER_THE_LAST_CLAIM: &str = "BEGIN NOT ATOMIC \
    DECLARE CONTINUE HANDLER FOR 1146 BEGIN END; \
    SELECT COUNT(*) INTO @claims FROM refreshed_database LOCK IN SHARE MODE; \
    END";

/// An application with one database, which has Sourcery's table. `SOURCERY_TEST_DATABASE` holds
/// the URL of a PostgreSQL, MySQL, or MariaDB database. Without it, the connection gets a new,
/// empty SQLite database in memory.
fn configure() -> ApplicationBuilder {
    let database = if let Ok(url) = std::env::var("SOURCERY_TEST_DATABASE") {
        if url.starts_with("mariadb:") {
            ConnectionConfig::new(url).initialize(AFTER_THE_LAST_CLAIM)
        } else {
            ConnectionConfig::new(url)
        }
    } else {
        let mut memory = ConnectionConfig::new("sqlite::memory:");
        memory.max_connections = 1;
        memory
    };
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(redhaven_sourcery::SourceryServiceProvider);
        })
        .with_migrations(migrations())
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", database.clone());
        })
        .refresh_database()
}

fn with_the_provider() -> Application {
    configure()
        .with_providers(|providers| {
            providers.add(TenantryServiceProvider::new());
        })
        .create()
}

fn without_the_provider() -> Application {
    configure().create()
}

/// The SQL of each statement that tries to reach the database from now on, and each transaction
/// or savepoint that tries to start.
fn attempts() -> Arc<Mutex<Vec<String>>> {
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

fn tenant(id: &str) -> TenantId {
    id.parse().unwrap()
}

#[test]
fn the_program_has_no_tenancy_package_that_sourcery_reads() {
    assert!(redhaven_tenant_contract::tenancy().is_none());
}

#[laravel::test(app = with_the_provider)]
async fn with_the_provider_of_tenantry_0_12_0_each_state_and_execute_stops_before_any_sql() {
    let attempts = attempts();

    let done = [
        stream::<Order>("7").state().await.map(|_| ()),
        stream::<Order>("7").execute(place(1)).await.map(|_| ()),
        redhaven_tenantry::run(tenant("acme"), || async {
            stream::<Order>("7").state().await.map(|_| ())
        })
        .await,
        redhaven_tenantry::run(tenant("acme"), || async {
            stream::<Order>("7").execute(place(1)).await.map(|_| ())
        })
        .await,
    ];

    for done in done {
        let error = done.expect_err("Sourcery stops the work");
        assert!(
            matches!(
                error.downcast_ref::<redhaven_sourcery::Error>(),
                Some(redhaven_sourcery::Error::OldTenantry {
                    work: redhaven_sourcery::Work::Stream("order"),
                    tenantry: "redhaven-tenantry",
                })
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("run `cargo update -p redhaven-tenantry`"),
            "{error}"
        );
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
}

#[laravel::test(app = with_the_provider)]
async fn with_the_provider_of_tenantry_0_12_0_each_run_restart_start_over_and_step_stops_before_any_sql()
 {
    let attempts = attempts();

    let projector = Work::Projector("sales");
    let done = [
        (run("sales", LIMITS).await.map(|_| ()), projector),
        (restart("sales").await, projector),
        (start_over("sales").await, projector),
        (position(LIMITS).await.map(|_| ()), Work::Order),
        (
            redhaven_tenantry::run(tenant("acme"), || async {
                run("sales", LIMITS).await.map(|_| ())
            })
            .await,
            projector,
        ),
        (
            redhaven_tenantry::run(tenant("acme"), || async {
                position(LIMITS).await.map(|_| ())
            })
            .await,
            Work::Order,
        ),
    ];

    for (done, work) in done {
        let error = done.expect_err("Sourcery stops the work");
        assert!(
            matches!(
                error.downcast_ref::<redhaven_sourcery::Error>(),
                Some(redhaven_sourcery::Error::OldTenantry {
                    work: stopped,
                    tenantry: "redhaven-tenantry",
                }) if *stopped == work
            ),
            "{error}"
        );
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
}

#[laravel::test(app = without_the_provider)]
async fn without_its_provider_tenantry_0_12_0_runs_work_in_tenants_that_share_each_stream()
-> laravel::Result<()> {
    for id in ["acme", "globex"] {
        redhaven_tenantry::run(tenant(id), || async move {
            assert_eq!(redhaven_tenantry::id::<String>()?, id);
            stream::<Order>("7").execute(place(1)).await.map(|_| ())
        })
        .await?;
    }

    let rows: Vec<(String, i64)> = db::table("sourcery_events")
        .select(["tenant_id", "version"])
        .filter(col("aggregate").eq("order") & col("stream_id").eq("7"))
        .order_by("version")
        .get()
        .await?;
    assert_eq!(rows, [(String::new(), 1), (String::new(), 2)]);
    Ok(())
}
