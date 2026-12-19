//! A program without a tenancy package, as most applications are. No crate of this test binary
//! submits a `Tenancy`. The binary enters a tenant itself, as no tenancy package would.

mod common;

use std::hint::black_box;
use std::time::{Duration, Instant};

use common::*;
use laravel::db;
use laravel::testing::prelude::*;
use redhaven_sourcery::{Aggregate, stream};
use redhaven_tenant::{Current, Id};

fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
}

#[test]
fn the_program_has_no_tenancy_package_and_still_names_sourcery_events() {
    let tables: Vec<_> = redhaven_tenant::tenant_tables()
        .map(|table| (table.table(), table.column()))
        .collect();

    assert!(redhaven_tenant::tenancy().is_none());
    assert_eq!(tables, [("sourcery_events", "tenant_id")]);
}

/// Appends two events to the stream `7` of `A`: in a tenant, in central, and outside both. Then
/// reads the state there.
async fn in_each_scope<A: Aggregate<Event = OrderEvent>>() -> laravel::Result<Vec<A>> {
    let mut states = Vec::new();
    for (scope, total) in [
        (tenant("acme"), 100),
        (Current::Central, 20),
        (Current::Outside, 3),
    ] {
        let work = async {
            stream::<A>("7").execute(placed::<A>(total)).await?;
            stream::<A>("7").execute(placed::<A>(total)).await?;
            stream::<A>("7").state().await
        };
        states.push(redhaven_tenant::enter(scope, work).await?);
    }
    Ok(states)
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_only_work_in_a_tenant_has_a_tenant() -> laravel::Result<()> {
    let [acme, central, outside] = &in_each_scope::<Order>().await?[..] else {
        panic!("a state for each scope");
    };

    assert_eq!(
        tenant_rows("order", "7").await?,
        [
            row("", 1),
            row("", 2),
            row("", 3),
            row("", 4),
            row("acme", 1),
            row("acme", 2)
        ]
    );
    assert_eq!((acme.total, acme.events), (200, 2));
    assert_eq!((central.total, central.events), (40, 2));
    assert_eq!((outside.total, outside.events), (46, 4));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_a_central_aggregate_is_as_any_other() -> laravel::Result<()> {
    let states = in_each_scope::<Plan>().await?;

    let states: Vec<_> = states
        .iter()
        .map(|plan| (plan.total, plan.events))
        .collect();
    assert_eq!(states, [(200, 2), (40, 2), (46, 4)]);
    assert_eq!(
        tenant_rows("plan", "7").await?,
        [
            row("", 1),
            row("", 2),
            row("", 3),
            row("", 4),
            row("acme", 1),
            row("acme", 2)
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_a_tenant_s_id_still_has_1_to_63_characters()
-> laravel::Result<()> {
    let attempts = attempts();

    for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
        let work = async { stream::<Order>("7").execute(|order| order.place(1)).await };
        let error = redhaven_tenant::enter(tenant(&id), work)
            .await
            .expect_err("the ID is invalid");
        assert!(
            matches!(
                sourcery(&error),
                redhaven_sourcery::Error::InvalidTenant { aggregate: "order", length: found }
                    if *found == length
            ),
            "{error}"
        );
    }

    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

/// A section of the application whose type name ends in the name of Tenantry's section.
mod redhaven_tenantry {
    pub struct Tenancy;
}

/// An application that names Tenantry's section in a section of its own and in its values, as no
/// Tenantry does.
fn with_tenantry_s_name() -> Application {
    configure()
        .refresh_database()
        .with_config(|config, _| {
            config.set(redhaven_tenantry::Tenancy);
            config.app.name = "redhaven_tenantry::Tenancy".into();
            config.app.url =
                r#"sections: ["redhaven_tenantry::Tenancy"], section_problems: {}"#.into();
        })
        .create()
}

#[laravel::test(app = with_tenantry_s_name)]
async fn a_section_or_a_value_that_names_tenantry_is_no_older_tenantry() -> laravel::Result<()> {
    let config = format!("{:?}", laravel::config());

    stream::<Order>("7").execute(|order| order.place(5)).await?;
    let order = stream::<Order>("7").state().await?;

    assert!(
        config.contains(r#""no_tenancy::redhaven_tenantry::Tenancy""#),
        "{config}"
    );
    assert!(
        config.contains(r#"name: "redhaven_tenantry::Tenancy""#),
        "{config}"
    );
    assert_eq!(order.total, 5);
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "`laravel::db::manager()` can only be used inside the application")]
async fn outside_an_application_state_stops_where_the_framework_s_database_stops_it() {
    let state = stream::<Order>("7").state().await;

    panic!("`state` returned: {:?}", state.err());
}

#[tokio::test]
#[should_panic(expected = "`laravel::db::manager()` can only be used inside the application")]
async fn outside_an_application_execute_stops_where_the_framework_s_database_stops_it() {
    let executed = stream::<Order>("7").execute(|order| order.place(1)).await;

    panic!("`execute` returned: {:?}", executed.err());
}

/// An application whose SQLite database in memory has Sourcery's table, outside a test's
/// transaction. So each `execute` owns its transaction, as in a deployment.
fn in_memory() -> Application {
    configure().create()
}

/// The time of one call of `call`, over `calls` calls.
async fn each(calls: u32, mut call: impl AsyncFnMut(u32) -> laravel::Result<()>) -> Duration {
    for warm in calls..calls + calls / 10 {
        call(warm).await.unwrap();
    }
    let started = Instant::now();
    for at in 0..calls {
        call(at).await.unwrap();
    }
    started.elapsed() / calls
}

#[laravel::test(app = in_memory)]
#[ignore = "it measures, and asserts nothing: run it with `cargo test --release --test \
            no_tenancy -- --ignored --nocapture`"]
async fn the_cost_of_a_state_an_execute_and_the_tenant_alone() -> laravel::Result<()> {
    db::migrate().await?;
    let calls = 5_000;
    stream::<Order>("read")
        .execute(|order| order.place(1))
        .await?;

    let state = each(calls, async |_| {
        black_box(stream::<Order>("read").state().await?);
        Ok(())
    })
    .await;
    let execute = each(calls, async |at| {
        let id = format!("write-{at}");
        black_box(stream::<Order>(id).execute(|order| order.place(1)).await?);
        Ok(())
    })
    .await;
    let decisions = 10_000_000;
    let started = Instant::now();
    for _ in 0..decisions {
        black_box(redhaven_tenant::current());
        black_box(redhaven_tenant::tenancy());
    }
    let tenant = started.elapsed() / decisions;

    println!(
        "state: {state:?}, execute: {execute:?}, the scope and the tenancy package: {tenant:?}"
    );
    Ok(())
}

/// The time of the first call of `call` in each of `applications` new applications, after their
/// migrations.
async fn first(applications: u32, call: impl AsyncFn() -> laravel::Result<()>) -> Duration {
    let mut took = Duration::ZERO;
    for _ in 0..applications {
        took += in_memory()
            .scope(async || {
                db::migrate().await?;
                let started = Instant::now();
                call().await?;
                Ok::<_, laravel::Error>(started.elapsed())
            })
            .await
            .unwrap();
    }
    took / applications
}

#[laravel::test]
#[ignore = "it measures, and asserts nothing: run it with `cargo test --release --test \
            no_tenancy -- --ignored --nocapture`"]
async fn the_cost_of_the_first_state_and_the_first_execute_of_an_application() {
    let applications = 200;

    let state = first(applications, async || {
        black_box(stream::<Order>("read").state().await?);
        Ok(())
    })
    .await;
    let execute = first(applications, async || {
        black_box(
            stream::<Order>("write")
                .execute(|order| order.place(1))
                .await?,
        );
        Ok(())
    })
    .await;
    let calls = 10_000_000;
    let (context, config) = in_memory()
        .scope(async || {
            let started = Instant::now();
            for _ in 0..calls {
                black_box(laravel::context::Context::current());
            }
            let context = started.elapsed() / calls;
            let started = Instant::now();
            for _ in 0..calls {
                black_box(laravel::config());
            }
            (context, started.elapsed() / calls)
        })
        .await;

    println!(
        "the first state: {state:?}, the first execute: {execute:?}, the context: {context:?}, \
         the config: {config:?}"
    );
}
