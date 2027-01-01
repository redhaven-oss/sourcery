//! A program with a tenancy package: this test binary submits a `Tenancy`, and enters each scope
//! itself, as a tenancy package does. `redhaven_tenant_contract::tenancy()` is the same in each
//! test of a binary, so the tests of a program without one are in other files.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::deployment::{Deployment, driver, lock_waits, signalled, together};
use common::*;
use laravel::db::{self, Driver};
use laravel::http::StatusCode;
use redhaven_sourcery::{Aggregate, Error, Executed, stream};
use redhaven_tenant_contract::{Current, Id, Listing, Reach, Reaching, Tenancy, Work};
use tokio::sync::Notify;

fn run(current: Current, work: Work) -> Reaching {
    Box::pin(async move {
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

redhaven_tenant_contract::tenancy!(
    Tenancy::new("sourcery-tests").visits(run, hold, connection, list)
);

fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
}

/// Appends an event of `total` to the stream `7` of `A`, with the work in `scope`.
async fn execute_in<A: Places>(scope: Current, total: u64) -> laravel::Result<Executed> {
    let work = async { stream::<A>("7").execute(placed::<A>(total)).await };
    redhaven_tenant_contract::enter(scope, work).await
}

/// The state of the stream `7` of `A`, with the work in `scope`.
async fn state_in<A: Aggregate>(scope: Current) -> laravel::Result<A> {
    redhaven_tenant_contract::enter(scope, async { stream::<A>("7").state().await }).await
}

/// The errors of an `execute` and of a `state` of the stream `7` of `A`, with the work in `scope`.
async fn refused<A: Places>(scope: Current) -> [laravel::Error; 2] {
    let executed = execute_in::<A>(scope.clone(), 1).await;
    let state = state_in::<A>(scope).await;

    [
        executed.expect_err("the execute is refused"),
        state.err().expect("the state is refused"),
    ]
}

#[test]
fn the_tenancy_package_finds_each_table_of_sourcery_and_its_tenant_column() {
    assert_eq!(tenant_tables(), each_table_with_its_tenant());
    assert_eq!(
        redhaven_tenant_contract::tenancy().map(Tenancy::name),
        Some("sourcery-tests")
    );
}

#[laravel::test(app = common::create)]
async fn two_tenants_have_two_streams_of_one_aggregate_and_id() -> laravel::Result<()> {
    execute_in::<Order>(tenant("acme"), 100).await?;
    execute_in::<Order>(tenant("acme"), 200).await?;
    execute_in::<Order>(tenant("globex"), 7).await?;

    assert_eq!(
        tenant_rows("order", "7").await?,
        [row("acme", 1), row("acme", 2), row("globex", 1)]
    );
    let acme = state_in::<Order>(tenant("acme")).await?;
    assert_eq!((acme.total, acme.events), (300, 2));
    let globex = state_in::<Order>(tenant("globex")).await?;
    assert_eq!((globex.total, globex.events), (7, 1));

    write_tenant_row(
        "globex",
        "order",
        "7",
        2,
        "order.shipped",
        serde_json::Value::Null,
    )
    .await?;
    let acme = state_in::<Order>(tenant("acme")).await?;
    assert_eq!((acme.total, acme.shipped, acme.events), (300, false, 2));
    let globex = state_in::<Order>(tenant("globex")).await?;
    assert_eq!((globex.total, globex.shipped, globex.events), (7, true, 2));
    redhaven_tenant_contract::enter(tenant("acme"), stream::<Order>("7").execute(Order::ship))
        .await?;
    assert_eq!(
        tenant_rows("order", "7").await?,
        [
            row("acme", 1),
            row("acme", 2),
            row("acme", 3),
            row("globex", 1),
            row("globex", 2)
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_aggregate_has_the_tenant_s_streams_in_a_tenant_and_a_central_one_has_none_in_central()
-> laravel::Result<()> {
    let longest = "a".repeat(63);

    execute_in::<Order>(tenant("acme"), 100).await?;
    execute_in::<Order>(tenant(&longest), 5).await?;
    execute_in::<Plan>(Current::Central, 20).await?;
    execute_in::<Plan>(Current::Central, 30).await?;

    assert_eq!(
        tenant_rows("order", "7").await?,
        [row(&longest, 1), row("acme", 1)]
    );
    assert_eq!(tenant_rows("plan", "7").await?, [row("", 1), row("", 2)]);
    let acme = state_in::<Order>(tenant("acme")).await?;
    assert_eq!((acme.total, acme.events), (100, 1));
    let longest = state_in::<Order>(tenant(&longest)).await?;
    assert_eq!((longest.total, longest.events), (5, 1));
    let plan = state_in::<Plan>(Current::Central).await?;
    assert_eq!((plan.total, plan.events), (50, 2));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_aggregate_in_the_wrong_place_is_an_error_before_any_sql() -> laravel::Result<()> {
    let attempts = attempts();

    let mut errors = Vec::new();
    for error in refused::<Plan>(tenant("acme")).await {
        assert!(
            matches!(
                sourcery(&error),
                Error::CentralInTenant { aggregate: "plan" }
            ),
            "{error}"
        );
        errors.push(error);
    }
    for error in refused::<Order>(Current::Central).await {
        assert!(
            matches!(
                sourcery(&error),
                Error::TenantInCentral { aggregate: "order" }
            ),
            "{error}"
        );
        errors.push(error);
    }
    for error in refused::<Order>(Current::Outside).await {
        assert!(
            matches!(
                sourcery(&error),
                Error::Outside {
                    work: redhaven_sourcery::Work::Stream("order")
                }
            ),
            "{error}"
        );
        errors.push(error);
    }
    for error in refused::<Plan>(Current::Outside).await {
        assert!(
            matches!(
                sourcery(&error),
                Error::Outside {
                    work: redhaven_sourcery::Work::Stream("plan")
                }
            ),
            "{error}"
        );
        errors.push(error);
    }
    for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
        for error in refused::<Order>(tenant(&id)).await {
            assert!(
                matches!(
                    sourcery(&error),
                    Error::InvalidTenant { work: redhaven_sourcery::Work::Stream("order"), length: found } if *found == length
                ),
                "{error}"
            );
            errors.push(error);
        }
    }

    for error in errors {
        assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    }

    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    assert_eq!(tenant_rows("order", "7").await?, []);
    assert_eq!(tenant_rows("plan", "7").await?, []);
    Ok(())
}

#[test]
fn each_error_of_the_tenant_says_what_happened_and_names_the_fix() {
    let messages = [
        Error::Outside {
            work: redhaven_sourcery::Work::Stream("order"),
        },
        Error::CentralInTenant { aggregate: "plan" },
        Error::TenantInCentral { aggregate: "order" },
        Error::InvalidTenant {
            work: redhaven_sourcery::Work::Stream("order"),
            length: 64,
        },
        Error::UnknownScope {
            work: redhaven_sourcery::Work::Stream("order"),
        },
    ]
    .map(|error| error.to_string());

    assert_eq!(
        messages,
        [
            "the work on a stream of `order` is in no tenant and not in central; run it in its \
             tenant with the tenancy package: a queued job carries its tenant, and a task keeps \
             it only when the tenancy package spawns it",
            "the aggregate `plan` is central, and the work on its stream is in a tenant; run the \
             call in central with the tenancy package, or remove `const CENTRAL: bool = true` \
             from the aggregate so that each tenant has its own streams",
            "the aggregate `order` belongs to a tenant, and the work on its stream is in central; \
             run the call in the stream's tenant with the tenancy package, or give the aggregate \
             `const CENTRAL: bool = true` if it belongs to the platform",
            "the work on a stream of `order` is in a tenant whose ID has 64 characters, and a \
             tenant's ID has 1 to 63; give each tenant an ID of 1 to 63 characters",
            "the work on a stream of `order` is in a scope of `redhaven-tenant-contract` that this \
             version of Sourcery doesn't know; update `redhaven-sourcery`",
        ]
    );
}

#[laravel::test(app = common::create)]
async fn a_task_that_loses_the_scope_is_outside_and_writes_nothing() -> laravel::Result<()> {
    let attempts = attempts();

    let (framework, plain) = redhaven_tenant_contract::enter(tenant("acme"), async {
        #[expect(
            clippy::disallowed_methods,
            reason = "the test shows that the framework's spawn loses the tenant"
        )]
        let framework = laravel::task::spawn(async {
            let executed = stream::<Order>("7").execute(|order| order.place(1)).await;
            (executed.err(), stream::<Order>("7").state().await.err())
        });
        #[expect(
            clippy::disallowed_methods,
            reason = "the test shows that Tokio's spawn loses the tenant"
        )]
        let plain = tokio::spawn(async {
            let executed = stream::<Order>("7").execute(|order| order.place(1)).await;
            (executed.err(), stream::<Order>("7").state().await.err())
        });
        (framework.await, plain.await)
    })
    .await;

    for (executed, state) in [framework?, plain?] {
        for error in [executed, state] {
            let error = error.expect("the task is outside");
            assert!(
                matches!(
                    sourcery(&error),
                    Error::Outside {
                        work: redhaven_sourcery::Work::Stream("order")
                    }
                ),
                "{error}"
            );
        }
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    assert_eq!(tenant_rows("order", "7").await?, []);
    execute_in::<Order>(tenant("acme"), 1).await?;
    assert_eq!(tenant_rows("order", "7").await?, [row("acme", 1)]);
    Ok(())
}

/// A command that counts its runs.
fn counted(
    runs: &AtomicUsize,
    command: impl Fn(&Order) -> Result<Vec<OrderEvent>, OrderError>,
) -> impl Fn(&Order) -> Result<Vec<OrderEvent>, OrderError> {
    move |order| {
        runs.fetch_add(1, Ordering::Relaxed);
        command(order)
    }
}

/// The versions of the stream of `order` with the ID `id` in the tenant `tenant`, in order.
async fn versions_of(tenant: &str, id: &str) -> laravel::Result<Vec<i64>> {
    let rows = tenant_rows("order", id).await?.into_iter();
    Ok(rows
        .filter(|(of, _)| of == tenant)
        .map(|(_, version)| version)
        .collect())
}

#[laravel::test]
async fn writers_in_two_tenants_of_one_stream_append_each_version_once_in_each_tenant() {
    let deployment = Deployment::new("tenants_race");
    deployment
        .run(deployment.configure().create(), async || {
            let (rounds, writers) = (6, 6);
            for round in 0..rounds {
                let id = format!("race-{round}");
                let writers = ["acme", "globex"]
                    .into_iter()
                    .flat_map(|of| std::iter::repeat_n(of, writers));
                let work = writers.map(|of| {
                    let id = id.clone();
                    async move {
                        let execute =
                            async { stream::<Order>(id).execute(|order| order.place(1)).await };
                        (
                            of,
                            redhaven_tenant_contract::enter(tenant(of), execute).await,
                        )
                    }
                });
                let done = together(work).await;

                for error in done.iter().filter_map(|(_, done)| done.as_ref().err()) {
                    assert!(
                        matches!(
                            sourcery(error),
                            Error::Conflict {
                                aggregate: "order",
                                ..
                            }
                        ),
                        "{error}"
                    );
                }
                for of in ["acme", "globex"] {
                    let appended = done
                        .iter()
                        .filter(|(tenant, done)| *tenant == of && done.is_ok())
                        .count();
                    let expected: Vec<i64> = (1..=i64::try_from(appended).unwrap()).collect();
                    assert_eq!(versions_of(of, &id).await?, expected, "{of}");
                }
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_writer_neither_waits_for_nor_conflicts_with_an_open_append_of_another_tenant() {
    let deployment = Deployment::new("tenants_held");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                // A transaction of SQLite takes the whole file, whatever its tenant.
                return Ok(());
            }
            // A, in acme, holds version 1 of the stream `7` in an open transaction.
            let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut holder = common::spawn({
                let (held, release) = (Arc::clone(&held), Arc::clone(&release));
                let append_and_wait = async move {
                    db::transaction(async |_| {
                        stream::<Order>("7").execute(|order| order.place(5)).await?;
                        held.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                };
                redhaven_tenant_contract::enter(tenant("acme"), append_and_wait)
            });
            signalled(&held, &mut holder).await;

            // B, in globex, appends version 1 of the stream `7` while A's append is open.
            let runs = Arc::new(AtomicUsize::new(0));
            let writer = common::spawn({
                let runs = Arc::clone(&runs);
                let execute = async move {
                    stream::<Order>("7")
                        .execute(counted(&runs, |order| order.place(1)))
                        .await
                };
                redhaven_tenant_contract::enter(tenant("globex"), execute)
            });
            tokio::select! {
                done = writer => {
                    done??;
                }
                waited = lock_waits(1) => panic!("B waits for the lock of A's append: {waited:?}"),
            }
            release.notify_one();
            holder.await??;

            assert_eq!(runs.load(Ordering::Relaxed), 1);
            assert_eq!(
                tenant_rows("order", "7").await?,
                [row("acme", 1), row("globex", 1)]
            );
            Ok(())
        })
        .await;
}
