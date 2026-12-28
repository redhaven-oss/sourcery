//! The order of the shutdown of `sourcery:work`, in a process of its own: the visits in progress
//! end first, and then the shutdown's lease tick releases the lease. So do those of a process without
//! the lease. Only a process runs its ticks
//! and its shutdown, so this test runs the command in a child process of its own binary.

mod common;

use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};
use std::time::{Duration, Instant};

use common::deployment::{Deployment, driver};
use common::{Order, OrderPlaced, OrderShipped};
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Driver, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::{EventSet, Recorded, projector, stream};

/// The URL of the child's database. The child runs `sourcery:work` when it is set.
const CHILD: &str = "SOURCERY_SHUTDOWN_CHILD";
/// The file that the child's handler writes when it starts.
const STARTED: &str = "SOURCERY_SHUTDOWN_STARTED";
/// How long the child's handler runs after it starts.
const HANDLER: Duration = Duration::from_secs(3);
/// How long the test waits for each thing that it waits for.
const PATIENCE: Duration = Duration::from_secs(15);

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

#[projector(name = "drains")]
async fn drains(_: Placed, _: &Recorded) -> laravel::Result<()> {
    std::fs::write(std::env::var(STARTED)?, "")?;
    laravel::task::sleep(HANDLER).await;
    Ok(())
}

/// The name of the one test of this binary, as `--list` gives it to a test runner.
const TEST: &str = "the_visit_in_progress_ends_before_the_shutdown_releases_the_lease";

/// Runs the test, or `sourcery:work` in the child. It answers a test runner as libtest does:
/// `--list` names the test without running it, and a filter that names no part of it skips it.
fn main() -> ExitCode {
    if let Ok(url) = std::env::var(CHILD) {
        return work(url);
    }
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let ignored = arguments.iter().any(|argument| argument == "--ignored");
    if arguments.iter().any(|argument| argument == "--list") {
        if !ignored {
            println!("{TEST}: test");
        }
        return ExitCode::SUCCESS;
    }
    let mut filters = arguments
        .iter()
        .filter(|argument| !argument.starts_with('-'))
        .peekable();
    let chosen = filters.peek().is_none() || filters.any(|filter| TEST.contains(filter.as_str()));
    if chosen && !ignored {
        the_visit_in_progress_ends_before_the_shutdown_releases_the_lease();
    }
    ExitCode::SUCCESS
}

/// The child process, which a failure of the test kills: a child left running would hold the
/// test runner's output open.
struct Child(std::process::Child);

impl Drop for Child {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

/// Runs `sourcery:work`, the command of the child's arguments, on the database at `url`.
fn work(url: String) -> ExitCode {
    let mut app = ConnectionConfig::new(url);
    app.max_connections = 16;
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(redhaven_sourcery::SourceryServiceProvider);
        })
        .with_env("APP_ENV", "production")
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", app.clone());
        })
        .run()
}

fn the_visit_in_progress_ends_before_the_shutdown_releases_the_lease() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let deployment = Deployment::new("shutdown");
        let app = deployment.configure().create();
        deployment
            .run(app.clone(), async || {
                append().await?;
                let (mut child, started) = visiting(&deployment).await?;
                assert_ne!(holder().await?, "", "the child holds the lease");
                interrupt(&child)?;
                let interrupting = Instant::now();
                while !holder().await?.is_empty() {
                    assert!(
                        interrupting.elapsed() < PATIENCE,
                        "the shutdown of the child releases the lease"
                    );
                    laravel::task::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(
                    position().await?,
                    Some(1),
                    "the visit in progress committed its round before the lease was released: \
                     `sourcery:work` leaves the release to the shutdown's lease tick, which runs \
                     after the visits drain"
                );
                assert!(child.0.wait()?.success(), "the child stops with success");
                drop(std::fs::remove_file(&started));
                if driver() == Driver::Sqlite {
                    return Ok(());
                }

                append().await?;
                db::table("sourcery_poller")
                    .update(values! { holder: "0.7-another", beat: 1_i64 })
                    .await?;
                let (mut child, started) = visiting(&deployment).await?;
                assert_eq!(
                    holder().await?,
                    "0.7-another",
                    "it visits without the lease"
                );
                interrupt(&child)?;
                assert!(child.0.wait()?.success(), "the child stops with success");
                assert_eq!(position().await?, Some(2), "the visit in progress ended");
                drop(std::fs::remove_file(&started));
                Ok(())
            })
            .await;
    });
}

async fn append() -> laravel::Result<()> {
    redhaven_tenant_contract::enter(
        redhaven_tenant_contract::Current::Tenant("drain".into()),
        async { stream::<Order>("7").execute(|order| order.place(1)).await },
    )
    .await?;
    Ok(())
}

/// Starts `sourcery:work` in a child, and waits until its visit is in the handler.
async fn visiting(deployment: &Deployment) -> laravel::Result<(Child, PathBuf)> {
    let started = PathBuf::from(format!(
        "{}/shutdown-{}",
        env!("CARGO_TARGET_TMPDIR"),
        std::process::id()
    ));
    drop(std::fs::remove_file(&started));
    let child = Child(
        Command::new(std::env::current_exe()?)
            .arg("sourcery:work")
            .env(CHILD, deployment.url(60_000))
            .env(STARTED, &started)
            .stdout(Stdio::null())
            .spawn()?,
    );

    let waiting = Instant::now();
    while !started.exists() {
        assert!(
            waiting.elapsed() < PATIENCE,
            "the child's slot visits the tenant `drain`"
        );
        laravel::task::sleep(Duration::from_millis(10)).await;
    }
    Ok((child, started))
}

fn interrupt(child: &Child) -> laravel::Result<()> {
    let interrupted = Command::new("kill")
        .args(["-INT", &child.0.id().to_string()])
        .status()?;
    assert!(interrupted.success());
    Ok(())
}

async fn holder() -> laravel::Result<String> {
    Ok(db::table("sourcery_poller")
        .filter(col("id").eq(1_i16))
        .value("holder")
        .await?
        .unwrap_or_default())
}

async fn position() -> laravel::Result<Option<i64>> {
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq("drain") & col("projector").eq("drains"))
        .value("position")
        .await
}
