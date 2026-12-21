//! The measurements of §15 of the poller's design, shared by `tests/measure_one.rs` and
//! `tests/measure_five.rs`, which differ in their number of projectors. Each is `#[ignore]`: run
//! them with `cargo test --test measure_one -- --ignored --nocapture`.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use redhaven_sourcery::__private::Poller;
use redhaven_sourcery::stream;

use crate::common::Order;
use crate::common::deployment::Deployment;

/// The thread and the instant of each handler's run.
pub static HANDLED: Mutex<Vec<(String, Instant)>> = Mutex::new(Vec::new());

pub async fn handled() {
    tokio::task::yield_now().await;
    let thread = std::thread::current().name().unwrap_or("").to_owned();
    HANDLED.lock().unwrap().push((thread, Instant::now()));
}

fn summary(mut samples: Vec<Duration>) -> String {
    samples.sort();
    let at = |percent: usize| samples[(samples.len() - 1) * percent / 100];
    let mean = samples.iter().sum::<Duration>() / u32::try_from(samples.len()).unwrap();
    format!(
        "n {} mean {:?} p50 {:?} p90 {:?} max {:?}",
        samples.len(),
        mean,
        at(50),
        at(90),
        at(100)
    )
}

async fn append(tenants: usize) -> laravel::Result<()> {
    for n in 0..tenants {
        let tenant = redhaven_tenant_contract::Current::Tenant(format!("t{n}").as_str().into());
        redhaven_tenant_contract::enter(tenant, async {
            stream::<Order>("7").execute(|order| order.place(1)).await
        })
        .await?;
    }
    Ok(())
}

/// t0: the time of one visit of a tenant with one event, through `sourcery:slot:0`. No lease tick
/// runs in a test, so the loop renews the lease before each visit, outside the time it measures.
pub async fn t0(name: &'static str, projectors: usize) {
    let deployment = Deployment::new(name);
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            append(200).await?;
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            poller.lease_at(Instant::now(), Duration::ZERO).await?;
            let mut samples = Vec::new();
            for _ in 0..200 {
                poller.lease_at(Instant::now(), Duration::ZERO).await?;
                let started = Instant::now();
                app.tick("sourcery:slot:0").await?;
                samples.push(started.elapsed());
            }
            let signals: Vec<(String, i64, i32)> = laravel::db::table("sourcery_signals")
                .select(["tenant_id", "not_before", "attempts"])
                .get()
                .await?;
            println!(
                "t0 P={projectors}: {}; {} handled, {} signals left: {:?}",
                summary(samples),
                HANDLED.lock().unwrap().len(),
                signals.len(),
                signals.iter().take(3).collect::<Vec<_>>()
            );
            Ok(())
        })
        .await;
}

/// The gap between two visits on one slot, in the server's tick loop, with a backlog.
pub async fn gap(name: &'static str) {
    let deployment = Deployment::new(name);
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            append(400).await?;
            HANDLED.lock().unwrap().clear();
            let served = laravel::task::spawn(app.clone().serve("127.0.0.1:0"));
            let started = Instant::now();
            while HANDLED.lock().unwrap().len() < 400
                && started.elapsed() < Duration::from_secs(120)
            {
                laravel::task::sleep(Duration::from_millis(100)).await;
            }
            served.abort();
            let handled = HANDLED.lock().unwrap().clone();
            let mut threads: Vec<String> =
                handled.iter().map(|(thread, _)| thread.clone()).collect();
            threads.sort();
            threads.dedup();
            let mut intervals = Vec::new();
            for thread in &threads {
                let at: Vec<Instant> = handled
                    .iter()
                    .filter(|(of, _)| of == thread)
                    .map(|(_, at)| *at)
                    .collect();
                intervals.extend(at.windows(2).map(|pair| pair[1] - pair[0]));
            }
            println!(
                "visit to visit on one slot, {} slots {:?}: {}",
                threads.len(),
                threads,
                summary(intervals)
            );
            Ok(())
        })
        .await;
}

/// The CPU time of the process over 60 seconds while the holder's 4 slots have no work.
pub async fn idle(name: &'static str) {
    fn cpu() -> Duration {
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        let fields: Vec<&str> = stat
            .rsplit(')')
            .next()
            .unwrap()
            .split_whitespace()
            .collect();
        let ticks: u64 = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
        Duration::from_millis(ticks * 10)
    }
    let deployment = Deployment::new(name);
    let app = deployment.configure().create();
    deployment
        .run(app.clone(), async || {
            let served = laravel::task::spawn(app.clone().serve("127.0.0.1:0"));
            laravel::task::sleep(Duration::from_secs(10)).await;
            let poller = Poller::clone(&*app.resolve::<Poller>().await);
            assert!(poller.holds(), "the server took the free lease");
            let before = cpu();
            laravel::task::sleep(Duration::from_secs(60)).await;
            let spent = cpu().checked_sub(before).unwrap();
            served.abort();
            println!(
                "idle, 4 slots, 60 s: CPU {spent:?} ({:.3} %)",
                spent.as_secs_f64() / 60.0 * 100.0
            );
            Ok(())
        })
        .await;
}
