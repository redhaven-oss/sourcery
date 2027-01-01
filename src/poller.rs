use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Poll, Wake, Waker};
use std::time::{Duration, Instant};

use laravel::config::app::Environment;
use laravel::config::{Config, Env};
use laravel::console::{Console, clap};
use laravel::container::{Container, Inject, Registrar};
use laravel::context::Context;
use laravel::db::{self, Driver};
use laravel::foundation::{Host, ServiceProvider};
use laravel::time::{Timestamp, ToSpan};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::build::{self, Builder, Job, Request};
use crate::erase::{Known, erase_and_tell};
use crate::error::{Error, Reach};
use crate::lease::{self, Lease, Plan, Step, Watch};
use crate::list::List;
use crate::make::{Install, MakeAggregate, MakeProjector, MakeReactor};
use crate::order::{self, End, LIMITS, Limits, Positioned, SLOT};
use crate::projector::{
    self, Ended, Lane, Part, Projector, Ran, Together, of_the_environment, wait,
};
use crate::queue::{self, Claimed, Due, Next, PAGE, Settings};
use crate::reactor;
use crate::stop::{self, Act, CONTROL, Slot, TIMES, Tally, Times, Verdict, Watched};
use crate::tenant::{self, Reached, in_central, in_tenant};

laravel::db::migrations!(fn migrations = "migrations");

const VISITS: usize = 8;
const BUILD: &str = "sourcery::build";
const LEASE: &str = "sourcery:lease";
const WORK: &str = "sourcery:work";
const WATCHDOG: &str = "sourcery:watchdog";
const REACTIONS: &str = "sourcery:reactions";
const CONTROLS: u32 = 2;
const POLL: Duration = Duration::from_millis(200);
const WAIT_FOR_A_TENANT: Duration = Duration::from_secs(1);
const QUEUE: usize = 500;
const BUDGET: Duration = Duration::from_secs(2);
const FLOOR: Duration = Duration::from_millis(100);
const SOON_MILLISECONDS: i64 = 1_000;
const TRAIL: Duration = Duration::from_secs(30);
const LONG: Duration = Duration::from_secs(15);
const RESET: Duration = Duration::from_secs(60);
const SLOT_IDLE: Duration = Duration::from_secs(5);
const THE_STEP: &str = "the step";
const THE_VISIT: &str = "the visit";
const FAILING_AT: u32 = 5;
const FAILING_EVERY: u32 = 12;
const PREFERENCE_STEP: Duration = Duration::from_secs(3);
const MYSQL_SESSION: &str = "SET SESSION transaction_isolation = IF(@@SESSION.sql_log_bin AND \
    @@GLOBAL.log_bin AND @@SESSION.binlog_format = 'STATEMENT', @@SESSION.transaction_isolation, \
    'READ-COMMITTED'), innodb_lock_wait_timeout = 10, lock_wait_timeout = 10, wait_timeout = 10";
const MARIADB_ISOLATION: &str = "BEGIN NOT ATOMIC IF NOT (@@SESSION.sql_log_bin AND \
    @@GLOBAL.log_bin AND @@SESSION.binlog_format = 'STATEMENT') THEN SET SESSION TRANSACTION \
    ISOLATION LEVEL READ COMMITTED; ELSEIF EXISTS (SELECT 1 FROM information_schema.SYSTEM_VARIABLES \
    WHERE VARIABLE_NAME = 'INNODB_SNAPSHOT_ISOLATION') THEN EXECUTE IMMEDIATE 'SET SESSION \
    innodb_snapshot_isolation = OFF'; END IF; END";
const MARIADB_LIMITS: &str = "SET SESSION innodb_lock_wait_timeout = 10, lock_wait_timeout = 10, \
    idle_transaction_timeout = 10";

/// Runs Sourcery in the background, in each process that serves requests, works a queue, or
/// runs `sourcery:work`.
///
/// Add it to the application's providers, as
/// `.with_providers(|providers| { providers.add(redhaven_sourcery::SourceryServiceProvider); })`.
/// Without it, [`state`](crate::Stream::state) and [`execute`](crate::Stream::execute) return
/// [`Error::NoProvider`]. With a tenancy package that can't run background work in its tenants,
/// as Tenantry 0.12, the application doesn't boot: it fails with [`Error::NoVisits`].
///
/// It adds a migration of the application, which creates two tables: `sourcery_signals` and
/// `sourcery_poller`. Run `laravel migrate` after you add it.
///
/// Each append adds a signal to `sourcery_signals`, in its own transaction: a row that says that
/// the tenant has work. Two kinds of process poll the signals and visit the tenants: each process
/// that runs `sourcery:work`, and the holder of the lease, the one row of `sourcery_poller`. On
/// SQLite, only the holder does. The holder alone also runs the builder, queues the reactions, and
/// reports visits that lag. It renews the lease each second. A lease that no holder renewed for 20
/// seconds goes to another process. A process that stops waits for its visits in progress, then
/// releases its lease, and the next takes it within a few seconds. The server waits 6 seconds for a
/// free lease, a queue worker 3, and `sourcery:work` none, so the first that is up takes it. Other
/// commands never poll. An append checks the lease in the background, once a minute at most, and
/// reports [`Error::NoPoller`] when no process renewed it for 60 seconds.
///
/// A process visits each tenant whose signal is due, one visit at a time for each tenant. A visit
/// first replaces the tenant's signals with one that is due in 30 seconds or more. While that time
/// is ahead, no process visits the tenant. The end of the visit deletes that signal. So the tenant
/// of a process that died is visited again within about 30 seconds, or after the wait of its last
/// failure, if that is longer. A visit that lasts longer than that can run beside a second one of
/// its tenant. The locks of the rounds keep each event projected once and in order. A visit runs
/// the step that gives the tenant's new events their positions, then each projector, in the order
/// of their stored names, for 2 seconds at most. Each part gets its share of the 2 seconds, and 100
/// milliseconds at least. The projectors of a tenant that are at the same event share one round and
/// one commit. When that round fails, the visit runs each of them in a round of its own. A visit
/// that leaves work signals the tenant again. When a signal that is due waits a minute for its
/// visit, the holder reports [`Error::VisitsLagging`], again each hour while it lasts.
///
/// `SOURCERY_VISITS` sets how many visits a process runs at once, in slots: 8 by default. On
/// SQLite, one runs at a time, on the application's connection. Elsewhere, each slot has a
/// connection of its own, `sourcery_visit_<n>_<k>`, with lock waits of 10 seconds at most. On MySQL
/// and MariaDB it runs at READ COMMITTED, unless the binary log is in statement format: then it
/// keeps REPEATABLE READ. Each round on MySQL and MariaDB reads its session's lock wait first: a
/// value other than 10 seconds means a proxy that shares server sessions between clients, and fails
/// the visit. A slot runs its visits on a thread of its own, on the application's runtime. The same
/// thread waits for the slot's connection, so an answer of the database wakes no other thread. Each
/// visit runs in a new context of the application, so a `laravel::once` of a handler lasts one
/// visit.
///
/// Keep the 8 visits when the database is near. When it is in another zone or region, try 16 to 32.
/// Each visit uses a database connection. Too many visits near the database slow the appends. More
/// visits do nothing for a program with one tenant.
///
/// To run several workers, start `sourcery:work` once for each worker:
///
/// - Raise `SOURCERY_VISITS` first. One process can run many visits that wait for the database.
/// - More workers are for projectors that need much processor time, also on more servers, and for a
///   faster recovery: the other workers go on while one is down.
/// - The visits of all workers add up, and each visit uses a database connection.
/// - A web server or a queue worker that holds the lease visits too.
/// - More workers don't speed up one tenant.
/// - When a worker dies, its tenants wait up to 30 seconds.
/// - Before 0.7, only one `sourcery:work` visited, and the others were spares. Now each one visits.
/// - While a process of an earlier version holds the lease, the other workers wait as spares.
///
/// A projector that is more than 200 events behind when it is new for a tenant, or replays, is
/// building there. A visit of the tenant leaves it out, and the builder of the lease's holder runs
/// it:
///
/// - When a process takes the lease, the builder looks for each tenant with events that has no
///   checkpoint of a projector, or one of a lower revision, and builds it, also when it has few
///   events or no new ones.
/// - A quarter of the slots, rounded up, build first, and visit when no build is ready. So of 8
///   slots, 2 build, and the other 6 only visit. With one slot, as on SQLite, a build and a
///   visit take turns.
/// - A build runs one projector for one tenant at a time, for 2 seconds at most, and then the next.
///   It has the retries and the hard stop of a visit.
/// - A build ends for the tenant with the round that reads the last event. After that, the visits
///   of the tenant run the projector.
/// - When a cycle over the building checkpoints changed nothing, the builder waits 10 seconds.
/// - Each hour of a build, the log gets a line at the level info, with the target
///   `sourcery::build`: how many checkpoints are building, for how long, how many events they are
///   behind, how many the last hour drained, and when the build ends at this rate. A build that
///   drained none is reported as [`Error::Lagging`].
///
/// Each part of a visit, the step or a projector, has a hard stop:
///
/// - After 20 seconds, the visit cancels the part's statement on the connection
///   `sourcery_control`, and ends its handler. The round rolls back and counts as an attempt.
/// - A handler that blocks its thread can't be ended so. After 25 seconds, the process kills the
///   database session of its round. When the handler returns, the round counts as an attempt.
///   `<k>` in the name of the slot's connection goes up by one, and the tenant's next visit comes
///   30 seconds after the visit started.
/// - A handler that didn't return 5 seconds later is hung. The projector stops for the tenant, and
///   Sourcery reports [`Error::ProjectorStopped`], again each hour. While its thread lives, the
///   process runs the projector for no tenant, visits no tenant, and holds no lease. So another
///   process has to visit. Rust can't end a thread: restart the process to free it.
/// - A hard stop of a round that projectors share counts no attempt. The projector whose handler ran
///   gets rounds of its own for an hour in that process, and its next stop there counts.
/// - A cancel or a kill that can't reach the database counts nothing.
/// - SQLite has no session to cancel or to kill, so only the handler ends. A statement in progress
///   runs to its end. A hung round holds the write lock of the file, so its stop is recorded, and
///   the lease released, once the handler returns.
///
/// The holder also puts the job of each new reaction on the queue, 500 each second at most, and
/// the queue workers run them, as the [crate docs](crate#reactors) say.
///
/// Each minute at most, each process reports [`Error::RoundStopped`] for its rounds of a projector
/// that ended in a lock wait, sat idle, or ran 20 seconds.
///
/// It adds nine commands. `sourcery:work` is a worker: it visits tenants until it is stopped.
/// `sourcery:restart <projector> [tenant]` enters the tenant through the tenancy package, clears
/// the failure and the stop of the projector's checkpoint there, and signals the tenant, so that
/// the next visit runs the projector. Without a tenant, it restarts the projector for no tenant.
/// `sourcery:replay <projector> [--tenant=<id>]` asks for a replay of the projector for the tenant,
/// or for each tenant that has a checkpoint, and the builder runs it, as the [crate
/// docs](crate#replay) say. `sourcery:erase <person> --tenant=<id>` erases a person of the tenant,
/// as [`personal::erase`](crate::personal::erase) does. With a tenancy package, it needs
/// `--tenant`. `sourcery:list [--json]` lists each projector and each reactor of the program.
/// `make:aggregate <name>`, `make:projector <name> <aggregate>`, and
/// `make:reactor <name> <aggregate>` each write the file of a new one in `src/`, as the [crate
/// docs](crate#commands-that-write-code) say. `sourcery:install` writes the migrations that the
/// application lacks.
pub struct SourceryServiceProvider;

impl ServiceProvider for SourceryServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(Settings {
            visits: visits(env.get::<usize>("SOURCERY_VISITS")),
        });
    }

    fn register(&self, app: &mut Registrar) {
        let slots = app
            .config()
            .get::<Settings>()
            .map_or(VISITS, |settings| settings.visits);
        app.instance(Poller::started());
        if app.config().app.env != Environment::Testing {
            app.instance(Watch::default());
        }
        app.migrations().add(migrations());
        app.ticks()
            .every(1.second(), lease_tick)
            .name(LEASE)
            .run_on_shutdown();
        app.ticks().every(1.second(), watchdog_tick).name(WATCHDOG);
        app.ticks()
            .every(1.second(), reactions_tick)
            .name(REACTIONS);
        for n in 0..slots {
            app.ticks()
                .every(1.microsecond(), move |poller: Inject<Poller>| {
                    slot_tick(poller, n, slots)
                })
                .name(format!("sourcery:slot:{n}"));
        }
        app.commands().add::<Polling>();
        app.commands().add::<Restart>();
        app.commands().add::<Replay>();
        app.commands().add::<Erase>();
        app.commands().add::<List>();
        app.commands().add::<Install>();
        app.commands().add::<MakeAggregate>();
        app.commands().add::<MakeProjector>();
        app.commands().add::<MakeReactor>();
    }

    async fn boot(&self, _: &Container) -> laravel::Result<()> {
        Ok(tenant::visits().await?)
    }
}

fn visits(set: Option<usize>) -> usize {
    set.unwrap_or(VISITS).max(1)
}

#[derive(clap::Parser)]
#[command(
    name = "sourcery:work",
    about = "Polls Sourcery's signals and visits each tenant with work, until it is stopped"
)]
struct Polling;

#[laravel::console::command(with_ticks)]
impl Polling {
    async fn handle(self, console: &mut Console, poller: Inject<Poller>) -> laravel::Result<()> {
        let shutdown = console.trap_shutdown()?;
        poller.work(async move { shutdown.wait().await }).await
    }
}

#[derive(clap::Parser)]
#[command(
    name = "sourcery:restart",
    about = "Restarts a projector for a tenant, then signals the tenant so that a visit runs it"
)]
struct Restart {
    #[arg(help = "The stored name of the projector")]
    projector: String,
    #[arg(help = "The tenant's ID; without it, the projector restarts for no tenant")]
    tenant: Option<String>,
}

#[laravel::console::command]
impl Restart {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let tenant = self.tenant.unwrap_or_default();
        restart(&self.projector, &tenant).await?;
        console.line(restarted(&self.projector, &tenant));
        Ok(())
    }
}

fn restarted(projector: &str, tenant: &str) -> String {
    if tenant.is_empty() {
        format!("Restarted `{projector}` for no tenant; a visit runs it.")
    } else {
        format!("Restarted `{projector}` for the tenant `{tenant}`; a visit runs it.")
    }
}

async fn restart(projector: &str, tenant: &str) -> laravel::Result<()> {
    let name = projector.to_owned();
    let work = async move { projector::restart(&name).await };
    let (reached, restarted) = in_tenant(tenant, work).await;
    match (reached?, restarted) {
        (Reached::Yes, Some(restarted)) => restarted?,
        (Reached::Gone, _) => {
            return Err(laravel::Error::msg(format!(
                "the tenancy package has no tenant `{tenant}`"
            )));
        }
        _ => {
            return Err(laravel::Error::msg(format!(
                "the tenancy package couldn't run work in the tenant `{tenant}` now; run \
                 `sourcery:restart {projector} {tenant}` again"
            )));
        }
    }
    queue::signal(tenant).await
}

#[derive(clap::Parser)]
#[command(
    name = "sourcery:replay",
    about = "Asks for a replay of a projector from the first event, which the background runs"
)]
struct Replay {
    #[arg(help = "The stored name of the projector")]
    projector: String,
    #[arg(
        long,
        help = "The tenant's ID; without it, the projector replays for each tenant with a \
                checkpoint, and `--tenant=` is no tenant"
    )]
    tenant: Option<String>,
}

#[laravel::console::command]
impl Replay {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let projector = projector::replayable(&self.projector)?.name();
        let tenants = match self.tenant {
            Some(tenant) => {
                replay_one(projector, &tenant).await?;
                1
            }
            None => replay_each(projector).await?,
        };
        console.line(format!(
            "Asked for a replay of `{projector}` for {tenants} tenants; the background begins it \
             within about 10 seconds when it builds nothing else, and a tenant's tables keep \
             their rows until its replay begins."
        ));
        Ok(())
    }
}

#[derive(clap::Parser)]
#[command(
    name = "sourcery:erase",
    about = "Erases the personal data of a person, and closes the person for ever"
)]
struct Erase {
    #[arg(help = "The ID of the person, as `Personal::new` got it")]
    person: String,
    #[arg(
        long,
        help = "The tenant's ID; `--tenant=` is no tenant, as is an application without a \
                tenancy package"
    )]
    tenant: Option<String>,
}

#[laravel::console::command]
impl Erase {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let person = self.person;
        if self.tenant.is_none() && tenant::has_a_tenancy_package() {
            return Err(laravel::Error::msg(format!(
                "each tenant has people of its own, so name the tenant, as in \
                 `sourcery:erase {person} --tenant=acme`; `--tenant=` is no tenant"
            )));
        }
        let tenant = self.tenant.unwrap_or_default();
        let (reached, erased) = in_tenant(&tenant, erase_and_tell(person.clone())).await;
        let known = match (reached?, erased) {
            (Reached::Yes, Some(erased)) => erased?,
            (Reached::Gone, _) => {
                return Err(laravel::Error::msg(format!(
                    "the tenancy package has no tenant `{tenant}`"
                )));
            }
            _ => {
                return Err(laravel::Error::msg(format!(
                    "the tenancy package couldn't run work in the tenant `{tenant}` now; run \
                     `sourcery:erase {person} --tenant={tenant}` again"
                )));
            }
        };
        let of = if tenant.is_empty() {
            "no tenant".to_owned()
        } else {
            format!("the tenant `{tenant}`")
        };
        match known {
            Known::Yes => console.line(format!("Erased the person `{person}` of {of}.")),
            Known::No => console.warn(format!(
                "Sourcery had no data of a person `{person}` of {of}, so check the ID. The ID is \
                 closed now. If it was wrong, delete its row of `sourcery_people`."
            )),
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Yes,
    NoCheckpoint,
    Gone,
    Later,
}

async fn ask_for_a_replay(projector: &'static str, tenant: &str) -> laravel::Result<Asked> {
    let (reached, replays) = in_tenant(tenant, projector::replay(projector)).await;
    match (reached?, replays) {
        (Reached::Yes, Some(Ok(true))) => Ok(Asked::Yes),
        (Reached::Yes, Some(Ok(false))) => Ok(Asked::NoCheckpoint),
        (Reached::Yes, Some(Err(error))) => match error.downcast_ref::<Error>() {
            Some(Error::TenantUnreachable { reach, .. }) => Ok(match reach {
                Reach::Gone => Asked::Gone,
                Reach::Later => Asked::Later,
            }),
            _ => Err(error),
        },
        (Reached::Gone, _) => Ok(Asked::Gone),
        _ => Ok(Asked::Later),
    }
}

async fn replay_one(projector: &'static str, tenant: &str) -> laravel::Result<()> {
    let error = match ask_for_a_replay(projector, tenant).await? {
        Asked::Yes => return Ok(()),
        Asked::NoCheckpoint => format!(
            "`{projector}` has no checkpoint for the tenant `{tenant}`, so there is nothing to \
             replay: its first run handles each event"
        ),
        Asked::Gone => format!("the tenancy package has no tenant `{tenant}`"),
        Asked::Later => format!(
            "the tenancy package couldn't run work in the tenant `{tenant}` now; run \
             `sourcery:replay {projector} --tenant={tenant}` again"
        ),
    };
    Err(laravel::Error::msg(error))
}

async fn replay_each(projector: &'static str) -> laravel::Result<usize> {
    let mut replays = 0;
    let mut held = Vec::new();
    let mut after = None;
    loop {
        let page = in_central(build::with_a_checkpoint(projector, after)).await?;
        let full = page.len() == PAGE;
        after = page.last().cloned();
        for tenant in page {
            match ask_for_a_replay(projector, &tenant).await? {
                Asked::Yes => replays += 1,
                Asked::NoCheckpoint | Asked::Gone => {}
                Asked::Later => held.push(tenant),
            }
        }
        if !full {
            break;
        }
    }
    if held.is_empty() {
        return Ok(replays);
    }
    let commands: Vec<_> = held
        .iter()
        .map(|tenant| format!("`sourcery:replay {projector} --tenant={tenant}`"))
        .collect();
    Err(laravel::Error::msg(format!(
        "asked for a replay of `{projector}` for {replays} tenants, and the tenancy package \
         couldn't run work in {} more now; run {}",
        held.len(),
        commands.join(", ")
    )))
}

async fn watchdog_tick(poller: Inject<Poller>) {
    poller.watch_parts_at(Instant::now());
}

async fn reactions_tick(poller: Inject<Poller>) -> laravel::Result<()> {
    poller.queue_reactions_at(Instant::now()).await
}

async fn lease_tick(poller: Inject<Poller>) -> laravel::Result<()> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the empty task only asks whether the application still takes work"
    )]
    let stops = laravel::task::background(async { Ok(()) }).is_err();
    if stops {
        return poller.release().await;
    }
    let Some(wait) = laravel::foundation::host().as_ref().and_then(preference) else {
        return Ok(());
    };
    poller.lease_at(Instant::now(), wait).await
}

fn preference(host: &Host) -> Option<Duration> {
    match host {
        Host::Command(name) if name == WORK => Some(Duration::ZERO),
        Host::Worker { .. } => Some(PREFERENCE_STEP),
        Host::Server => Some(PREFERENCE_STEP * 2),
        Host::Command(_) => None,
    }
}

async fn slot_tick(poller: Inject<Poller>, n: usize, slots: usize) -> laravel::Result<()> {
    let poller = Poller::clone(&poller);
    let sqlite = db::default_connection()?.driver() == Driver::Sqlite;
    if n > 0 && sqlite {
        laravel::task::sleep(WAIT_FOR_A_TENANT).await;
        return Ok(());
    }
    let share = share_of_a_build(n, if sqlite { 1 } else { slots });
    match poller.next(share).await? {
        None => Ok(()),
        Some(Work::Visit(tenant)) => {
            let (visiting, of) = (poller.clone(), tenant.clone());
            let done = poller
                .dispatch(
                    n,
                    |slot| read_signals(slot, tenant.clone()),
                    |slot, read| visit(visiting, of, slot, read),
                )
                .await;
            poller.visited(&tenant);
            done
        }
        Some(Work::Build(job)) => {
            poller.build(n, job).await;
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Share {
    Nothing,
    First,
    EachSecondVisit,
}

fn share_of_a_build(n: usize, slots: usize) -> Share {
    if slots == 1 {
        Share::EachSecondVisit
    } else if n < slots.div_ceil(4) {
        Share::First
    } else {
        Share::Nothing
    }
}

type OnThread = Box<dyn FnOnce(&Runtime) + Send>;

#[doc(hidden)]
#[derive(Clone)]
pub struct Poller(Arc<Shared>);

struct Shared {
    lease: Mutex<Lease>,
    queue: Mutex<Queue>,
    builder: Mutex<Builder>,
    filled: Notify,
    threads: Mutex<Vec<Option<Thread>>>,
    times: Mutex<Times>,
    tally: Mutex<Tally>,
    owed: Mutex<Vec<Owed>>,
    apart: Mutex<HashMap<(String, &'static str), Instant>>,
    started: Timestamp,
    reactions: Mutex<Reactions>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Reactions {
    registered: bool,
    reported: Option<Instant>,
}

#[derive(Clone)]
struct Thread {
    jobs: UnboundedSender<OnThread>,
    slot: Slot,
}

#[derive(Clone, Debug)]
struct Owed {
    projector: &'static str,
    tenant: String,
    position: i64,
    error: String,
}

#[derive(Debug, Default)]
struct Queue {
    order_of_a_worker: Option<RandomState>,
    tenants: VecDeque<String>,
    queued: HashMap<String, i64>,
    in_flight: HashSet<String>,
    polling: bool,
    polled: Option<Instant>,
    full: bool,
    built: bool,
    stamp: Option<Instant>,
    marks: Marks,
    lag: Lag,
}

#[derive(Debug, Default)]
struct Marks {
    due: Trail,
    later: Trail,
    reset: Option<Instant>,
}

#[derive(Debug, Default)]
struct Lag {
    marker: Option<(Instant, i64)>,
    reported: Option<Instant>,
}

#[derive(Debug, Default)]
struct Trail(VecDeque<(Instant, i64)>);

#[derive(Debug, PartialEq, Eq)]
enum Turn {
    Take(String),
    Build(Job),
    Poll,
    Read(Request),
    Wait,
}

enum Work {
    Visit(String),
    Build(Job),
}

impl Poller {
    fn started() -> Self {
        Self(Arc::new(Shared {
            lease: Mutex::new(Lease::of(lease::name())),
            queue: Mutex::new(Queue::default()),
            builder: Mutex::new(Builder::default()),
            filled: Notify::new(),
            threads: Mutex::new(Vec::new()),
            times: Mutex::new(TIMES),
            tally: Mutex::new(Tally::default()),
            owed: Mutex::new(Vec::new()),
            apart: Mutex::new(HashMap::new()),
            started: Timestamp::now(),
            reactions: Mutex::new(Reactions::default()),
        }))
    }

    fn lease(&self) -> std::sync::MutexGuard<'_, Lease> {
        self.0.lease.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.0.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn builder(&self) -> std::sync::MutexGuard<'_, Builder> {
        self.0
            .builder
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn threads(&self) -> std::sync::MutexGuard<'_, Vec<Option<Thread>>> {
        self.0
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn slots(&self) -> Vec<Slot> {
        let threads = self.threads();
        threads
            .iter()
            .flatten()
            .map(|thread| thread.slot.clone())
            .collect()
    }

    fn owed(&self) -> std::sync::MutexGuard<'_, Vec<Owed>> {
        self.0.owed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn apart(&self) -> std::sync::MutexGuard<'_, HashMap<(String, &'static str), Instant>> {
        self.0.apart.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_apart(
        &self,
        tenant: &str,
        projectors: impl IntoIterator<Item = &'static str>,
        lasts: Duration,
    ) {
        let until = Instant::now() + lasts;
        let mut apart = self.apart();
        for projector in projectors {
            apart.entry((tenant.to_owned(), projector)).or_insert(until);
        }
    }

    fn is_apart(&self, tenant: &str, projector: &'static str) -> bool {
        self.apart().contains_key(&(tenant.to_owned(), projector))
    }

    fn times(&self) -> Times {
        *self.0.times.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the times of the hard stop, of the reports, and of the builder, for a test that can't
    /// wait for them. A visit uses the times of its start.
    pub fn use_times(&self, change: impl FnOnce(&mut Times)) {
        change(&mut self.0.times.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// Runs the watchdog tick at `now`: it kills the session of each part that runs too long,
    /// stops the projector of each part that hangs, and reports the rounds that were stopped. And
    /// it lets each projector whose time alone ended share its rounds again.
    pub fn watch_parts_at(&self, now: Instant) {
        self.apart()
            .retain(|_, until| !until.saturating_duration_since(now).is_zero());
        for slot in self.slots() {
            match slot.act(now) {
                Act::Nothing => {}
                Act::Kill(kill) => {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the kill of a session has no tenant"
                    )]
                    laravel::task::spawn(async move { slot.kill(kill).await });
                }
                Act::Hung(part) => {
                    let error = hung(&part);
                    laravel::report(hung_report(&part, error.clone()));
                    if let (Some(projector), Some(position)) = (part.projector, part.position) {
                        self.owed().push(Owed {
                            projector,
                            tenant: part.tenant,
                            position,
                            error,
                        });
                    }
                }
                Act::StillHung(part) => {
                    let error = still_hung(now.saturating_duration_since(part.started));
                    laravel::report(hung_report(&part, error));
                }
            }
        }
        let owed = std::mem::take(&mut *self.owed());
        for stop in owed {
            #[expect(
                clippy::disallowed_methods,
                reason = "`stop_hung` enters the tenant of the part"
            )]
            laravel::task::spawn(self.clone().stop_hung(stop));
        }
        self.report_rounds(now, self.times().minute);
    }

    async fn stop_hung(self, stop: Owed) {
        let Owed {
            projector,
            position,
            error,
            ..
        } = stop.clone();
        let tenant = stop.tenant.clone();
        let record = projector::record_hung(projector, position, error);
        let done = if db::manager().configuration(CONTROL).is_ok() {
            Box::pin(db::using_connection(CONTROL, async move {
                in_tenant(&tenant, record).await
            }))
            .await
        } else {
            in_tenant(&tenant, record).await
        };
        if !recorded(&done) {
            self.owed().push(stop);
        }
    }

    fn reactions(&self) -> std::sync::MutexGuard<'_, Reactions> {
        self.0
            .reactions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs the tick of the reactions at `now`. It starts each new reactor once, and the holder of
    /// the lease puts a job for each reaction that is due on the queue.
    ///
    /// # Errors
    ///
    /// The database's error, the queue's, or [`Error::NotMigrated`].
    pub async fn queue_reactions_at(&self, now: Instant) -> laravel::Result<()> {
        let reactors = reactor::reactors();
        if reactors.is_empty() {
            return Ok(());
        }
        if !self.reactions().registered {
            in_central(reactor::register(reactors, self.0.started)).await?;
            self.reactions().registered = true;
        }
        if !self.valid(now) {
            return Ok(());
        }
        let due = in_central(reactor::due()).await?;
        let hour = self.times().hour;
        let said = |at| now.saturating_duration_since(at) < hour;
        if reactor::waited(&due) && !self.reactions().reported.is_some_and(said) {
            let reactions = in_central(reactor::how_many_waited()).await?;
            laravel::report(Error::ReactionsWaiting { reactions });
            self.reactions().reported = Some(now);
        }
        laravel::queue::bulk(due.iter().map(|due| due.react.clone())).await?;
        in_central(reactor::queued(due)).await
    }

    fn hangs(&self) -> bool {
        self.slots().iter().any(|slot| slot.hung().is_some())
    }

    fn skips(&self, projector: &str) -> bool {
        let hangs = |part: Watched| part.projector == Some(projector);
        self.slots().iter().filter_map(Slot::hung).any(hangs)
    }

    fn tally(&self) -> std::sync::MutexGuard<'_, Tally> {
        self.0.tally.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn report_rounds(&self, now: Instant, minute: Duration) {
        let due = self.tally().due(now, minute);
        for report in due {
            laravel::report(report);
        }
    }

    /// Whether the lease of this poller is valid at `now`.
    #[must_use]
    pub fn valid(&self, now: Instant) -> bool {
        self.lease().valid(now)
    }

    fn works(&self) -> bool {
        self.queue().order_of_a_worker.is_some()
            && !self.hangs()
            && self.lease().leaves_visits_to_workers()
    }

    /// Whether this poller holds the lease, valid or not.
    #[must_use]
    pub fn holds(&self) -> bool {
        self.lease().holds()
    }

    /// The holder's name of this poller in `sourcery_poller`.
    #[must_use]
    pub fn me(&self) -> String {
        self.lease().me().to_owned()
    }

    /// Runs the lease tick at `now`, for a process that waits `wait` for a free lease.
    ///
    /// # Errors
    ///
    /// The database's error.
    pub async fn lease_at(&self, now: Instant, wait: Duration) -> laravel::Result<()> {
        if self.hangs() {
            return self.release().await;
        }
        let stamp = self.queue().stamp;
        let (plan, me) = {
            let mut lease = self.lease();
            (lease.plan(now, stamp), lease.me().to_owned())
        };
        let lapsed = match plan {
            Plan::Renew => {
                let rows = lease::renew(&me).await?;
                if self.lease().renewed(now, rows) {
                    return Ok(());
                }
                true
            }
            Plan::Look { lapsed } => lapsed,
        };
        if lapsed {
            self.queue().clear();
            self.report_rounds(now, Duration::ZERO);
        }
        let (holder, beat) = lease::read().await?;
        let step = self.lease().standby(now, wait, holder, beat);
        if let Step::Take { holder, beat } = step {
            let rows = lease::take(&me, &holder, beat).await?;
            if self.lease().taken(now, rows) {
                self.queue().take_over(now);
                self.builder().start(now, names());
                self.0.filled.notify_waiters();
            }
        }
        Ok(())
    }

    /// The body of `sourcery:work`: from now on, the ticks of this process visit tenants, with the
    /// lease or without it. On `SQLite`, only the holder of the lease visits. It takes a free lease
    /// at once, as a process that waits for none, and returns when `shutdown` is done. The ticks
    /// renew the lease and run the visits in between. The process then waits for the visits in
    /// progress, and the lease tick of its shutdown releases the lease.
    ///
    /// # Errors
    ///
    /// The database's error.
    pub async fn work(&self, shutdown: impl Future<Output = ()>) -> laravel::Result<()> {
        if db::default_connection()?.driver() != Driver::Sqlite {
            self.queue().order_of_a_worker = Some(RandomState::new());
        }
        self.lease_at(Instant::now(), Duration::ZERO).await?;
        shutdown.await;
        Ok(())
    }

    /// Releases the lease, if this poller holds it.
    ///
    /// # Errors
    ///
    /// The database's error.
    pub async fn release(&self) -> laravel::Result<()> {
        self.report_rounds(Instant::now(), Duration::ZERO);
        let me = {
            let lease = self.lease();
            if !lease.holds() {
                return Ok(());
            }
            lease.me().to_owned()
        };
        lease::release(&me).await?;
        self.lease().lose();
        self.queue().clear();
        Ok(())
    }

    fn turn(&self, share: Share, now: Instant) -> Turn {
        let mut queue = self.queue();
        if queue.builds(share, now) {
            let Times { pause, hour, .. } = self.times();
            match self.builder().turn(now, pause, hour) {
                build::Turn::Take(job) => {
                    queue.built = true;
                    return Turn::Build(job);
                }
                build::Turn::Read(request) => return Turn::Read(request),
                build::Turn::Wait => {}
            }
        }
        queue.turn(now)
    }

    async fn next(&self, share: Share) -> laravel::Result<Option<Work>> {
        let deadline = Instant::now() + WAIT_FOR_A_TENANT;
        loop {
            let now = Instant::now();
            let turn = if self.valid(now) {
                self.turn(share, now)
            } else if self.works() {
                self.queue().turn(now)
            } else {
                self.queue().polled = None;
                Turn::Wait
            };
            match turn {
                Turn::Take(tenant) => return Ok(Some(Work::Visit(tenant))),
                Turn::Build(job) => return Ok(Some(Work::Build(job))),
                Turn::Poll => self.poll(now).await?,
                Turn::Read(request) => self.read(now, request).await?,
                Turn::Wait => {
                    if now >= deadline {
                        return Ok(None);
                    }
                    let pause = pause(now, self.queue().polled, deadline);
                    let notified = self.0.filled.notified();
                    let ended = laravel::task::timeout(pause, notified).await;
                    drop(ended);
                }
            }
        }
    }

    async fn poll(&self, now: Instant) -> laravel::Result<()> {
        let (due_after, later_after, reset, skip, marked) = {
            let mut queue = self.queue();
            let (due_after, later_after, reset) = queue.marks.bounds(now);
            let skip: Vec<String> = queue.in_flight.iter().cloned().collect();
            let marked = queue.lag.marker.is_some();
            (due_after, later_after, reset, skip, marked)
        };
        let read = async {
            let due = queue::due_now(due_after, &skip).await?;
            let later = queue::due_later(later_after, reset, &skip).await?;
            let newest = if due.len() == PAGE && !marked {
                queue::greatest().await?
            } else {
                due.last().map(|row| row.key)
            };
            Ok::<_, laravel::Error>((due, later, newest))
        }
        .await;
        let lags = {
            let mut queue = self.queue();
            queue.polling = false;
            queue.polled = Some(Instant::now());
            read.map(|(due, later, newest)| {
                queue.filled(now, &due, &later, (due_after, later_after, reset));
                let Times { minute, hour, .. } = self.times();
                queue.lags(now, &due, newest, minute, hour)
            })
        };
        self.0.filled.notify_waiters();
        if let Some(waited) = lags?
            && self.valid(now)
            && self.still_lags().await?
        {
            laravel::report(Error::VisitsLagging {
                seconds: waited.as_secs(),
            });
        }
        Ok(())
    }

    async fn still_lags(&self) -> laravel::Result<bool> {
        let marked = self.queue().lag.marker.map(|(_, key)| key);
        let oldest = queue::due_now(0, &[]).await?.first().map(|row| row.key);
        let lags = marked
            .zip(oldest)
            .is_some_and(|(marked, oldest)| oldest <= marked);
        if !lags {
            self.queue().lag = Lag::default();
        }
        Ok(lags)
    }

    async fn read(&self, now: Instant, request: Request) -> laravel::Result<()> {
        let (answer, error) = match in_central(build::read(request.clone())).await {
            Ok(answer) => (Some(answer), None),
            Err(error) => (None, Some(error)),
        };
        let pause = self.times().pause;
        let progress = self.builder().answered(now, pause, &request, answer);
        if let Some(progress) = progress {
            tracing::info!(target: BUILD, "{progress}");
            if let Some(lagging) = progress.lagging() {
                laravel::report(lagging);
            }
        }
        error.map_or(Ok(()), Err)
    }

    async fn build(&self, n: usize, job: Job) {
        let (poller, of) = (self.clone(), job.clone());
        let built = self
            .dispatch(
                n,
                |slot| read_signals(slot, job.tenant.clone()),
                |slot, _| build_visit(poller, of, slot),
            )
            .await;
        let outcome = built.unwrap_or_else(|error| Outcome::of(failed(THE_VISIT, &error)));
        let (next, failing) = next_signal(&job.tenant, &outcome, job.attempts);
        let (moved, missed) = (outcome.moved(), outcome.missed());
        let attempts = next.map_or(0, |next| next.attempts);
        self.builder().ended(&job, moved, missed, attempts);
        if let Some(failing) = failing {
            laravel::report(failing);
        }
    }

    async fn build_on(&self, slot: &Slot, job: &Job) -> laravel::Result<Outcome> {
        if !self.valid(Instant::now()) {
            return Ok(Outcome::of(Want::Later));
        }
        let part = build_part(self.clone(), slot.clone(), job.clone());
        let (reached, ran) = in_tenant(&job.tenant, unwound(Box::pin(part))).await;
        Ok(reached_outcome(reached, ran))
    }

    fn visited(&self, tenant: &str) {
        self.queue().in_flight.remove(tenant);
    }

    async fn dispatch<T: Send + 'static, F, V>(
        &self,
        n: usize,
        first: impl FnOnce(Slot) -> F,
        visit: impl FnOnce(Slot, F::Output) -> V + Send + 'static,
    ) -> laravel::Result<T>
    where
        F: Future + Send + 'static,
        V: Future<Output = laravel::Result<T>> + Send + 'static,
    {
        let context = Context::current().ok_or_else(|| {
            laravel::Error::msg("a slot runs its visits inside a tick of the application")
        })?;
        let Thread { jobs, slot } = self.thread(n)?;
        let first = context.clone().scope(first(slot.clone()));
        let (sent, received) = tokio::sync::oneshot::channel();
        let app = Handle::current();
        let job: OnThread = Box::new(move |own| {
            let done = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let visit = visit(slot.clone(), own.block_on(first));
                drive(&app, own, context.scope(slot.clone().scope(visit)))
            }));
            slot.clear();
            let unread = sent.send(done.unwrap_or_else(|panic| Err(panicked(&*panic))));
            drop(unread);
        });
        jobs.send(job)
            .map_err(|_| laravel::Error::msg("the thread of a slot of Sourcery ended"))?;
        received
            .await
            .map_err(|_| laravel::Error::msg("the thread of a slot of Sourcery ended in a visit"))?
    }

    fn thread(&self, n: usize) -> laravel::Result<Thread> {
        let mut threads = self.threads();
        if let Some(Some(thread)) = threads.get(n) {
            return Ok(thread.clone());
        }
        let (sender, jobs) = unbounded_channel();
        let own = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        #[expect(
            clippy::disallowed_methods,
            reason = "this is the thread of a slot; each visit on it enters its own tenant"
        )]
        std::thread::Builder::new()
            .name(format!("sourcery-slot-{n}"))
            .spawn(move || run_jobs(&own, jobs))?;
        if threads.len() <= n {
            threads.resize(n + 1, None);
        }
        let thread = Thread {
            jobs: sender,
            slot: Slot::of(n),
        };
        if let Some(place) = threads.get_mut(n) {
            *place = Some(thread.clone());
        }
        Ok(thread)
    }

    async fn visit_on(
        &self,
        slot: &Slot,
        tenant: &str,
        read: laravel::Result<queue::Read>,
    ) -> laravel::Result<()> {
        let started = Instant::now();
        let Claimed::Visit {
            continuation,
            attempts,
        } = queue::claim(read?).await?
        else {
            return Ok(());
        };
        let parts = parts_of(self.clone(), slot.clone(), tenant, attempts);
        let outcome = Box::pin(parts).await;
        let (next, failing) = next_signal(tenant, &outcome, attempts);
        let finished = if outcome.keeps_the_continuation {
            Ok(())
        } else {
            let next = after_a_visit_of(started.elapsed(), next);
            queue::finish(tenant, continuation, next).await
        };
        if let Some(failing) = failing {
            laravel::report(failing);
        }
        finished
    }
}

fn run_jobs(own: &Runtime, mut jobs: UnboundedReceiver<OnThread>) {
    while let Some(job) = own.block_on(jobs.recv()) {
        job(own);
    }
}

struct Woken(Notify);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

fn drive<T>(app: &Handle, own: &Runtime, visit: impl Future<Output = T>) -> T {
    let mut visit = pin!(visit);
    let woken = Arc::new(Woken(Notify::new()));
    let waker = Waker::from(Arc::clone(&woken));
    let mut context = std::task::Context::from_waker(&waker);
    loop {
        let polled = async { visit.as_mut().poll(&mut context) };
        if let Poll::Ready(done) = app.block_on(polled) {
            return done;
        }
        own.block_on(async {
            woken.0.notified().await;
            tokio::task::yield_now().await;
        });
    }
}

async fn read_signals(slot: Slot, tenant: String) -> laravel::Result<queue::Read> {
    on_connection_of(&slot, || queue::read(&tenant)).await
}

fn panicked(panic: &(dyn std::any::Any + Send)) -> laravel::Error {
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("it panicked");
    laravel::Error::msg(format!("a visit of Sourcery panicked: {message}"))
}

impl Queue {
    fn clear(&mut self) {
        self.tenants.clear();
        self.queued.clear();
        self.full = false;
        self.marks = Marks::default();
    }

    fn take_over(&mut self, now: Instant) {
        self.clear();
        self.lag = Lag::default();
        self.polled = None;
        self.stamp = Some(now);
    }

    fn polls(&self, now: Instant) -> bool {
        let due = self
            .polled
            .is_none_or(|polled| now.saturating_duration_since(polled) >= POLL)
            || (self.tenants.is_empty() && self.full);
        !self.polling && due
    }

    fn builds(&self, share: Share, now: Instant) -> bool {
        let a_visit_is_next =
            share == Share::EachSecondVisit && self.built && !self.tenants.is_empty();
        share != Share::Nothing && !a_visit_is_next && !self.polls(now)
    }

    fn turn(&mut self, now: Instant) -> Turn {
        if self.polls(now) {
            self.polling = true;
            return Turn::Poll;
        }
        let Some(tenant) = self.tenants.pop_front() else {
            return Turn::Wait;
        };
        self.queued.remove(&tenant);
        self.in_flight.insert(tenant.clone());
        self.built = false;
        Turn::Take(tenant)
    }

    fn enqueue(&mut self, rows: &[Due]) -> Vec<bool> {
        let before = self.tenants.len();
        let claimed = rows
            .iter()
            .map(|row| {
                if self.in_flight.contains(&row.tenant) {
                    return false;
                }
                let key = if row.not_before == 0 {
                    row.key
                } else {
                    i64::MAX
                };
                if let Some(least) = self.queued.get_mut(&row.tenant) {
                    *least = key.min(*least);
                    return true;
                }
                if self.tenants.len() >= QUEUE {
                    return false;
                }
                self.queued.insert(row.tenant.clone(), key);
                self.tenants.push_back(row.tenant.clone());
                true
            })
            .collect();
        if let Some(order) = &self.order_of_a_worker {
            let page = self.tenants.make_contiguous().get_mut(before..);
            page.unwrap_or_default()
                .sort_by_cached_key(|tenant| order.hash_one(tenant));
        }
        claimed
    }

    fn queued_due(&self) -> impl Iterator<Item = i64> {
        let keys = self.queued.values().copied();
        keys.filter(|key| *key < i64::MAX)
    }

    fn oldest(&self, due: &[Due]) -> Option<i64> {
        let first = due.first().map(|row| row.key);
        self.queued_due().chain(first).min()
    }

    fn lags(
        &mut self,
        now: Instant,
        due: &[Due],
        newest: Option<i64>,
        minute: Duration,
        hour: Duration,
    ) -> Option<Duration> {
        let oldest = self.oldest(due);
        let newest = self.queued_due().chain(newest).max();
        self.lag.at(now, oldest, newest, minute, hour)
    }

    fn filled(
        &mut self,
        now: Instant,
        due: &[Due],
        later: &[Due],
        (due_after, later_after, reset): (i64, i64, bool),
    ) {
        let claimed = self.enqueue(due);
        let mark = candidate(due.iter().map(|row| row.key).zip(claimed), due_after);
        self.marks.due.add(now, mark);
        let claimed = self.enqueue(later);
        if !reset {
            self.marks
                .later
                .add(now, later_mark(later, &claimed, later_after));
        }
        self.full = due.len() == PAGE || later.len() == PAGE;
        self.stamp = Some(now);
    }
}

fn later_mark(later: &[Due], claimed: &[bool], bound: i64) -> i64 {
    let mark = candidate(
        later
            .iter()
            .map(|row| row.not_before)
            .zip(claimed.iter().copied()),
        bound,
    );
    if later.len() == PAGE && claimed.iter().all(|claimed| *claimed) {
        return mark.saturating_sub(1).max(bound);
    }
    mark
}

fn candidate(rows: impl Iterator<Item = (i64, bool)>, bound: i64) -> i64 {
    let mut largest = bound;
    for (value, claimed) in rows {
        if !claimed {
            return value.saturating_sub(1).max(bound);
        }
        largest = largest.max(value);
    }
    largest
}

impl Marks {
    fn bounds(&mut self, now: Instant) -> (i64, i64, bool) {
        let reset = self
            .reset
            .is_none_or(|reset| now.saturating_duration_since(reset) >= RESET);
        if reset {
            self.reset = Some(now);
            return (0, 0, true);
        }
        (self.due.bound(now), self.later.bound(now), false)
    }
}

impl Lag {
    fn at(
        &mut self,
        now: Instant,
        oldest: Option<i64>,
        newest: Option<i64>,
        minute: Duration,
        hour: Duration,
    ) -> Option<Duration> {
        let Some(oldest) = oldest else {
            *self = Self::default();
            return None;
        };
        let Some((since, key)) = self.marker else {
            self.marker = newest.map(|key| (now, key));
            return None;
        };
        let waited = now.saturating_duration_since(since);
        if oldest > key {
            self.marker = None;
            if waited < minute {
                self.reported = None;
            }
            return None;
        }
        let said = |at| now.saturating_duration_since(at) < hour;
        if waited < minute || self.reported.is_some_and(said) {
            return None;
        }
        self.reported = Some(now);
        Some(waited)
    }
}

impl Trail {
    fn bound(&self, now: Instant) -> i64 {
        self.0
            .iter()
            .rev()
            .find(|(at, _)| now.saturating_duration_since(*at) >= TRAIL)
            .map_or(0, |(_, candidate)| *candidate)
    }

    fn add(&mut self, now: Instant, candidate: i64) {
        self.0.push_back((now, candidate));
        while self
            .0
            .get(1)
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= TRAIL)
        {
            self.0.pop_front();
        }
    }
}

fn slot_connection(slot: &Slot) -> laravel::Result<Option<String>> {
    let manager = db::manager();
    let default = manager.connection(&laravel::config().database.default)?;
    let driver = default.driver();
    if driver == Driver::Sqlite {
        return Ok(None);
    }
    let (n, k) = slot.number_and_connection();
    let name = format!("{SLOT}{n}_{k}");
    for (name, connections) in [(name.as_str(), 1), (CONTROL, CONTROLS)] {
        if manager.configuration(name).is_ok() {
            continue;
        }
        let mut config = default.configuration().clone();
        config.max_connections = connections;
        config.read = None;
        config.idle_timeout = Some(SLOT_IDLE.into());
        config.max_lifetime = None;
        let config = match driver {
            Driver::MySql => config.initialize(MYSQL_SESSION),
            Driver::MariaDb => config
                .initialize(MARIADB_ISOLATION)
                .initialize(MARIADB_LIMITS),
            Driver::Postgres | Driver::Sqlite => config,
        };
        manager.add_connection(name, config);
    }
    Ok(Some(name))
}

async fn visit(
    poller: Poller,
    tenant: String,
    slot: Slot,
    read: laravel::Result<queue::Read>,
) -> laravel::Result<()> {
    on_connection_of(&slot, || Box::pin(poller.visit_on(&slot, &tenant, read))).await
}

async fn build_visit(poller: Poller, job: Job, slot: Slot) -> laravel::Result<Outcome> {
    on_connection_of(&slot, || Box::pin(poller.build_on(&slot, &job))).await
}

fn names() -> Vec<&'static str> {
    let projectors = projector::projectors().unwrap_or_default();
    projectors.into_iter().map(Projector::name).collect()
}

async fn on_connection_of<T, W: Future<Output = laravel::Result<T>>>(
    slot: &Slot,
    work: impl FnOnce() -> W,
) -> laravel::Result<T> {
    match slot_connection(slot)? {
        Some(name) => db::using_connection(name, async move { work().await }).await,
        None => work().await,
    }
}

fn recorded(done: &(laravel::Result<Reached>, Option<laravel::Result<()>>)) -> bool {
    matches!(
        done,
        (Ok(Reached::Yes), Some(Ok(()))) | (Ok(Reached::Gone), _)
    )
}

fn hung_report(part: &Watched, error: String) -> Error {
    match (part.projector, part.position) {
        (Some(projector), Some(position)) => Error::ProjectorStopped {
            projector,
            tenant: part.tenant.clone(),
            position,
            attempts: part.attempts,
            error,
        },
        (projector, _) => Error::VisitFailing {
            tenant: part.tenant.clone(),
            part: match (projector, part.position) {
                (Some(projector), _) => the_projector(projector),
                (None, Some(_)) => THE_VISIT.to_owned(),
                (None, None) => THE_STEP.to_owned(),
            },
            attempts: part.attempts,
            error,
        },
    }
}

fn hung(part: &Watched) -> String {
    let (Some(projector), Some(event)) = (part.projector, part.event) else {
        return "it didn't return within 30 s, because it blocks its thread; this process left its \
                visits and the poller's lease to another process, and takes neither again while \
                that thread lives; restart this process"
            .to_owned();
    };
    let tenant = &part.tenant;
    format!(
        "the handler didn't return within 30 s on the event at position {event}: it blocks, or it \
         never yields to the runtime, and Sourcery ended its round; this process runs \
         `{projector}` for no tenant while that thread lives, and left its visits and the \
         poller's lease to another process; if the handler returns later, this process says so; to run it again, fix \
         the handler, deploy, then run `sourcery:restart {projector} {tenant}`"
    )
}

fn still_hung(ran: Duration) -> String {
    format!(
        "its thread still runs after {} h; restart this process to free it",
        ran.as_secs() / 3_600
    )
}

fn returned(ran: Duration) -> String {
    format!(
        "it returned after {} s: it was slow, not stuck; this process can visit and take the poller's \
         lease again, and runs the projector for the other tenants",
        ran.as_secs()
    )
}

#[derive(Debug, PartialEq, Eq)]
enum Want {
    Nothing,
    Now,
    Soon,
    After(i64),
    Outage,
    Later,
    Gone,
    Failed {
        part: String,
        error: String,
        ends: bool,
    },
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Outcome {
    delay: Option<i64>,
    keep: bool,
    failure: Option<(String, String)>,
    ended: bool,
    keeps_the_continuation: bool,
    ran: Option<Ran>,
}

impl Outcome {
    fn add(&mut self, want: Want) {
        let delay = match want {
            Want::Nothing => None,
            Want::Now => Some(0),
            Want::Gone => {
                self.ended = true;
                Some(0)
            }
            Want::After(retry_in) => Some(retry_in.max(1)),
            Want::Soon | Want::Outage | Want::Later => {
                self.keep = true;
                self.ended |= want != Want::Soon;
                Some(SOON_MILLISECONDS)
            }
            Want::Failed { part, error, ends } => {
                self.failure = Some((part, error));
                self.ended |= ends;
                None
            }
        };
        self.delay = match (self.delay, delay) {
            (Some(kept), Some(delay)) => Some(kept.min(delay)),
            (kept, delay) => kept.or(delay),
        };
    }

    fn after(&mut self, slot: &Slot, part: &Watched) {
        if part.needs_a_fresh_connection() {
            slot.take_a_fresh_connection();
            self.ended = true;
            self.keeps_the_continuation = part.fenced();
        }
        if part.hung() {
            laravel::report(hung_report(part, returned(part.started.elapsed())));
        }
    }

    fn share_of_the_next(&mut self, started: Instant, parts: usize) -> Option<Duration> {
        if self.ended {
            return None;
        }
        let remaining = BUDGET.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            self.add(Want::Now);
            return None;
        }
        Some(share(remaining, parts))
    }

    fn moved(&self) -> bool {
        self.ran
            .is_some_and(|ran| ran.events > 0 || ran.end == Ended::Done)
    }

    const fn missed(&self) -> bool {
        self.keep || self.failure.is_some()
    }

    fn of(want: Want) -> Self {
        let mut outcome = Self::default();
        outcome.add(want);
        outcome
    }
}

fn failed(part: &str, error: &impl std::fmt::Display) -> Want {
    Want::Failed {
        part: part.to_owned(),
        error: error.to_string(),
        ends: true,
    }
}

fn part_failed(part: &str, error: &impl std::fmt::Display) -> Want {
    Want::Failed {
        part: part.to_owned(),
        error: error.to_string(),
        ends: false,
    }
}

async fn parts_of(poller: Poller, slot: Slot, tenant: &str, attempts: u32) -> Outcome {
    let work = unwound(Box::pin(parts(poller, slot, tenant.to_owned(), attempts)));
    let (reached, ran) = in_tenant(tenant, work).await;
    reached_outcome(reached, ran)
}

fn reached_outcome(reached: laravel::Result<Reached>, ran: Option<Outcome>) -> Outcome {
    match reached {
        Ok(Reached::Yes) => ran.unwrap_or_else(|| {
            Outcome::of(failed(
                THE_VISIT,
                &"the tenancy package gave `Yes` and ran no work",
            ))
        }),
        Ok(Reached::Later) => Outcome::of(Want::Soon),
        Ok(Reached::Gone) => Outcome::of(Want::Nothing),
        Err(error) => Outcome::of(failed(THE_VISIT, &error)),
    }
}

async fn unwound(parts: impl Future<Output = Outcome>) -> Outcome {
    let mut parts = pin!(parts);
    std::future::poll_fn(|context| {
        std::panic::catch_unwind(AssertUnwindSafe(|| parts.as_mut().poll(context)))
            .unwrap_or_else(|panic| Poll::Ready(Outcome::of(failed(THE_VISIT, &panicked(&*panic)))))
    })
    .await
}

struct Visit {
    poller: Poller,
    slot: Slot,
    tenant: String,
    attempts: u32,
    times: Times,
    driver: Driver,
}

impl Visit {
    fn of(poller: Poller, slot: Slot, tenant: String, attempts: u32) -> laravel::Result<Self> {
        tenant::one_database(&tenant, tenant::own_database())?;
        let times = poller.times();
        Ok(Self {
            poller,
            slot,
            tenant,
            attempts: attempts.saturating_add(1),
            times,
            driver: db::default_connection()?.driver(),
        })
    }

    fn watched(&self, projector: Option<&'static str>) -> Watched {
        Watched::of(projector, &self.tenant, self.attempts, self.times)
    }

    async fn step(&self, limits: Limits, outcome: &mut Outcome) {
        let watched = self.watched(None);
        let (step, ended) = self.slot.run(watched, order::position(limits)).await;
        let verdict = ended.verdict(matches!(step, Some(Ok(_))));
        outcome.add(match (verdict, step) {
            (Verdict::Ran, Some(step)) => of_step(step, self.driver),
            (Verdict::Counts, _) => failed(THE_STEP, &stop::STOPPED),
            _ => Want::Outage,
        });
        outcome.after(&self.slot, &ended);
    }

    async fn together(
        &self,
        projectors: &[&'static Projector],
        each: Duration,
        outcome: &mut Outcome,
    ) -> Result<Vec<&'static str>, Vec<&'static str>> {
        let (poller, tenant) = (&self.poller, self.tenant.as_str());
        let mut projectors = projectors.to_vec();
        projectors.retain(|projector| {
            let name = projector.name();
            !poller.skips(name) && !poller.is_apart(tenant, name)
        });
        let mut together = Together::default();
        let part = projector::run_together(projectors, each, self.times.shared, &mut together);
        let (ran, ended) = self.slot.run(self.watched(None), part).await;
        if ended.verdict(matches!(ran, Some(Ok(_)))) != Verdict::Ran {
            poller.set_apart(tenant, ended.projector, self.times.hour);
        }
        poller.set_apart(tenant, together.slow, self.times.minute);
        outcome.after(&self.slot, &ended);
        if outcome.ended {
            outcome.add(Want::Outage);
        }
        let Some(Ok(end)) = ran else {
            return Err(together.group);
        };
        if end == Ended::Limits {
            outcome.add(Want::Now);
        }
        Ok(together.group)
    }

    async fn project(&self, name: &'static str, limits: Limits, lane: Lane, outcome: &mut Outcome) {
        if self.poller.skips(name) {
            outcome.add(Want::Soon);
            return;
        }
        let part = projector::run_in(name, limits, lane);
        let (part, ended) = self.slot.run(self.watched(Some(name)), part).await;
        let verdict = ended.verdict(matches!(part, Some(Ok(_))));
        outcome.after(&self.slot, &ended);
        let part = match (verdict, part, ended.position) {
            (Verdict::Ran, Some(part), _) => part,
            (Verdict::Counts, _, Some(position)) if !ended.hung() => {
                let record = || projector::record_stopped_round(name, position);
                Box::pin(on_connection_of(&self.slot, record)).await
            }
            _ => {
                outcome.add(Want::Outage);
                return;
            }
        };
        if let Ok(part) = &part {
            outcome.ran = Some(part.ran);
            if let Some(cause) = part.cause {
                self.poller.tally().add(name, &self.tenant, cause);
            }
        }
        outcome.add(of_projector(name, part, self.driver));
    }
}

async fn build_part(poller: Poller, slot: Slot, job: Job) -> Outcome {
    let visit = match Visit::of(poller, slot, job.tenant, job.attempts) {
        Ok(visit) => visit,
        Err(error) => return Outcome::of(failed(THE_VISIT, &error)),
    };
    let mut outcome = Outcome::default();
    let limits = LIMITS.lasting(BUDGET);
    visit
        .project(job.projector, limits, Lane::Builder, &mut outcome)
        .await;
    outcome
}

async fn parts(poller: Poller, slot: Slot, tenant: String, attempts: u32) -> Outcome {
    let visit = match Visit::of(poller, slot, tenant, attempts) {
        Ok(visit) => visit,
        Err(error) => return Outcome::of(failed(THE_VISIT, &error)),
    };
    let projectors = match projector::projectors() {
        Ok(projectors) => projectors,
        Err(error) => return Outcome::of(failed(THE_VISIT, &error)),
    };
    let mut started = Instant::now();
    let parts = projectors.len();
    let mut outcome = Outcome::default();
    let limits = LIMITS.lasting(share(BUDGET, left(parts, 0)));
    visit.step(limits, &mut outcome).await;
    let Some(each) = outcome.share_of_the_next(started, parts) else {
        return outcome;
    };
    let mut alone: Vec<_> = projectors.iter().map(|of| of.name()).collect();
    let mut failed_together = Vec::new();
    match visit.together(&projectors, each, &mut outcome).await {
        Ok(finished) => alone.retain(|name| !finished.contains(name)),
        Err(group) => {
            failed_together = group;
            started = Instant::now();
        }
    }
    let mut unproved = failed_together.clone();
    for (ran, name) in (1..).zip(&alone) {
        let Some(time) = outcome.share_of_the_next(started, left(alone.len(), ran)) else {
            return outcome;
        };
        visit
            .project(name, LIMITS.lasting(time), Lane::Live, &mut outcome)
            .await;
        let ran = outcome.ran.take();
        if ran.is_some_and(|ran| matches!(ran.end, Ended::Done | Ended::Limits)) {
            unproved.retain(|unproved| unproved != name);
        }
    }
    if unproved.is_empty() {
        let minute = visit.times.minute;
        visit
            .poller
            .set_apart(&visit.tenant, failed_together, minute);
    }
    outcome
}

fn pause(now: Instant, polled: Option<Instant>, deadline: Instant) -> Duration {
    polled
        .map_or(deadline, |polled| (polled + POLL).min(deadline))
        .saturating_duration_since(now)
        .max(Duration::from_millis(1))
}

fn left(projectors: usize, ran: usize) -> usize {
    (projectors + 1).saturating_sub(ran)
}

fn share(remaining: Duration, parts: usize) -> Duration {
    let parts = u32::try_from(parts.max(1)).unwrap_or(u32::MAX);
    (remaining / parts).max(FLOOR)
}

fn of_step(step: laravel::Result<Positioned>, driver: Driver) -> Want {
    match step {
        Ok(positioned) => match positioned.end {
            End::Done | End::NoHead => Want::Nothing,
            End::Limits => Want::Now,
            End::Held | End::Busy => Want::Soon,
        },
        Err(error) => unfailed(&error, driver).unwrap_or_else(|| failed(THE_STEP, &error)),
    }
}

fn unfailed(error: &laravel::Error, driver: Driver) -> Option<Want> {
    match error.downcast_ref::<Error>() {
        Some(Error::TenantUnreachable {
            reach: Reach::Gone, ..
        }) => Some(Want::Gone),
        Some(Error::TenantUnreachable { .. }) => Some(Want::Later),
        _ if of_the_environment(error, driver) => Some(Want::Outage),
        _ => None,
    }
}

fn of_projector(name: &str, part: laravel::Result<Part>, driver: Driver) -> Want {
    match part {
        Ok(part) => match part.ran.end {
            Ended::Done | Ended::Stopped | Ended::NoHead | Ended::Building => Want::Nothing,
            Ended::Limits => Want::Now,
            Ended::Held | Ended::Busy => Want::Soon,
            Ended::Waits | Ended::NewerRevision => Want::After(part.wait),
        },
        Err(error) => {
            unfailed(&error, driver).unwrap_or_else(|| part_failed(&the_projector(name), &error))
        }
    }
}

fn the_projector(name: &str) -> String {
    format!("the projector `{name}`")
}

fn next_signal(tenant: &str, outcome: &Outcome, attempts: u32) -> (Option<Next>, Option<Error>) {
    if let Some((part, error)) = &outcome.failure {
        let attempts = attempts.saturating_add(1);
        let failing = failing(attempts).then(|| Error::VisitFailing {
            tenant: tenant.to_owned(),
            part: part.clone(),
            attempts,
            error: error.clone(),
        });
        let next = Next {
            delay: wait(attempts),
            attempts,
        };
        return (Some(next), failing);
    }
    let next = outcome.delay.map(|delay| Next {
        delay,
        attempts: if outcome.keep { attempts } else { 0 },
    });
    (next, None)
}

fn after_a_visit_of(lasted: Duration, next: Option<Next>) -> Option<Next> {
    if lasted < LONG || next.is_some_and(|next| next.attempts > 0) {
        return next;
    }
    Some(Next {
        delay: 0,
        attempts: 0,
    })
}

fn failing(attempts: u32) -> bool {
    attempts >= FAILING_AT && (attempts - FAILING_AT).is_multiple_of(FAILING_EVERY)
}

#[cfg(test)]
mod tests {
    use laravel::db::DatabaseError;

    use super::*;

    const MS: fn(u64) -> Duration = Duration::from_millis;

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test shows which runtime polls a task; no task has a tenant"
    )]
    fn a_visit_polls_in_the_application_s_runtime_and_the_tasks_of_the_slot_s_run_while_it_waits() {
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let app = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .build()
                .unwrap();
            let own = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let of_the_slot = own.spawn(tokio::task::yield_now());
            let visit = async {
                of_the_slot.await.unwrap();
                let beside_a_visit_that_never_sleeps = own.spawn(tokio::task::yield_now());
                while !beside_a_visit_that_never_sleeps.is_finished() {
                    tokio::task::yield_now().await;
                }
                let blocked = tokio::task::block_in_place(|| "a handler can block in place");
                (blocked, Handle::current().runtime_flavor())
            };
            sent.send(drive(app.handle(), &own, visit)).unwrap();
        });
        assert_eq!(
            received.recv_timeout(Duration::from_secs(10)),
            Ok((
                "a handler can block in place",
                tokio::runtime::RuntimeFlavor::MultiThread
            ))
        );
    }

    fn due(key: i64, tenant: &str) -> Due {
        Due {
            key,
            tenant: tenant.to_owned(),
            not_before: 0,
        }
    }

    fn positioned(end: End) -> Positioned {
        Positioned {
            events: 0,
            removed: 0,
            end,
        }
    }

    fn part(end: Ended, wait: i64) -> Part {
        Part {
            ran: projector::Ran { events: 0, end },
            wait,
            failure: None,
            cause: None,
        }
    }

    #[test]
    fn sourcery_visits_sets_the_slots_and_has_one_at_least() {
        assert_eq!(visits(None), 8);
        assert_eq!(visits(Some(9)), 9);
        assert_eq!(visits(Some(0)), 1);
    }

    #[test]
    fn sourcery_work_takes_a_free_lease_at_once_a_worker_after_3_seconds_and_a_server_after_6() {
        assert_eq!(
            preference(&Host::Command("sourcery:work".into())),
            Some(Duration::ZERO)
        );
        assert_eq!(
            preference(&Host::Worker {
                connection: "default".into(),
                queues: Vec::new()
            }),
            Some(Duration::from_secs(3))
        );
        assert_eq!(preference(&Host::Server), Some(Duration::from_secs(6)));
        assert_eq!(preference(&Host::Command("migrate".into())), None);
    }

    #[test]
    fn the_mark_is_below_the_first_unclaimed_row_or_the_last_row_when_each_was_claimed() {
        assert_eq!(candidate([].into_iter(), 4), 4);
        assert_eq!(candidate([(5, true), (9, true)].into_iter(), 4), 9);
        assert_eq!(
            candidate([(5, true), (9, false), (12, true)].into_iter(), 4),
            8
        );
        assert_eq!(candidate([(5, false)].into_iter(), 4), 4);
        assert_eq!(candidate([(6, false)].into_iter(), 4), 5);
    }

    #[test]
    fn a_poll_starts_from_the_newest_mark_that_is_30_seconds_old() {
        let start = Instant::now();
        let mut trail = Trail::default();
        assert_eq!(trail.bound(start), 0);
        trail.add(start, 10);
        trail.add(start + Duration::from_secs(10), 20);
        trail.add(start + Duration::from_secs(20), 30);
        assert_eq!(trail.bound(start + Duration::from_secs(29)), 0);
        assert_eq!(trail.bound(start + Duration::from_secs(30)), 10);
        assert_eq!(trail.bound(start + Duration::from_secs(45)), 20);
        trail.add(start + Duration::from_secs(50), 40);
        assert_eq!(
            trail.0.len(),
            2,
            "it drops each mark older than the one it would use"
        );
        assert_eq!(trail.bound(start + Duration::from_secs(50)), 30);
    }

    #[test]
    fn every_60_seconds_a_poll_reads_from_the_start() {
        let start = Instant::now();
        let mut marks = Marks::default();
        marks.due.add(start, 7);
        marks.later.add(start, 9);
        assert_eq!(marks.bounds(start), (0, 0, true));
        let later = start + Duration::from_secs(30);
        assert_eq!(marks.bounds(later), (7, 9, false));
        assert_eq!(marks.bounds(start + Duration::from_secs(59)), (7, 9, false));
        assert_eq!(marks.bounds(start + Duration::from_secs(60)), (0, 0, true));
    }

    #[test]
    fn the_queue_holds_each_tenant_once_and_500_at_most_and_skips_those_in_flight() {
        let mut queue = Queue::default();
        queue.in_flight.insert("busy".into());
        let rows = [due(1, "a"), due(2, "a"), due(3, "busy"), due(4, "b")];
        assert_eq!(queue.enqueue(&rows), [true, true, false, true]);
        assert_eq!(queue.tenants, ["a", "b"]);

        let many: Vec<_> = (0..600).map(|n| due(n, &n.to_string())).collect();
        let claimed = queue.enqueue(&many);
        assert_eq!(queue.tenants.len(), 500);
        assert_eq!(claimed.iter().filter(|claimed| **claimed).count(), 498);
        assert!(!claimed.last().copied().unwrap_or(true));
    }

    #[test]
    fn a_worker_goes_through_each_page_in_an_order_of_its_own_and_through_the_pages_in_turn() {
        let page =
            |from: i64| -> Vec<_> { (from..from + 200).map(|n| due(n, &n.to_string())).collect() };
        let queued = |queue: &mut Queue| {
            queue.enqueue(&page(0));
            queue.enqueue(&page(200));
            let keys = queue
                .tenants
                .iter()
                .map(|tenant| tenant.parse().expect("a key"));
            keys.collect::<Vec<i64>>()
        };
        let in_turn: Vec<i64> = (0..400).collect();
        assert_eq!(queued(&mut Queue::default()), in_turn);

        let worker = || Queue {
            order_of_a_worker: Some(RandomState::new()),
            ..Queue::default()
        };
        let mut one = queued(&mut worker());
        assert_ne!(one, queued(&mut worker()));
        let (first, second) = one.split_at_mut(200);
        assert!(!first.is_sorted() && !second.is_sorted());
        first.sort_unstable();
        second.sort_unstable();
        assert_eq!(one, in_turn, "no tenant of a page waits for a later page");
    }

    #[test]
    fn a_process_that_loses_the_lease_reads_the_signals_from_the_start() {
        let start = Instant::now();
        let mut queue = Queue::default();
        queue.marks.bounds(start);
        queue.marks.due.add(start, 7);
        queue.clear();
        assert_eq!(queue.marks.bounds(start + MINUTE / 2), (0, 0, true));
    }

    #[test]
    fn a_visit_of_15_seconds_leaves_a_signal_for_the_changes_that_no_poll_saw() {
        let next = |delay, attempts| Some(Next { delay, attempts });
        let nearly = LONG.saturating_sub(MS(1));
        assert_eq!(after_a_visit_of(nearly, None), None);
        assert_eq!(after_a_visit_of(nearly, next(9, 0)), next(9, 0));
        assert_eq!(after_a_visit_of(LONG, None), next(0, 0));
        assert_eq!(after_a_visit_of(LONG, next(9, 0)), next(0, 0));
        assert_eq!(
            after_a_visit_of(LONG, next(9, 1)),
            next(9, 1),
            "the polls leave the tenant out until then"
        );
    }

    const MINUTE: Duration = Duration::from_mins(1);
    const HOUR: Duration = Duration::from_hours(1);

    fn lag_at(
        lag: &mut Lag,
        now: Instant,
        oldest: impl Into<Option<i64>>,
        newest: impl Into<Option<i64>>,
    ) -> Option<u64> {
        lag.at(now, oldest.into(), newest.into(), MINUTE, HOUR)
            .map(|waited| waited.as_secs())
    }

    #[test]
    fn a_signal_that_waits_a_minute_is_reported_once_and_again_each_hour() {
        let start = Instant::now();
        let mut lag = Lag::default();
        assert_eq!(lag_at(&mut lag, start, 5, 9), None);
        let nearly = start + MINUTE.saturating_sub(MS(1));
        assert_eq!(lag_at(&mut lag, nearly, 9, 20), None);
        assert_eq!(lag_at(&mut lag, start + MINUTE, 9, 20), Some(60));
        let nearly = start + MINUTE + HOUR.saturating_sub(MS(1));
        assert_eq!(lag_at(&mut lag, nearly, 9, 20), None);
        assert_eq!(lag_at(&mut lag, start + MINUTE + HOUR, 9, 20), Some(3_660));
    }

    #[test]
    fn a_steady_wait_over_a_minute_is_one_incident_with_a_report_each_hour() {
        let start = Instant::now();
        let second = |n: u32| start + Duration::from_secs(1) * n;
        let mut lag = Lag::default();
        let reports: Vec<u32> = (0..7_200)
            .filter(|n| {
                let newest = i64::from(*n);
                lag_at(&mut lag, second(*n), (newest - 70).max(0), newest).is_some()
            })
            .collect();
        assert_eq!(reports.len(), 2, "{reports:?}");
        assert_eq!(reports[0], 60);
        assert!((3_660..3_732).contains(&reports[1]), "{reports:?}");
    }

    #[test]
    fn a_backlog_that_moves_all_the_time_is_reported_and_a_healthy_poller_never() {
        let start = Instant::now();
        let mut backlog = Lag::default();
        let mut healthy = Lag::default();
        for n in 0..400_i64 {
            let now = start + MS(200) * u32::try_from(n).expect("a small number");
            let moved = lag_at(&mut backlog, now, n * 10, 100_000);
            assert_eq!(moved, (n == 300).then_some(60), "poll {n}");
            assert_eq!(lag_at(&mut healthy, now, n * 10, n * 10 + 19), None);
        }
    }

    #[test]
    fn a_marker_passed_within_a_minute_or_an_empty_queue_ends_the_incident() {
        let start = Instant::now();
        let lagged = || {
            let mut lag = Lag::default();
            lag_at(&mut lag, start, 1, 1);
            assert_eq!(lag_at(&mut lag, start + MINUTE, 1, 1), Some(60));
            assert_eq!(lag_at(&mut lag, start + MINUTE, 2, 2), None);
            lag
        };
        let after = |seconds| start + MINUTE + Duration::from_secs(seconds);

        let mut goes_on = lagged();
        lag_at(&mut goes_on, after(0), 2, 2);
        assert_eq!(lag_at(&mut goes_on, after(60), 2, 2), None);
        assert_eq!(lag_at(&mut goes_on, after(60), 3, 3), None);
        lag_at(&mut goes_on, after(60), 3, 3);
        assert_eq!(lag_at(&mut goes_on, after(120), 3, 3), None);

        let mut passed = lagged();
        lag_at(&mut passed, after(0), 2, 2);
        lag_at(&mut passed, after(59), 3, 3);
        lag_at(&mut passed, after(59), 3, 3);
        assert_eq!(lag_at(&mut passed, after(119), 3, 3), Some(60));

        let mut empty = lagged();
        lag_at(&mut empty, after(0), 2, 2);
        lag_at(&mut empty, after(60), None, None);
        assert_eq!(lag_at(&mut empty, after(60), 3, 3), None);
        assert_eq!(lag_at(&mut empty, after(120), 3, 3), Some(60));
    }

    #[test]
    fn a_row_that_commits_late_under_a_marker_that_passed_waits_from_its_own_poll() {
        let start = Instant::now();
        let mut lag = Lag::default();
        lag_at(&mut lag, start, 9, 9);
        lag_at(&mut lag, start + MS(200), 12, 12);
        let late = start + MINUTE;
        assert_eq!(lag_at(&mut lag, late, 5, 20), None);
        assert_eq!(lag_at(&mut lag, late + MS(200), 21, 21), None);
        assert_eq!(lag.marker, None);
    }

    #[test]
    fn the_oldest_signal_is_the_least_due_key_of_the_queue_and_of_the_page() {
        let start = Instant::now();
        let later = |key, tenant: &str| Due {
            not_before: 7,
            ..due(key, tenant)
        };
        let mut queue = Queue::default();
        assert_eq!(queue.oldest(&[]), None);
        queue.enqueue(&[later(1, "a")]);
        assert_eq!(queue.oldest(&[]), None, "a scheduled signal never counts");
        assert_eq!(queue.oldest(&[due(8, "in_no_queue")]), Some(8));
        queue.enqueue(&[due(6, "a"), due(9, "a"), later(2, "a"), due(7, "b")]);
        assert_eq!(queue.oldest(&[]), Some(6), "the page no longer has it");
        assert_eq!(queue.oldest(&[due(3, "c")]), Some(3));

        queue.polled = Some(start);
        assert_eq!(queue.turn(start), Turn::Take("a".into()));
        assert_eq!(queue.oldest(&[]), Some(7), "the visit of `a` took it");

        queue.lag.at(start, Some(7), Some(7), MINUTE, HOUR);
        queue.take_over(start + MINUTE);
        assert_eq!(queue.oldest(&[]), None);
        assert_eq!(queue.lag.marker, None);
    }

    #[test]
    fn signals_that_wait_in_the_queue_alone_get_a_marker_and_lag_after_a_minute() {
        let start = Instant::now();
        let mut queue = Queue::default();
        queue.enqueue(&[due(6, "a"), due(7, "b")]);
        let mut lags = |now| queue.lags(now, &[], None, MINUTE, HOUR);
        assert_eq!(lags(start), None);
        assert_eq!(lags(start + MINUTE), Some(MINUTE));
        assert_eq!(queue.lag.marker, Some((start, 7)));
    }

    #[test]
    fn a_quarter_of_the_slots_rounded_up_builds_first_and_one_slot_takes_turns() {
        let first = |slots| {
            (0..slots)
                .take_while(|n| share_of_a_build(*n, slots) == Share::First)
                .count()
        };
        assert_eq!(share_of_a_build(0, 1), Share::EachSecondVisit);
        assert_eq!([2, 4, 5, 8, 9].map(first), [1, 1, 2, 2, 3]);
        assert_eq!(share_of_a_build(1, 4), Share::Nothing);
        assert_eq!(share_of_a_build(2, 5), Share::Nothing);
    }

    #[test]
    fn a_poll_that_is_due_goes_before_a_build_and_one_slot_visits_a_ready_tenant_between_two() {
        let start = Instant::now();
        let mut queue = Queue::default();
        for share in [Share::First, Share::EachSecondVisit] {
            assert!(!queue.builds(share, start), "the poll is due");
        }
        assert_eq!(queue.turn(start), Turn::Poll);
        queue.filled(start, &[due(1, "a")], &[], (0, 0, false));
        (queue.polling, queue.polled) = (false, Some(start));
        assert!(!queue.builds(Share::Nothing, start));
        assert!(queue.builds(Share::First, start));
        assert!(queue.builds(Share::EachSecondVisit, start), "it built none");

        queue.built = true;
        assert!(queue.builds(Share::First, start));
        assert!(!queue.builds(Share::EachSecondVisit, start), "`a` is ready");
        assert_eq!(queue.turn(start), Turn::Take("a".into()));
        assert!(
            queue.builds(Share::EachSecondVisit, start),
            "`a` had its turn"
        );
        queue.built = true;
        assert!(
            queue.builds(Share::EachSecondVisit, start),
            "no tenant is ready"
        );
    }

    #[test]
    fn a_build_moves_with_an_event_or_at_its_end_and_misses_its_checkpoint_unless_it_ran() {
        let ran = |events, end| Outcome {
            ran: Some(Ran { events, end }),
            ..Outcome::default()
        };
        assert!(ran(1, Ended::Waits).moved());
        assert!(ran(0, Ended::Done).moved());
        assert!(!ran(0, Ended::Waits).moved());
        assert!(!Outcome::default().moved());

        for want in [
            Want::Later,
            Want::Outage,
            Want::Soon,
            failed("the visit", &"it broke"),
        ] {
            assert!(Outcome::of(want).missed());
        }
        for want in [Want::Gone, Want::Nothing, Want::Now, Want::After(5)] {
            assert!(!Outcome::of(want).missed());
        }
    }

    #[test]
    fn a_slot_polls_every_200_milliseconds_and_at_once_after_a_full_page_empties_the_queue() {
        let start = Instant::now();
        let mut queue = Queue::default();
        assert_eq!(queue.turn(start), Turn::Poll);
        assert_eq!(queue.turn(start), Turn::Wait, "one slot polls at a time");
        queue.filled(start, &[due(1, "a")], &[], (0, 0, false));
        queue.polling = false;
        queue.polled = Some(start);
        assert_eq!(queue.stamp, Some(start));
        assert_eq!(queue.turn(start + MS(10)), Turn::Take("a".into()));
        assert!(queue.in_flight.contains("a"));
        assert_eq!(queue.turn(start + MS(10)), Turn::Wait);
        assert_eq!(queue.turn(start + MS(200)), Turn::Poll);
        queue.polling = false;

        queue.polled = Some(start + MS(200));
        queue.full = true;
        assert_eq!(queue.turn(start + MS(201)), Turn::Poll);
        queue.polling = false;
        queue.full = false;
        queue.take_over(start + MS(300));
        assert_eq!((queue.polled, queue.stamp), (None, Some(start + MS(300))));
    }

    #[test]
    fn a_page_that_fills_marks_the_queue_full() {
        let start = Instant::now();
        let mut queue = Queue::default();
        let page: Vec<_> = (0..500).map(|n| due(n, "a")).collect();
        queue.filled(start, &page, &[], (0, 0, false));
        assert!(queue.full);
        queue.filled(start, &[], &page, (0, 0, false));
        assert!(queue.full);
        queue.filled(start, &[], &[], (0, 0, true));
        assert!(!queue.full);
        queue.clear();
        assert!(queue.tenants.is_empty() && queue.queued.is_empty());
    }

    #[test]
    fn a_slot_with_nothing_to_do_sleeps_until_the_next_poll_or_its_deadline() {
        let start = Instant::now();
        let now = start + MS(500);
        let deadline = now + MS(1_000);
        assert_eq!(pause(now, Some(start + MS(450)), deadline), MS(150));
        assert_eq!(pause(now, None, deadline), MS(1_000));
        assert_eq!(pause(now, Some(now + MS(900)), deadline), MS(1_000));
        assert_eq!(pause(now, Some(start), deadline), MS(1), "a poll is due");
        assert_eq!(pause(deadline, None, deadline), MS(1));
    }

    #[test]
    fn the_parts_left_count_the_step_then_each_projector() {
        assert_eq!(
            (0..=3).map(|ran| left(3, ran)).collect::<Vec<_>>(),
            [4, 3, 2, 1]
        );
        assert_eq!(left(0, 0), 1, "a visit of no projector has the step");
        assert_eq!(left(2, 5), 0);
    }

    #[test]
    fn a_full_page_of_later_signals_each_queued_marks_below_its_last_millisecond() {
        let start = Instant::now();
        let later = |n: usize| -> Vec<Due> {
            (0..n)
                .map(|n| Due {
                    key: i64::try_from(n).unwrap(),
                    tenant: format!("t{n}"),
                    not_before: 70,
                })
                .collect()
        };
        let mut queue = Queue::default();
        queue.filled(start, &[], &later(PAGE), (0, 10, false));
        assert_eq!(
            queue.marks.later.0.back(),
            Some(&(start, 69)),
            "a 501st signal of the millisecond 70 is read by the next poll"
        );
        assert_eq!(queue.marks.later.bound(start + TRAIL), 69);

        let mut queue = Queue::default();
        queue.filled(start, &[], &later(PAGE - 1), (0, 10, false));
        assert_eq!(queue.marks.later.0.back(), Some(&(start, 70)));

        let mut queue = Queue::default();
        queue.filled(start, &[], &later(PAGE), (0, 70, false));
        assert_eq!(
            queue.marks.later.0.back(),
            Some(&(start, 70)),
            "the mark never goes below the bound of its read"
        );

        let mut queue = Queue::default();
        queue.in_flight.insert("t3".to_owned());
        queue.filled(start, &[], &later(PAGE), (0, 10, false));
        assert_eq!(
            queue.marks.later.0.back(),
            Some(&(start, 69)),
            "a page with a signal left out marks below that signal, once"
        );
    }

    #[test]
    fn a_reset_read_adds_a_mark_of_the_due_signals_and_none_of_the_later_ones() {
        let start = Instant::now();
        let mut queue = Queue::default();
        let later = [Due {
            key: 9,
            tenant: "b".to_owned(),
            not_before: 70,
        }];
        queue.filled(start, &[due(1, "a")], &later, (0, 0, true));
        assert_eq!((queue.marks.due.0.len(), queue.marks.later.0.len()), (1, 0));
        queue.filled(start, &[], &later, (1, 0, false));
        assert_eq!(queue.marks.later.0.back(), Some(&(start, 70)));
    }

    #[test]
    fn a_part_that_fails_in_its_environment_is_an_outage() {
        let driver = Driver::Sqlite;
        let lost = || laravel::Error::from(DatabaseError::PoolTimedOut);
        assert_eq!(of_step(Err(lost()), driver), Want::Outage);
        assert_eq!(of_projector("p", Err(lost()), driver), Want::Outage);
    }

    #[test]
    fn each_part_gets_its_share_of_what_is_left_and_100_milliseconds_at_least() {
        assert_eq!(share(Duration::from_secs(2), 4), MS(500));
        assert_eq!(share(Duration::from_secs(2), 1), Duration::from_secs(2));
        assert_eq!(share(MS(300), 4), MS(100));
        assert_eq!(share(Duration::from_secs(2), 0), Duration::from_secs(2));
    }

    #[test]
    fn the_end_of_the_step_says_what_the_visit_wants_next() {
        let driver = Driver::Sqlite;
        assert_eq!(of_step(Ok(positioned(End::Done)), driver), Want::Nothing);
        assert_eq!(of_step(Ok(positioned(End::NoHead)), driver), Want::Nothing);
        assert_eq!(of_step(Ok(positioned(End::Limits)), driver), Want::Now);
        assert_eq!(of_step(Ok(positioned(End::Held)), driver), Want::Soon);
        assert_eq!(of_step(Ok(positioned(End::Busy)), driver), Want::Soon);
        assert_eq!(
            of_step(Err(laravel::Error::msg("broken")), driver),
            failed("the step", &"broken")
        );
    }

    #[test]
    fn the_end_of_a_projector_says_what_the_visit_wants_next() {
        let driver = Driver::Sqlite;
        assert_eq!(
            of_projector("p", Ok(part(Ended::Done, 0)), driver),
            Want::Nothing
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::Stopped, 0)), driver),
            Want::Nothing
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::Limits, 0)), driver),
            Want::Now
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::Held, 0)), driver),
            Want::Soon
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::Busy, 0)), driver),
            Want::Soon
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::Waits, 4_000)), driver),
            Want::After(4_000)
        );
        assert_eq!(
            of_projector("p", Err(laravel::Error::msg("broken")), driver),
            part_failed("the projector `p`", &"broken")
        );
    }

    #[test]
    fn a_visit_wants_its_soonest_next_signal_and_keeps_the_attempts_only_when_held() {
        let mut outcome = Outcome::default();
        outcome.add(Want::Nothing);
        assert_eq!(outcome, Outcome::default());
        outcome.add(Want::After(5_000));
        outcome.add(Want::After(0));
        assert_eq!(outcome.delay, Some(1));
        outcome.add(Want::Now);
        assert_eq!(outcome.delay, Some(0));
        assert!(!outcome.keep && !outcome.ended);

        let soon = Outcome::of(Want::Soon);
        assert_eq!(
            (soon.delay, soon.keep, soon.ended),
            (Some(1_000), true, false)
        );
        let outage = Outcome::of(Want::Outage);
        assert_eq!(
            (outage.delay, outage.keep, outage.ended),
            (Some(1_000), true, true)
        );
        let mut after = Outcome::of(Want::After(9_000));
        after.add(Want::Soon);
        assert_eq!(after.delay, Some(1_000));
    }

    fn unreachable(reach: Reach, work: crate::error::Work) -> laravel::Error {
        Error::TenantUnreachable {
            tenant: "acme".into(),
            reach,
            work,
        }
        .into()
    }

    #[test]
    fn a_hold_that_gives_later_ends_the_visit_and_keeps_the_attempts_and_gone_wants_a_visit_now() {
        let driver = Driver::Sqlite;
        let order = crate::error::Work::Order;
        let projector = crate::error::Work::Projector("p");
        assert_eq!(
            of_step(Err(unreachable(Reach::Later, order)), driver),
            Want::Later
        );
        assert_eq!(
            of_step(Err(unreachable(Reach::Gone, order)), driver),
            Want::Gone
        );
        assert_eq!(
            of_projector("p", Err(unreachable(Reach::Later, projector)), driver),
            Want::Later
        );
        assert_eq!(
            of_projector("p", Err(unreachable(Reach::Gone, projector)), driver),
            Want::Gone
        );
        assert_eq!(
            of_projector("p", Ok(part(Ended::NoHead, 0)), driver),
            Want::Nothing
        );

        let later = Outcome::of(Want::Later);
        assert_eq!(
            (later.delay, later.keep, later.ended),
            (Some(1_000), true, true)
        );
        let gone = Outcome::of(Want::Gone);
        assert_eq!((gone.delay, gone.keep, gone.ended), (Some(0), false, true));
    }

    #[test]
    fn a_failed_part_ends_the_visit_unless_it_is_a_projector() {
        let step = Outcome::of(failed("the step", &"broken"));
        assert!(step.ended);
        assert_eq!(step.failure, Some(("the step".into(), "broken".into())));
        let projector = Outcome::of(part_failed("the projector `p`", &"broken"));
        assert!(!projector.ended);
        assert_eq!(projector.delay, None);
    }

    #[test]
    fn a_failed_visit_waits_for_its_attempts_and_is_reported_at_the_5th_then_every_12th() {
        let failure = Outcome::of(failed("the step", &"broken"));
        let (next, report) = next_signal("acme", &failure, 0);
        assert_eq!(
            next,
            Some(Next {
                delay: 1_000,
                attempts: 1
            })
        );
        assert!(report.is_none());
        let (next, report) = next_signal("acme", &failure, 4);
        assert_eq!(
            next,
            Some(Next {
                delay: 16_000,
                attempts: 5
            })
        );
        assert!(matches!(
            report,
            Some(Error::VisitFailing { attempts: 5, ref tenant, .. }) if tenant == "acme"
        ));
        let reported: Vec<u32> = (1..=41).filter(|attempts| failing(*attempts)).collect();
        assert_eq!(reported, [5, 17, 29, 41]);
    }

    #[test]
    fn a_visit_that_ends_its_work_wants_no_signal_and_one_that_was_held_keeps_its_attempts() {
        let (next, report) = next_signal("", &Outcome::default(), 3);
        assert!(next.is_none() && report.is_none());
        let (next, _) = next_signal("", &Outcome::of(Want::Now), 3);
        assert_eq!(
            next,
            Some(Next {
                delay: 0,
                attempts: 0
            })
        );
        let (next, _) = next_signal("", &Outcome::of(Want::Soon), 3);
        assert_eq!(
            next,
            Some(Next {
                delay: 1_000,
                attempts: 3
            })
        );
    }

    #[test]
    fn the_tenancy_package_s_answer_says_what_the_visit_wants() {
        let ran = Outcome::of(Want::Now);
        assert_eq!(
            reached_outcome(Ok(Reached::Yes), Some(Outcome::of(Want::Now))),
            ran
        );
        assert_eq!(
            reached_outcome(Ok(Reached::Later), None),
            Outcome::of(Want::Soon)
        );
        assert_eq!(reached_outcome(Ok(Reached::Gone), None), Outcome::default());
        assert!(reached_outcome(Ok(Reached::Yes), None).failure.is_some());
        let error = reached_outcome(Err(laravel::Error::msg("no")), None);
        assert_eq!(error.failure, Some(("the visit".into(), "no".into())));
    }

    fn watched(projector: Option<&'static str>, position: Option<i64>) -> Watched {
        let mut part = Watched::of(projector, "acme", 3, TIMES);
        part.position = position;
        part.event = position.map(|position| position + 1);
        part
    }

    #[test]
    fn a_hung_part_is_a_stopped_projector_at_its_event_or_a_failing_visit() {
        let part = watched(Some("p"), Some(7));
        let text = hung(&part);
        assert!(text.contains("on the event at position 8"), "{text}");
        assert!(text.ends_with("run `sourcery:restart p acme`"), "{text}");
        assert!(matches!(
            hung_report(&part, text),
            Error::ProjectorStopped { projector: "p", tenant, position: 7, attempts: 3, .. }
                if tenant == "acme"
        ));
        for (part, name) in [
            (watched(None, None), "the step"),
            (watched(None, Some(7)), "the visit"),
            (watched(Some("p"), None), "the projector `p`"),
        ] {
            let text = hung(&part);
            assert!(text.starts_with("it didn't return within 30 s"), "{text}");
            assert!(matches!(
                hung_report(&part, text),
                Error::VisitFailing { tenant, part, attempts: 3, .. }
                    if tenant == "acme" && part == name
            ));
        }
    }

    #[test]
    fn a_hung_thread_is_reported_with_the_hours_it_runs_and_the_seconds_it_took() {
        let hours = still_hung(Duration::from_secs(7_300));
        assert!(hours.starts_with("its thread still runs after 2 h; "));
        assert!(returned(MS(41_900)).starts_with("it returned after 41 s: it was slow, not stuck"));
    }

    #[test]
    fn a_stop_is_recorded_once_its_tenant_has_it_or_is_gone() {
        assert!(recorded(&(Ok(Reached::Yes), Some(Ok(())))));
        assert!(recorded(&(Ok(Reached::Gone), None)));
        let failed = || Some(Err(laravel::Error::msg("no")));
        assert!(!recorded(&(Ok(Reached::Yes), failed())));
        assert!(!recorded(&(Ok(Reached::Later), None)));
        assert!(!recorded(&(Err(laravel::Error::msg("no")), None)));
    }

    #[test]
    fn a_panic_names_its_message() {
        let text: Box<dyn std::any::Any + Send> = Box::new(String::from("boom"));
        assert!(panicked(&*text).to_string().ends_with("boom"));
        let text: Box<dyn std::any::Any + Send> = Box::new("bang");
        assert!(panicked(&*text).to_string().ends_with("bang"));
        let other: Box<dyn std::any::Any + Send> = Box::new(7);
        assert!(panicked(&*other).to_string().ends_with("it panicked"));
    }
}
