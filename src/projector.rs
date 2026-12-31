pub use inventory;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use laravel::db::{self, DatabaseError, Driver, ErrorKind, QueryError, Raw, Values, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde::de::DeserializeOwned;

use crate::error::{Cause, Error, Work};
use crate::event::{self, Event, EventSet};
use crate::gate;
use crate::metadata::{IMPORTED_AT, Metadata};
use crate::order::{self, Hold, LIMITS, Limits, Ordered};
use crate::stop;
use crate::tenant::{
    CHECKPOINTS, COLUMN, EVENTS, GATES, HEADS, POSITIONS, PROJECTED, REACTIONS, Tenant,
};

pub(crate) const REACTORS: &str = "sourcery_reactors";
const FIRST_REVISION: i32 = 1;
const NO_EVENT: &str = "";
const READY: i32 = 1_000_000_000;
const FIRST_PAGE: i64 = 200;
const MOST_ATTEMPTS: u32 = 10;
const CLEAR_ATTEMPTS: u32 = 3;
const IDLE: Duration = Duration::from_secs(10);
const FIRST_WAIT_MILLISECONDS: i64 = 1_000;
const LONGEST_WAIT_MILLISECONDS: i64 = 300_000;
const LONGEST_ERROR: usize = 1_000;
const MARIADB_SNAPSHOT_CONFLICT: u16 = 1020;
const POSTGRES_CLASSES_OF_RESOURCES_AND_THE_SYSTEM: [&str; 2] = ["53", "58"];
const MYSQL_DISK_FULL_OUT_OF_MEMORY_TABLE_FULL: [u16; 3] = [1021, 1041, 1114];
const MARIADB_CONNECTION_KILLED: u16 = 1927;
const POSTGRES_LOCK_NOT_AVAILABLE: &str = "55P03";
const MYSQL_LOCK_WAIT_TIMEOUT: u16 = 1205;
const SQLITE_NOMEM_IOERR_FULL: [i32; 3] = [7, 10, 13];
const SQLITE_PRIMARY_CODE: i32 = 0xff;

tokio::task_local! {
    static IN_A_HANDLER: Option<&'static str>;
}

pub(crate) fn synchronous_handler() -> Option<&'static str> {
    IN_A_HANDLER.try_with(|projector| *projector).ok().flatten()
}

/// Where and when an event was recorded: what a read table needs beside the event itself. The
/// handler of a projector or of a reactor gets it with each event.
///
/// Its `Debug` shows the metadata, and of a [`Personal`](crate::Personal) in it only the person.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Recorded {
    /// The event's ID: a UUID of version 7.
    pub id: Uuid,
    /// The ID of the event's tenant. It is empty for an event of no tenant.
    pub tenant: String,
    /// The stored name of the event's aggregate.
    pub aggregate: String,
    /// The ID of the event's stream.
    pub stream_id: String,
    /// The event's version: its place in its stream, from 1.
    pub version: i64,
    /// The event's position: its place in its tenant's order, from 1.
    ///
    /// Always `None` for a [`sync`](macro@crate::projector) projector: an event has no position yet
    /// in its append. It is `None` too when the projector runs in the background, so that a handler
    /// never works in one place and fails in the other. Use [`id`](Self::id), or the stream and its
    /// [`version`](Self::version).
    pub position: Option<i64>,
    /// When the event was appended, from `laravel::now()` on the application's server. It doesn't
    /// follow the order of the positions: a later position can have an earlier time, as when the
    /// clocks of two servers differ. For an imported event, it is the time that
    /// [`import`](crate::Stream::import) got.
    pub appended_at: Timestamp,
    /// When [`import`](crate::Stream::import) brought the event in. `None` for an event that
    /// [`execute`](crate::Stream::execute) appended.
    pub imported_at: Option<Timestamp>,
    metadata: Metadata,
}

impl Recorded {
    /// The value that the application added with [`metadata::add`](crate::metadata::add) before
    /// it appended the event. Sourcery adds the value `correlation_id`.
    ///
    /// `None` when the event carries no value of `key`, or when the value doesn't deserialize as a
    /// `T`. An event that Sourcery 0.1 appended carries no value.
    ///
    /// ```no_run
    /// # fn example(recorded: &redhaven_sourcery::Recorded) {
    /// let user: Option<i64> = recorded.metadata("user_id");
    /// # }
    /// ```
    #[must_use]
    pub fn metadata<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.metadata.get(key)
    }
}

/// The handler of a projector at work on one event.
pub type Handling<'a> = Pin<Box<dyn Future<Output = laravel::Result<()>> + Send + 'a>>;

/// What the handler of a projector does with an event: `None` for an event that the projector
/// doesn't name, and `Some` of an error for an event that it can't read.
pub type Handled<'a> = Option<Result<Handling<'a>, Unread>>;

/// Why a projector can't read an event that it names.
#[derive(Debug)]
pub enum Unread {
    /// The event's struct doesn't know the shape. The payload wasn't read.
    Shape,
    /// The payload doesn't deserialize.
    Payload(serde_json::Error),
    /// The stored name is empty, so there is no event to read. These are the stored names of the
    /// events that the projector names.
    Names(&'static [&'static str]),
}

/// The handler of a projector, as `#[projector]` writes it: the stored name of an event, the
/// number of its shape, its payload, and where it was recorded.
pub type Handle = for<'a> fn(&str, i32, serde_json::Value, &'a Recorded) -> Handled<'a>;

/// The `clear` of a projector, as `#[projector]` writes it: it deletes the rows of a tenant from the
/// projector's tables.
pub type Clear = for<'a> fn(&'a str) -> Handling<'a>;

/// The `erase` of a projector, as `#[projector]` writes it: it deletes the data of a person of a
/// tenant from the projector's tables. It takes the tenant, then the person.
pub type Erase = for<'a> fn(&'a str, &'a str) -> Handling<'a>;

/// A projector of the program, as `#[projector]` submits it at link time.
#[derive(Debug)]
pub struct Projector {
    name: &'static str,
    handle: Handle,
    at: &'static str,
    revision: i32,
    clear: Option<Clear>,
    erase: Option<Erase>,
    reacts: Option<&'static [&'static str]>,
    sync: bool,
}

impl Projector {
    /// The projector with the stored name `name`, which handles its events with `handle`. `at` is
    /// where its `#[projector]` is, as `src/sales.rs:12`.
    #[must_use]
    pub const fn new(name: &'static str, handle: Handle, at: &'static str) -> Self {
        Self {
            name,
            handle,
            at,
            revision: FIRST_REVISION,
            clear: None,
            erase: None,
            reacts: None,
            sync: false,
        }
    }

    /// The projector whose handler runs inside each append.
    #[must_use]
    pub const fn synchronous(mut self) -> Self {
        self.sync = true;
        self
    }

    /// The reactor whose event set has the stored names `names`, as `#[reactor]` submits it. A
    /// round of it writes a reaction for each event of those names, and a job runs the handler.
    #[must_use]
    pub const fn reacts(mut self, names: &'static [&'static str]) -> Self {
        self.reacts = Some(names);
        self
    }

    /// The projector at the revision `revision`, whose tables `clear` clears before Sourcery replays
    /// the events of a tenant.
    #[must_use]
    pub const fn replays(mut self, revision: i32, clear: Clear) -> Self {
        self.revision = revision;
        self.clear = Some(clear);
        self
    }

    /// The projector whose tables `erase` cleans when a person is erased.
    #[must_use]
    pub const fn erases(mut self, erase: Erase) -> Self {
        self.erase = Some(erase);
        self
    }

    pub(crate) const fn name(&self) -> &'static str {
        self.name
    }

    pub(crate) const fn at(&self) -> &'static str {
        self.at
    }

    pub(crate) const fn is_synchronous(&self) -> bool {
        self.sync
    }

    pub(crate) fn names(&self, event: &str) -> bool {
        self.events().contains(&event)
    }

    pub(crate) fn events(&self) -> &'static [&'static str] {
        let recorded = Recorded {
            id: Uuid::nil(),
            tenant: String::new(),
            aggregate: String::new(),
            stream_id: String::new(),
            version: 0,
            position: None,
            appended_at: laravel::now().timestamp(),
            imported_at: None,
            metadata: Metadata(None),
        };
        match (self.handle)(NO_EVENT, 0, serde_json::Value::Null, &recorded) {
            Some(Err(Unread::Names(names))) => names,
            _ => &[],
        }
    }

    pub(crate) const fn can_be_cleaned(&self) -> bool {
        self.erase.is_some() || self.clear.is_some() || self.is_a_reactor()
    }

    pub(crate) const fn revision(&self) -> i32 {
        self.revision
    }

    pub(crate) const fn is_a_reactor(&self) -> bool {
        self.reacts.is_some()
    }
}

inventory::collect!(Projector);

/// The `redact` of an event: it blanks the values of a person in a stored payload.
pub type Redact = fn(&str, &mut serde_json::Value);

/// The `redact` of an event's struct, as `#[derive(Event)]` submits it at link time.
#[derive(Debug)]
pub struct Redaction {
    event: &'static str,
    shape: i32,
    redact: Redact,
    reads: fn(serde_json::Value) -> bool,
}

impl Redaction {
    /// The `redact` of the struct `E`, for the stored events of its shape.
    #[must_use]
    pub const fn of<E: Event>(redact: Redact) -> Self {
        Self {
            event: E::NAME,
            shape: E::SHAPE,
            redact,
            reads: |payload| serde_json::from_value::<E>(payload).is_ok(),
        }
    }

    pub(crate) const fn event(&self) -> &'static str {
        self.event
    }

    pub(crate) const fn shape(&self) -> i32 {
        self.shape
    }

    pub(crate) fn changed(
        &self,
        person: &str,
        id: Uuid,
        stored: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>, Error> {
        let mut payload = stored.clone();
        (self.redact)(person, &mut payload);
        if payload == *stored {
            return Ok(None);
        }
        if (self.reads)(payload.clone()) {
            return Ok(Some(payload));
        }
        Err(Error::InvalidRedaction {
            event: self.event,
            shape: self.shape,
            id,
        })
    }
}

inventory::collect!(Redaction);

pub(crate) fn redactions() -> impl Iterator<Item = &'static Redaction> {
    inventory::iter::<Redaction>.into_iter()
}

/// What the handler of a projector or of a reactor returns: `laravel::Result<()>`.
///
/// A handler with another one doesn't compile, with a message that names the fix.
/// `compile-errors/tests/messages.rs` checks the message.
#[diagnostic::on_unimplemented(
    message = "a projector or a reactor returns `laravel::Result<()>`, and this one returns \
               `{Self}`",
    label = "the handler returns `{Self}`",
    note = "write the handler as `async fn sales(event: Sales, recorded: &Recorded) -> \
            laravel::Result<()>`"
)]
pub trait Returned {
    /// The result of the handler.
    ///
    /// # Errors
    ///
    /// The error of the handler.
    fn result(self) -> laravel::Result<()>;
}

impl Returned for laravel::Result<()> {
    fn result(self) -> Self {
        self
    }
}

/// The second argument of the handler of a projector or of a reactor: `&Recorded`.
///
/// A handler with another one doesn't compile, with a message that names the fix.
/// `compile-errors/tests/messages.rs` checks the message.
#[diagnostic::on_unimplemented(
    message = "a projector or a reactor takes where each event was recorded as `&Recorded`, and \
               this one takes `{Self}`",
    label = "the handler takes `{Self}`",
    note = "write the handler as `async fn sales(event: Sales, recorded: &Recorded) -> \
            laravel::Result<()>`"
)]
pub trait Takes<'a> {
    /// The argument from where the event was recorded.
    fn from_recorded(recorded: &'a Recorded) -> Self;
}

impl<'a> Takes<'a> for &'a Recorded {
    fn from_recorded(recorded: &'a Recorded) -> Self {
        recorded
    }
}

/// The second argument of the handler, from where the event was recorded, as `#[projector]`
/// writes it.
#[must_use]
pub fn recorded<'a, T: Takes<'a>>(recorded: &'a Recorded) -> T {
    T::from_recorded(recorded)
}

/// Reads the event of the stored name `name`, the shape `shape`, and the payload `payload` into
/// the event set `E`, and starts the handler `handler` on it, as `#[projector]` writes it. An empty
/// `name` asks for the stored names of `E`: no event of an aggregate has an empty one.
pub fn handled<'a, E, H, F, R>(
    name: &str,
    shape: i32,
    payload: serde_json::Value,
    handler: H,
) -> Handled<'a>
where
    E: EventSet,
    H: FnOnce(E) -> F,
    F: Future<Output = R> + Send + 'a,
    R: Returned,
{
    const {
        assert!(
            event::of_some_aggregate(E::NAMES),
            "a projector or a reactor names only events of aggregates, and the stored name of an \
             event of an aggregate starts with the aggregate's stored name and a dot, as \
             `order.placed`; give each event in its event set the stored name of an aggregate's \
             event"
        );
    }
    if name == NO_EVENT {
        return Some(Err(Unread::Names(E::NAMES)));
    }
    let Some(read) = E::from_stored(name, shape, payload) else {
        return E::NAMES.contains(&name).then_some(Err(Unread::Shape));
    };
    Some(read.map_err(Unread::Payload).map(|event| -> Handling<'a> {
        let handling = handler(event);
        Box::pin(async move { handling.await.result() })
    }))
}

/// Each projector and each reactor of the program, in the order of their stored names.
///
/// # Errors
///
/// [`Error::SameProjectorName`] when two of them have one stored name.
pub fn projectors() -> Result<Vec<&'static Projector>, Error> {
    let mut all: Vec<&'static Projector> = inventory::iter::<Projector>.into_iter().collect();
    all.sort_unstable_by_key(|projector| (projector.name, projector.at));
    for pair in all.windows(2) {
        if let [first, second] = pair
            && first.name == second.name
        {
            return Err(Error::SameProjectorName {
                name: first.name,
                first: first.at,
                second: second.at,
            });
        }
    }
    Ok(all)
}

pub(crate) fn synchronous() -> Result<Vec<&'static Projector>, Error> {
    if !inventory::iter::<Projector>
        .into_iter()
        .any(|projector| projector.sync)
    {
        return Ok(Vec::new());
    }
    let mut all = projectors()?;
    all.retain(|projector| projector.sync);
    Ok(all)
}

pub(crate) fn find(name: &str) -> Result<&'static Projector, Error> {
    projectors()?
        .into_iter()
        .find(|projector| projector.name == name)
        .ok_or_else(|| Error::UnknownProjector {
            name: name.to_owned(),
        })
}

/// What one call of [`run`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ran {
    /// How many events the checkpoint passed: each that the handler handled, each that the
    /// projector doesn't name, and each that an append projected already.
    pub events: u64,
    /// Why the run ended.
    pub end: Ended,
}

/// Why a call of [`run`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// No event followed the checkpoint when the last round read.
    Done,
    /// The run stopped at its limits after a full round, so events can still follow.
    Limits,
    /// Another transaction held the checkpoint: another run, a restart, or the delete of the
    /// tenant.
    ///
    /// A round whose commit returned an error, though the database committed it, ends so too. The
    /// run reads the events again one round for each, finds the checkpoint past them, and stops.
    /// MySQL's error of its binary log, which can come after the tables committed, is one such
    /// error, and PostgreSQL's 40003 another. Then `laravel::report` gets
    /// [`Error::UnknownCommit`], once, and the run's `events` leaves out the events of that round.
    /// No event's writes commit twice.
    Held,
    /// The database ended the round in a deadlock, with a serialization failure, or with MariaDB's
    /// error 1020, or the insert of the checkpoint in a deadlock. The round changed nothing.
    Busy,
    /// The handler failed at the event after the checkpoint, and its next attempt is later.
    Waits,
    /// The projector is stopped for the tenant, until it is restarted.
    Stopped,
    /// The tenant had no head, so no event has a position, and the run created no checkpoint. A
    /// tenant that was deleted has none.
    NoHead,
    /// The checkpoint is building, and too many events follow it for a visit of the tenant. The
    /// builder runs the projector on them. Or the projector replays, and the tenant has too many
    /// events for a visit.
    Building,
    /// The checkpoint has a higher revision than the program's projector, or a replay was asked for
    /// and the program's projector has no `clear`. A newer version of the program runs too, or ran
    /// before. The run changed nothing.
    NewerRevision,
}

enum Round {
    Moved {
        events: u64,
        full: bool,
    },
    Ended {
        events: u64,
        end: Ended,
        wait: i64,
        failure: Option<laravel::Error>,
        cause: Option<(Cause, i64)>,
    },
}

enum Batch {
    Handled {
        events: u64,
        position: i64,
        cut: bool,
    },
    NotInOrder(Error),
    NewerRevision(i64),
    Ended(Ended),
    Waits(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    Live,
    Builder,
    Run,
    Test,
}

pub(crate) struct Part {
    pub(crate) ran: Ran,
    pub(crate) wait: i64,
    pub(crate) failure: Option<laravel::Error>,
    pub(crate) cause: Option<(Cause, i64)>,
}

type At = (i64, Option<i64>);

#[derive(Default)]
struct Seen {
    start: Option<At>,
    failed: Option<u64>,
    replays: bool,
    clears: bool,
    hold: Hold,
}

type CheckpointRow = (
    i64,
    Option<Uuid>,
    i32,
    Option<i64>,
    bool,
    Option<i64>,
    Option<i32>,
    Option<i32>,
    i64,
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Marks {
    Count,
    MeanNothing,
}

struct Checkpoint {
    position: i64,
    event: Option<Uuid>,
    attempts: u32,
    next_attempt_at: Option<i64>,
    stopped: bool,
    building: bool,
    replays: Option<Clear>,
    marks: Marks,
    newer: bool,
    clock: i64,
}

/// Runs the projector with the stored name `projector` on the order of the tenant, from its
/// checkpoint.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. Outside both, it is no tenant without a tenancy package, and
/// [`Error::Outside`] with one.
///
/// It runs on the default connection, which holds the tenant's tables. It creates the checkpoint
/// when the tenant has none, at position 0, if the tenant has a head. A tenant without a head has
/// no event in the order, so the call creates nothing and ends [`Ended::NoHead`]. Each transaction
/// that writes ends with the tenancy package's hold, and commits only when it gives `Yes`. It runs
/// rounds, each in a transaction of its own,
/// while each round fills `limits.events`, up to the limits. A round locks the checkpoint, reads
/// the events after it, runs the handler on each in order, and moves the checkpoint to the last.
/// A round whose checkpoint another transaction holds changes nothing, and the call ends, and
/// says so.
///
/// When the handler fails at an event, the events before it commit with their checkpoint, and the
/// failure goes to the checkpoint in a transaction of its own. The next attempt waits 1 second,
/// then 2, 4, and so on, up to 5 minutes. After 10 attempts, the projector stops for the tenant,
/// and `laravel::report` gets [`Error::ProjectorStopped`], once. A lock wait past the database's
/// timeout counts the same way, and never stops the projector: another transaction held a row,
/// and the handler is not at fault.
///
/// It runs a building checkpoint too. The round that reads the last event ends the build.
///
/// A checkpoint of a lower revision than the projector's replays. Its first round runs `clear`, then
/// the handler on the first events of the order, and moves the checkpoint there with the new
/// revision. When that round fails, none of it commits, and the failure counts for the new revision.
/// For a [synchronous projector](crate#synchronous-projectors), the first round only runs `clear`.
///
/// It handles no event that an append projected already: a synchronous projector only passes it.
///
/// # Errors
///
/// [`Error::ProjectorInTransaction`] inside a transaction, [`Error::UnknownProjector`],
/// [`Error::SameProjectorName`], an error of the scope, [`Error::TenantUnreachable`] when the
/// tenancy package's hold doesn't let a transaction commit, [`Error::NotMigrated`], or the
/// database's error, as when the insert of the checkpoint waits past the lock wait timeout. Each
/// round that fails changes nothing.
pub async fn run(projector: &str, limits: Limits) -> laravel::Result<Ran> {
    Ok(run_in(projector, limits, Lane::Run).await?.ran)
}

pub(crate) async fn run_in(projector: &str, limits: Limits, lane: Lane) -> laravel::Result<Part> {
    if db::in_transaction()? {
        return Err(Error::ProjectorInTransaction.into());
    }
    let projector = find(projector)?;
    let tenant = Tenant::current(Work::Projector(projector.name))?;
    let tenant = tenant.as_str();
    let started = Instant::now();
    let mut part = Part {
        ran: Ran {
            events: 0,
            end: Ended::Done,
        },
        wait: 0,
        failure: None,
        cause: None,
    };
    for n in 0..limits.rounds() {
        let round = if n == 0 {
            first_round(projector, tenant, limits.events(), lane).await?
        } else {
            Some(round(projector, tenant, limits.events(), lane).await?)
        };
        let Some(round) = round else {
            part.ran.end = Ended::Busy;
            return Ok(part);
        };
        match round {
            Round::Moved { events, full } => {
                part.ran.events += events;
                if !full {
                    return Ok(part);
                }
            }
            Round::Ended {
                events,
                end,
                wait,
                failure,
                cause,
            } => {
                part.ran.events += events;
                part.ran.end = end;
                part.wait = wait;
                part.failure = failure;
                part.cause = cause;
                return Ok(part);
            }
        }
        if started.elapsed() >= limits.time() {
            break;
        }
    }
    part.ran.end = Ended::Limits;
    Ok(part)
}

/// Clears the failure and the stop of the projector with the stored name `projector` for the
/// tenant, so that its next run tries the event after its checkpoint again. A tenant without a
/// checkpoint keeps none. A building checkpoint goes to the end of the list of the builder.
///
/// It updates the checkpoint, so it waits for a round that holds the checkpoint to end. When it
/// updated the checkpoint, the tenancy package's hold is the last statement of its transaction,
/// and it commits only when the hold gives `Yes`. A deadlock, a serialization failure, or
/// MariaDB's error 1020, of the hold or of the update, runs the transaction again, 3 times in all.
/// So an update that waited for the delete of the tenant at REPEATABLE READ runs again, and finds
/// no checkpoint.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. Outside both, it is no tenant without a tenancy package, and
/// [`Error::Outside`] with one.
///
/// # Errors
///
/// [`Error::ProjectorInTransaction`] inside a transaction, [`Error::UnknownProjector`],
/// [`Error::SameProjectorName`], an error of the scope, [`Error::TenantUnreachable`] when the
/// tenancy package's hold doesn't let the update commit, or the database's error.
pub async fn restart(projector: &str) -> laravel::Result<()> {
    clear(find(projector)?, false).await?;
    Ok(())
}

/// Asks for a replay of the projector with the stored name `projector` for the tenant, and clears
/// its failure and its stop. It changes no table of the projector: the first round of the replay
/// clears them. A tenant without a checkpoint keeps none, and then the call returns `false`. The
/// checkpoint is in the list of the builder from then on, so the builder replays it.
///
/// It updates the checkpoint, so it waits for a round that holds the checkpoint to end. When it
/// updated the checkpoint, the tenancy package's hold is the last statement of its transaction,
/// and it commits only when the hold gives `Yes`. A deadlock, a serialization failure, or
/// MariaDB's error 1020, of the hold or of the update, runs the transaction again, 3 times in all.
/// So an update that waited for the delete of the tenant at REPEATABLE READ runs again, and finds
/// no checkpoint.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. Outside both, it is no tenant without a tenancy package, and
/// [`Error::Outside`] with one.
///
/// # Errors
///
/// [`Error::ProjectorInTransaction`] inside a transaction, [`Error::UnknownProjector`],
/// [`Error::SameProjectorName`], an error of the scope, [`Error::TenantUnreachable`] when the
/// tenancy package's hold doesn't let the update commit, [`Error::NoClear`],
/// [`Error::ReactorReplay`],
/// [`Error::NotMigrated`], or the database's error.
pub async fn replay(projector: &str) -> laravel::Result<bool> {
    clear(replayable(projector)?, true).await
}

pub(crate) fn replayable(projector: &str) -> Result<&'static Projector, Error> {
    let projector = find(projector)?;
    if projector.is_a_reactor() {
        return Err(Error::ReactorReplay {
            reactor: projector.name,
        });
    }
    if projector.clear.is_none() {
        return Err(Error::NoClear {
            projector: projector.name,
        });
    }
    Ok(projector)
}

async fn clear(projector: &'static Projector, replays: bool) -> laravel::Result<bool> {
    if db::in_transaction()? {
        return Err(Error::ProjectorInTransaction.into());
    }
    let tenant = Tenant::current(Work::Projector(projector.name))?;
    let tenant = tenant.as_str();
    let mut attempt = 1;
    loop {
        let mut hold = Hold::default();
        let done = cleared(projector, tenant, replays, &mut hold).await;
        match hold.after(done) {
            Err(error) if ended_the_transaction(&error) && attempt < CLEAR_ATTEMPTS => {
                attempt += 1;
            }
            done => return done,
        }
    }
}

async fn cleared(
    projector: &Projector,
    tenant: &str,
    replays: bool,
    hold: &mut Hold,
) -> laravel::Result<bool> {
    db::transaction(async |_| {
        let checkpoint = || {
            db::table(CHECKPOINTS)
                .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name))
        };
        let now = clock(db::default_connection()?.driver());
        let updated = if replays {
            let replays = without_a_failure()
                .set(
                    "revision",
                    db::raw!("CASE WHEN revision >= 1000000000 THEN 1000000000 ELSE 0 END"),
                )
                .set("building_since", now);
            order::migrated(checkpoint().update(replays).await)?
        } else {
            let updated = checkpoint().update(without_a_failure()).await?;
            checkpoint()
                .filter(col("building_since").is_not_null())
                .update(Values::new().set("building_since", now))
                .await?;
            updated
        };
        if updated > 0 {
            hold.last(tenant, Work::Projector(projector.name), false)
                .await?;
        }
        Ok(updated > 0)
    })
    .await
}

fn without_a_failure() -> Values {
    values! {
        attempts: 0_i32,
        last_error: None::<String>,
        next_attempt_at: None::<i64>,
        stopped: false,
    }
}

async fn first_round(
    projector: &'static Projector,
    tenant: &str,
    events: u64,
    lane: Lane,
) -> laravel::Result<Option<Round>> {
    let first = round(projector, tenant, events, lane).await?;
    let none = matches!(
        first,
        Round::Ended {
            events: 0,
            end: Ended::Held,
            wait: 0,
            failure: None,
            cause: None,
        }
    );
    if !none || exists(tenant, projector.name).await? {
        return Ok(Some(first));
    }
    match unless_busy(create(tenant, projector, lane).await, Created::Busy)? {
        Created::Busy => Ok(None),
        Created::NoHead => Ok(Some(Round::Ended {
            events: 0,
            end: Ended::NoHead,
            wait: 0,
            failure: None,
            cause: None,
        })),
        Created::Building => Ok(Some(Round::Ended {
            events: 0,
            end: Ended::Building,
            wait: 0,
            failure: None,
            cause: None,
        })),
        Created::Yes => Ok(Some(round(projector, tenant, events, lane).await?)),
    }
}

async fn round(
    projector: &'static Projector,
    tenant: &str,
    events: u64,
    lane: Lane,
) -> laravel::Result<Round> {
    let mut limit = events;
    let mut expected = None;
    let mut failure: Option<Failed> = None;
    let mut unknown = None;
    let mut moved = 0;
    let connection = db::default_connection()?;
    let (driver, connection) = (connection.driver(), connection.name().to_owned());
    loop {
        stop::unless_stopped()?;
        let mut seen = Seen::default();
        let opened = Instant::now();
        let done = committed(projector, tenant, limit, expected, lane, &mut seen).await;
        let ended = |end, wait, cause| Round::Ended {
            events: moved,
            end,
            wait,
            failure: None,
            cause,
        };
        let error = match unless_busy(seen.hold.answer(done)?, Batch::Ended(Ended::Busy)) {
            Ok(Batch::Handled {
                events: handled,
                position,
                cut,
            }) => {
                moved += handled;
                let cut = cut || (unknown.is_some() && stop::takes_no_more_events());
                if !cut {
                    if let Some(failure) = failure {
                        let at = (position, None);
                        return failure.record(projector, tenant, at, moved).await;
                    }
                    if unknown.is_some() && handled == 1 && moved < events {
                        expected = Some((position, None));
                        continue;
                    }
                }
                return Ok(Round::Moved {
                    events: moved,
                    full: cut || moved == events,
                });
            }
            Ok(Batch::NotInOrder(report)) => {
                laravel::report(report);
                return Ok(ended(Ended::Stopped, 0, None));
            }
            Ok(Batch::NewerRevision(position)) => {
                let cause = Some((Cause::NewerRevision, position));
                let wait = LONGEST_WAIT_MILLISECONDS;
                return Ok(ended(Ended::NewerRevision, wait, cause));
            }
            Ok(Batch::Ended(end)) => {
                if let (Ended::Held, Some((position, error))) = (end, unknown) {
                    unknown_commit(projector, tenant, position, error);
                }
                return Ok(ended(end, 0, None));
            }
            Ok(Batch::Waits(wait)) => return Ok(ended(Ended::Waits, wait, None)),
            Err(error) => error,
        };
        let Some(start) = seen.start else {
            return Err(error);
        };
        let failed = Failed::of(error, driver, &connection, opened.elapsed())?;
        let stop = failed.stops == Stops::Now;
        match seen.failed {
            Some(before) if before > 0 && !seen.replays => {
                limit = before;
                expected = Some(start);
                failure = Some(failed);
            }
            None if !stop && limit > 1 && !seen.replays => {
                limit = 1;
                expected = Some(start);
                failure = None;
                unknown = Some((start.0, bounded(&failed.error.to_string())));
            }
            _ => {
                let text = bounded(&failed.error.to_string());
                let round = failed.record(projector, tenant, start, moved).await?;
                let held = matches!(
                    round,
                    Round::Ended {
                        end: Ended::Held,
                        ..
                    }
                );
                if held && seen.failed.is_none() && !stop {
                    unknown_commit(projector, tenant, start.0, text);
                }
                return Ok(round);
            }
        }
    }
}

#[derive(Debug)]
struct Failed {
    error: laravel::Error,
    stops: Stops,
    cause: Option<Cause>,
}

impl Failed {
    fn of(
        error: laravel::Error,
        driver: Driver,
        connection: &str,
        open: Duration,
    ) -> laravel::Result<Self> {
        let idle = fault(&error, driver, connection, open) == Fault::Idle;
        let error = counted(error, driver, connection, open)?;
        let stops = stops(&error, driver);
        Ok(Self {
            error,
            stops,
            cause: cause(idle, stops),
        })
    }

    async fn record(
        self,
        projector: &Projector,
        tenant: &str,
        at: At,
        events: u64,
    ) -> laravel::Result<Round> {
        let failure = self.error.to_string();
        let (end, wait) = record(projector, tenant, at, failure, self.stops).await?;
        Ok(Round::Ended {
            events,
            end,
            wait,
            failure: Some(self.error),
            cause: counted_at(self.cause, end, at.0),
        })
    }
}

async fn committed(
    projector: &Projector,
    tenant: &str,
    events: u64,
    expected: Option<At>,
    lane: Lane,
    seen: &mut Seen,
) -> laravel::Result<Batch> {
    let done = db::transaction(async |_| {
        Box::pin(round_of(projector, tenant, events, expected, lane, seen)).await
    })
    .await;
    if !seen.clears {
        return done;
    }
    db::transaction(async |_| {
        gate::first_of_a_clearing().await?;
        Box::pin(round_of(projector, tenant, events, expected, lane, seen)).await
    })
    .await
}

async fn round_of(
    projector: &Projector,
    tenant: &str,
    events: u64,
    expected: Option<At>,
    lane: Lane,
    seen: &mut Seen,
) -> laravel::Result<Batch> {
    order::first_of_round().await?;
    let Some(checkpoint) = lock(tenant, projector, false).await? else {
        return Ok(Batch::Ended(Ended::Held));
    };
    if checkpoint.newer {
        return Ok(Batch::NewerRevision(checkpoint.position));
    }
    if checkpoint.stopped {
        return Ok(Batch::Ended(Ended::Stopped));
    }
    let start = checkpoint.position;
    let replays = checkpoint.replays.is_some();
    if checkpoint.building || replays {
        if lane == Lane::Live && too_far_behind(head(tenant).await?, start) {
            if !checkpoint.building {
                let now = clock(db::default_connection()?.driver());
                let listed = without_a_failure().set("building_since", now);
                change(tenant, projector, listed, &mut seen.hold).await?;
            }
            return Ok(Batch::Ended(Ended::Building));
        }
    } else if lane == Lane::Builder {
        return Ok(Batch::Ended(Ended::Done));
    }
    let at = (start, checkpoint.next_attempt_at);
    let left = match lane {
        Lane::Test => 0,
        _ => wait_left(checkpoint.next_attempt_at, checkpoint.clock),
    };
    let held = expected.is_some_and(|expected| expected != at || replays);
    let reads = left == 0 && !held;
    let limit = if reads { events } else { 0 };
    if reads {
        seen.start = Some(at);
        seen.replays = replays;
        stop::at_checkpoint(start, checkpoint.attempts);
        if let Some(prepared) = prepared(projector, tenant, &checkpoint, seen).await? {
            return Ok(prepared);
        }
    }
    let Some(batch) = order::read_past(tenant, start, checkpoint.event, limit).await? else {
        seen.start = None;
        let report = Error::CheckpointNotInOrder {
            projector: projector.name,
            tenant: tenant.to_owned(),
            position: start,
        };
        let stopped = values! {
            attempts: i32::try_from(checkpoint.attempts)?,
            last_error: bounded(&report.to_string()).as_str(),
            stopped: true,
            failed_revision: projector.revision,
        };
        change(tenant, projector, stopped, &mut seen.hold).await?;
        return Ok(Batch::NotInOrder(report));
    };
    if left > 0 {
        return Ok(Batch::Waits(left));
    }
    if held {
        return Ok(Batch::Ended(Ended::Held));
    }
    let short = u64::try_from(batch.len())? < events;
    if batch.is_empty() && !replays {
        if checkpoint.building {
            let live = values! { building_since: None::<i64> };
            change(tenant, projector, live, &mut seen.hold).await?;
        }
        return Ok(Batch::Handled {
            events: 0,
            position: start,
            cut: false,
        });
    }
    if let Some(clear) = checkpoint.replays {
        seen.failed = Some(0);
        cleared_by(clear, projector, tenant).await?;
        seen.failed = None;
    }
    let from = (start, checkpoint.event);
    let marks = checkpoint.marks;
    let (last, handled, cut) = pass(projector, tenant, batch, from, marks, seen).await?;
    let goes_live = lane == Lane::Live || (short && !cut);
    move_to(tenant, projector, last, goes_live, replays).await?;
    seen.hold
        .last(tenant, Work::Projector(projector.name), false)
        .await?;
    Ok(Batch::Handled {
        events: handled,
        position: last.0,
        cut,
    })
}

async fn prepared(
    projector: &Projector,
    tenant: &str,
    checkpoint: &Checkpoint,
    seen: &mut Seen,
) -> laravel::Result<Option<Batch>> {
    let is_ready = checkpoint.marks == Marks::Count;
    if is_ready && checkpoint.replays.is_none() || !is_ready && !projector.sync {
        return Ok(None);
    }
    if !seen.clears {
        seen.clears = true;
        return Ok(Some(Batch::Ended(Ended::Held)));
    }
    seen.failed = Some(0);
    gate::close(tenant, projector.name).await?;
    let revision = READY + projector.revision;
    let mut prepared = values! { revision: revision };
    if let Some(clear) = checkpoint.replays {
        cleared_by(clear, projector, tenant).await?;
        prepared = emptied(revision, checkpoint.clock);
    }
    gate::count(tenant).await?;
    change(tenant, projector, prepared, &mut seen.hold).await?;
    Ok(Some(Batch::Handled {
        events: 0,
        position: checkpoint.position,
        cut: true,
    }))
}

type Passed = ((i64, Option<Uuid>), u64, bool);

async fn pass(
    projector: &Projector,
    tenant: &str,
    batch: Vec<Ordered>,
    mut last: (i64, Option<Uuid>),
    marks: Marks,
    seen: &mut Seen,
) -> laravel::Result<Passed> {
    let marked = match marks {
        Marks::Count => {
            let events = batch.iter().map(|ordered| ordered.id);
            gate::marked(tenant, projector.name, events).await?
        }
        Marks::MeanNothing => HashSet::new(),
    };
    let mut skipped = Vec::new();
    let mut reactions = match projector.reacts {
        Some(names) => Some(Reactions::of(projector, names).await?),
        None => None,
    };
    let mut handled = 0;
    let mut cut = false;
    for ordered in batch {
        if handled > 0 && stop::takes_no_more_events() {
            cut = true;
            break;
        }
        last = (ordered.position, Some(ordered.id));
        stop::at_event(ordered.position);
        let done = match &mut reactions {
            Some(reactions) => reactions.add(projector, tenant, &ordered),
            None if marked.contains(&ordered.id) => {
                skipped.push(ordered.id);
                Ok(())
            }
            None => handle(projector, tenant, ordered).await,
        };
        if let Err(error) = done {
            seen.failed = Some(handled);
            return Err(error);
        }
        stop::unless_stopped()?;
        handled += 1;
    }
    if let Some(reactions) = reactions {
        reactions.insert().await?;
    }
    gate::unmark(tenant, projector.name, skipped).await?;
    Ok((last, handled, cut))
}

struct Reactions {
    names: &'static [&'static str],
    started_at: Option<Timestamp>,
    rows: Vec<Values>,
}

impl Reactions {
    async fn of(reactor: &Projector, names: &'static [&'static str]) -> laravel::Result<Self> {
        Ok(Self {
            names,
            started_at: started_at(reactor.name).await?,
            rows: Vec::new(),
        })
    }

    fn add(&mut self, reactor: &Projector, tenant: &str, ordered: &Ordered) -> laravel::Result<()> {
        let old = self.started_at.is_some_and(|at| ordered.appended_at < at);
        if old || is_imported(ordered) || !self.names.contains(&ordered.event.as_str()) {
            return Ok(());
        }
        let (aggregate, event) = (&ordered.aggregate, &ordered.event);
        if !event::of_the_aggregate(aggregate, event) {
            return Err(of_no_aggregate(reactor, aggregate, event, positioned(ordered)).into());
        }
        self.rows.push(values! {
            tenant_id: tenant,
            reactor: reactor.name,
            event_id: ordered.id,
            position: ordered.position,
            queue_at: 0_i64,
        });
        Ok(())
    }

    async fn insert(self) -> laravel::Result<()> {
        insert_reactions(self.rows).await
    }
}

fn is_imported(ordered: &Ordered) -> bool {
    let metadata = ordered.metadata.as_ref();
    metadata.is_some_and(|metadata| metadata.get(IMPORTED_AT).is_some())
}

async fn insert_reactions(rows: Vec<Values>) -> laravel::Result<()> {
    order::migrated(db::table(REACTIONS).insert(rows).await)?;
    Ok(())
}

async fn started_at(reactor: &str) -> laravel::Result<Option<Timestamp>> {
    let started_at = db::table(REACTORS)
        .select(["started_at"])
        .filter(col("reactor").eq(reactor))
        .use_write_connection()
        .first()
        .await;
    order::migrated(started_at)
}

async fn change(
    tenant: &str,
    projector: &Projector,
    change: Values,
    hold: &mut Hold,
) -> laravel::Result<()> {
    db::table(CHECKPOINTS)
        .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name))
        .update(change)
        .await?;
    hold.last(tenant, Work::Projector(projector.name), false)
        .await
}

async fn move_to(
    tenant: &str,
    projector: &Projector,
    (position, event): (i64, Option<Uuid>),
    goes_live: bool,
    replays: bool,
) -> laravel::Result<()> {
    let mut checkpoint = moved_to(position, event);
    if replays {
        checkpoint = checkpoint.set("revision", projector.revision);
    }
    if goes_live {
        checkpoint = checkpoint.set("building_since", None::<i64>);
    } else if replays {
        let now = clock(db::default_connection()?.driver());
        checkpoint = checkpoint.set("building_since", now);
    }
    db::table(CHECKPOINTS)
        .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name))
        .update(checkpoint)
        .await?;
    Ok(())
}

fn moved_to(position: i64, event: Option<Uuid>) -> Values {
    values! {
        position: position,
        event_id: event,
        attempts: 0_i32,
        last_error: None::<String>,
        next_attempt_at: None::<i64>,
        stopped: false,
    }
}

#[derive(Default)]
pub(crate) struct Together {
    pub(crate) group: Vec<&'static str>,
    pub(crate) slow: Vec<&'static str>,
}

pub(crate) async fn run_together(
    mut projectors: Vec<&'static Projector>,
    each: Duration,
    quick: Duration,
    together: &mut Together,
) -> laravel::Result<Ended> {
    let tenant = Tenant::current(Work::Order)?;
    let tenant = tenant.as_str();
    let started = Instant::now();
    loop {
        stop::unless_stopped()?;
        together.group.clear();
        if projectors.len() < 2 {
            return Ok(Ended::Done);
        }
        let goes_on = db::transaction(async |_| {
            Box::pin(round_together(tenant, &projectors, quick, together)).await
        })
        .await?;
        if !goes_on {
            return Ok(Ended::Done);
        }
        if started.elapsed() >= each * u32::try_from(together.group.len())? {
            return Ok(Ended::Limits);
        }
        projectors.retain(|projector| {
            together.group.contains(&projector.name) && !together.slow.contains(&projector.name)
        });
    }
}

async fn round_together(
    tenant: &str,
    projectors: &[&'static Projector],
    quick: Duration,
    together: &mut Together,
) -> laravel::Result<bool> {
    order::first_of_round().await?;
    let Some(((position, event), mut group)) = largest_group(tenant, projectors).await? else {
        return Ok(false);
    };
    stop::at_checkpoint(position, 0);
    let limit = LIMITS.events();
    let Some(events) = order::read_past(tenant, position, event, limit).await? else {
        return Ok(false);
    };
    if events.is_empty() {
        together.group = names_of(&group);
        return Ok(false);
    }
    let ready: Vec<&str> = group
        .iter()
        .filter(|(_, marks)| *marks == Marks::Count)
        .map(|(projector, _)| projector.name)
        .collect();
    let marked = gate::marked_of_each(tenant, &ready, events.iter().map(|event| event.id)).await?;
    let is_marked =
        |projector: &Projector, id: Uuid| marked.contains(&(projector.name.to_owned(), id));
    group.retain(|(projector, _)| {
        !projector.sync || events.iter().all(|event| is_marked(projector, event.id))
    });
    if group.len() < 2 {
        return Ok(false);
    }
    together.group = names_of(&group);
    let mut reactions = reactions_of_each(&group).await?;
    let mut goes_on = u64::try_from(events.len())? == limit;
    let mut last = position;
    let mut last_event = event;
    let mut skipped = Vec::new();
    let first = Instant::now();
    for ordered in events {
        if first.elapsed() >= quick {
            goes_on = true;
            break;
        }
        (last, last_event) = (ordered.position, Some(ordered.id));
        for (projector, _) in &group {
            if is_marked(projector, ordered.id) {
                skipped.push(ordered.id);
            } else if let Some(reactions) = reactions.get_mut(projector.name) {
                reactions.add(projector, tenant, &ordered)?;
            } else {
                stop::at_handler(projector.name, ordered.position)?;
                let began = Instant::now();
                let done = handle(projector, tenant, ordered.clone()).await;
                if began.elapsed() >= quick {
                    together.slow.push(projector.name);
                }
                done?;
                stop::unless_stopped()?;
            }
        }
    }
    stop::after_the_handlers();
    let rows = reactions.into_values().flat_map(|of| of.rows).collect();
    insert_reactions(rows).await?;
    gate::unmark_of_each(tenant, &ready, skipped).await?;
    db::table(CHECKPOINTS)
        .filter(col(COLUMN).eq(tenant) & col("projector").is_in(together.group.iter().copied()))
        .update(moved_to(last, last_event))
        .await?;
    Hold::default().last(tenant, Work::Order, false).await?;
    Ok(goes_on)
}

type Group = ((i64, Option<Uuid>), Vec<(&'static Projector, Marks)>);

async fn largest_group(
    tenant: &str,
    projectors: &[&'static Projector],
) -> laravel::Result<Option<Group>> {
    let names = projectors.iter().map(|projector| projector.name);
    let rows: Vec<(String, i64, Option<Uuid>, Option<i32>)> = db::table(CHECKPOINTS)
        .select(["projector", "position", "event_id", "revision"])
        .filter(col(COLUMN).eq(tenant) & col("projector").is_in(names))
        .filter(
            col("attempts").eq(0_i32)
                & col("stopped").eq(false)
                & col("next_attempt_at").is_null()
                & col("building_since").is_null(),
        )
        .order_by("projector")
        .skip_locked()
        .get()
        .await?;
    let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for projector in projectors {
        let row = rows.iter().find(|(name, ..)| name == projector.name);
        if let Some((_, position, event, revision)) = row
            && let Some(marks) = shares(projector, *revision)
        {
            let group = groups.entry((*position, *event)).or_default();
            group.push((*projector, marks));
        }
    }
    Ok(groups.into_iter().max_by_key(|(_, group)| group.len()))
}

fn names_of(group: &[(&'static Projector, Marks)]) -> Vec<&'static str> {
    group.iter().map(|(projector, _)| projector.name).collect()
}

fn shares(projector: &Projector, stored: Option<i32>) -> Option<Marks> {
    let (marks, revision) = readiness(stored);
    let is_ready = marks == Marks::Count || !projector.sync;
    (revision == projector.revision && is_ready).then_some(marks)
}

async fn reactions_of_each(
    group: &[(&'static Projector, Marks)],
) -> laravel::Result<HashMap<&'static str, Reactions>> {
    let reactors: Vec<_> = group
        .iter()
        .filter_map(|(projector, _)| Some((projector.name, projector.reacts?)))
        .collect();
    if reactors.is_empty() {
        return Ok(HashMap::new());
    }
    let started: Vec<(String, Timestamp)> = db::table(REACTORS)
        .select(["reactor", "started_at"])
        .filter(col("reactor").is_in(reactors.iter().map(|(name, _)| *name)))
        .use_write_connection()
        .get()
        .await?;
    let of_each = reactors.into_iter().map(|(name, names)| {
        let started_at = started.iter().find(|(reactor, _)| reactor == name);
        let reactions = Reactions {
            names,
            started_at: started_at.map(|(_, at)| *at),
            rows: Vec::new(),
        };
        (name, reactions)
    });
    Ok(of_each.collect())
}

fn positioned(ordered: &Ordered) -> Option<i64> {
    (ordered.position > 0).then_some(ordered.position)
}

async fn handle(projector: &Projector, tenant: &str, ordered: Ordered) -> laravel::Result<()> {
    let (event, position) = (ordered.event.clone(), positioned(&ordered));
    let handling = handled_by(projector, tenant, ordered);
    let handling = Box::pin(IN_A_HANDLER.scope(projector.sync.then_some(projector.name), handling));
    unwound(handling, |message| {
        Error::ProjectorPanicked {
            projector: projector.name,
            event: event.clone(),
            position,
            message,
        }
        .into()
    })
    .await
}

pub(crate) async fn clean(
    projector: &'static Projector,
    tenant: &str,
    person: &str,
) -> laravel::Result<()> {
    let clear = projector.clear.filter(|_| projector.erase.is_none());
    if clear.is_some() {
        gate::first_of_a_clearing().await?;
    }
    let mut checkpoint = lock(tenant, projector, true).await?;
    let ready = projector.sync
        || checkpoint
            .as_ref()
            .is_some_and(|checkpoint| checkpoint.marks == Marks::Count);
    if ready && clear.is_some() {
        gate::close(tenant, projector.name).await?;
        checkpoint = lock(tenant, projector, true).await?;
    }
    if checkpoint
        .as_ref()
        .is_some_and(|checkpoint| checkpoint.newer)
    {
        return Err(Error::NewerProjector {
            projector: projector.name,
        }
        .into());
    }
    if let Some(erase) = projector.erase {
        unwound(erase(tenant, person), |message| {
            panicked("erase", projector, &message)
        })
        .await?;
    } else if let Some(clear) = clear {
        cleared_by(clear, projector, tenant).await?;
        if ready {
            gate::count(tenant).await?;
        }
    }
    let Some(checkpoint) = checkpoint else {
        return Ok(());
    };
    let unlike_a_round_before = checkpoint.next_attempt_at.unwrap_or(0) + 1;
    let mut cleaned = values! {
        attempts: i32::try_from(checkpoint.attempts)?,
        last_error: None::<String>,
        stopped: checkpoint.stopped,
        failed_revision: projector.revision,
    };
    if clear.is_some() {
        let revision = if ready { READY } else { 0 } + projector.revision;
        cleaned = emptied(revision, checkpoint.clock).set("failed_revision", projector.revision);
    }
    db::table(CHECKPOINTS)
        .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name))
        .update(cleaned.set("next_attempt_at", unlike_a_round_before))
        .await?;
    Ok(())
}

fn emptied(revision: i32, clock: i64) -> Values {
    without_a_failure()
        .set("position", 0_i64)
        .set("event_id", None::<Uuid>)
        .set("revision", revision)
        .set("building_since", clock)
}

fn panicked(what: &str, projector: &Projector, message: &str) -> laravel::Error {
    laravel::Error::msg(format!(
        "the `{what}` of the projector `{}` panicked: {message}",
        projector.name
    ))
}

async fn cleared_by(clear: Clear, projector: &Projector, tenant: &str) -> laravel::Result<()> {
    unwound(clear(tenant), |message| {
        panicked("clear", projector, &message)
    })
    .await
}

pub(crate) async fn unwound(
    mut handling: Handling<'_>,
    panicked: impl Fn(String) -> laravel::Error,
) -> laravel::Result<()> {
    std::future::poll_fn(|context| {
        std::panic::catch_unwind(AssertUnwindSafe(|| handling.as_mut().poll(context)))
            .unwrap_or_else(|panic| {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("it panicked")
                    .to_owned();
                Poll::Ready(Err(panicked(message)))
            })
    })
    .await
}

async fn handled_by(projector: &Projector, tenant: &str, ordered: Ordered) -> laravel::Result<()> {
    let (recorded, stored) = apart(projector, tenant, ordered);
    match started(projector, &recorded, stored)? {
        Some(handling) => handling.await,
        None => Ok(()),
    }
}

pub(crate) struct Stored {
    event: String,
    shape: i32,
    payload: serde_json::Value,
    position: Option<i64>,
}

pub(crate) fn apart(projector: &Projector, tenant: &str, ordered: Ordered) -> (Recorded, Stored) {
    let position = positioned(&ordered);
    let metadata = Metadata(ordered.metadata);
    let recorded = Recorded {
        id: ordered.id,
        tenant: tenant.to_owned(),
        aggregate: ordered.aggregate,
        stream_id: ordered.stream_id,
        version: ordered.version,
        position: position.filter(|_| !projector.sync),
        appended_at: ordered.appended_at,
        imported_at: metadata.imported_at(),
        metadata,
    };
    let stored = Stored {
        event: ordered.event,
        shape: event::stored_shape(ordered.shape),
        payload: ordered.payload,
        position,
    };
    (recorded, stored)
}

pub(crate) fn started<'a>(
    projector: &Projector,
    recorded: &'a Recorded,
    stored: Stored,
) -> Result<Option<Handling<'a>>, Error> {
    let Stored {
        event,
        shape,
        payload,
        position,
    } = stored;
    let aggregate = recorded.aggregate.as_str();
    match (projector.handle)(&event, shape, payload, recorded) {
        None | Some(Err(Unread::Names(_))) => Ok(None),
        Some(Err(Unread::Shape)) => Err(Error::NewerShape {
            aggregate: aggregate.to_owned(),
            event,
            shape,
        }),
        Some(_) if !event::of_the_aggregate(aggregate, &event) => {
            Err(of_no_aggregate(projector, aggregate, &event, position))
        }
        Some(Ok(handling)) => Ok(Some(handling)),
        Some(Err(Unread::Payload(source))) => Err(Error::ProjectorPayload {
            projector: projector.name,
            event,
            shape,
            position,
            source,
        }),
    }
}

fn of_no_aggregate(
    projector: &Projector,
    aggregate: &str,
    event: &str,
    position: Option<i64>,
) -> Error {
    Error::EventOfNoAggregate {
        projector: projector.name,
        aggregate: aggregate.to_owned(),
        event: event.to_owned(),
        position,
    }
}

pub(crate) async fn record_stopped_round(
    projector: &'static str,
    position: i64,
) -> laravel::Result<Part> {
    let failure = stop::STOPPED.to_owned();
    let (end, wait) = record_here(projector, position, failure, Stops::AfterAStop).await?;
    Ok(Part {
        ran: Ran { events: 0, end },
        wait,
        failure: None,
        cause: counted_at(Some(Cause::Long), end, position),
    })
}

pub(crate) async fn record_hung(
    projector: &'static str,
    position: i64,
    failure: String,
) -> laravel::Result<()> {
    record_here(projector, position, failure, Stops::Hung).await?;
    Ok(())
}

async fn record_here(
    projector: &'static str,
    position: i64,
    failure: String,
    stops: Stops,
) -> laravel::Result<(Ended, i64)> {
    let projector = find(projector)?;
    let tenant = Tenant::current(Work::Projector(projector.name))?;
    record(projector, tenant.as_str(), (position, None), failure, stops).await
}

async fn record(
    projector: &Projector,
    tenant: &str,
    (after, next_attempt_at): At,
    failure: String,
    stops: Stops,
) -> laravel::Result<(Ended, i64)> {
    stop::unless_stopped()?;
    let mut hold = Hold::default();
    let done = db::transaction(async |_| {
        order::first_of_round().await?;
        let waits = matches!(stops, Stops::AfterAStop | Stops::Hung);
        let Some(checkpoint) = lock(tenant, projector, waits).await? else {
            return Ok(((Ended::Held, 0), None));
        };
        if checkpoint.stopped {
            return Ok(((Ended::Stopped, 0), None));
        }
        let changed = !waits && checkpoint.next_attempt_at != next_attempt_at;
        if checkpoint.newer || checkpoint.position != after || changed {
            return Ok(((Ended::Held, 0), None));
        }
        let attempts = checkpoint.attempts + 1;
        let stopped = match stops {
            Stops::Now | Stops::Hung => true,
            Stops::After | Stops::AfterAStop => attempts >= MOST_ATTEMPTS,
            Stops::Never | Stops::NotBeforeTheDeploy => false,
        };
        let error = if checkpoint.replays.is_some() {
            bounded(&format!(
                "the first round of the replay failed, so the tables stay as they were: {failure}"
            ))
        } else {
            bounded(&failure)
        };
        let mut failed = values! {
            attempts: i32::try_from(attempts)?,
            last_error: error.as_str(),
            next_attempt_at: checkpoint.clock + wait(attempts),
            stopped: stopped,
            failed_revision: projector.revision,
        };
        if checkpoint.replays.is_some() {
            let listed = (!stopped).then_some(checkpoint.clock);
            failed = failed.set("building_since", listed);
        }
        db::table(CHECKPOINTS)
            .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name))
            .update(failed)
            .await?;
        hold.last(tenant, Work::Projector(projector.name), false)
            .await?;
        if !stopped {
            return Ok(((Ended::Waits, wait(attempts)), None));
        }
        if stops == Stops::Hung {
            return Ok(((Ended::Stopped, 0), None));
        }
        let report = Error::ProjectorStopped {
            projector: projector.name,
            tenant: tenant.to_owned(),
            position: after,
            attempts,
            error,
        };
        Ok(((Ended::Stopped, 0), Some(report)))
    })
    .await;
    let (end, report) = unless_busy(hold.after(done), ((Ended::Busy, 0), None))?;
    if let Some(report) = report {
        laravel::report(report);
    }
    Ok(end)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Outage,
    Idle,
    Handler,
}

fn fault(error: &laravel::Error, driver: Driver, connection: &str, open: Duration) -> Fault {
    if matches!(error.downcast_ref::<Error>(), Some(Error::NotMigrated)) {
        return Fault::Outage;
    }
    if !of_the_environment(error, driver) {
        return Fault::Handler;
    }
    let ours = match error.downcast_ref::<QueryError>() {
        Some(failed) => failed.query.connection == connection,
        None => error
            .chain()
            .next()
            .is_some_and(<dyn std::error::Error>::is::<DatabaseError>),
    };
    let lost = error
        .downcast_ref::<DatabaseError>()
        .is_some_and(|error| matches!(error, DatabaseError::Io(_)) || error.is_lost_connection());
    match (ours, open >= IDLE && lost) {
        (false, _) => Fault::Handler,
        (true, true) => Fault::Idle,
        (true, false) => Fault::Outage,
    }
}

fn counted(
    error: laravel::Error,
    driver: Driver,
    connection: &str,
    open: Duration,
) -> laravel::Result<laravel::Error> {
    match fault(&error, driver, connection, open) {
        Fault::Outage => Err(error),
        Fault::Idle => Ok(laravel::Error::msg(idle(&error))),
        Fault::Handler => Ok(error),
    }
}

fn idle(error: &laravel::Error) -> String {
    format!(
        "the round sat {} s between statements, and the database ended its session: the handler \
         awaited other work for that long inside the round; {error}",
        IDLE.as_secs()
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stops {
    Now,
    After,
    AfterAStop,
    Hung,
    Never,
    NotBeforeTheDeploy,
}

fn cause(idle: bool, stops: Stops) -> Option<Cause> {
    if idle {
        return Some(Cause::Idle);
    }
    (stops == Stops::Never).then_some(Cause::LockWait)
}

fn counted_at(cause: Option<Cause>, end: Ended, position: i64) -> Option<(Cause, i64)> {
    let counted = matches!(end, Ended::Waits | Ended::Stopped);
    cause.filter(|_| counted).map(|cause| (cause, position))
}

fn stops(error: &laravel::Error, driver: Driver) -> Stops {
    match error.downcast_ref::<Error>() {
        Some(Error::Gap { .. } | Error::EventOfNoAggregate { .. }) => return Stops::Now,
        Some(Error::NewerShape { .. }) => return Stops::NotBeforeTheDeploy,
        _ => {}
    }
    let lock_wait = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| {
            lock_wait_timeout(
                driver,
                server.kind,
                server.code.as_deref(),
                server.mysql_errno,
            )
        });
    if lock_wait {
        Stops::Never
    } else {
        Stops::After
    }
}

fn lock_wait_timeout(
    driver: Driver,
    kind: ErrorKind,
    code: Option<&str>,
    number: Option<u16>,
) -> bool {
    match driver {
        Driver::Postgres => code == Some(POSTGRES_LOCK_NOT_AVAILABLE),
        Driver::MySql | Driver::MariaDb => number == Some(MYSQL_LOCK_WAIT_TIMEOUT),
        Driver::Sqlite => kind == ErrorKind::Busy,
    }
}

fn unless_busy<T>(done: laravel::Result<T>, busy: T) -> laravel::Result<T> {
    match done {
        Err(error) if ended_the_transaction(&error) => Ok(busy),
        done => done,
    }
}

pub(crate) async fn stopped_at(projector: &'static str) -> laravel::Result<Error> {
    let tenant = Tenant::current(Work::Projector(projector))?;
    let row: Option<(i64, i32, Option<String>, Option<i32>)> = db::table(CHECKPOINTS)
        .select(["position", "attempts", "last_error", "revision"])
        .filter(col(COLUMN).eq(tenant.as_str()) & col("projector").eq(projector))
        .first()
        .await?;
    let (position, attempts, error, revision) = row.unwrap_or_default();
    let (_, revision) = readiness(revision);
    let replays = revision < find(projector)?.revision;
    Ok(Error::ProjectorStopped {
        projector,
        tenant: tenant.as_str().to_owned(),
        position: if replays { 0 } else { position },
        attempts: u32::try_from(attempts)?,
        error: error.unwrap_or_default(),
    })
}

async fn lock(
    tenant: &str,
    projector: &Projector,
    waits: bool,
) -> laravel::Result<Option<Checkpoint>> {
    let clock = clock(db::default_connection()?.driver());
    let checkpoint = db::table(CHECKPOINTS)
        .select((
            "position",
            "event_id",
            "attempts",
            "next_attempt_at",
            "stopped",
            "building_since",
            "revision",
            "failed_revision",
            clock.alias("clock"),
        ))
        .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector.name));
    let checkpoint = if waits {
        checkpoint.lock_for_update()
    } else {
        checkpoint.skip_locked()
    };
    let row: Option<CheckpointRow> = order::migrated(checkpoint.first().await)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let (position, event, attempts, next_attempt_at, stopped, building_since, ..) = row;
    let (.., revision, failed_revision, clock) = row;
    let (marks, revision) = readiness(revision);
    let lower = revision < projector.revision;
    let clear = projector.clear.filter(|_| lower);
    let replays = clear.is_some();
    let failed = failed_revision.unwrap_or(revision) == projector.revision;
    Ok(Some(Checkpoint {
        position: if replays { 0 } else { position },
        event: event.filter(|_| !replays),
        attempts: if failed { u32::try_from(attempts)? } else { 0 },
        next_attempt_at: next_attempt_at.filter(|_| failed),
        stopped: stopped && failed,
        building: building_since.is_some(),
        replays: clear,
        marks,
        newer: revision > projector.revision || lower && !replays,
        clock,
    }))
}

fn readiness(stored: Option<i32>) -> (Marks, i32) {
    match stored {
        Some(stored @ READY..) => (Marks::Count, stored - READY),
        stored => (Marks::MeanNothing, stored.unwrap_or(FIRST_REVISION)),
    }
}

pub(crate) fn clock(driver: Driver) -> Raw {
    match driver {
        Driver::Postgres => {
            db::raw!("CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)")
        }
        Driver::MySql | Driver::MariaDb => db::raw!(
            "CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) DIV 1000 AS SIGNED)"
        ),
        Driver::Sqlite => db::raw!("CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"),
    }
}

async fn exists(tenant: &str, projector: &str) -> laravel::Result<bool> {
    db::table(CHECKPOINTS)
        .filter(col(COLUMN).eq(tenant) & col("projector").eq(projector))
        .use_write_connection()
        .exists()
        .await
}

fn too_far_behind(head: Option<i64>, position: i64) -> bool {
    head.is_some_and(|head| {
        u64::try_from(head.saturating_sub(position)).is_ok_and(|behind| behind > LIMITS.events())
    })
}

async fn head(tenant: &str) -> laravel::Result<Option<i64>> {
    db::table(HEADS)
        .select(["position"])
        .filter(col(COLUMN).eq(tenant))
        .use_write_connection()
        .first()
        .await
}

enum Created {
    Yes,
    Building,
    NoHead,
    Busy,
}

async fn create(
    tenant: &str,
    projector: &'static Projector,
    lane: Lane,
) -> laravel::Result<Created> {
    stop::unless_stopped()?;
    let mut hold = Hold::default();
    let done = db::transaction(async |_| {
        let Some(head) = head(tenant).await? else {
            return Ok(Created::NoHead);
        };
        let Some(start) = start(projector, tenant, head, lane).await? else {
            return Ok(Created::Busy);
        };
        let event = match start {
            0 => None,
            _ => order::event_at(tenant, start).await?,
        };
        let checkpoint = values! {
            tenant_id: tenant,
            projector: projector.name,
            position: start,
            event_id: event,
            attempts: 0_i32,
            stopped: false,
            revision: projector.revision,
        };
        let waits_for_the_builder = lane == Lane::Live && too_far_behind(Some(head), start);
        let checkpoint = if waits_for_the_builder || lane == Lane::Builder {
            let clock = clock(db::default_connection()?.driver());
            checkpoint.set("building_since", clock)
        } else {
            checkpoint
        };
        order::migrated(db::table(CHECKPOINTS).insert(checkpoint).await)?;
        hold.last(tenant, Work::Projector(projector.name), false)
            .await?;
        Ok(if waits_for_the_builder {
            Created::Building
        } else {
            Created::Yes
        })
    })
    .await;
    match hold.after(done) {
        Err(error) if db::is_unique_violation(&error) => Ok(Created::Yes),
        done => done,
    }
}

async fn start(
    projector: &Projector,
    tenant: &str,
    head: i64,
    lane: Lane,
) -> laravel::Result<Option<i64>> {
    if !projector.is_a_reactor() {
        return Ok(Some(0));
    }
    let Some(started_at) = started_at(projector.name).await? else {
        return Ok((lane == Lane::Test).then_some(0));
    };
    let (mut start, mut page) = (head, FIRST_PAGE);
    while start != 0 {
        let after = start.saturating_sub(page);
        if !appended_since(started_at, tenant, after, start).await? {
            break;
        }
        (start, page) = (after.max(0), page.saturating_mul(2));
    }
    Ok(Some(start))
}

async fn appended_since(
    started_at: Timestamp,
    tenant: &str,
    after: i64,
    to: i64,
) -> laravel::Result<bool> {
    let at = |column: &str| format!("{POSITIONS}.{column}");
    db::table(POSITIONS)
        .join(EVENTS, col(format!("{EVENTS}.id")).eq(col(at("event_id"))))
        .filter(
            col(at(COLUMN)).eq(tenant)
                & col(at("position")).gt(after)
                & col(at("position")).le(to)
                & (col(format!("{EVENTS}.appended_at")).ge(started_at)
                    | col(format!("{EVENTS}.metadata->{IMPORTED_AT}")).json_has_key()),
        )
        .use_write_connection()
        .exists()
        .await
}

type Decided = (
    Timestamp,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<i32>,
    Option<i64>,
    Option<Uuid>,
    Option<i64>,
);

async fn decided(
    tenant: &str,
    first: &Ordered,
    projectors: &[&'static Projector],
) -> laravel::Result<Vec<Decided>> {
    const PREVIOUS: &str = "previous";
    let of = |table: &str, column: &str| col(format!("{table}.{column}"));
    let in_tenant = |table: &str| of(table, COLUMN).eq(tenant);
    let names = projectors.iter().map(|projector| projector.name);
    let decided = db::table(EVENTS)
        .left_join(
            format!("{EVENTS} as {PREVIOUS}"),
            in_tenant(PREVIOUS)
                & of(PREVIOUS, "aggregate").eq(first.aggregate.as_str())
                & of(PREVIOUS, "stream_id").eq(first.stream_id.as_str())
                & of(PREVIOUS, "version").eq(first.version - 1),
        )
        .left_join(
            POSITIONS,
            in_tenant(POSITIONS) & of(POSITIONS, "event_id").eq(of(PREVIOUS, "id")),
        )
        .left_join(HEADS, in_tenant(HEADS))
        .left_join(GATES, in_tenant(GATES))
        .left_join(
            CHECKPOINTS,
            in_tenant(CHECKPOINTS) & of(CHECKPOINTS, "projector").is_in(names),
        )
        .left_join(
            PROJECTED,
            in_tenant(PROJECTED)
                & of(PROJECTED, "projector").eq(of(CHECKPOINTS, "projector"))
                & of(PROJECTED, "event_id").eq(of(PREVIOUS, "id")),
        )
        .select([
            of(EVENTS, "appended_at"),
            of(GATES, "cleared"),
            of(HEADS, "position"),
            of(CHECKPOINTS, "projector"),
            of(CHECKPOINTS, "revision"),
            of(CHECKPOINTS, "position"),
            of(PROJECTED, "event_id"),
            of(POSITIONS, "position"),
        ])
        .filter(of(EVENTS, "id").eq(first.id))
        .get()
        .await;
    order::migrated(decided)
}

pub(crate) async fn project(
    tenant: &str,
    projectors: Vec<&'static Projector>,
    events: Vec<Ordered>,
    handling: &AtomicBool,
) -> laravel::Result<()> {
    Box::pin(project_each(tenant, projectors, events, handling)).await
}

async fn project_each(
    tenant: &str,
    projectors: Vec<&'static Projector>,
    mut events: Vec<Ordered>,
    handling: &AtomicBool,
) -> laravel::Result<()> {
    let [first, ..] = events.as_slice() else {
        return Ok(());
    };
    let decided = decided(tenant, first, &projectors).await?;
    let Some(&(appended_at, cleared, head, ..)) = decided.first() else {
        return Ok(());
    };
    let first_of_its_stream = first.version == 1;
    let mut new = Vec::new();
    let mut projecting = Vec::new();
    for projector in projectors {
        let checkpoint = decided
            .iter()
            .find(|(_, _, _, name, ..)| name.as_deref() == Some(projector.name));
        let projects = if let Some((.., revision, passed, mark, previous)) = checkpoint {
            let is_passed = previous
                .zip(*passed)
                .is_some_and(|(at, passed)| at <= passed);
            *revision == Some(READY + projector.revision)
                && (first_of_its_stream || mark.is_some() || is_passed)
        } else {
            let projects = first_of_its_stream && head.is_none();
            if projects {
                new.push(values! {
                    tenant_id: tenant,
                    projector: projector.name,
                    position: 0_i64,
                    attempts: 0_i32,
                    stopped: false,
                    revision: READY + projector.revision,
                });
            }
            projects
        };
        if projects {
            projecting.push(projector);
        }
    }
    if projecting.is_empty() || !gate::enter(tenant, cleared).await? {
        return Ok(());
    }
    db::table(CHECKPOINTS).insert(new).await?;
    if is_imported(first) {
        let stored: Vec<Timestamp> = db::table(EVENTS)
            .filter(
                col(COLUMN).eq(tenant)
                    & col("aggregate").eq(first.aggregate.as_str())
                    & col("stream_id").eq(first.stream_id.as_str()),
            )
            .order_by("version")
            .pluck("appended_at")
            .await?;
        for (event, appended_at) in events.iter_mut().zip(stored) {
            event.appended_at = appended_at;
        }
    } else {
        for event in &mut events {
            event.appended_at = appended_at;
        }
    }
    handling.store(true, Ordering::Relaxed);
    let mut marks = Vec::new();
    for event in events {
        for projector in &projecting {
            marks.push(values! {
                tenant_id: tenant,
                projector: projector.name,
                event_id: event.id,
            });
            let handled = handle(projector, tenant, event.clone()).await;
            handled.map_err(|error| {
                error.context(format!(
                    "the synchronous projector `{}` failed at the event `{}` ({}) of the stream \
                     `{}`, version {}, so nothing was appended",
                    projector.name, event.event, event.id, event.stream_id, event.version
                ))
            })?;
        }
    }
    gate::mark(&marks).await
}

fn unknown_commit(projector: &Projector, tenant: &str, position: i64, error: String) {
    laravel::report(Error::UnknownCommit {
        projector: projector.name,
        tenant: tenant.to_owned(),
        position,
        error,
    });
}

fn bounded(error: &str) -> String {
    error.chars().take(LONGEST_ERROR).collect()
}

pub(crate) fn wait_left(next_attempt_at: Option<i64>, clock: i64) -> i64 {
    next_attempt_at.map_or(0, |at| at.saturating_sub(clock).max(0))
}

pub(crate) fn wait(attempts: u32) -> i64 {
    let doublings = attempts.saturating_sub(1).min(31);
    FIRST_WAIT_MILLISECONDS
        .saturating_mul(1_i64 << doublings)
        .min(LONGEST_WAIT_MILLISECONDS)
}

pub(crate) fn of_the_environment(error: &laravel::Error, driver: Driver) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .is_some_and(|error| match error {
            DatabaseError::Database(server) => of_the_server(
                driver,
                server.kind,
                server.code.as_deref(),
                server.mysql_errno,
            ),
            DatabaseError::Io(_)
            | DatabaseError::Tls(_)
            | DatabaseError::PoolTimedOut
            | DatabaseError::PoolClosed
            | DatabaseError::Password(_) => true,
            _ => false,
        })
}

fn of_the_server(driver: Driver, kind: ErrorKind, code: Option<&str>, number: Option<u16>) -> bool {
    if kind == ErrorKind::LostConnection {
        return true;
    }
    match driver {
        Driver::Postgres => code.is_some_and(|code| {
            POSTGRES_CLASSES_OF_RESOURCES_AND_THE_SYSTEM
                .iter()
                .any(|class| code.starts_with(class))
        }),
        Driver::MySql => {
            number.is_some_and(|number| MYSQL_DISK_FULL_OUT_OF_MEMORY_TABLE_FULL.contains(&number))
        }
        Driver::MariaDb => number.is_some_and(|number| {
            MYSQL_DISK_FULL_OUT_OF_MEMORY_TABLE_FULL.contains(&number)
                || number == MARIADB_CONNECTION_KILLED
        }),
        Driver::Sqlite => code
            .and_then(|code| code.parse::<i32>().ok())
            .is_some_and(|code| SQLITE_NOMEM_IOERR_FULL.contains(&(code & SQLITE_PRIMARY_CODE))),
    }
}

pub(crate) fn ended_the_transaction(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| ends_the_transaction(server.kind, server.mysql_errno))
}

fn ends_the_transaction(kind: ErrorKind, number: Option<u16>) -> bool {
    matches!(kind, ErrorKind::Deadlock | ErrorKind::SerializationFailure)
        || number == Some(MARIADB_SNAPSHOT_CONFLICT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_a_lost_connection_in_the_hold_is_an_outage() {
        let reset = || {
            DatabaseError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            ))
        };
        let plain = of_the_environment(&laravel::Error::from(reset()), Driver::Postgres);
        let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(reset());
        let through_the_hold = order::held_back("acme", false, &*boxed);
        let wrapped: Box<dyn std::error::Error + Send + Sync> =
            laravel::Error::from(reset()).into();
        let wrapped_hold = order::held_back("acme", false, &*wrapped);
        assert_eq!(
            (
                plain,
                of_the_environment(&through_the_hold, Driver::Postgres),
                of_the_environment(&wrapped_hold, Driver::Postgres),
            ),
            (true, true, true),
            "the same reset is an outage in any other statement; through the hold it is \
             {through_the_hold:?}"
        );
    }

    #[test]
    fn more_events_than_a_round_reads_are_too_many_for_a_visit() {
        assert!(!too_far_behind(Some(200), 0));
        assert!(too_far_behind(Some(201), 0));
        assert!(!too_far_behind(Some(1_200), 1_000));
        assert!(too_far_behind(Some(1_201), 1_000));
        assert!(!too_far_behind(Some(0), 1_000));
        assert!(!too_far_behind(None, 0));
    }

    #[test]
    fn a_lock_wait_timeout_is_55p03_1205_or_sqlite_s_busy() {
        use ErrorKind::{Busy, Other};
        assert!(lock_wait_timeout(
            Driver::Postgres,
            Other,
            Some("55P03"),
            None
        ));
        assert!(!lock_wait_timeout(
            Driver::Postgres,
            Other,
            Some("57014"),
            None
        ));
        assert!(!lock_wait_timeout(
            Driver::Postgres,
            Other,
            None,
            Some(1205)
        ));
        for driver in [Driver::MySql, Driver::MariaDb] {
            assert!(lock_wait_timeout(driver, Other, Some("HY000"), Some(1205)));
            assert!(!lock_wait_timeout(driver, Other, Some("55P03"), Some(1213)));
            assert!(!lock_wait_timeout(driver, Busy, None, None));
        }
        assert!(lock_wait_timeout(Driver::Sqlite, Busy, Some("5"), None));
        assert!(!lock_wait_timeout(
            Driver::Sqlite,
            Other,
            Some("55P03"),
            Some(1205)
        ));
    }

    #[test]
    fn each_wait_is_twice_the_last_from_a_second_up_to_five_minutes() {
        let waits: Vec<i64> = (1..=11).map(wait).collect();
        assert_eq!(
            waits,
            [
                1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 300_000,
                300_000
            ]
        );
        assert_eq!(wait(0), 1_000);
        assert_eq!(wait(u32::MAX), 300_000);
    }

    #[test]
    fn the_next_attempt_may_start_at_its_time_since_the_checkpoint_says_when_it_may_start() {
        assert_eq!(wait_left(Some(1_001), 1_000), 1);
        assert_eq!(wait_left(Some(4_000), 1_000), 3_000);
        assert_eq!(wait_left(Some(1_000), 1_000), 0);
        assert_eq!(wait_left(Some(999), 1_000), 0);
        assert_eq!(wait_left(None, 1_000), 0);
        assert_eq!(wait_left(Some(i64::MIN), i64::MAX), 0);
    }

    #[test]
    fn only_a_failure_of_the_round_s_own_connection_is_an_outage_and_one_after_10_s_is_an_idle_round()
     {
        let reset = || {
            laravel::Error::from(DatabaseError::Io(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset,
            )))
        };
        let full = || laravel::Error::from(DatabaseError::PoolClosed);
        let short = Duration::from_millis(9_999);
        let slot = "sourcery_visit_0_0";
        let fault = |error, open| fault(&error, Driver::Postgres, slot, open);
        let broken = || {
            laravel::Error::from(DatabaseError::Io(std::io::Error::other(
                "Packets out of sync",
            )))
        };
        assert_eq!(fault(reset(), short), Fault::Outage);
        assert_eq!(fault(reset(), IDLE), Fault::Idle);
        assert_eq!(
            fault(broken(), IDLE),
            Fault::Idle,
            "an Io error of the round's own connection after 10 s is the idle limit, though \
             `laravel::db` doesn't call it lost, as MySQL's packets out of sync"
        );
        assert_eq!(fault(broken(), short), Fault::Outage);
        assert_eq!(fault(full(), IDLE), Fault::Outage);
        assert_eq!(
            fault(reset().context("couldn't connect to database `down`"), IDLE),
            Fault::Handler
        );
        assert_eq!(
            fault(laravel::Error::msg("the handler fails"), short),
            Fault::Handler
        );
        assert_eq!(
            counted(full(), Driver::Postgres, slot, IDLE)
                .expect_err("an outage")
                .to_string(),
            "the database pool is closed"
        );
        let idle = counted(reset(), Driver::Postgres, slot, IDLE).expect("counts");
        assert!(
            idle.to_string()
                .starts_with("the round sat 10 s between statements"),
            "{idle}"
        );
        let other =
            counted(full().context("elsewhere"), Driver::Postgres, slot, short).expect("counts");
        assert_eq!(other.to_string(), "elsewhere: the database pool is closed");
    }

    #[test]
    fn an_idle_round_and_a_lock_wait_have_a_cause_and_only_a_counted_round_carries_it() {
        let lost =
            || laravel::Error::from(DatabaseError::Io(std::io::ErrorKind::BrokenPipe.into()));
        let of = |error, open| Failed::of(error, Driver::Postgres, "slot", open);
        let idle = of(lost(), IDLE).expect("an idle round counts");
        assert_eq!((idle.stops, idle.cause), (Stops::After, Some(Cause::Idle)));
        assert!(
            of(lost(), Duration::ZERO).is_err(),
            "an outage counts nothing"
        );
        let other = of(laravel::Error::msg("it fails"), IDLE).expect("it counts");
        assert_eq!(other.cause, None);
        assert_eq!(cause(false, Stops::Never), Some(Cause::LockWait));
        assert_eq!(cause(false, Stops::Now), None);
        assert_eq!(cause(false, Stops::NotBeforeTheDeploy), None);

        for end in [Ended::Waits, Ended::Stopped] {
            assert_eq!(counted_at(idle.cause, end, 4), Some((Cause::Idle, 4)));
            assert_eq!(counted_at(None, end, 4), None);
        }
        for end in [Ended::Held, Ended::Busy] {
            assert_eq!(counted_at(idle.cause, end, 4), None, "{end:?}");
        }
    }

    const DRIVERS: [Driver; 4] = [
        Driver::Postgres,
        Driver::MySql,
        Driver::MariaDb,
        Driver::Sqlite,
    ];

    #[test]
    fn a_lost_or_unreachable_connection_is_of_the_environment_and_every_other_error_counts() {
        let io = |kind| DatabaseError::Io(std::io::Error::from(kind));
        for driver in DRIVERS {
            for environment in [
                io(std::io::ErrorKind::ConnectionReset),
                io(std::io::ErrorKind::ConnectionRefused),
                DatabaseError::Tls("handshake".to_owned()),
                DatabaseError::PoolTimedOut,
                DatabaseError::PoolClosed,
                DatabaseError::Password(laravel::Error::msg("no password")),
            ] {
                let error = laravel::Error::from(environment);
                assert!(of_the_environment(&error, driver), "{driver:?}: {error}");
            }
            for counts in [
                laravel::Error::from(DatabaseError::ColumnNotFound("total".to_owned())),
                laravel::Error::from(DatabaseError::Encode("a value".to_owned())),
                laravel::Error::from(DatabaseError::Protocol("a reply".to_owned())),
                laravel::Error::msg("the handler fails"),
                laravel::Error::from(DatabaseError::Protocol(
                    "Connection to the server is closed.".to_owned(),
                )),
                Error::Gap {
                    tenant: String::new(),
                    position: 1,
                }
                .into(),
            ] {
                assert!(!of_the_environment(&counts, driver), "{driver:?}: {counts}");
            }
        }
    }

    #[test]
    fn a_lost_connection_a_full_disk_and_no_memory_on_the_server_are_of_the_environment() {
        use Driver::{MariaDb, MySql, Postgres, Sqlite};
        use ErrorKind::{LostConnection, Other};
        for (driver, kind, code, number) in [
            (Postgres, LostConnection, Some("57P01"), None),
            (Postgres, LostConnection, Some("08006"), None),
            (MySql, LostConnection, Some("08S01"), Some(1053)),
            (MariaDb, LostConnection, Some("HY000"), Some(4031)),
            (Sqlite, LostConnection, None, None),
            (Postgres, Other, Some("53000"), None),
            (Postgres, Other, Some("53100"), None),
            (Postgres, Other, Some("53200"), None),
            (Postgres, Other, Some("53300"), None),
            (Postgres, Other, Some("58000"), None),
            (Postgres, Other, Some("58030"), None),
            (MySql, Other, Some("HY000"), Some(1021)),
            (MySql, Other, Some("HY001"), Some(1041)),
            (MySql, Other, Some("HY000"), Some(1114)),
            (MariaDb, Other, Some("HY000"), Some(1021)),
            (MariaDb, Other, Some("HY001"), Some(1041)),
            (MariaDb, Other, Some("HY000"), Some(1114)),
            (MariaDb, Other, Some("70100"), Some(1927)),
            (Sqlite, Other, Some("7"), None),
            (Sqlite, Other, Some("10"), None),
            (Sqlite, Other, Some("266"), None),
            (Sqlite, Other, Some("3850"), None),
            (Sqlite, Other, Some("13"), None),
        ] {
            assert!(
                of_the_server(driver, kind, code, number),
                "{driver:?} {kind:?} {code:?} {number:?}"
            );
        }
    }

    #[test]
    fn a_cancelled_statement_a_timeout_a_conflict_and_a_broken_rule_count() {
        use Driver::{MariaDb, MySql, Postgres, Sqlite};
        use ErrorKind::{Deadlock, Other, UniqueViolation};
        for (driver, kind, code, number) in [
            (Postgres, Other, Some("57014"), None),
            (Postgres, Other, Some("55P03"), None),
            (Postgres, Other, Some("40003"), None),
            (Postgres, UniqueViolation, Some("23505"), None),
            (Postgres, Other, Some("5"), None),
            (Postgres, Other, None, Some(1021)),
            (MySql, Other, Some("70100"), Some(1317)),
            (MySql, Other, Some("HY000"), Some(3024)),
            (MySql, Other, Some("HY000"), Some(1205)),
            (MySql, Deadlock, Some("40001"), Some(1213)),
            (MySql, Other, Some("53100"), None),
            (MySql, Other, Some("70100"), Some(1927)),
            (MariaDb, Other, Some("70100"), Some(1317)),
            (MariaDb, Other, Some("HY000"), Some(1969)),
            (MariaDb, UniqueViolation, Some("23000"), Some(1062)),
            (Sqlite, Other, Some("5"), None),
            (Sqlite, Other, Some("19"), None),
            (Sqlite, UniqueViolation, Some("2067"), None),
            (Sqlite, Other, Some("1"), None),
            (Sqlite, Other, None, Some(1021)),
            (Sqlite, Other, Some("53100"), None),
        ] {
            assert!(
                !of_the_server(driver, kind, code, number),
                "{driver:?} {kind:?} {code:?} {number:?}"
            );
        }
    }

    #[test]
    fn a_deadlock_a_serialization_failure_and_the_snapshot_conflict_end_the_transaction() {
        assert!(ends_the_transaction(ErrorKind::Deadlock, Some(1213)));
        assert!(ends_the_transaction(ErrorKind::Deadlock, None));
        assert!(ends_the_transaction(ErrorKind::SerializationFailure, None));
        assert!(ends_the_transaction(ErrorKind::Other, Some(1020)));
        for (kind, number) in [
            (ErrorKind::Other, Some(1205)),
            (ErrorKind::Other, None),
            (ErrorKind::UniqueViolation, Some(1062)),
            (ErrorKind::Busy, None),
            (ErrorKind::Other, Some(1021)),
        ] {
            assert!(!ends_the_transaction(kind, number), "{kind:?} {number:?}");
        }
    }
}
