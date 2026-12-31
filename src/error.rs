use laravel::errors::Status;
use laravel::time::Timestamp;

/// The work that a scope error is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Work {
    /// The work on a stream of the aggregate with this stored name.
    Stream(&'static str),
    /// A run of the projector with this stored name.
    Projector(&'static str),
    /// A step of the order of a tenant's events.
    Order,
    /// The [erasure of a person](crate::personal::erase).
    Erasure,
}

impl std::fmt::Display for Work {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stream(aggregate) => write!(formatter, "the work on a stream of `{aggregate}`"),
            Self::Projector(projector) => {
                write!(formatter, "the run of the projector `{projector}`")
            }
            Self::Order => formatter.write_str("the step of the order"),
            Self::Erasure => formatter.write_str("the erasure of a person"),
        }
    }
}

/// What the tenancy package's hold gave, when it didn't let work commit in a tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    /// A delete or a create of the tenant holds it.
    Later,
    /// The tenant is gone, or its ID names another tenant.
    Gone,
}

/// Why the database or Sourcery ended a round of a projector before its commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Cause {
    /// A statement of the round waited past the lock wait timeout, 10 seconds on a slot.
    LockWait,
    /// The round sat 10 seconds between two statements, and the database ended its session.
    Idle,
    /// The projector ran 20 seconds in one visit, and Sourcery stopped its round.
    Long,
    /// The checkpoint has a higher revision than the program's projector, or waits for a replay and
    /// the program's projector has no `clear`. Such a round counts no attempt.
    NewerRevision,
}

/// Why Sourcery stopped some work.
///
/// Each error reaches the caller in a [`laravel::Error`], so `?` returns it from a handler with
/// its status. `downcast_ref::<redhaven_sourcery::Error>()` reads it back.
#[derive(Debug, thiserror::Error, Status)]
#[non_exhaustive]
pub enum Error {
    /// Another writer appended to the stream first, so the command didn't decide on the stream's
    /// last events.
    ///
    /// Outside a transaction, [`execute`](crate::Stream::execute) runs the command again on the new
    /// events, 3 times in all, and then returns this error. Inside a transaction of the caller, it
    /// returns the error at once. On MySQL and MariaDB, the transaction goes on seeing the stream as
    /// it was at its first read, so the command would decide on the same old events again. Then
    /// roll the transaction back, and run it again from its start.
    ///
    /// The database's error for it is a unique violation. On MariaDB with
    /// `innodb_snapshot_isolation`, which is on from 11.6.2, it can be error 1020 instead, and then
    /// MariaDB has already rolled the caller's whole transaction back. A caller's
    /// `laravel::db::transaction_with_attempts` runs its transaction again after a bare 1020, but
    /// not after this error.
    #[error(
        "another writer appended to a stream of `{aggregate}` first; run the work again from the \
         start of its transaction, so that the command decides on the new events"
    )]
    #[status(409)]
    Conflict {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The stream's ID.
        id: String,
    },
    /// A stream's ID is empty, or has more than 255 characters. The message leaves the ID out,
    /// because it can come from outside the application.
    ///
    /// Text that is no ID names no stream, so a request gets a 404.
    #[error(
        "the ID of a stream of `{aggregate}` has {length} characters, and a stream's ID has 1 to \
         255; name the stream with a shorter ID, such as a UUID"
    )]
    #[status(404)]
    InvalidId {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The number of characters of the ID.
        length: usize,
    },
    /// An aggregate's stored name, its `NAME`, is empty, or has more than 128 characters.
    #[error(
        "the stored name of the aggregate `{name}` has {} characters, and a stored name has 1 to \
         128; give the aggregate a `NAME` of 1 to 128 characters, such as `\"order\"`",
        name.chars().count()
    )]
    InvalidName {
        /// The aggregate's stored name.
        name: &'static str,
    },
    /// The program has a tenancy package, and the work is in no tenant and not in central. So the
    /// work has no tenant.
    ///
    /// A task from `tokio::spawn` or `laravel::task::spawn` starts outside, and so does a queued job
    /// on a worker.
    #[error(
        "{work} is in no tenant and not in central; run it in its \
         tenant with the tenancy package: a queued job carries its tenant, and a task keeps it \
         only when the tenancy package spawns it"
    )]
    Outside {
        /// The work.
        work: Work,
    },
    /// The program has a tenancy package, the aggregate is central, and the work is in a tenant.
    #[error(
        "the aggregate `{aggregate}` is central, and the work on its stream is in a tenant; run \
         the call in central with the tenancy package, or remove `const CENTRAL: bool = true` \
         from the aggregate so that each tenant has its own streams"
    )]
    CentralInTenant {
        /// The stored name of the aggregate.
        aggregate: &'static str,
    },
    /// The program has a tenancy package, the aggregate belongs to a tenant, and the work is in
    /// central.
    ///
    /// A tenancy package can run a request that names no tenant in central.
    #[error(
        "the aggregate `{aggregate}` belongs to a tenant, and the work on its stream is in \
         central; run the call in the stream's tenant with the tenancy package, or give the \
         aggregate `const CENTRAL: bool = true` if it belongs to the platform"
    )]
    TenantInCentral {
        /// The stored name of the aggregate.
        aggregate: &'static str,
    },
    /// The work is in a tenant whose ID is empty, or has more than 63 characters. The message
    /// leaves the ID out.
    #[error(
        "{work} is in a tenant whose ID has {length} characters, \
         and a tenant's ID has 1 to 63; give each tenant an ID of 1 to 63 characters"
    )]
    InvalidTenant {
        /// The work.
        work: Work,
        /// The number of characters of the tenant's ID.
        length: usize,
    },
    /// The work is in a scope of `redhaven-tenant-contract` that this version of Sourcery doesn't
    /// know. A later 1.x release of `redhaven-tenant-contract` can add one.
    #[error(
        "{work} is in a scope of `redhaven-tenant-contract` that this \
         version of Sourcery doesn't know; update `redhaven-sourcery`"
    )]
    UnknownScope {
        /// The work.
        work: Work,
    },
    /// The application has the provider of a Tenantry older than 0.12.1, which doesn't say through
    /// `redhaven-tenant-contract` which tenant the work is for. So the tenants would share each
    /// stream.
    ///
    /// Sourcery tells that Tenantry by the config section that its provider sets. The
    /// [crate docs](crate#tenants) say what it can't see.
    #[error(
        "the application has the Tenantry of `{tenantry}`, older than 0.12.1, which doesn't say \
         which tenant {work} is for, so the tenants would share \
         each stream; move to the `redhaven-tenantry` with the `laravel-rust` version of \
         `redhaven-sourcery`"
    )]
    OldTenantry {
        /// The work.
        work: Work,
        /// The crate of the older Tenantry: `redhaven-tenantry` or `laravel-tenantry`.
        tenantry: &'static str,
    },
    /// A stream holds an event whose stored name no event of the aggregate's event set has.
    #[error(
        "a stream of `{aggregate}` holds an event with the stored name `{event}`, which no event \
         of the aggregate has; add an event with `#[event(name = \"{event}\")]` to its event set"
    )]
    UnknownEvent {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The event's stored name.
        event: String,
    },
    /// An event has a shape that the program doesn't know, so the program doesn't read its payload.
    /// A newer version of the program appended it, as while a deploy runs. Or an event set still
    /// names the struct of an older shape. [`Event`](crate::Event) says how a struct changes.
    ///
    /// A projector that names the event fails at it, waits, and tries again. It never stops for it.
    #[error(
        "an event `{event}` of `{aggregate}` has the shape {shape}, which this program doesn't \
         know: a newer version of the program appended it; finish the deploy, so that each process \
         runs the newer version, and name today's struct of the event in each event set"
    )]
    NewerShape {
        /// The stored name of the aggregate.
        aggregate: String,
        /// The event's stored name.
        event: String,
        /// The shape of the event's payload.
        shape: i32,
    },
    /// The database lacks the columns of [`add_event_details!`](crate::add_event_details), the
    /// tables of [`add_reactions_and_snapshots!`](crate::add_reactions_and_snapshots), or, for an
    /// event with a [`Personal`](crate::Personal), the tables of
    /// [`add_personal_values!`](crate::add_personal_values), or, for a `sync` projector, the tables
    /// of [`add_sync_projectors!`](crate::add_sync_projectors). It counts no attempt of a projector or
    /// of a reactor.
    #[error(
        "the database lacks columns or tables that this version of Sourcery needs; run `laravel \
         sourcery:install`, which writes each migration that the application lacks, then `laravel \
         migrate`"
    )]
    NotMigrated,
    /// The state of an aggregate isn't the same after it is written as JSON and read back, so
    /// Sourcery saves no snapshot of it. Sourcery reports it through `laravel::report`, once for
    /// each aggregate in a process.
    #[error(
        "the state of `{aggregate}` isn't the same after it is written as JSON and read back, so \
         Sourcery saves no snapshot of it, and each load reads the whole stream; derive \
         `Serialize`, `Deserialize` and `PartialEq` for it, take `#[serde(skip)]` from each field \
         that `apply` changes, and keep NaN and maps without text keys out of it, or remove \
         `const SNAPSHOTS`"
    )]
    UnsavedSnapshot {
        /// The stored name of the aggregate.
        aggregate: &'static str,
    },
    /// An event's struct doesn't serialize to JSON, so the event has no payload to append. Or it
    /// holds a [`Personal`](crate::Personal) whose person has an invalid ID, or whose value would
    /// stay in the event.
    #[error(
        "the event `{event}` of `{aggregate}` doesn't serialize to JSON: {source}; give its struct \
         a `Serialize` that writes JSON, with text as the keys of each map"
    )]
    InvalidEvent {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The event's stored name.
        event: &'static str,
        /// The error of the serialization.
        source: serde_json::Error,
    },
    /// An append holds a value of a person who is erased, so nothing was appended. A value of the
    /// person in the metadata alone never gives this error: the append drops it.
    #[error(
        "the person `{person}` is erased, and an event holds a new value of the person, so nothing \
         was appended; let the command return no `Personal` with a value of the person, or give a \
         person who comes back a new ID"
    )]
    #[status(409)]
    PersonErased {
        /// The person's ID.
        person: String,
    },
    /// The ID of a person to erase is empty, has more than 128 characters, or has an `@`. No
    /// [`Personal`](crate::Personal) has such an ID. The message leaves the ID out.
    #[error(
        "the ID of the person to erase has {length} characters, or an `@`, and it has 1 to 128 \
         characters and no `@`; erase the person by the ID that `Personal::new` got, such as the \
         key of the person's row"
    )]
    #[status(422)]
    InvalidPerson {
        /// The number of characters of the ID.
        length: usize,
    },
    /// The [erasure of a person](crate::personal::erase) ran inside a transaction.
    ///
    /// The erasure is many transactions, and each commits before the next one starts.
    #[error(
        "the erasure of a person ran inside a transaction; run it outside each transaction, so \
         that each of its steps commits before the next"
    )]
    ErasureInTransaction,
    /// A projector handles an event type that holds data of a person to erase, and it has neither
    /// `erase` nor `clear`. So Sourcery can't clean its tables, and the erasure stopped.
    #[error(
        "the projector `{projector}` handles the event `{event}`, which holds data of the person, \
         and it has no `erase` and no `clear`, so the person's data would stay in its tables; \
         write an `async fn forget(tenant: &str, person: &str) -> laravel::Result<()>` that \
         deletes the person's data from its tables, name it, as in `#[projector(name = \
         \"{projector}\", erase = forget)]`, then erase the person again"
    )]
    NoErase {
        /// The stored name of the projector.
        projector: &'static str,
        /// The stored name of the event.
        event: String,
    },
    /// The checkpoint of a projector is of a newer version of the program than the one that erases a
    /// person. So this version doesn't know the projector's tables, and the erasure stopped.
    #[error(
        "the checkpoint of the projector `{projector}` is of a newer version of the program, so \
         this version can't erase a person from its tables; finish the deploy, then erase the \
         person again with the newer version"
    )]
    NewerProjector {
        /// The stored name of the projector.
        projector: &'static str,
    },
    /// The `redact` of an event gave a payload that doesn't deserialize into the event's struct. The
    /// event stays as it is, and the erasure stopped. The message leaves the error of the
    /// deserialization out, because it can quote the payload.
    #[error(
        "the `redact` of the event `{event}` of shape {shape} gave a payload that doesn't \
         deserialize into its struct, for the event with the ID {id}; the event stays \
         as it is; let the `redact` write a value of the type of the field, such as an empty \
         text, then erase the person again"
    )]
    InvalidRedaction {
        /// The stored name of the event.
        event: &'static str,
        /// The shape of the event's payload.
        shape: i32,
        /// The event's ID.
        id: laravel::str::Uuid,
    },
    /// A value of [`metadata::add`](crate::metadata::add) doesn't serialize to JSON, or holds a
    /// [`Personal`](crate::Personal) that an event can't hold, so no event carries it. Sourcery
    /// reports it through `laravel::report`.
    #[error(
        "the metadata `{key}` doesn't serialize to JSON: {source}, so no event carries it; add a \
         value that serializes to JSON, with text as the keys of each map"
    )]
    InvalidMetadata {
        /// The key of the value.
        key: String,
        /// The error of the serialization.
        source: serde_json::Error,
    },
    /// The step that gives events their positions ran inside a transaction.
    ///
    /// The step runs in transactions of its own. Its lock of the tenant's head is the first
    /// statement of each, so that its read sees each step before it.
    #[error(
        "the step that gives events their positions ran inside a transaction; run it outside each \
         transaction, so that it runs in transactions of its own"
    )]
    PositionInTransaction,
    /// A round of the step ran outside a transaction, where each of its statements would commit
    /// alone.
    #[error(
        "a round of the step that gives events their positions ran outside a transaction; run it \
         inside one, so that its statements commit together or not at all"
    )]
    RoundOutsideTransaction,
    /// A stream's versions don't run 1, 2, 3 … with no gap. A writer other than Sourcery deleted
    /// an event, or the stream's tenant was deleted while an append to it ran.
    #[error(
        "the stream `{id}` of `{aggregate}` has no event at version {version}, and a later version \
         has one; a writer other than Sourcery deleted an event, or the tenant was deleted while \
         an append ran, so restore the event, as from a backup, or stop the work of the deleted \
         tenant"
    )]
    BrokenStream {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The ID of the stream.
        id: String,
        /// The version without an event.
        version: i64,
    },
    /// The order of a tenant has no event at a position, and a later position has one. A writer
    /// other than Sourcery deleted a row of `sourcery_positions`, or the event of a position.
    #[error(
        "the order of the tenant `{tenant}` has no event at position {position}, and a later \
         position has one; a writer other than Sourcery deleted a row of `sourcery_positions` or \
         of `sourcery_events`, so restore the row, as from a backup"
    )]
    Gap {
        /// The tenant's ID. It is empty for the events of no tenant.
        tenant: String,
        /// The position without an event.
        position: i64,
    },
    /// Two projectors or reactors of the program have one stored name, so they would share one
    /// checkpoint for each tenant.
    #[error(
        "two projectors or reactors have the stored name `{name}`, at {first} and at {second}; \
         give each its own name in `#[projector(name = \"...\")]` or `#[reactor(name = \"...\")]`"
    )]
    SameProjectorName {
        /// The stored name.
        name: &'static str,
        /// Where the first of them is, as `src/sales.rs:12`.
        first: &'static str,
        /// Where the second of them is.
        second: &'static str,
    },
    /// No projector and no reactor of the program has the stored name. The crate of a projector is
    /// in the program only when the program uses it.
    #[error(
        "no projector and no reactor of the program has the stored name `{name}`; add \
         `#[projector(name = \"{name}\")]` or `#[reactor(name = \"{name}\")]` to an `async fn` of \
         a crate that the program uses"
    )]
    UnknownProjector {
        /// The stored name.
        name: String,
    },
    /// A replay was asked for of a projector without `clear`, so Sourcery can't delete the rows of
    /// its tables.
    #[error(
        "the projector `{projector}` has no `clear`, so Sourcery can't replay it: its tables would \
         keep their old rows; write an `async fn clear(tenant: &str) -> laravel::Result<()>` that \
         deletes the tenant's rows of its tables, and name it, as in `#[projector(name = \
         \"{projector}\", clear = clear)]`"
    )]
    NoClear {
        /// The stored name of the projector.
        projector: &'static str,
    },
    /// A replay was asked for of a reactor. A reactor has effects outside the database, and a replay
    /// would repeat each of them.
    #[error(
        "`{reactor}` is a reactor, and a reactor never replays: each effect of its old events, such \
         as a mail, would happen again; to handle old events once, write a command of the \
         application that reads them"
    )]
    ReactorReplay {
        /// The stored name of the reactor.
        reactor: &'static str,
    },
    /// Reactions were put on the queue an hour ago, and no job has taken them since. Most likely no
    /// queue worker runs. Each of them is on the queue again, and none is lost.
    ///
    /// Sourcery reports it through `laravel::report`, once an hour while it lasts.
    #[error(
        "{reactions} reactions were put on the queue an hour ago, and no job took them; run \
         `laravel queue:work`, or add workers when they are an hour behind"
    )]
    ReactionsWaiting {
        /// How many reactions wait.
        reactions: u64,
    },
    /// A run of a projector, its restart, or its replay, ran inside a transaction.
    ///
    /// Each round of a run is a transaction of its own. Its lock of the checkpoint is the first
    /// statement of each, so that its read of the order sees each round before it.
    #[error(
        "a projector ran inside a transaction; run it outside each transaction, so that each of \
         its rounds is a transaction of its own"
    )]
    ProjectorInTransaction,
    /// The handler of a `sync` projector called [`execute`](crate::Stream::execute). The handler
    /// runs inside an append, so its own append would run it again. It is the same when the handler
    /// runs in the background.
    #[error(
        "the handler of the synchronous projector `{projector}` called `execute`, and that append \
         would run the handler again; append the events in the command, or in a reactor, which \
         runs after the commit"
    )]
    ExecuteInSyncProjector {
        /// The stored name of the projector.
        projector: &'static str,
    },
    /// [`import`](crate::Stream::import) got an event with a time in the future. Nothing was
    /// imported.
    #[error(
        "the event {version} of the import into the stream `{id}` of the aggregate `{aggregate}` has \
         the time {appended_at}, which is in the future; give the time at which it happened"
    )]
    ImportFromTheFuture {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The ID of the stream.
        id: String,
        /// The event's place in the import, from 1.
        version: i64,
        /// The time that it got.
        appended_at: Timestamp,
    },
    /// A projector names an event, and the payload of an event of that stored name doesn't
    /// deserialize into its struct. It is a failure of the projector at the event.
    #[error(
        "the projector `{projector}` reads the event `{event}` {}, and its \
         payload of shape {shape} doesn't deserialize into the struct of that shape: {source}; \
         give the struct a `Deserialize` that reads each payload it stored",
        place(*position)
    )]
    ProjectorPayload {
        /// The stored name of the projector.
        projector: &'static str,
        /// The stored name of the event.
        event: String,
        /// The shape of the event's payload.
        shape: i32,
        /// The position of the event. None in the append of the event, before it has one.
        position: Option<i64>,
        /// The error of the deserialization.
        source: serde_json::Error,
    },
    /// A projector stopped for a tenant. Sourcery reports it once, through `laravel::report`.
    ///
    /// It stops after its handler fails at one event 10 times, or at once when the tenant's order
    /// has a gap or an [`EventOfNoAggregate`](Self::EventOfNoAggregate). It stays stopped until it
    /// is restarted.
    ///
    /// It also stops when its handler hangs: it didn't return within 30 seconds, because it blocks
    /// its thread. Then Sourcery reports it again each hour while the thread runs, and once when
    /// the handler returns.
    #[error(
        "the projector `{projector}` stopped for the tenant `{tenant}` at the event after position \
         {position}, after {attempts} attempts: {error}; fix the handler or the event, then \
         restart the projector for the tenant"
    )]
    ProjectorStopped {
        /// The stored name of the projector.
        projector: &'static str,
        /// The tenant's ID. It is empty for the events of no tenant.
        tenant: String,
        /// The projector's checkpoint: the last position that it handled.
        position: i64,
        /// How many times it tried the event after the checkpoint.
        attempts: u32,
        /// The error of its last attempt.
        error: String,
    },
    /// The checkpoint of a projector is at a position whose event isn't the one that the projector
    /// passed there. Sourcery stops the projector for the tenant, and reports it once, through
    /// `laravel::report`.
    ///
    /// A run that raced the delete of a tenant leaves such a checkpoint for a new tenant with the
    /// same ID, and rows in the projector's tables. A writer other than Sourcery that changes
    /// `sourcery_positions` leaves one too.
    #[error(
        "the checkpoint of the projector `{projector}` for the tenant `{tenant}` is at position \
         {position}, but the tenant's order holds another event there, or none: a run raced the \
         delete of a tenant with this ID, or a writer other than Sourcery changed \
         `sourcery_positions`; give the projector a `clear`, then run \
         `sourcery:replay {projector} --tenant={tenant}`; a reactor never replays, so give its \
         checkpoint the `position` and the `event_id` of the last event that it handled, then run \
         `sourcery:restart {projector} {tenant}`"
    )]
    CheckpointNotInOrder {
        /// The stored name of the projector.
        projector: &'static str,
        /// The tenant's ID. It is empty for the events of no tenant.
        tenant: String,
        /// The position of the checkpoint.
        position: i64,
    },
    /// The order holds an event whose stored name doesn't start with the stored name of its
    /// aggregate and a dot. Sourcery never appends one: a writer other than Sourcery did. So the
    /// projector that names the event can't tell which aggregate's event it is. The projector
    /// stops for the tenant at once, and Sourcery reports
    /// [`ProjectorStopped`](Self::ProjectorStopped).
    #[error(
        "the projector `{projector}` reads the event `{event}` of the aggregate `{aggregate}` \
         {}, and the stored name of an event of `{aggregate}` starts with \
         `{aggregate}.`; a writer other than Sourcery wrote it, so give the row of \
         `sourcery_events` the stored name that Sourcery gives the event",
        place(*position)
    )]
    EventOfNoAggregate {
        /// The stored name of the projector.
        projector: &'static str,
        /// The stored name of the event's aggregate.
        aggregate: String,
        /// The stored name of the event.
        event: String,
        /// The position of the event. None in the append of the event, before it has one.
        position: Option<i64>,
    },
    /// A round of a projector failed after its handler ran on each of its events, as at its
    /// commit. Then another transaction held the checkpoint, or the checkpoint had moved. So the
    /// round may have committed, though its commit returned the error. Sourcery reports it once,
    /// through `laravel::report`, and the run ends as held.
    ///
    /// No event's writes commit twice. When the round committed, its checkpoint is past its
    /// events. When it didn't, another run handled the events, or the next run handles them.
    #[error(
        "the round of the projector `{projector}` for the tenant `{tenant}` after position \
         {position} failed after its handler ran on each event: {error}; then another transaction \
         held its checkpoint, or the checkpoint had moved, so the round may have committed, and no \
         event's writes commit twice; fix the database's error, as a full binary log"
    )]
    UnknownCommit {
        /// The stored name of the projector.
        projector: &'static str,
        /// The tenant's ID. It is empty for the events of no tenant.
        tenant: String,
        /// The checkpoint before the round: the last position before its events.
        position: i64,
        /// The error of the round.
        error: String,
    },
    /// The handler of a projector panicked at an event. The run counts it as a failure of the
    /// event, and rolls the round back.
    #[error(
        "the handler of the projector `{projector}` panicked at the event `{event}` {}: {message}; \
         fix the handler, and return an error from it where it can fail",
        place(*position)
    )]
    ProjectorPanicked {
        /// The stored name of the projector.
        projector: &'static str,
        /// The stored name of the event.
        event: String,
        /// The position of the event. None in the append of the event, before it has one.
        position: Option<i64>,
        /// The message of the panic.
        message: String,
    },
    /// The application has no [`SourceryServiceProvider`](crate::SourceryServiceProvider). So no
    /// process would give the appended events their positions or run the projectors on them.
    ///
    /// [`state`](crate::Stream::state), [`history`](crate::Stream::history), and
    /// [`execute`](crate::Stream::execute) return it before any SQL.
    #[error(
        "the application has no `SourceryServiceProvider`, so no process would project the events \
         that it appends; add `providers.add(redhaven_sourcery::SourceryServiceProvider)` to the \
         application's providers"
    )]
    NoProvider,
    /// No process renewed the lease for 60 seconds, so no process polls the signals, and no visit
    /// projects the appends.
    ///
    /// An append checks the lease in the background, at most once a minute in each process, and
    /// reports it through `laravel::report` when the lease's beat stood still since a check at
    /// least 60 seconds older. A handover changes the beat, so a deploy never reports it. The
    /// `testing` environment never checks.
    #[error(
        "no process has polled for 60 s; run a web server, a queue worker or `sourcery:work` with \
         `SourceryServiceProvider`"
    )]
    NoPoller,
    /// The work would reach a connection other than the application's default. This release of
    /// Sourcery keeps every tenant's events in the application's database, on its default
    /// connection, where the poller reads the signals.
    ///
    /// [`execute`](crate::Stream::execute) returns it before any SQL in two cases: it runs on
    /// another connection, as inside `laravel::db::using_connection`, or the tenant has a database
    /// of its own. [`state`](crate::Stream::state), [`history`](crate::Stream::history), and each
    /// visit of the tenant return it for a tenant with a database of its own.
    #[error("{}", other_connection(tenant, found, expected, *own_database))]
    OtherConnection {
        /// The tenant's ID.
        tenant: String,
        /// The connection that the work runs on, or that the tenancy package names for the tenant.
        found: String,
        /// The connection that Sourcery runs on.
        expected: String,
        /// Whether the tenant has a database of its own. Otherwise the append runs on another
        /// connection.
        own_database: bool,
    },
    /// The tenancy package can't run background work in its tenants: its `Tenancy` of
    /// `redhaven-tenant-contract` has no `visits`. So no visit could run work in a tenant, and no
    /// hold could let a transaction of a tenant commit.
    ///
    /// [`SourceryServiceProvider`](crate::SourceryServiceProvider) returns it when the application
    /// boots, before any SQL, and the application doesn't start. Tenantry 0.12 is such a package.
    #[error(
        "the tenancy package `{package}` can't run background work in its tenants; Sourcery's \
         poller needs a release with `Tenancy::visits`; for Tenantry, move to the \
         `redhaven-tenantry` with the `laravel-rust` version of `redhaven-sourcery`"
    )]
    NoVisits {
        /// The name of the tenancy package.
        package: &'static str,
    },
    /// The tenancy package didn't let the work commit in the tenant: another transaction is deleting
    /// or creating it, or the tenant is gone. So the work wrote nothing. The tenancy package's hold
    /// is the last statement of each transaction that writes the tenant's rows, and the transaction
    /// commits only when the hold gives `Yes`.
    ///
    /// `reach` is [`Reach::Later`] while a delete or a create holds the tenant, and
    /// [`Reach::Gone`] when the tenant is gone, or its ID names another tenant. A delete ends with
    /// the tenant gone, so `execute` doesn't run the work again.
    ///
    /// A hold that fails with a serialization failure, 40001, or MariaDB's error 1020 gives no
    /// answer. The server ended the transaction, as it can for other work than a delete, such as a
    /// write skew at SERIALIZABLE. So Sourcery runs its own transaction again, and the next hold
    /// gives the answer. Inside a transaction of the caller, the call returns the database's own
    /// error.
    #[error("{}", unreachable(tenant, *reach, *work))]
    #[status(409)]
    TenantUnreachable {
        /// The tenant's ID.
        tenant: String,
        /// What the tenancy package's hold gave: `Later` or `Gone`.
        reach: Reach,
        /// The work that wrote nothing.
        work: Work,
    },
    /// The visits of a tenant failed 5 times in a row, outside the projectors' own failures.
    /// Sourcery reports it through `laravel::report` at the 5th failure, then at every 12th.
    ///
    /// Each failed visit waits longer before the next one, as a failed projector does, up to 5
    /// minutes.
    #[error(
        "the visits of the tenant `{tenant}` failed {attempts} times in a row, at {part}: \
         {error}; fix the cause, and the next visit runs the tenant's work"
    )]
    VisitFailing {
        /// The tenant's ID. It is empty for the events of no tenant.
        tenant: String,
        /// Where the last visit failed: the step, a projector by its name, or the visit itself.
        part: String,
        /// How many visits in a row failed.
        attempts: u32,
        /// The error of the last failure.
        error: String,
    },
    /// Rounds of a projector ended before their commit, each for the same cause. Each round rolled
    /// back, and counted as an attempt on the checkpoint of its tenant. A round that ended for
    /// [`Cause::NewerRevision`] counted none.
    ///
    /// Sourcery reports it through `laravel::report`, at most once a minute for each projector and
    /// cause. One report holds each such round since the report before it.
    #[error("{}", round_stopped(projector, *cause, *rounds, *tenants, examples))]
    RoundStopped {
        /// The stored name of the projector.
        projector: &'static str,
        /// The ID of the first tenant of `examples`. It is empty for no tenant.
        tenant: String,
        /// Why the rounds ended.
        cause: Cause,
        /// How many rounds ended.
        rounds: u64,
        /// How many tenants had such a round.
        tenants: usize,
        /// Up to 3 of the tenants, each with the position of the projector's checkpoint: the last
        /// position before the round.
        examples: Vec<(String, i64)>,
    },
    /// A signal waited a minute or more for a visit of its tenant: appends signal faster than the
    /// visits run. The projections of each tenant are behind by that wait.
    ///
    /// Sourcery reports it through `laravel::report`, once while it lasts, and again each hour. It
    /// is about the visits. [`Error::Lagging`] is about the build of a projector's history.
    #[error(
        "the visits lag: a tenant's signal has waited {seconds} s for its visit, and maybe longer; \
         raise `SOURCERY_VISITS`, or make the handlers faster (on SQLite, which runs one visit at \
         a time, only faster handlers help)"
    )]
    VisitsLagging {
        /// How many seconds the oldest signal has waited, at least.
        seconds: u64,
    },
    /// The builder drained no event in the last hour: the building checkpoints are as far behind as
    /// an hour ago, or further. So the build doesn't end.
    ///
    /// Sourcery reports it through `laravel::report`, once an hour while it lasts. It compares the
    /// checkpoints that were building an hour ago, without those that stopped or began again since.
    /// It is about the build of a projector's history. [`Error::VisitsLagging`] is about the visits.
    #[error(
        "the build of {checkpoints} checkpoints of projectors doesn't end: they are {behind} events \
         behind, and the last hour drained {drained}; raise `SOURCERY_VISITS` (a build uses a \
         quarter of it), or make the handler faster"
    )]
    Lagging {
        /// How many checkpoints are building.
        checkpoints: i64,
        /// How many events all of them are behind their tenants' orders.
        behind: i64,
        /// How many events the last hour took off, below 0 when the appends added more.
        drained: i64,
    },
    /// A stored payload doesn't deserialize into the struct of its event.
    #[error(
        "a stream of `{aggregate}` holds an event `{event}` whose payload of shape {shape} doesn't \
         deserialize into the struct of that shape: {source}; give the struct a \
         `Deserialize` that reads each payload it stored"
    )]
    InvalidPayload {
        /// The stored name of the aggregate.
        aggregate: &'static str,
        /// The event's stored name.
        event: String,
        /// The shape of the event's payload.
        shape: i32,
        /// The error of the deserialization.
        source: serde_json::Error,
    },
}

fn round_stopped(
    projector: &str,
    cause: Cause,
    rounds: u64,
    tenants: usize,
    examples: &[(String, i64)],
) -> String {
    let (what, fix) = match cause {
        Cause::LockWait => (
            "waited more than 10 s for a lock",
            "another transaction holds what the handler writes; make that transaction shorter. A \
             lock wait never stops the projector",
        ),
        Cause::Idle => (
            "sat 10 s between statements",
            "a call between statements, such as an HTTP call or a sleep, holds the round open; \
             move it out of the handler",
        ),
        Cause::Long => (
            "ran 20 s",
            "the handler, or `clear`, runs too long for one round; make it faster, or split its \
             work",
        ),
        Cause::NewerRevision => (
            "found a checkpoint of a newer version of the program",
            "this process leaves the projector alone for those tenants, so its tables fall behind; \
             finish the deploy, so that each process runs the newer version. To go back to this \
             version instead, give its projector a `clear`, then run `sourcery:replay` for it",
        ),
    };
    let rounds = match rounds {
        1 => "1 round".to_owned(),
        _ => format!("{rounds} rounds"),
    };
    let tenants = match tenants {
        1 => "1 tenant".to_owned(),
        _ => format!("{tenants} tenants"),
    };
    let examples: Vec<_> = examples
        .iter()
        .map(|(tenant, position)| format!("`{tenant}` after position {position}"))
        .collect();
    format!(
        "rounds of the projector `{projector}` {what}, and rolled back: {rounds} of {tenants}, as {}; {fix}",
        examples.join(", ")
    )
}

fn place(position: Option<i64>) -> String {
    position.map_or_else(
        || "in its append".to_owned(),
        |position| format!("at position {position}"),
    )
}

fn unreachable(tenant: &str, reach: Reach, work: Work) -> String {
    let held = if reach == Reach::Gone {
        "was deleted, or its ID now names another tenant"
    } else {
        "is being deleted or created"
    };
    let nothing = match work {
        Work::Stream(_) => "nothing was appended".to_owned(),
        Work::Erasure => "the erasure of the person stopped before its end".to_owned(),
        work => format!("{work} changed nothing"),
    };
    format!("the tenant `{tenant}` {held}; {nothing}")
}

fn other_connection(tenant: &str, found: &str, expected: &str, own_database: bool) -> String {
    if own_database {
        format!(
            "Sourcery {} keeps every tenant's events in the application's database, and the \
             tenant `{tenant}` has a database of its own on the connection `{found}`; a database \
             for each tenant needs a later release of Sourcery",
            env!("CARGO_PKG_VERSION")
        )
    } else if tenant.is_empty() {
        format!(
            "the append runs on the connection `{found}`, and Sourcery runs here only on \
             `{expected}`; run it outside `using_connection`"
        )
    } else {
        format!(
            "the append runs on the connection `{found}`, and Sourcery runs here only on \
             `{expected}`; run it outside `using_connection`, and if the tenancy package runs the \
             tenant `{tenant}` on a database of its own, as Tenantry before 0.13 does, a database \
             for each tenant needs a later release of Sourcery"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_stopped_counts_its_rounds_names_its_tenants_and_gives_the_fix_of_its_cause() {
        let text = |cause| {
            Error::RoundStopped {
                projector: "sales",
                tenant: "acme".to_owned(),
                cause,
                rounds: 7,
                tenants: 2,
                examples: vec![("acme".to_owned(), 4), ("beta".to_owned(), 0)],
            }
            .to_string()
        };
        assert_eq!(
            text(Cause::Long),
            "rounds of the projector `sales` ran 20 s, and rolled back: 7 rounds of 2 tenants, as \
             `acme` after position 4, `beta` after position 0; the handler, or `clear`, runs too \
             long for one round; make it faster, or split its work"
        );
        let newer = text(Cause::NewerRevision);
        assert!(
            newer.contains("a checkpoint of a newer version") && newer.contains("sourcery:replay"),
            "{newer}"
        );
        let one = round_stopped("sales", Cause::Long, 1, 1, &[("acme".to_owned(), 4)]);
        assert!(one.contains(": 1 round of 1 tenant, as `acme`"), "{one}");
        let idle = text(Cause::Idle);
        assert!(
            idle.contains("sat 10 s between statements") && idle.contains("such as an HTTP call"),
            "{idle}"
        );
        let lock = text(Cause::LockWait);
        assert!(
            lock.contains("more than 10 s for a lock")
                && lock.ends_with("never stops the projector"),
            "{lock}"
        );
    }

    #[test]
    fn tenant_unreachable_says_what_held_the_tenant_and_what_changed_nothing() {
        let text = |reach, work| {
            Error::TenantUnreachable {
                tenant: "acme".to_owned(),
                reach,
                work,
            }
            .to_string()
        };
        assert_eq!(
            text(Reach::Later, Work::Stream("order")),
            "the tenant `acme` is being deleted or created; nothing was appended"
        );
        assert_eq!(
            text(Reach::Gone, Work::Order),
            "the tenant `acme` was deleted, or its ID now names another tenant; the step of the \
             order changed nothing"
        );
        assert_eq!(
            text(Reach::Gone, Work::Projector("sales")),
            "the tenant `acme` was deleted, or its ID now names another tenant; the run of the \
             projector `sales` changed nothing"
        );
    }

    #[test]
    fn other_connection_names_the_fix_of_its_cause() {
        let text = |tenant: &str, own_database| {
            Error::OtherConnection {
                tenant: tenant.to_owned(),
                found: "tenant_acme".to_owned(),
                expected: "app".to_owned(),
                own_database,
            }
            .to_string()
        };
        assert!(
            text("acme", true).ends_with(
                "and the tenant `acme` has a database of its own on the connection \
                 `tenant_acme`; a database for each tenant needs a later release of Sourcery"
            ),
            "{}",
            text("acme", true)
        );
        assert_eq!(
            text("", false),
            "the append runs on the connection `tenant_acme`, and Sourcery runs here only on \
             `app`; run it outside `using_connection`"
        );
        assert!(
            text("acme", false).ends_with(
                "run it outside `using_connection`, and if the tenancy package runs the tenant \
                 `acme` on a database of its own, as Tenantry before 0.13 does, a database for \
                 each tenant needs a later release of Sourcery"
            ),
            "{}",
            text("acme", false)
        );
    }
}
