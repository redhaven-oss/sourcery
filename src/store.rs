use std::fmt::Display;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use laravel::db::{self, DatabaseError, ErrorKind, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde::de::DeserializeOwned;

use crate::aggregate::{Aggregate, Named};
use crate::error::{Error, Work};
use crate::event::{self, EventSet};
use crate::marker::{self, Values};
use crate::metadata::{self, Metadata};
use crate::order::{self, Hold, Ordered, still_open};
use crate::projector;
use crate::snapshot::{self, Found, Unsaved};
use crate::tenant::{COLUMN, EVENTS, Tenant};
use crate::{lease, queue};

const ATTEMPTS: u32 = 3;
const LONGEST_ID: usize = 255;
const LONGEST_NAME: usize = 128;
const PAUSE_MICROSECONDS: u64 = 4_000;
const EVENTS_OF_ONE_READ_OF_VALUES: usize = 500;

/// Defines a migration's `migrate` function that creates Sourcery's five tables.
///
/// Put the macro alone in a migration file of the application. The application's migrations then
/// create the tables on the database that they run on:
///
/// ```no_run
/// // database/migrations/2026_12_19_000000_create_sourcery_tables.rs
/// redhaven_sourcery::create_tables!();
/// ```
///
/// `sourcery_events` holds one row for each event. Sourcery never deletes a row. It changes only the
/// `payload`, and only with a [`redact`](crate::Event#older-events-with-personal-data) of the
/// application:
///
/// | Column | Holds |
/// | --- | --- |
/// | `id` | The event's ID: a UUID of version 7, which sorts by the time it was made |
/// | `tenant_id` | The ID of the stream's tenant, of 63 characters at most. It is empty for a stream of no tenant |
/// | `aggregate` | The aggregate's stored name, of 128 characters at most |
/// | `stream_id` | The stream's ID, of 255 characters at most |
/// | `version` | The event's version: its place in its stream, from 1 |
/// | `event` | The event's stored name, of 128 characters at most |
/// | `payload` | The event's payload, as JSON |
/// | `appended_at` | When the event was appended, from `laravel::now()`. For an imported event, the time that [`import`](crate::Stream::import) got |
///
/// A unique index on `tenant_id`, `aggregate`, `stream_id`, and `version` stops two writers of one
/// version. So two tenants never conflict. On MySQL and MariaDB, the four text columns compare each
/// character exactly, as on PostgreSQL and SQLite, so `order-7` and `Order-7` name two streams.
///
/// The other three tables hold each tenant's order, as the [crate docs](crate#the-order) say.
/// `sourcery_unpositioned` holds a row for each event that has no position yet:
///
/// | Column | Holds |
/// | --- | --- |
/// | `id` | The order of the appends: the database gives each row a higher `id` than each row before it |
/// | `tenant_id` | The ID of the event's tenant |
/// | `event_id` | The event's ID |
///
/// Its primary key is `id`, and a unique index on `tenant_id` and `id` finds a tenant's rows in
/// order. `sourcery_positions` holds the position of each event that has one, and Sourcery never
/// changes or deletes a row:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the event's tenant |
/// | `position` | The event's position: its place in its tenant's order, from 1 |
/// | `event_id` | The event's ID |
///
/// Its primary key is `tenant_id` and `position`, and a unique index on `tenant_id` and
/// `event_id` gives each event one position. `sourcery_heads` holds the head of each tenant's
/// order: its last position, in `position`. Its primary key is `tenant_id`.
///
/// `sourcery_checkpoints` holds the checkpoint of each projector in each tenant, as the
/// [crate docs](crate#projectors) say:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the tenant |
/// | `projector` | The projector's stored name, of 128 characters at most |
/// | `position` | The last position that the projector passed, from 0 |
/// | `event_id` | The ID of the event at `position`, or none at 0. A run checks it against the order |
/// | `attempts` | How many times the handler failed at the event after `position` |
/// | `last_error` | The error of the last failure, of 1000 characters at most |
/// | `next_attempt_at` | When the next attempt may start, in milliseconds since 1970 by the database's clock |
/// | `stopped` | Whether the projector stopped for the tenant |
/// | `building_since` | When the checkpoint began to build, in milliseconds since 1970 by the database's clock, or none for a live one |
///
/// Its primary key is `tenant_id` and `projector`, and `projector` compares each character
/// exactly too. The index `sourcery_checkpoints_building` on `building_since`, `tenant_id`, and
/// `projector` lists the building checkpoints, oldest first.
///
/// Each `tenant_id` has 63 characters at most, is empty for no tenant, and compares each character
/// exactly. Sourcery names each table and its column `tenant_id` to the tenancy package, through
/// `redhaven-tenant-contract`. So the tenancy package deletes the rows of a tenant that it deletes.
/// The [crate docs](crate#tenants) say where the migration goes with a tenancy package.
///
/// The tables this macro creates never change. A later release that changes a table adds a macro
/// of its own, for a new migration file, and leaves this one as it is. So a migration that ran
/// never changes what it means. [`add_event_details!`](crate::add_event_details) and
/// [`add_reactions_and_snapshots!`](crate::add_reactions_and_snapshots) are such macros, and each
/// application runs them too. [`add_personal_values!`](crate::add_personal_values) is one for an
/// application with [personal data](crate#personal-data), and
/// [`add_sync_projectors!`](crate::add_sync_projectors) for one with a
/// [synchronous projector](crate#synchronous-projectors).
#[macro_export]
macro_rules! create_tables {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            let exact = match tx.driver() {
                ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
                ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
                _ => ::core::option::Option::None,
            };
            let tenant = |table: &mut ::laravel::db::schema::Blueprint| {
                let column = table.string("tenant_id").length(63);
                if let ::core::option::Option::Some(collation) = exact {
                    column.collation(collation);
                }
            };
            tx.schema()
                .create("sourcery_events", |table| {
                    table.charset("utf8mb4");
                    table.uuid("id").primary();
                    let columns = [
                        ("tenant_id", 63),
                        ("aggregate", 128),
                        ("stream_id", 255),
                        ("event", 128),
                    ];
                    for (column, length) in columns {
                        let column = table.string(column).length(length);
                        if let ::core::option::Option::Some(collation) = exact {
                            column.collation(collation);
                        }
                    }
                    table.big_integer("version");
                    table.jsonb("payload");
                    table.timestamp("appended_at");

                    table.unique(["tenant_id", "aggregate", "stream_id", "version"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_unpositioned", |table| {
                    table.charset("utf8mb4");
                    table.big_integer("id").auto_increment();
                    tenant(table);
                    table.uuid("event_id");

                    table.unique(["tenant_id", "id"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_positions", |table| {
                    table.charset("utf8mb4");
                    tenant(table);
                    table.big_integer("position");
                    table.uuid("event_id");

                    table.primary(["tenant_id", "position"]);
                    table.unique(["tenant_id", "event_id"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_heads", |table| {
                    table.charset("utf8mb4");
                    tenant(table);
                    table.big_integer("position");

                    table.primary(["tenant_id"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_checkpoints", |table| {
                    table.charset("utf8mb4");
                    tenant(table);
                    let projector = table.string("projector").length(128);
                    if let ::core::option::Option::Some(collation) = exact {
                        projector.collation(collation);
                    }
                    table.big_integer("position");
                    table.uuid("event_id").nullable();
                    table.integer("attempts");
                    table.string("last_error").length(1000).nullable();
                    table.big_integer("next_attempt_at").nullable();
                    table.boolean("stopped");
                    table.big_integer("building_since").nullable();

                    table.primary(["tenant_id", "projector"]);
                    table
                        .index(["building_since", "tenant_id", "projector"])
                        .name("sourcery_checkpoints_building");
                })
                .await
        }
    };
}

/// Defines a migration's `migrate` function that adds the columns of the details to Sourcery's
/// tables.
///
/// Put the macro alone in a migration file of the application, beside the one of
/// [`create_tables!`](crate::create_tables), with a later date in its name. A new application runs
/// both migrations, in two files, and then the one of
/// [`add_reactions_and_snapshots!`](crate::add_reactions_and_snapshots). An application that has
/// the tables adds this one:
///
/// ```no_run
/// // database/migrations/2026_12_24_000000_add_sourcery_event_details.rs
/// redhaven_sourcery::add_event_details!();
/// ```
///
/// Run the migration before the new version of the program starts. Sourcery 0.1 works with the
/// columns too. Without them, this version returns
/// [`Error::NotMigrated`](crate::Error::NotMigrated).
///
/// It adds two columns to `sourcery_events`:
///
/// | Column | Holds |
/// | --- | --- |
/// | `metadata` | What the application says about the event, as a JSON object. None for an event that Sourcery 0.1 appended |
/// | `shape` | Which shape of its struct the payload has, from 1. None counts as 1 |
///
/// And it adds two columns to `sourcery_checkpoints`:
///
/// | Column | Holds |
/// | --- | --- |
/// | `revision` | The projector's revision that wrote its tables, from 1. None counts as 1, and 0 asks for a replay. It has 1,000,000,000 added when the checkpoint is ready for a [synchronous projector](crate#synchronous-projectors) |
/// | `failed_revision` | The projector's revision whose failure `attempts`, `last_error`, `next_attempt_at`, and `stopped` hold. None counts as `revision` |
///
/// The rows that the tables already hold get none in each column. On MySQL and MariaDB, the
/// migration adds each column with `algorithm=instant`, so the database copies no table. When the
/// database can't, the migration fails, and doesn't copy the table instead.
#[macro_export]
macro_rules! add_event_details {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            tx.schema()
                .alter("sourcery_events", |table| {
                    table.jsonb("metadata").nullable().instant();
                    table.integer("shape").nullable().instant();
                })
                .await?;
            tx.schema()
                .alter("sourcery_checkpoints", |table| {
                    table.integer("revision").nullable().instant();
                    table.integer("failed_revision").nullable().instant();
                })
                .await
        }
    };
}

/// Defines a migration's `migrate` function that creates the tables of the reactors, of the
/// reactions, and of the snapshots.
///
/// Put the macro alone in a migration file of the application, beside the ones of
/// [`create_tables!`](crate::create_tables) and [`add_event_details!`](crate::add_event_details),
/// with a later date in its name. A new application runs the three migrations, in three files. An
/// application that has the other two adds this one:
///
/// ```no_run
/// // database/migrations/2026_12_25_000000_add_sourcery_reactions_and_snapshots.rs
/// redhaven_sourcery::add_reactions_and_snapshots!();
/// ```
///
/// Run the migration before the new version of the program starts. Sourcery 0.2 works with the
/// tables too. The migration changes no table that is there.
///
/// A reactor runs once for each event, outside the transaction. `sourcery_reactors` holds one row
/// for each reactor of the program, for all tenants. So it has no `tenant_id`, and the delete of a
/// tenant keeps its rows:
///
/// | Column | Holds |
/// | --- | --- |
/// | `reactor` | The reactor's stored name, of 128 characters at most |
/// | `started_at` | When the reactor started: it handles the events appended from then on |
///
/// Its primary key is `reactor`. `sourcery_reactions` holds one row for each reaction that is due
/// and not done. A reaction is one reactor's work for one event:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the event's tenant |
/// | `reactor` | The reactor's stored name |
/// | `event_id` | The event's ID |
/// | `position` | The event's position: its place in its tenant's order |
/// | `queue_at` | When the poller puts a job for the reaction on the queue, in milliseconds since 1970 by the database's clock. None when the last try failed |
/// | `claimed_until` | Until when a job has the reaction, in milliseconds since 1970 by the database's clock, or none when no job took it |
///
/// Its primary key is `tenant_id`, `reactor`, and `event_id`. The index
/// `sourcery_reactions_queue_at` on `queue_at`, `tenant_id`, `reactor`, and `event_id` lists the
/// reactions of all tenants by `queue_at`.
///
/// `sourcery_snapshots` holds the saved state of a long stream:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the stream's tenant |
/// | `aggregate` | The aggregate's stored name, of 128 characters at most |
/// | `stream_id` | The stream's ID, of 255 characters at most |
/// | `version` | The version of the last event in the state |
/// | `build` | The build of the program that saved the state, of 64 characters at most |
/// | `state` | The state, as the text of the JSON that the program wrote. No database changes it. Empty after an erasure of a person of the stream |
///
/// Its primary key is `tenant_id`, `aggregate`, and `stream_id`. The [crate docs](crate#snapshots)
/// say when Sourcery saves a state.
///
/// Each `tenant_id` has 63 characters at most, and is empty for no tenant. Each text column
/// compares each character exactly. Sourcery names `sourcery_reactions` and `sourcery_snapshots`
/// to the tenancy package, which deletes the rows of a tenant that it deletes.
#[macro_export]
macro_rules! add_reactions_and_snapshots {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            let exact = match tx.driver() {
                ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
                ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
                _ => ::core::option::Option::None,
            };
            let exactly = |column: &mut ::laravel::db::schema::ColumnDefinition| {
                if let ::core::option::Option::Some(collation) = exact {
                    column.collation(collation);
                }
            };
            tx.schema()
                .create("sourcery_reactors", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("reactor").length(128));
                    table.timestamp("started_at");

                    table.primary(["reactor"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_reactions", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    exactly(table.string("reactor").length(128));
                    table.uuid("event_id");
                    table.big_integer("position");
                    table.big_integer("queue_at").nullable();
                    table.big_integer("claimed_until").nullable();

                    table.primary(["tenant_id", "reactor", "event_id"]);
                    table
                        .index(["queue_at", "tenant_id", "reactor", "event_id"])
                        .name("sourcery_reactions_queue_at");
                })
                .await?;
            tx.schema()
                .create("sourcery_snapshots", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    exactly(table.string("aggregate").length(128));
                    exactly(table.string("stream_id").length(255));
                    table.big_integer("version");
                    exactly(table.string("build").length(64));
                    exactly(table.long_text("state"));

                    table.primary(["tenant_id", "aggregate", "stream_id"]);
                })
                .await
        }
    };
}

/// Defines a migration's `migrate` function that creates the tables of the personal values.
///
/// An application needs it before its first [`Personal`](crate::Personal). Put the macro alone in a
/// migration file of the application, beside the ones of [`create_tables!`](crate::create_tables),
/// [`add_event_details!`](crate::add_event_details) and
/// [`add_reactions_and_snapshots!`](crate::add_reactions_and_snapshots), with a later date in its
/// name:
///
/// ```no_run
/// // database/migrations/2026_12_26_000000_add_sourcery_personal_values.rs
/// redhaven_sourcery::add_personal_values!();
/// ```
///
/// An application without a `Personal` works without the tables. With one,
/// an append and a read of its event return [`Error::NotMigrated`](crate::Error::NotMigrated)
/// until the migration ran. The migration changes no table that is there.
///
/// `sourcery_people` holds one row for each person who had a personal value, or was erased:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the tenant |
/// | `person` | The person's ID, of 128 characters at most |
/// | `erased_at` | When the person was erased, or none. Sourcery stores no value of a person with a time |
///
/// Its primary key is `tenant_id` and `person`. `sourcery_personal_values` holds one row for each
/// person in each event:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the event's tenant |
/// | `person` | The person's ID |
/// | `event_id` | The event's ID |
/// | `data` | The person's values of the event, as the text of a JSON array. No database changes it |
///
/// Its primary key is `tenant_id`, `person`, and `event_id`. The index
/// `sourcery_personal_values_event` on `tenant_id` and `event_id` finds the values of an event.
///
/// Each `tenant_id` has 63 characters at most, and is empty for no tenant. Each text column
/// compares each character exactly. Sourcery names both tables to the tenancy package, which
/// deletes the rows of a tenant that it deletes.
#[macro_export]
macro_rules! add_personal_values {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            let exact = match tx.driver() {
                ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
                ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
                _ => ::core::option::Option::None,
            };
            let exactly = |column: &mut ::laravel::db::schema::ColumnDefinition| {
                if let ::core::option::Option::Some(collation) = exact {
                    column.collation(collation);
                }
            };
            tx.schema()
                .create("sourcery_people", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    exactly(table.string("person").length(128));
                    table.timestamp("erased_at").nullable();

                    table.primary(["tenant_id", "person"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_personal_values", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    exactly(table.string("person").length(128));
                    table.uuid("event_id");
                    exactly(table.long_text("data"));

                    table.primary(["tenant_id", "person", "event_id"]);
                    table
                        .index(["tenant_id", "event_id"])
                        .name("sourcery_personal_values_event");
                })
                .await
        }
    };
}

/// Defines a migration's `migrate` function that creates the tables of the synchronous projectors.
///
/// An application needs it before its first [`sync`](crate#synchronous-projectors) projector. Put
/// the macro alone in a migration file of the application, beside the ones of
/// [`create_tables!`](crate::create_tables), [`add_event_details!`](crate::add_event_details) and
/// [`add_reactions_and_snapshots!`](crate::add_reactions_and_snapshots), with a later date in its
/// name:
///
/// ```no_run
/// // database/migrations/2026_12_27_000000_add_sourcery_sync_projectors.rs
/// redhaven_sourcery::add_sync_projectors!();
/// ```
///
/// An application without a `sync` projector works without the tables. With one, an append returns
/// [`Error::NotMigrated`](crate::Error::NotMigrated) until the migration ran. The migration changes
/// no table that is there.
///
/// `sourcery_projected` holds a mark for each event that an append projected, until the background
/// passes the event. The background handles each event without a mark:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the event's tenant |
/// | `projector` | The projector's stored name, of 128 characters at most |
/// | `event_id` | The event's ID |
///
/// Its primary key is the three columns. `sourcery_gates` holds the gate of each tenant. An append
/// that projects shares it, and the clearing of a projector's tables has it alone:
///
/// | Column | Holds |
/// | --- | --- |
/// | `tenant_id` | The ID of the tenant |
/// | `cleared` | How many times a projector was cleared for the tenant, or became ready for `sync` |
///
/// Its primary key is `tenant_id`.
///
/// Each `tenant_id` has 63 characters at most, and is empty for no tenant. Each text column
/// compares each character exactly. Sourcery names both tables to the tenancy package, which
/// deletes the rows of a tenant that it deletes.
#[macro_export]
macro_rules! add_sync_projectors {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            let exact = match tx.driver() {
                ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
                ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
                _ => ::core::option::Option::None,
            };
            let exactly = |column: &mut ::laravel::db::schema::ColumnDefinition| {
                if let ::core::option::Option::Some(collation) = exact {
                    column.collation(collation);
                }
            };
            tx.schema()
                .create("sourcery_projected", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    exactly(table.string("projector").length(128));
                    table.uuid("event_id");

                    table.primary(["tenant_id", "projector", "event_id"]);
                })
                .await?;
            tx.schema()
                .create("sourcery_gates", |table| {
                    table.charset("utf8mb4");
                    exactly(table.string("tenant_id").length(63));
                    table.big_integer("cleared");

                    table.primary(["tenant_id"]);
                })
                .await
        }
    };
}

/// The stream of the aggregate `A` whose ID is `id`, as in `stream::<Order>(id)`.
///
/// The ID is the text of `id`'s `Display`, so a string, a `laravel::str::Uuid`, a
/// `laravel::str::Ulid`, or an integer names a stream. It has 1 to 255 characters.
///
/// The stream holds no connection. Each read runs on the default connection at the time of the
/// call, so `laravel::db::using_connection` chooses the database. An append runs only on the
/// application's default connection: elsewhere it returns [`Error::OtherConnection`], as the
/// [crate docs](crate#tenants) say.
///
/// The stream holds no tenant either. Each read and each append finds the stream's tenant at the
/// time of the call, as the [crate docs](crate#tenants) say.
///
/// ```no_run
/// # use redhaven_sourcery::{Aggregate, Event, EventSet};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Event, Serialize, Deserialize)]
/// # #[event(name = "order.shipped")]
/// # struct OrderShipped;
/// # #[derive(EventSet)]
/// # enum OrderEvent { Shipped(OrderShipped) }
/// # #[derive(Default)]
/// # struct Order { shipped: bool }
/// # impl Aggregate for Order {
/// #     const NAME: &'static str = "order";
/// #     type Event = OrderEvent;
/// #     fn apply(&mut self, _: &OrderEvent) { self.shipped = true; }
/// # }
/// # impl Order {
/// #     fn ship(&self) -> laravel::Result<Vec<OrderEvent>> { Ok(vec![OrderShipped.into()]) }
/// # }
/// # async fn ship(id: laravel::str::Uuid) -> laravel::Result<()> {
/// redhaven_sourcery::stream::<Order>(id).execute(|order| order.ship()).await?;
///
/// let order: Order = redhaven_sourcery::stream::<Order>(id).state().await?;
/// assert!(order.shipped);
/// # Ok(())
/// # }
/// ```
pub fn stream<A: Aggregate>(id: impl Display) -> Stream<A> {
    let () = Named::<A>::CHECKED;
    Stream {
        id: id.to_string(),
        aggregate: PhantomData,
    }
}

/// The ordered events of one aggregate, from [`stream`].
pub struct Stream<A> {
    id: String,
    aggregate: PhantomData<fn() -> A>,
}

/// What [`Stream::execute`] did. It holds nothing yet. A later release adds to it.
#[derive(Debug)]
#[non_exhaustive]
pub struct Executed {}

/// What [`Stream::import`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "an import leaves a stream that has events already as it is, and only this says so"]
pub enum Imported {
    /// The stream has the events now.
    Done,
    /// The stream had events already, and the import changed nothing.
    StreamExists,
}

/// An event of a stream's history, from [`Stream::history`] and [`Stream::history_before`].
///
/// It has no position. The newest events have none yet: a step gives it to them after the append.
///
/// Its `Debug` shows the metadata, and of a [`Personal`](crate::Personal) in it only the person.
#[derive(Debug)]
#[non_exhaustive]
pub struct PastEvent<E> {
    /// The event's ID: a UUID of version 7.
    pub id: Uuid,
    /// The event's version: its place in its stream, from 1.
    pub version: i64,
    /// When the event was appended, from `laravel::now()` on the application's server. A later
    /// version can have an earlier time, as when the clocks of two servers differ. For an imported
    /// event, it is the time that [`import`](Stream::import) got.
    pub appended_at: Timestamp,
    /// When [`import`](Stream::import) brought the event in. `None` for an event that
    /// [`execute`](Stream::execute) appended.
    pub imported_at: Option<Timestamp>,
    /// The event, as today's struct. Or why this program can't read it: [`Error::UnknownEvent`],
    /// [`Error::NewerShape`], or [`Error::InvalidPayload`]. The text of the last one can quote a
    /// value of the payload, also a personal one.
    pub event: Result<E, Error>,
    metadata: Metadata,
}

impl<E> PastEvent<E> {
    /// The value that the application added with [`metadata::add`](crate::metadata::add) before
    /// it appended the event. Sourcery adds the value `correlation_id`.
    ///
    /// It gives what [`Recorded::metadata`](crate::Recorded::metadata) gives: `None` when the event
    /// carries no value of `key`, or when the value doesn't deserialize as a `T`. It works for an
    /// event that this program can't read too.
    ///
    /// ```no_run
    /// # fn example<E>(past: &redhaven_sourcery::PastEvent<E>) {
    /// let user: Option<i64> = past.metadata("user_id");
    /// # }
    /// ```
    #[must_use]
    pub fn metadata<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.metadata.get(key)
    }
}

type PastRow = (
    Uuid,
    i64,
    Timestamp,
    Option<serde_json::Value>,
    String,
    serde_json::Value,
    Option<i32>,
);

struct Loaded<A> {
    state: A,
    version: i64,
    unsaved: Option<Unsaved>,
}

struct Row {
    version: i64,
    event: String,
    payload: serde_json::Value,
    shape: Option<i32>,
    id: Option<Uuid>,
}

impl db::FromRow for Row {
    fn from_row(row: &db::Row) -> laravel::Result<Self> {
        Ok(Self {
            version: row.try_get(0)?,
            event: row.try_get(1)?,
            payload: row.try_get(2)?,
            shape: row.try_get(3)?,
            id: (row.len() > 4).then(|| row.try_get(4)).transpose()?,
        })
    }
}

impl<A: Aggregate> Stream<A> {
    /// The state of the aggregate: its stream's events, folded with [`fold`](crate::fold). A stream
    /// without events gives the default state.
    ///
    /// It reads from the connection's writer, never from a read replica.
    ///
    /// With [`Aggregate::SNAPSHOTS`], it starts from the snapshot of the stream, and can save one, as
    /// the [crate docs](crate#snapshots) say.
    ///
    /// # Errors
    ///
    /// [`Error::NoProvider`], [`Error::InvalidName`], [`Error::InvalidId`], an error of the tenant,
    /// such as [`Error::Outside`] or [`Error::OtherConnection`], [`Error::UnknownEvent`],
    /// [`Error::NewerShape`], [`Error::InvalidPayload`], [`Error::NotMigrated`], or the database's
    /// error.
    pub async fn state(&self) -> laravel::Result<A> {
        let tenant = self.check()?;
        let build = snapshot::build::<A>().await?;
        let loaded = self.load(&tenant, build.as_deref()).await?;
        if let Some(unsaved) = loaded.unsaved {
            unsaved.save().await;
        }
        Ok(loaded.state)
    }

    /// Runs `command` on the state of the aggregate, and appends the events that it returns, at the
    /// next versions of the stream. A command that returns no events appends nothing.
    ///
    /// The read, the command, and the append run in one transaction, and the read uses the
    /// connection's writer. Two writers of one stream can't both append the same version: the
    /// second gets a conflict. Each tenant has streams of its own, so two tenants never conflict.
    ///
    /// Outside a transaction, `execute` owns its transaction. On a conflict, it rolls back, reads
    /// the stream again, and runs the command again, 3 times in all, and then returns
    /// [`Error::Conflict`]. It does the same when the database cancels the transaction for a
    /// deadlock or a serialization failure. So the command may run more than once: it decides from
    /// the state alone, and writes nothing. After the commit, the command never runs again.
    ///
    /// A writer whose append meets another writer's open append of the same version waits for it,
    /// and conflicts when it commits. On MariaDB with `innodb_snapshot_isolation`, which is on from
    /// 11.6.2, the database doesn't wait, and the append conflicts at once. So `execute` waits a
    /// short time before it tries again: 4 to 8 milliseconds, and then 8 to 16. It holds no
    /// connection and no lock while it waits.
    /// On SQLite, a transaction takes the database's file at its start, so writers wait for each
    /// other and never conflict. A writer that waits longer than the connection's busy timeout
    /// gets the database's busy error.
    ///
    /// Inside a transaction, `execute` joins it, runs the command once, and returns
    /// [`Error::Conflict`] at once. Roll the transaction back, and run it again from its start. The
    /// append runs in a savepoint, so the transaction is still usable when the error comes back. On
    /// MariaDB with `innodb_snapshot_isolation`, MariaDB has rolled the whole transaction back
    /// instead. A deadlock or a serialization failure comes back as the database's own error.
    /// Events appended in a transaction that rolls back are gone, and no other connection sees
    /// them before the commit.
    ///
    /// With [`Aggregate::SNAPSHOTS`], the read starts from the snapshot of the stream. After the
    /// commit, `execute` can save the state that the command got, as the
    /// [crate docs](crate#snapshots) say.
    ///
    /// Each [synchronous projector](crate#synchronous-projectors) runs on the events in the same
    /// transaction. When its handler fails, `execute` appends nothing, and returns the handler's
    /// error, with the names of the projector and the event.
    ///
    /// Each event carries the values of [`metadata::add`](crate::metadata::add), as they are when it
    /// is appended.
    ///
    /// An append of a [`Personal`](crate::Personal) of an erased person appends nothing. The command
    /// can have copied the value from the state, so `execute` runs it again, as after a conflict,
    /// and then returns [`Error::PersonErased`]. Inside a transaction of the caller, it returns the
    /// error at once.
    ///
    /// The last statement of an append is the tenancy package's hold, through
    /// `redhaven-tenant-contract`. It lets the append commit while the tenant is there and no
    /// delete or create holds it. Then a delete of the tenant removes what commits. Else `execute`
    /// rolls back, or rolls back its savepoint inside a transaction of the caller, and returns
    /// [`Error::TenantUnreachable`] at once. In central work, and without a tenancy package, the
    /// hold sends no SQL. A hold that fails with a serialization failure or MariaDB's error 1020
    /// runs the append again, as such a failure of any of its statements does. Inside a transaction
    /// of the caller, `execute` returns that error, as the database's own error. On MariaDB, its
    /// message says that the server has rolled the caller's transaction back.
    ///
    /// # Errors
    ///
    /// The command's own error, or the error of a synchronous projector's handler, in a
    /// [`laravel::Error`] that keeps its type and its status. Else
    /// [`Error::ExecuteInSyncProjector`], [`Error::Conflict`], [`Error::TenantUnreachable`],
    /// [`Error::NoProvider`], [`Error::InvalidName`], [`Error::InvalidId`],
    /// an error of the tenant, such as [`Error::Outside`] or [`Error::OtherConnection`],
    /// [`Error::UnknownEvent`], [`Error::NewerShape`], [`Error::InvalidEvent`],
    /// [`Error::InvalidPayload`], [`Error::PersonErased`], [`Error::NotMigrated`], or the database's
    /// error.
    pub async fn execute<E>(
        &self,
        command: impl Fn(&A) -> Result<Vec<A::Event>, E>,
    ) -> laravel::Result<Executed>
    where
        E: Into<laravel::Error>,
    {
        self.append(command, None).await?;
        Ok(Executed {})
    }

    /// Appends the events of an older system as a new stream, each with the time at which it
    /// happened.
    ///
    /// ```no_run
    /// # use laravel::time::Timestamp;
    /// # use redhaven_sourcery::{Aggregate, Event, EventSet, Imported, stream};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Event, Serialize, Deserialize)]
    /// # #[event(name = "order.placed")]
    /// # struct OrderPlaced { total: u64 }
    /// # #[derive(Event, Serialize, Deserialize)]
    /// # #[event(name = "order.shipped")]
    /// # struct OrderShipped {}
    /// # #[derive(EventSet)]
    /// # enum OrderEvent { Placed(OrderPlaced), Shipped(OrderShipped) }
    /// # #[derive(Default)]
    /// # struct Order;
    /// # impl Aggregate for Order {
    /// #     const NAME: &'static str = "order";
    /// #     type Event = OrderEvent;
    /// #     fn apply(&mut self, _: &OrderEvent) {}
    /// # }
    /// # struct Old { id: i64, total: u64, placed_at: Timestamp, shipped_at: Timestamp }
    /// # async fn example(old: Old) -> laravel::Result<()> {
    /// let imported = stream::<Order>(old.id)
    ///     .import([
    ///         (old.placed_at, OrderPlaced { total: old.total }.into()),
    ///         (old.shipped_at, OrderShipped {}.into()),
    ///     ])
    ///     .await?;
    /// if imported == Imported::StreamExists {
    ///     println!("the order {} is there already", old.id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The time is the event's `appended_at`, in [`Recorded`](crate::Recorded::appended_at) and in
    /// [`PastEvent`]. Their `imported_at` is the time of the import.
    ///
    /// No reactor handles an imported event, and none does later. Each projector handles it.
    ///
    /// The import has all the events or none, in one transaction. A stream that has events already
    /// stays as it is: [`Imported::StreamExists`]. So an import of many streams that stopped can run
    /// again from its start.
    ///
    /// The rest is as in [`execute`](Self::execute): the metadata, the synchronous projectors, the
    /// conflicts, and a transaction of the caller.
    ///
    /// The [crate docs](crate#import-old-data) say how to import many streams.
    ///
    /// # Errors
    ///
    /// [`Error::ImportFromTheFuture`], and the errors of [`execute`](Self::execute), without those
    /// of a command.
    pub async fn import(
        &self,
        events: impl IntoIterator<Item = (Timestamp, A::Event)>,
    ) -> laravel::Result<Imported> {
        let events: Vec<_> = events.into_iter().collect();
        let now = laravel::now().timestamp();
        if let Some((version, (at, _))) = (1..).zip(&events).find(|(_, (at, _))| *at > now) {
            return Err(Error::ImportFromTheFuture {
                aggregate: A::NAME,
                id: self.id.clone(),
                version,
                appended_at: *at,
            }
            .into());
        }
        let command = |_: &A| Ok::<_, laravel::Error>(Vec::new());
        let appended = self.append(command, Some(&events)).await?;
        Ok(if appended || events.is_empty() {
            Imported::Done
        } else {
            Imported::StreamExists
        })
    }

    async fn append<E>(
        &self,
        command: impl Fn(&A) -> Result<Vec<A::Event>, E>,
        import: Option<&[(Timestamp, A::Event)]>,
    ) -> laravel::Result<bool>
    where
        E: Into<laravel::Error>,
    {
        let tenant = self.check()?;
        if let Some(projector) = projector::synchronous_handler() {
            return Err(Error::ExecuteInSyncProjector { projector }.into());
        }
        if let Some((found, expected)) = queue::other_connection()? {
            return Err(Error::OtherConnection {
                tenant: tenant.as_str().to_owned(),
                found,
                expected,
                own_database: false,
            }
            .into());
        }
        lease::watch().await;
        let build = snapshot::build::<A>().await?;
        let owned = !db::in_transaction()?;
        let mut attempt = 1;
        loop {
            let added = AtomicBool::new(false);
            let handling = AtomicBool::new(false);
            let mut hold = Hold::default();
            let mut unsaved = None;
            let done = db::transaction(async |_| {
                let appended = self
                    .decide(
                        &command,
                        import,
                        &tenant,
                        build.as_deref(),
                        [&added, &handling],
                        &mut unsaved,
                    )
                    .await?;
                if appended {
                    hold.last(tenant.as_str(), Work::Stream(A::NAME), !owned)
                        .await?;
                }
                Ok(appended)
            })
            .await;
            match hold.after(done) {
                Err(error) if added.load(Relaxed) && db::is_unique_violation(&error) => {
                    return Err(error);
                }
                Err(error)
                    if handling.load(Relaxed)
                        && !(owned && attempt < ATTEMPTS)
                        && db::is_unique_violation(&error) =>
                {
                    return Err(error);
                }
                Err(error) if !owned && hold.conflict() => return Err(error),
                Err(error)
                    if owned
                        && attempt < ATTEMPTS
                        && (another_writer_won(&error) || refused_a_value(&error)) =>
                {
                    if still_open(&error) {
                        laravel::task::sleep(pause(attempt, random())).await;
                    }
                    attempt += 1;
                }
                Err(error) if (owned && another_writer_won(&error)) || appended_first(&error) => {
                    return Err(Error::Conflict {
                        aggregate: A::NAME,
                        id: self.id.clone(),
                    }
                    .into());
                }
                Ok(appended) => {
                    if let Some(unsaved) = unsaved {
                        unsaved.save().await;
                    }
                    return Ok(appended);
                }
                failed => return failed,
            }
        }
    }

    /// The newest events of the stream, at most `limit` of them, the newest first. A stream without
    /// events gives none.
    ///
    /// [`history_before`](Self::history_before) gives the page after it.
    ///
    /// It reads from the connection's writer, never from a read replica. Inside a transaction, it
    /// sees the events that the transaction appended. It reads no snapshot, and saves none.
    ///
    /// An event that this program can't read doesn't fail the page: its [`PastEvent::event`] is the
    /// error.
    ///
    /// It gives the stream of the tenant that the work runs in. It doesn't know who asks, so the
    /// route needs a permission check of its own.
    ///
    /// # Errors
    ///
    /// [`Error::BrokenStream`] when the page lacks an event: between two of its events, or before
    /// the last one of a page with fewer than `limit` events. Else [`Error::NoProvider`],
    /// [`Error::InvalidName`], [`Error::InvalidId`], an error of the tenant, such as
    /// [`Error::Outside`] or [`Error::OtherConnection`], [`Error::NotMigrated`], or the database's
    /// error.
    pub async fn history(&self, limit: u64) -> laravel::Result<Vec<PastEvent<A::Event>>> {
        self.history_before(i64::MAX, limit).await
    }

    /// The newest events of the stream before the version `before`, at most `limit` of them, the
    /// newest first. It is the page after one of [`history`](Self::history) whose last event has the
    /// version `before`.
    ///
    /// A version never changes. So no event comes twice, and none is left out, when a writer appends
    /// between two pages.
    ///
    /// When the stream has the event `before`, the page starts at `before - 1`, and an event that is
    /// missing there is [`Error::BrokenStream`] too. So a gap between two pages is an error, and an
    /// empty page is the end of the stream. When the stream has no event `before`, the page starts at
    /// the newest event below it. The rest is as in [`history`](Self::history).
    ///
    /// # Errors
    ///
    /// The errors of [`history`](Self::history).
    pub async fn history_before(
        &self,
        before: i64,
        limit: u64,
    ) -> laravel::Result<Vec<PastEvent<A::Event>>> {
        let tenant = self.check()?;
        let rows = db::table(EVENTS)
            .select([
                "id",
                "version",
                "appended_at",
                "metadata",
                "event",
                "payload",
                "shape",
            ])
            .filter(
                col(COLUMN).eq(tenant.as_str())
                    & col("aggregate").eq(A::NAME)
                    & col("stream_id").eq(self.id.as_str())
                    & col("version").le(before),
            )
            .order_by(col("version").desc())
            .limit(limit.saturating_add(1).min(i64::MAX.unsigned_abs()))
            .use_write_connection()
            .get()
            .await;
        let mut rows: Vec<PastRow> = order::migrated(rows)?;
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let first = rows.first().map(|(_, version, ..)| *version);
        let newest = if first == Some(before) {
            rows.remove(0);
            before - 1
        } else {
            first.unwrap_or(0)
        };
        rows.truncate(limit);
        let mut found = rows.iter().map(|(_, version, ..)| *version);
        let missing = (1..=newest)
            .rev()
            .take(limit)
            .find(|version| found.next() != Some(*version));
        if let Some(version) = missing {
            return Err(self.broken(version).into());
        }
        for rows in rows.chunks_mut(EVENTS_OF_ONE_READ_OF_VALUES) {
            let ids: Vec<Uuid> = rows.iter().map(|(id, ..)| *id).collect();
            let json = rows
                .iter_mut()
                .flat_map(|(_, version, _, metadata, _, payload, _)| {
                    let both = [Some(payload), metadata.as_mut()];
                    both.into_iter().flatten().map(|json| (*version, json))
                });
            let of = |column: &str| format!("{EVENTS}.{column}");
            let same_events = db::table(EVENTS)
                .filter(col(of(COLUMN)).eq(tenant.as_str()) & col(of("id")).is_in(ids));
            let columns = [EVENTS, "version", "id"];
            order::migrated(marker::put_back(json.collect(), same_events, columns).await)?;
        }
        let past = rows.into_iter().map(
            |(id, version, appended_at, metadata, event, payload, shape)| {
                let metadata = Metadata(metadata);
                PastEvent {
                    id,
                    version,
                    appended_at,
                    imported_at: metadata.imported_at(),
                    event: read::<A>(event, shape, payload),
                    metadata,
                }
            },
        );
        Ok(past.collect())
    }

    fn broken(&self, version: i64) -> Error {
        Error::BrokenStream {
            aggregate: A::NAME,
            id: self.id.clone(),
            version,
        }
    }

    fn check(&self) -> Result<Tenant, Error> {
        if !queue::provided() {
            return Err(Error::NoProvider);
        }
        let name = A::NAME.chars().count();
        if !(1..=LONGEST_NAME).contains(&name) {
            return Err(Error::InvalidName { name: A::NAME });
        }
        let length = self.id.chars().count();
        if !(1..=LONGEST_ID).contains(&length) {
            return Err(Error::InvalidId {
                aggregate: A::NAME,
                length,
            });
        }
        Tenant::of::<A>()
    }

    async fn load(&self, tenant: &Tenant, build: Option<&str>) -> laravel::Result<Loaded<A>> {
        let found = match build {
            Some(build) => snapshot::find::<A>(tenant.as_str(), &self.id, build).await?,
            None => Found::default(),
        };
        let rows = db::table(EVENTS)
            .select(["version", "event", "payload", "shape"])
            .when(build.is_some(), |query| query.add_select(["id"]))
            .filter(
                col(COLUMN).eq(tenant.as_str())
                    & col("aggregate").eq(A::NAME)
                    & col("stream_id").eq(self.id.as_str()),
            )
            .when(found.version > 0, |query| {
                query.filter(col("version").gt(found.version))
            })
            .order_by("version")
            .use_write_connection()
            .get()
            .await;
        let mut rows: Vec<Row> = order::migrated(rows)?;
        let json = rows.iter_mut().map(|row| (row.version, &mut row.payload));
        let of = |column: &str| format!("{EVENTS}.{column}");
        let same_events = db::table(EVENTS).filter(
            col(of(COLUMN)).eq(tenant.as_str())
                & col(of("aggregate")).eq(A::NAME)
                & col(of("stream_id")).eq(self.id.as_str())
                & col(of("version")).gt(found.version),
        );
        let columns = [EVENTS, "version", "id"];
        order::migrated(marker::put_back(json.collect(), same_events, columns).await)?;
        let version = rows.last().map_or(found.version, |row| row.version);
        let last = rows.last().and_then(|row| row.id);
        let mut events = Vec::with_capacity(rows.len());
        for (expected, row) in (found.version + 1..).zip(rows) {
            let Row {
                version,
                event,
                payload,
                shape,
                ..
            } = row;
            if version != expected {
                return Err(self.broken(expected).into());
            }
            events.push(read::<A>(event, shape, payload)?);
        }

        let mut state = found.state;
        for event in &events {
            state.apply(event);
        }
        let unsaved = build.zip(last).and_then(|(build, event)| {
            Some(Unsaved {
                tenant: tenant.as_str().to_owned(),
                aggregate: A::NAME,
                stream_id: self.id.clone(),
                version,
                event,
                build: build.to_owned(),
                state: snapshot::json(&state, events.len())?,
                replaces: found.saved,
            })
        });

        Ok(Loaded {
            state,
            version,
            unsaved,
        })
    }

    async fn exists(&self, tenant: &Tenant) -> laravel::Result<bool> {
        let events = db::table(EVENTS).filter(
            col(COLUMN).eq(tenant.as_str())
                & col("aggregate").eq(A::NAME)
                & col("stream_id").eq(self.id.as_str()),
        );
        order::migrated(events.use_write_connection().exists().await)
    }

    async fn decide<E>(
        &self,
        command: &impl Fn(&A) -> Result<Vec<A::Event>, E>,
        import: Option<&[(Timestamp, A::Event)]>,
        tenant: &Tenant,
        build: Option<&str>,
        [added, handling]: [&AtomicBool; 2],
        unsaved: &mut Option<Unsaved>,
    ) -> laravel::Result<bool>
    where
        E: Into<laravel::Error>,
    {
        let decided;
        let (version, events): (i64, Vec<(Timestamp, &A::Event)>) = if let Some(import) = import {
            if self.exists(tenant).await? {
                return Ok(false);
            }
            (0, import.iter().map(|(at, event)| (*at, event)).collect())
        } else {
            let loaded = self.load(tenant, build).await?;
            *unsaved = loaded.unsaved;
            decided = command(&loaded.state).map_err(Into::into)?;
            let now = laravel::now().timestamp();
            let events = decided.iter().map(|event| (now, event));
            (loaded.version, events.collect())
        };
        if events.is_empty() {
            return Ok(false);
        }
        let mut metadata = if import.is_some() {
            metadata::of_an_import()
        } else {
            metadata::of_an_append()
        };
        let mut of_metadata = Values::new();
        marker::take_out(&mut metadata, &mut of_metadata);
        let mut of_events = vec![of_metadata.clone(); events.len()];
        let mut payloads = Vec::with_capacity(events.len());
        for ((_, event), values) in events.iter().zip(&mut of_events) {
            let payload = marker::json(|| event.payload());
            let mut payload = payload.map_err(|source| Error::InvalidEvent {
                aggregate: A::NAME,
                event: event.name(),
                source,
            })?;
            marker::take_out(&mut payload, values);
            payloads.push(payload);
        }
        let admitted =
            marker::admit(tenant.as_str(), &mut metadata, &of_metadata, &mut of_events).await;
        order::migrated(admitted)?;
        let synchronous = projector::synchronous()?;
        let mut appended = Vec::new();
        let mut rows = Vec::with_capacity(events.len());
        let mut ids = Vec::with_capacity(events.len());
        let versions = version + 1..;
        let written = payloads.into_iter().zip(&of_events);
        for ((version, (appended_at, event)), (payload, values)) in
            versions.zip(events).zip(written)
        {
            let id = laravel::str::uuid7();
            ids.push(id);
            if !synchronous.is_empty() {
                let (mut payload, mut metadata) = (payload.clone(), metadata.clone());
                marker::put_in(&mut payload, values);
                marker::put_in(&mut metadata, values);
                appended.push(Ordered {
                    position: 0,
                    id,
                    aggregate: A::NAME.to_owned(),
                    stream_id: self.id.clone(),
                    version,
                    event: event.name().to_owned(),
                    payload,
                    metadata: Some(metadata),
                    shape: Some(event.shape()),
                    appended_at,
                });
            }
            rows.push(values! {
                id: id,
                tenant_id: tenant.as_str(),
                aggregate: A::NAME,
                stream_id: self.id.as_str(),
                version: version,
                event: event.name(),
                payload: payload,
                metadata: metadata.clone(),
                shape: event.shape(),
                appended_at: appended_at,
            });
        }
        db::table(EVENTS).insert(rows).await?;
        let values = ids.iter().copied().zip(of_events);
        order::migrated(marker::add(tenant.as_str(), values).await)?;
        added.store(true, Relaxed);
        order::add(tenant, &ids).await?;
        added.store(false, Relaxed);
        queue::signal(tenant.as_str()).await?;
        projector::project(tenant.as_str(), synchronous, appended, handling).await?;

        Ok(true)
    }
}

fn read<A: Aggregate>(
    event: String,
    shape: Option<i32>,
    payload: serde_json::Value,
) -> Result<A::Event, Error> {
    let shape = event::stored_shape(shape);
    match A::Event::from_stored(&event, shape, payload) {
        Some(read) => read.map_err(|source| Error::InvalidPayload {
            aggregate: A::NAME,
            event,
            shape,
            source,
        }),
        None if A::Event::NAMES.contains(&event.as_str()) => Err(Error::NewerShape {
            aggregate: A::NAME.to_owned(),
            event,
            shape,
        }),
        None => Err(Error::UnknownEvent {
            aggregate: A::NAME,
            event,
        }),
    }
}

fn another_writer_won(error: &laravel::Error) -> bool {
    appended_first(error)
        || server_error(error).is_some_and(|server| {
            matches!(
                server.kind,
                ErrorKind::Deadlock | ErrorKind::SerializationFailure
            )
        })
}

fn refused_a_value(error: &laravel::Error) -> bool {
    matches!(error.downcast_ref(), Some(Error::PersonErased { .. }))
}

fn appended_first(error: &laravel::Error) -> bool {
    db::is_unique_violation(error) || still_open(error)
}

fn pause(attempt: u32, random: u16) -> Duration {
    let least = PAUSE_MICROSECONDS * u64::from(attempt);
    Duration::from_micros(least) + Duration::from_micros(u64::from(random) % least)
}

fn random() -> u16 {
    let [.., low, high] = laravel::str::uuid().into_bytes();
    u16::from_le_bytes([low, high])
}

fn server_error(error: &laravel::Error) -> Option<&db::ServerError> {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_pause_is_longer_than_the_last_with_a_random_part() {
        let us = Duration::from_micros;
        assert_eq!(pause(1, 0), us(4_000));
        assert_eq!(pause(2, 0), us(8_000));
        assert_eq!(pause(1, 2_000), us(6_000));
        assert_eq!(pause(2, 4_000), us(12_000));
        assert_eq!(pause(1, 3_999), us(7_999));
        assert_eq!(pause(2, 7_999), us(15_999));
        assert_eq!(pause(1, u16::MAX), us(5_535));
        assert_eq!(pause(2, u16::MAX), us(9_535));
    }

    #[test]
    fn the_random_part_differs_from_one_pause_to_the_next() {
        let randoms: std::collections::BTreeSet<u16> = (0..20).map(|_| random()).collect();
        assert!(randoms.len() > 15, "{randoms:?}");
    }
}
