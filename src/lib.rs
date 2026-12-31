//! Event sourcing for Laravel for Rust.
//!
//! An [`Event`] is a fact that happened: a struct with a stable stored name. A stream is the
//! ordered events of one aggregate. An [`Aggregate`] is state that Sourcery builds from one
//! stream, plus the commands that decide new events. Its events are an enum that derives
//! [`EventSet`].
//!
//! A command is a method of the aggregate. It reads the state, and returns new events or an
//! error. It writes nothing. [`fold`] builds the state from events, and [`testing`] tests the
//! commands.
//!
//! Stored events never change, and the struct of an event can. Sourcery converts an old event to
//! today's struct each time it reads it. [`Event`] says how a struct changes. One thing changes a
//! stored event: the `redact` that you write for the [erasure of a person](#erase-a-person).
//!
//! The database keeps each stream, in the table `sourcery_events`. Migrations of the application
//! create Sourcery's tables, on the database that they run on. `laravel sourcery:install` writes
//! each one that the application lacks to `database/migrations`: [`create_tables!`],
//! [`add_event_details!`], [`add_reactions_and_snapshots!`], [`add_personal_values!`] for
//! [personal data](#personal-data), and [`add_sync_projectors!`] for
//! [synchronous projectors](#synchronous-projectors). Run it again after an update of Sourcery.
//!
//! Add [`SourceryServiceProvider`] to the application's providers. Its own migration creates the
//! tables of the poller, and it runs the step, the projectors, and the reactors in the background.
//! [`stream`] names a stream. Its [`state`](Stream::state) reads the events, and
//! [`execute`](Stream::execute) runs a command and appends its events:
//!
//! ```no_run
//! # use redhaven_sourcery::{Aggregate, EventSet};
//! # #[derive(EventSet)]
//! # enum OrderEvent {}
//! # #[derive(Default)]
//! # struct Order;
//! # impl Aggregate for Order {
//! #     const NAME: &'static str = "order";
//! #     type Event = OrderEvent;
//! #     fn apply(&mut self, _: &OrderEvent) {}
//! # }
//! # impl Order {
//! #     fn ship(&self) -> laravel::Result<Vec<OrderEvent>> { Ok(Vec::new()) }
//! # }
//! # async fn ship(id: laravel::str::Uuid) -> laravel::Result<()> {
//! redhaven_sourcery::stream::<Order>(id).execute(|order| order.ship()).await?;
//! let order: Order = redhaven_sourcery::stream::<Order>(id).state().await?;
//! # Ok(())
//! # }
//! ```
//!
//! Each event carries [`metadata`], such as who acts: the application says it once, with
//! [`metadata::add`], and a projector or a reactor reads it with [`Recorded::metadata`]. The
//! [history](#history) of a stream gives it with [`PastEvent::metadata`].
//!
//! Sourcery uses the database driver that the application's `laravel-rust` selects.
//!
//! A whole aggregate, with one command and its tests:
//!
//! ```
//! use redhaven_sourcery::testing::given;
//! use redhaven_sourcery::{Aggregate, Event, EventSet, fold};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
//! #[event(name = "order.placed")]
//! struct OrderPlaced {
//!     total: u64,
//! }
//!
//! #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
//! #[event(name = "order.shipped")]
//! struct OrderShipped;
//!
//! #[derive(EventSet, Debug, PartialEq)]
//! enum OrderEvent {
//!     Placed(OrderPlaced),
//!     Shipped(OrderShipped),
//! }
//!
//! #[derive(Default)]
//! struct Order {
//!     total: u64,
//!     shipped: bool,
//! }
//!
//! impl Aggregate for Order {
//!     const NAME: &'static str = "order";
//!     type Event = OrderEvent;
//!
//!     fn apply(&mut self, event: &OrderEvent) {
//!         match event {
//!             OrderEvent::Placed(placed) => self.total = placed.total,
//!             OrderEvent::Shipped(_) => self.shipped = true,
//!         }
//!     }
//! }
//!
//! #[derive(Debug, PartialEq)]
//! enum OrderError {
//!     NotPlaced,
//!     AlreadyShipped,
//! }
//!
//! impl Order {
//!     fn ship(&self) -> Result<Vec<OrderEvent>, OrderError> {
//!         if self.total == 0 {
//!             return Err(OrderError::NotPlaced);
//!         }
//!         if self.shipped {
//!             return Err(OrderError::AlreadyShipped);
//!         }
//!         Ok(vec![OrderShipped.into()])
//!     }
//! }
//!
//! let order: Order = fold(&[OrderPlaced { total: 2500 }.into()]);
//! assert_eq!(order.total, 2500);
//!
//! given::<Order>([OrderPlaced { total: 2500 }.into()])
//!     .when(|order| order.ship())
//!     .then([OrderShipped.into()]);
//!
//! given::<Order>([OrderPlaced { total: 2500 }.into(), OrderShipped.into()])
//!     .when(|order| order.ship())
//!     .then_error(OrderError::AlreadyShipped);
//!
//! given::<Order>([])
//!     .when(|order| order.ship())
//!     .then_error(OrderError::NotPlaced);
//! ```
//!
//! # Commands that write code
//!
//! `laravel make:aggregate Order` writes `src/aggregates/order.rs`: an aggregate with one event, one
//! command, and one test. `laravel make:projector OrderSummary Order` writes
//! `src/projectors/order_summary.rs`, and `laravel make:reactor OrderMail Order` writes
//! `src/reactors/order_mail.rs`. The second name is the aggregate whose events the handler takes.
//!
//! Each command adds the module to `mod.rs` of the folder, and the folder to `src/lib.rs`, when
//! they lack it. It changes no other file, and it never writes over a file.
//!
//! The body of a new handler is a `todo!()`, which fails at each event. So no event counts as
//! handled before you write the body. After 10 attempts, `laravel sourcery:restart` runs the finished
//! projector again, and `laravel queue:retry` the finished reactor.
//!
//! `laravel sourcery:list` lists each projector and each reactor of the program, with its events and
//! its place in the code. With `--json`, it prints them as JSON.
//!
//! # The order
//!
//! Each tenant's events also have one order, across its streams: each event gets a position, its
//! place in the tenant's order, from 1, with no gap. Within a stream, the positions follow the
//! versions. An application with no tenancy package has one order, of no tenant.
//!
//! An append gives its events no position. In its transaction, it adds a row for each event to
//! `sourcery_unpositioned`, and the database gives each row a higher `id` than each row before
//! it. A step that runs later gives the events their positions, in the order of those rows: so a
//! transaction that commits late gets later positions, and no event is ever skipped. One step at
//! a time runs for each tenant. Each round of a step locks the tenant's head, the row of
//! `sourcery_heads`, and then the committed rows that it moves, by their keys. It skips the lock of
//! a row that another transaction holds: then the round changes nothing, and the step ends as
//! busy. A round that the database ends in a deadlock changes nothing, and the step ends as busy
//! too.
//!
//! On PostgreSQL, no append waits for a step, and a step waits for no append. MySQL and MariaDB
//! lock gaps between the keys of an index at REPEATABLE READ, their default:
//!
//! - The lock of a row at the end of a page of an index locks the gap after it too. An append
//!   whose key falls in that gap waits until the round ends, and no longer.
//! - The delete of a tenant locks the gaps at both edges of the tenant's rows in each index. An
//!   append or a step of another tenant whose new key falls in such a gap waits until the delete
//!   ends.
//! - When the plan of the delete reads the whole of `sourcery_unpositioned`, as when the tenant
//!   holds most of its rows, each append waits until the delete ends. Each step of another tenant
//!   ends as busy.
//! - A tenancy package that deletes a tenant at READ COMMITTED makes no other tenant wait.
//!
//! A row whose event is gone gets no position: the step removes it.
//!
//! The poller of [`SourceryServiceProvider`] runs the step in the background, in a visit of the
//! tenant, before each projector. In a test, [`testing::project`] runs it.
//!
//! Things to know:
//!
//! - The order holds on one primary database. On a cluster with many primaries, such as Galera,
//!   the database gives the rows of `sourcery_unpositioned` their `id`s out of order, and the
//!   positions of a stream can stop following its versions.
//! - On PostgreSQL, the sequence of `sourcery_unpositioned` caches 1 key, as the migration makes
//!   it. With a larger cache, each connection takes its keys from a block of its own, and a later
//!   append can take a lower key.
//! - On SQLite, one writer at a time writes the database's file. So an append waits for a step,
//!   and a step for an append, as two appends wait for each other.
//! - On MySQL and MariaDB, the first step of a tenant inserts the tenant's head. During the delete
//!   of the tenant, that insert waits for the delete to end. At REPEATABLE READ, it waits during
//!   the delete of a tenant beside it too.
//! - Each transaction of Sourcery that writes a tenant's rows ends with the tenancy package's
//!   hold, through `redhaven-tenant-contract`. It commits only when the hold gives `Yes`. During
//!   the delete or the create of the tenant, the hold gives `Later`, and once the tenant is gone,
//!   `Gone`. Then the transaction rolls back, and the call returns [`Error::TenantUnreachable`]. So
//!   the delete removes each row that such a transaction committed, and none commits after. A hold
//!   that fails with a serialization failure or MariaDB's error 1020 gives no answer: Sourcery runs
//!   its own transaction again, and inside a transaction of the caller, the call returns the
//!   database's own error.
//!
//! # Projectors
//!
//! A projector keeps tables of the application up to date with each tenant's order, such as a
//! table of the sales of each day. Its handler is an `async fn` with [`projector`], and runs on
//! the events of its tenant in the order of the positions. It runs in the background, a moment
//! after the append. With `sync`, it runs inside the append, as
//! [Synchronous projectors](#synchronous-projectors) says:
//!
//! ```no_run
//! # use redhaven_sourcery::Event;
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.placed")]
//! # struct OrderPlaced { total: u64 }
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.refunded")]
//! # struct OrderRefunded { total: u64 }
//! use laravel::db::{self, col, values};
//! use redhaven_sourcery::{EventSet, Recorded, projector};
//!
//! #[derive(EventSet)]
//! enum Sales {
//!     Placed(OrderPlaced),
//!     Refunded(OrderRefunded),
//! }
//!
//! #[projector(name = "sales")]
//! async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
//!     let day = recorded.appended_at.strftime("%F").to_string();
//!     let (orders, total) = match event {
//!         Sales::Placed(placed) => (1, i64::try_from(placed.total)?),
//!         Sales::Refunded(refunded) => (0, -i64::try_from(refunded.total)?),
//!     };
//!     let sales = || {
//!         db::table("daily_sales")
//!             .filter(col("tenant_id").eq(recorded.tenant.as_str()) & col("day").eq(day.as_str()))
//!     };
//!     if !sales().exists().await? {
//!         db::table("daily_sales")
//!             .insert(values! {
//!                 tenant_id: recorded.tenant.as_str(),
//!                 day: day.as_str(),
//!                 orders: 0_i64,
//!                 total: 0_i64,
//!             })
//!             .await?;
//!     }
//!     sales().increment("orders", orders).await?;
//!     sales().increment("total", total).await?;
//!     Ok(())
//! }
//! ```
//!
//! The table `daily_sales` has the primary key `(tenant_id, day)`. So the insert of a second row
//! of one day fails, and the day's sales never split across two rows.
//!
//! That is the whole projector. `#[projector]` adds it to the program, so it needs nothing else:
//!
//! - The writes of the handler for an event commit once, with the checkpoint past the event. The
//!   handler can run on an event more than once: a round that fails or ends as busy rolls back,
//!   and the next one runs the handler again on its events. So the handler writes only through
//!   `laravel::db`, whose writes roll back with the round. Anything else that it changes, such as
//!   a counter in memory, changes once for each time the handler runs.
//! - The handler reaches a service of the application with `laravel::resolve`, as
//!   `laravel::resolve::<Prices>().await?`. It keeps no state of its own between events: the
//!   state of a projector is in its tables.
//! - The stored name, in `#[projector(name = "...")]`, has 1 to 128 characters. It names the
//!   projector's checkpoints. A projector with a new name starts again from the first event.
//! - A new projector builds the history of each tenant in the background, also of a tenant without
//!   new events. The projectors of a visit go on meanwhile. An event reaches the new projector
//!   once its checkpoint has passed the events before it, so its tables are behind until the build
//!   ends. The log has a line about the build each hour. [`SourceryServiceProvider`] says how a
//!   build runs.
//! - The handler takes an [`EventSet`] of the events that it handles, of any aggregates, and a
//!   [`Recorded`]: the tenant, the aggregate, the stream, the version, the position, the time, and
//!   the [`metadata`] of the event. An event of another stored name passes it, and its payload is
//!   never deserialized. Sourcery can't tell an event that the projector leaves out on purpose from one
//!   that it forgot, so it says nothing of either. A payload that doesn't deserialize into its
//!   struct is a failure of the handler.
//! - The stored name of an event starts with its aggregate's, as [`Event`] says. So an event that
//!   the handler names comes from one aggregate. An event set with a name of no aggregate, as
//!   `created`, doesn't build. `cargo build` and `cargo test` find it, and `cargo check` doesn't:
//!
//! ```compile_fail,E0080
//! # use redhaven_sourcery::{Event, EventSet, Recorded, projector};
//! # use serde::{Deserialize, Serialize};
//! #[derive(Event, Serialize, Deserialize)]
//! #[event(name = "created")]
//! struct CustomerCreated;
//!
//! #[derive(EventSet)]
//! enum Customers {
//!     Created(CustomerCreated),
//! }
//!
//! #[projector(name = "customers")]
//! async fn customers(_: Customers, _: &Recorded) -> laravel::Result<()> {
//!     Ok(())
//! }
//! ```
//!
//! - The handler writes through `laravel::db`, on the default connection. Its writes commit with
//!   the checkpoint, or not at all.
//! - A projector has no effect outside the database: no mail, no queued job, no request to
//!   another service, no other connection, no task, and no [`execute`](Stream::execute). A
//!   [reactor](crate#reactors) does those.
//! - The projector is in the program when the program links its crate. Rust links a dependency
//!   only when the program's code names it, so a crate of projectors and nothing else is left out,
//!   with its projectors, and no error. Cargo warns of it as an unused dependency. Name the crate
//!   in the program, as `use sales as _;`. Nothing of a crate left out is in the program, so
//!   Sourcery can't see it.
//! - The handler is an `async fn` outside each `impl`.
//! - Two projectors of one stored name stop each run with [`Error::SameProjectorName`], before
//!   any SQL.
//! - An event that a projector adds to its event set later never reaches it for the positions
//!   that its checkpoints passed. Raise the revision of the projector to bring in the old events.
//!
//! The poller of [`SourceryServiceProvider`] runs each projector for each tenant with new events,
//! in the background. In a test, [`testing::project`] runs them.
//!
//! `sourcery_checkpoints` holds the checkpoint of each projector in each tenant: the last position
//! that it passed, from 0. A run of a projector for a tenant runs rounds. When its first round finds
//! no checkpoint, the run creates it, and runs the round again. Each round is a transaction of its own. Its first statement locks the
//! checkpoint. It skips the lock that another transaction holds: then the run ends at once. Then
//! the round reads the next events of the order, runs the handler on each, moves the checkpoint
//! to the last, and commits. A round locks no row of the order. So on PostgreSQL, MySQL, and
//! MariaDB, no append and no step waits for a run, and a run waits for none of them. On SQLite,
//! one writer at a time writes the database's file, and each transaction starts as a writer. So a
//! round waits for an append or a step, and each of them waits for a round.
//!
//! In the background, the projectors of a tenant that are at the same event can share one round,
//! and commit together. When one fails, none of them commits, and each runs again in a round of its
//! own. So a handler can run more than once for an event, and does nothing outside the database.
//!
//! On PostgreSQL, MySQL, and MariaDB, a visit runs its handlers on its slot: a pool of one
//! connection. A task that a handler starts with `laravel::task::background` or
//! `laravel::task::spawn` runs on that pool too:
//!
//! - On MySQL and MariaDB, it runs with the slot's session: READ COMMITTED, and lock waits of 10
//!   seconds at most. A transaction that sits 10 seconds between statements ends with its session.
//!   A binary log in statement format keeps REPEATABLE READ.
//! - On PostgreSQL, it runs with the connection's own settings. The 10 second limits hold only in
//!   Sourcery's transactions.
//! - The round's transaction holds the one connection. A query of a spawned task fails during the
//!   round. A query of a background task waits for the round to commit.
//! - A long transaction of such a task holds the connection, and the slot's next visit waits for
//!   it.
//!
//! When the handler fails at an event:
//!
//! - The events before it commit with their checkpoint. The writes of the failing event don't.
//! - The checkpoint keeps the number of attempts, the error, and the time of the next attempt.
//!   The first wait is 1 second, and each wait is twice the one before, up to 5 minutes.
//! - After 10 attempts, about 8 minutes after the first, the projector stops for the tenant.
//!   Sourcery reports [`Error::ProjectorStopped`] through `laravel::report`, once. The other
//!   projectors, and the other tenants, run on. The projector stays stopped until it is restarted.
//! - An event whose shape the program doesn't know is a failure with [`Error::NewerShape`], and
//!   counts, but it never stops the projector: a newer version of the program appended it, and the
//!   projector goes on when that version runs. A projector that doesn't name the event passes it.
//! - A gap in the order stops the projector at once. So does an event whose stored name doesn't
//!   start with its aggregate's, which only a writer other than Sourcery writes. Only a change of
//!   the data fixes either, so a later attempt would fail the same way.
//! - Each failure of a round is an attempt at an event, whatever its kind, except the failures of
//!   the environment. A deadlock, a serialization failure, and MariaDB's error 1020 count no
//!   attempt: the run ends as busy, and the next one tries again. A lost connection, a connection
//!   that the run can't get, a full disk, and a server out of memory count none either: the run
//!   returns the error. A lost connection is one that `laravel::db` calls lost, as PostgreSQL's
//!   class 08, and MariaDB's error 1927 of a killed connection. A full disk and a server out of
//!   memory are PostgreSQL's classes 53 and 58, MySQL's and MariaDB's errors 1021, 1041 and 1114,
//!   and SQLite's `SQLITE_FULL`, `SQLITE_IOERR` and `SQLITE_NOMEM`.
//! - Such a failure counts no attempt only on the round's own connection. A handler's failure on
//!   another connection, as a database that it can't reach, counts on its event.
//! - Tables without the columns of [`add_event_details!`] count no attempt: the run returns
//!   [`Error::NotMigrated`], and goes on once the migration ran.
//! - A round that sat 10 seconds between statements loses its session on a slot: the database
//!   ends it. That counts on its event too, with the text "sat 10 s between statements". The
//!   next round runs on a fresh connection.
//! - A visit stops a projector that runs 20 seconds. The round rolls back, and counts, with the
//!   text "the round ran 20 s". A visit's round takes no more events once the projector ran 10
//!   seconds: it commits those it handled, and the next round goes on. So the stop meets a handler
//!   that is slow on one event, and not a batch of quick ones. [`SourceryServiceProvider`] says
//!   what happens to a handler that blocks its thread.
//! - Sourcery reports [`Error::RoundStopped`] through `laravel::report` for the rounds of a visit
//!   that waited 10 seconds for a lock, sat 10 seconds between statements, or ran 20 seconds. The
//!   report comes once a minute at most for each projector and [`Cause`], and names the fix.
//! - A failure after the handler ran on each event of the round, as at its commit, belongs to no
//!   event yet. The run runs the events again, one round for each, to find the event.
//! - A commit can return an error after the database committed, as MySQL's error of its binary
//!   log, which can come after the tables committed. Then the run finds the checkpoint past the
//!   round, and ends as held. Sourcery reports [`Error::UnknownCommit`] through `laravel::report`,
//!   once.
//! - A panic of the handler is a failure of its event, with the panic's message. The round rolls
//!   back. That holds when a panic unwinds, the default of Cargo's profiles. With
//!   `panic = "abort"`, the panic ends the process. Its round rolls back, no attempt counts, and
//!   each later run ends the process again at the event. The projector never stops.
//! - A lock wait timeout in the handler is a failure, and counts, but it never stops the
//!   projector: another transaction held the row, and the handler is not at fault. A lock wait
//!   timeout is PostgreSQL's 55P03, MySQL's and MariaDB's 1205, and SQLite's `SQLITE_BUSY`. A
//!   statement that a timeout or another session cancels is a failure, and counts, as PostgreSQL's
//!   57014, MySQL's 1317 and 3024, and MariaDB's 1969.
//!
//! The time of the next attempt is the database's clock, which the round reads in its first
//! statement. So no two machines compare their clocks. A jump of the database's clock makes one
//! wait shorter or longer, and nothing else.
//!
//! On MariaDB with `innodb_snapshot_isolation`, the round's first read gives it a snapshot. A
//! handler that writes a row that another transaction changed since gets error 1020. So does a
//! handler that writes a row whose lock another transaction holds, at once and without a wait.
//! The run ends as busy, and the next one runs the round again. Where MySQL waits for that lock up
//! to the lock wait timeout, and counts the timeout, MariaDB counts nothing.
//!
//! A checkpoint keeps the ID of the event at its position. When the order holds another event
//! there, or none, the projector stops for the tenant at once. Sourcery reports
//! [`Error::CheckpointNotInOrder`] through `laravel::report`, once. A writer other than Sourcery
//! that changes `sourcery_positions` leaves such a checkpoint. Replay the projector for the tenant.
//!
//! # Synchronous projectors
//!
//! A `sync` projector runs inside [`execute`](Stream::execute), in the transaction of the append.
//! So its tables have the change when `execute` returns:
//!
//! ```no_run
//! # use redhaven_sourcery::{Event, EventSet, Recorded, projector};
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.placed")]
//! # struct OrderPlaced { total: i64 }
//! # #[derive(EventSet)]
//! # enum OrderEvent { Placed(OrderPlaced) }
//! use laravel::db::{self, values};
//!
//! #[projector(name = "orders", sync)]
//! async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
//!     let OrderEvent::Placed(placed) = event;
//!     db::table("orders")
//!         .insert(values! {
//!             tenant_id: recorded.tenant.as_str(),
//!             id: recorded.stream_id.as_str(),
//!             total: placed.total,
//!         })
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Use `sync` when users must see their own change on the next page, and the projector is quick.
//! Use the background for the rest. An application needs the migration of
//! [`add_sync_projectors!`] before its first `sync` projector.
//!
//! - A broken one stops the appends. When the handler fails or panics, `execute` appends nothing and
//!   returns the error, which names the projector and the event. So a command fails until you fix the
//!   handler.
//! - A slow one slows each append of its tenant. On SQLite, it slows each write of the database.
//! - The order holds within one stream only. Events of two streams can come in another order than
//!   their positions, and in another order in a replay.
//! - Two appends can run it at the same time. So change a row that streams share in one statement,
//!   such as `increment`. Never read it and then write it.
//! - The handler can run more than once, because `execute` runs again after a conflict. A unique
//!   violation, a deadlock, or a serialization failure of the handler runs it again too, 3 times in
//!   all. Then `execute` returns the handler's error.
//! - [`Recorded::position`] is always `None`, also when the background runs the handler. An event
//!   gets its position after the append. Use [`Recorded::id`], or [`Recorded::stream_id`] with
//!   [`Recorded::version`].
//! - The handler never calls `execute`. That is [`Error::ExecuteInSyncProjector`], also in the
//!   background.
//! - The projectors of an append run event by event, and in the order of their names at each event.
//! - An append sends 4 requests more at most, beside those of the handlers, whatever the number of
//!   `sync` projectors. An append without a `sync` projector in the program sends none more.
//!
//! An append projects an event only when it is sure that the projector has each event before it in
//! the stream. Else the background projects the event a moment later, and no event is missed or
//! projected twice:
//!
//! - A new tenant is synchronous from its first event.
//! - A tenant that is there when the projector becomes `sync` gets its first change a moment later.
//!   The background first makes the projector ready for the tenant.
//! - During a build or a replay, the old streams show a change later. A new stream shows it at once.
//! - While a projector is cleared for a tenant, as at the start of a [replay](#replay), the changes of
//!   the tenant show later. No append waits for the clearing.
//! - An append of a program without the projector, as during a deploy, leaves its event to the
//!   background. So do later appends to that stream, until the background passed the event.
//! - During the first deploy with `sync`, a process of the older program can get to a tenant first. It
//!   leaves the projector alone, and the tenant is visited again after 5 minutes at most, or at its
//!   next event. So a change can show that much later, until no older process runs.
//!
//! `sourcery_projected` holds a mark for each event that an append projected. The background skips a
//! marked event, deletes its mark, and handles each event without one. So the poller must run for a
//! `sync` projector too.
//!
//! Add or remove `sync` at any time, with no replay. When you delete the projector, delete its rows of
//! `sourcery_projected` with those of `sourcery_checkpoints`.
//!
//! In a test, the tables are up to date after `execute`. [`testing::project`] still runs what an
//! append left to the background.
//!
//! An update from Sourcery 0.4:
//!
//! - [`Recorded::position`] is an `Option`. It is always `Some` for a projector without `sync`.
//! - A revision is 999,999,999 at most. Sourcery adds 1,000,000,000 to the stored revision of a
//!   projector that is ready for `sync`. So a process of 0.4 sees a newer revision there, and leaves
//!   the projector alone.
//! - While a process of 0.4 runs, ask for no replay from it, neither with `laravel sourcery:replay`
//!   nor in code. It clears the tables beside an open append, so they could hold an event twice.
//! - After a rollback to 0.4, each such projector stands still, with a report of
//!   [`Error::RoundStopped`] with [`Cause::NewerRevision`]. Once no process of 0.5 runs, replay it.
//!   After the next update, Sourcery makes it ready again.
//!
//! # Replay
//!
//! A replay writes the tables of a projector again, from the first event. Fix the projector, then
//! raise its revision by 1. After the deploy, Sourcery replays it for each tenant, in the background:
//!
//! ```no_run
//! # use redhaven_sourcery::{Event, EventSet, Recorded, projector};
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.placed")]
//! # struct OrderPlaced { total: u64 }
//! # #[derive(EventSet)]
//! # enum Sales { Placed(OrderPlaced) }
//! use laravel::db::{self, col};
//!
//! #[projector(name = "sales", revision = 2, clear = clear_sales)]
//! async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
//!     // ...
//! #   let _ = (event, recorded);
//!     Ok(())
//! }
//!
//! async fn clear_sales(tenant: &str) -> laravel::Result<()> {
//!     db::table("daily_sales").filter(col("tenant_id").eq(tenant)).delete().await?;
//!     Ok(())
//! }
//! ```
//!
//! - The revision is an integer from 1, and 1 without the argument. A revision over 1 needs `clear`.
//! - `clear` deletes the tenant's rows of each table that the projector writes. The rules of the
//!   handler hold for it too: it writes through `laravel::db`, on the default connection, and does
//!   nothing outside the database. It can run more than once. It runs in the scope of the tenant, as
//!   the handler does.
//! - The first round of a replay is one transaction. It runs `clear`, then the handler on the first
//!   200 events at most, and moves the checkpoint there. So the readers of a tenant with 200 events
//!   or fewer go straight from the old tables to the new ones.
//! - For a [synchronous projector](#synchronous-projectors), and for one that was synchronous, the
//!   first round only runs `clear`. The next rounds handle the events. So the tables are incomplete
//!   from the first round until the build ends, for each tenant, also when the handler then fails.
//! - A tenant with more events has incomplete tables from its first round until its build ends. So
//!   does a tenant whose first round ran 10 seconds: the round commits the events that it handled.
//! - Until its first round, a tenant keeps its old tables. A tenant with more than 200 events gets
//!   no new event in them, because the replay waits for the builder.
//! - A projector with a new name and new tables avoids both. Its tables fill while the old projector
//!   goes on. Then move the readers to them, and remove the old projector.
//! - When `clear` or the handler fails in the first round, nothing of the round commits: the old
//!   tables stay, also the events before the failing one. The failure counts for the new revision
//!   from 1, whatever failed before. It waits and stops as any failure does.
//! - `clear` and the first round have 20 seconds together, and then the visit stops them. A tenant
//!   with too many rows to delete in that time needs a projector with a new name and new tables.
//!   Give each table an index that starts with `tenant_id`.
//! - A replay runs the handler on the old events of each type that the handler names now. That
//!   includes a type that it didn't name before.
//! - A process whose projector has a lower revision than the checkpoint leaves the projector alone
//!   for the tenant. That is an old process during a deploy, or each process after a rollback. It
//!   writes nothing, and tries again after 5 minutes at most. While it stays so, Sourcery reports
//!   [`Error::RoundStopped`] with [`Cause::NewerRevision`]. A tenant without new events isn't
//!   visited, and so isn't reported.
//! - Before you raise the first revision, each process must run Sourcery 0.2 or later. Sourcery 0.1
//!   doesn't read the revision, so a process of it goes on writing the new tables with the old
//!   handler. Make that deploy first, then the one with the revision.
//!
//! `laravel sourcery:replay sales` asks for the same replay with no change to the code, as for
//! damaged tables. It asks for each tenant that has a checkpoint of the projector, or for one with
//! `--tenant=acme`. It only marks the checkpoints, and the background replays them. It looks for
//! them each 10 seconds when it builds nothing. When the command
//! ends early, run it again: a tenant that already replayed then replays once more. The projector
//! needs `clear`.
//!
//! In a test, [`testing::project`] replays too.
//!
//! # Reactors
//!
//! A reactor does the work outside the database that an event asks for, such as a mail, a request to
//! another service, or a command of another aggregate. Its handler is an `async fn` with
//! [`reactor`], with the arguments of a projector's. It runs in a job on the application's queue:
//!
//! ```no_run
//! # use redhaven_sourcery::Event;
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.placed")]
//! # struct OrderPlaced { email: String }
//! # async fn send_receipt(_: &str) -> laravel::Result<()> { Ok(()) }
//! use redhaven_sourcery::{EventSet, Recorded, reactor};
//!
//! #[derive(EventSet)]
//! enum Placed {
//!     Placed(OrderPlaced),
//! }
//!
//! #[reactor(name = "order-mail")]
//! async fn order_mail(event: Placed, _: &Recorded) -> laravel::Result<()> {
//!     let Placed::Placed(placed) = event;
//!     send_receipt(&placed.email).await
//! }
//! ```
//!
//! It needs the tables of [`add_reactions_and_snapshots!`], and a queue worker, as
//! `laravel queue:work`.
//!
//! - No event is lost. A round writes a reaction for each event that the reactor names, to
//!   `sourcery_reactions`, and commits it with the checkpoint. The holder of the lease puts a job
//!   for each reaction on the queue, within a second or so. The reaction goes once the handler
//!   returned `Ok`. A job that the queue lost is on the queue again after an hour.
//! - An effect repeats only when a process stops, runs out of time, or loses the database between
//!   the effect and the record of it. No library can close that gap. A handler that returns an
//!   error runs again too, with each effect that it had before the error.
//! - So pass [`Recorded::id`] to a payment service as the idempotency key. Use it as the ID of a
//!   new stream too: then a second run appends to the same stream, and its command returns no
//!   events.
//! - The order isn't kept. Two events can run at once, and a later one can run first.
//! - A handler has 60 seconds. A handler that needs longer dispatches a job of its own.
//! - An event whose handler fails runs again, 10 times in all, over about 9 minutes. Then the job is
//!   in the queue's failed jobs, and `laravel queue:retry` runs it again. The other events go on.
//! - The handler runs outside each transaction. It runs in the tenant of the event.
//! - Each event that the handler appends has the `causation_id` of the event that it handled, and
//!   its `correlation_id`. The other [`metadata`] doesn't pass on.
//! - A reactor that appends events that it handles itself goes on until its command returns no
//!   events.
//! - A new reactor handles the events that were appended since the first web server, queue worker,
//!   or `sourcery:work` with it started, also in a tenant that is created later. Another command,
//!   such as a seeder, doesn't start it. It never handles an older event. `sourcery_reactors` holds
//!   the time.
//! - A reactor never replays, because each effect would repeat: [`Error::ReactorReplay`]. It has no
//!   revision and no `clear`. A reactor with a new stored name is a new reactor.
//! - An event of a newer shape, and a reaction of a reactor that the program doesn't have, wait and
//!   try again each minute, with a line in the log. Both happen during a deploy. A reactor that is
//!   gone for good leaves its reactions: delete its rows of `sourcery_reactions`.
//! - The round of a reactor reads no payload and calls no handler. When a round fails, the reactor
//!   waits, stops, and restarts with `sourcery:restart` as a projector does, and the errors call it
//!   a projector.
//! - When no job took a reaction in an hour, Sourcery reports [`Error::ReactionsWaiting`], once an
//!   hour. Most likely no queue worker runs.
//! - During the deploy of the first reactor, restart the queue workers too. A worker of the old
//!   program doesn't know the job, so it fails there. The reaction stays, and is on the queue again
//!   after an hour.
//! - Sourcery 0.2 knows no reactions. While one of its processes holds the lease, the reactions wait,
//!   and none is lost. They go to the queue when that process stops.
//! - With the `sync` queue connection, the handlers run in the process of the poller, one after the
//!   other, and nothing goes to the failed jobs: an event that fails runs again after a minute,
//!   with no end.
//!
//! In a test, [`testing::react`] runs the reactors, with no queue and no worker.
//!
//! # Snapshots
//!
//! A load reads each event of its stream. 1,000 small events take a few milliseconds, so most
//! aggregates need nothing more. For streams of thousands of events, turn snapshots on, with
//! [`Aggregate::SNAPSHOTS`] and three derives:
//!
//! ```
//! # use redhaven_sourcery::{Event, EventSet};
//! use redhaven_sourcery::{Aggregate, Snapshots};
//! use serde::{Deserialize, Serialize};
//!
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "account.credited")]
//! # struct Credited { cents: i64 }
//! # #[derive(EventSet)]
//! # enum AccountEvent { Credited(Credited) }
//! #[derive(Default, PartialEq, Serialize, Deserialize)]
//! struct Account {
//!     cents: i64,
//! }
//!
//! impl Aggregate for Account {
//!     const NAME: &'static str = "account";
//!     const SNAPSHOTS: Option<Snapshots<Self>> = Snapshots::ON;
//! #   type Event = AccountEvent;
//!     // ...
//! #   fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
//! #       self.cents += credited.cents;
//! #   }
//! }
//! ```
//!
//! A snapshot is the saved state of one stream, a row of `sourcery_snapshots`. Each
//! [`state`](Stream::state) and each [`execute`](Stream::execute) of the aggregate then reads the
//! snapshot, and only the events after it. When it read 1,000 events or more, it saves the state
//! that it loaded.
//!
//! - `apply` reads the event and the state, and nothing else: no clock, no config, no file. A
//!   snapshot keeps what `apply` did when the state was saved.
//! - A snapshot serves only the build of the program that saved it, and only the type that it is a
//!   state of. So a change of `apply` never meets an old state, and there is no version to raise.
//!   After each deploy, the first load of each long stream reads the whole stream once.
//! - While two builds run at once, each replaces the snapshots of the other. The loads are slower,
//!   and never wrong.
//! - The build is a hash of the program's own file, which Sourcery reads once in each process, on
//!   Linux. It doesn't see a change outside that file, as in a library that the program loads while
//!   it runs, or a patch of the running program. On another system, each process is a build of its
//!   own. So is a process on Linux that can't read the file, and Sourcery reports that once.
//! - A deletion of each row of `sourcery_snapshots` is always safe, at any time.
//! - Whoever changes stored events by hand deletes the snapshot of their stream too. Sourcery
//!   itself changes an event only with your `redact`, when you [erase a person](#erase-a-person),
//!   and it deletes the saved state then.
//! - Sourcery saves a snapshot after the append has committed, or after the read. Inside a
//!   transaction of the caller, it saves after that transaction has committed. A rollback saves
//!   nothing.
//! - A save that fails changes nothing for the caller. Sourcery reports it through
//!   `laravel::report`. The save takes 2 seconds at most, as when it waits for the lock of another
//!   transaction. When another writer saves at the same moment, one of the two saves, with no
//!   report.
//! - Before a save, Sourcery reads the state back from its JSON, and compares the two. When they
//!   differ, as with a `#[serde(skip)]` field or a NaN, it saves nothing, and reports
//!   [`Error::UnsavedSnapshot`], once for each aggregate in a process.
//! - A load on another connection than the application's default reads and saves no snapshot.
//!
//! # History
//!
//! An audit screen shows what happened in one stream, and who did it.
//! [`history`](Stream::history) gives the newest events, the newest first, and
//! [`history_before`](Stream::history_before) gives the page after them:
//!
//! ```no_run
//! # use redhaven_sourcery::{Aggregate, Event, EventSet, stream};
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Event, Serialize, Deserialize)]
//! # #[event(name = "order.placed")]
//! # struct OrderPlaced { total: u64 }
//! # #[derive(EventSet)]
//! # enum OrderEvent { Placed(OrderPlaced) }
//! # #[derive(Default)]
//! # struct Order;
//! # impl Aggregate for Order {
//! #     const NAME: &'static str = "order";
//! #     type Event = OrderEvent;
//! #     fn apply(&mut self, _: &OrderEvent) {}
//! # }
//! # async fn show(id: laravel::str::Uuid) -> laravel::Result<()> {
//! let page = stream::<Order>(id).history(50).await?;
//! for past in &page {
//!     let user: Option<i64> = past.metadata("user_id");
//!     match &past.event {
//!         Ok(OrderEvent::Placed(placed)) => {
//!             println!("{} {user:?} placed {}", past.appended_at, placed.total);
//!         }
//!         Err(_) => println!("{} an event that this version can't show", past.appended_at),
//!     }
//! }
//! if let Some(last) = page.last() {
//!     let older = stream::<Order>(id).history_before(last.version, 50).await?;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! - Sourcery gives the history of the tenant that the work runs in. It doesn't know who asks, so
//!   give the route a permission check of its own.
//! - An old event comes as today's struct. An event that this program can't read is an `Err` in its
//!   place, and the others come as they are. The text of the error can quote a personal value, so
//!   never show it on the screen.
//! - An event that is missing in the page, or between it and the page before it, is
//!   [`Error::BrokenStream`].
//! - A [`Personal`] comes with its value, and with `None` once the person is erased.
//! - A [`PastEvent`] has no position. The newest events have none yet.
//! - A page reads its own events and no others, also in a long stream. It uses no snapshot.
//!
//! For a screen across streams, such as everything that one user did, keep a table with a
//! [projector](#projectors).
//!
//! # Import old data
//!
//! [`Stream::import`] brings the data of an older system in, one stream at a time. Each event gets
//! the time at which it happened, so a table of the sales of each day is right for the old days too.
//!
//! - The [`appended_at`](Recorded::appended_at) of an imported event is that time. Its
//!   [`imported_at`](Recorded::imported_at) is the time of the import, and it is `None` for each
//!   other event.
//! - No reactor handles an imported event, so no old order sends a mail. A reactor that is new later
//!   skips it too.
//! - Each projector handles an imported event as any other, also in a replay.
//! - A stream that has events already stays as it is. So an import that stopped can run again from
//!   its start.
//! - The order across streams is the order of the import. Import the oldest first when a projector
//!   needs it.
//! - Finish the deploy of a program with Sourcery 0.7.4 before the import. A process with an older
//!   Sourcery lets its reactors handle an imported event whose time is after their start.
//! - The background projects the events in their order, so new events of the tenant wait behind a
//!   large import. Run it at a quiet time.
//!
//! # Personal data
//!
//! An event stays for ever. So a name, an email address, or another value that belongs to a person
//! never goes in an event as it is. Give it the type [`Personal`], and say whose it is:
//!
//! ```no_run
//! # use redhaven_sourcery::{Aggregate, EventSet, stream};
//! use redhaven_sourcery::{Event, Personal};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Event, Serialize, Deserialize)]
//! #[event(name = "order.placed")]
//! struct OrderPlaced {
//!     total: u64,
//!     email: Personal<String>,
//! }
//! # #[derive(EventSet)]
//! # enum OrderEvent { Placed(OrderPlaced) }
//! # #[derive(Default)]
//! # struct Order;
//! # impl Aggregate for Order {
//! #     const NAME: &'static str = "order";
//! #     type Event = OrderEvent;
//! #     fn apply(&mut self, _: &OrderEvent) {}
//! # }
//! # async fn place(id: i64, customer_id: i64, email: String) -> laravel::Result<()> {
//! stream::<Order>(id)
//!     .execute(|_| {
//!         let email = Personal::new(customer_id, email.clone());
//!         Ok::<_, laravel::Error>(vec![OrderPlaced { total: 2500, email }.into()])
//!     })
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! It needs the tables of [`add_personal_values!`].
//!
//! - The append writes the value to `sourcery_personal_values`, in its own transaction. The event in
//!   `sourcery_events` holds the person's ID, and never the value.
//! - Aggregates, projectors, reactors, and the history get the value back with the event. [`Personal::get`] gives
//!   an `Option`: `None` when the table has no value any more. So write each of them for an event
//!   without its value.
//! - The person's ID stays in the events for ever. Use the key of the person's row, and never an
//!   email address or a name. An ID with an `@`, an empty one, and one of more than 128 characters
//!   are refused with [`Error::InvalidEvent`].
//! - [`metadata::add`] takes a `Personal` too.
//! - An append holds a shared lock of the rows of its people until its transaction ends. Two appends
//!   of one person wait for each other only while the first one creates the person's row.
//! - A load of a stream sends one more query when its events refer to personal values, and none
//!   otherwise. So does each read of a projector or a reactor. A page of the [history](#history)
//!   sends one more for each 500 of its events.
//!
//! ## Erase a person
//!
//! [`personal::erase`] erases a person of the tenant of the scope. So does the command
//! `laravel sourcery:erase 42 --tenant=acme`:
//!
//! ```no_run
//! # async fn example() -> laravel::Result<()> {
//! redhaven_sourcery::personal::erase(42).await?;
//! # Ok(())
//! # }
//! ```
//!
//! It deletes the person's values, and the state in the snapshots of their streams. The events stay,
//! and [`Personal::get`] gives `None` for each value of the person. [`Personal::erased`] makes such a
//! `Personal`, for a test of an aggregate or for the `From` of an older event.
//!
//! - It cleans the tables of each projector that handles an event type with data of the person. Give
//!   such a projector an `erase`, which deletes the person's data from its tables:
//!
//!   ```no_run
//!   # use redhaven_sourcery::{Event, EventSet, Recorded, projector};
//!   # use serde::{Deserialize, Serialize};
//!   # #[derive(Event, Serialize, Deserialize)]
//!   # #[event(name = "order.placed")]
//!   # struct OrderPlaced { total: u64 }
//!   # #[derive(EventSet)]
//!   # enum OrderEvent { Placed(OrderPlaced) }
//!   use laravel::db::{self, col, values};
//!
//!   #[projector(name = "orders", erase = forget)]
//!   async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
//!       // ...
//!   #   let _ = (event, recorded);
//!       Ok(())
//!   }
//!
//!   async fn forget(tenant: &str, person: &str) -> laravel::Result<()> {
//!       db::table("orders")
//!           .filter(col("tenant_id").eq(tenant) & col("customer_id").eq(person))
//!           .update(values! { email: None::<String> })
//!           .await?;
//!       Ok(())
//!   }
//!   ```
//!
//! - A projector without `erase` runs its `clear`, and [replays](#replay) from the first event. Its
//!   tables are incomplete until then. A projector with neither stops the erasure with
//!   [`Error::NoErase`] before anything changed.
//! - The rules of `clear` hold for `erase` too: it writes through `laravel::db`, does nothing outside
//!   the database, runs in the scope of the tenant, and can run more than once.
//! - The command warns when Sourcery had no data of the person, as after a typing error. It closes
//!   the ID all the same. If the ID was wrong, delete its row of `sourcery_people`.
//! - It deletes the stored error of each of those projectors, and of each reactor of those event
//!   types, because an error can quote a value.
//! - An older event can hold a plain value, from before its field was a `Personal`. The erasure
//!   changes it only when you write a [`redact`](Event#older-events-with-personal-data) for it.
//! - The person stays closed for ever. An event with a new value of theirs is refused with
//!   [`Error::PersonErased`]. The metadata of an event loses such a value instead, so a job that was
//!   queued before still runs.
//! - The erasure is many transactions, so it is refused inside one. When it returns an error, or its
//!   process stops, run it again: a new erasure finishes it.
//! - A handler or a request that read a value before the erasure can still use it. A reactor can
//!   still send its mail.
//! - Erase a person only when no process of an older version of the program runs. An older version
//!   knows neither a new `erase` nor a new `redact`, and Sourcery 0.3 can save a snapshot with a
//!   value that it read before. The checkpoint of a newer version stops the erasure with
//!   [`Error::NewerProjector`].
//! - After a `redact`, a replay reads the changed event. So a handler that finds a row by an email
//!   address doesn't find it any more. Link rows by an ID that says nothing about the person.
//!
//! ## What an erasure can't reach
//!
//! Some data lies where Sourcery doesn't look. These stay yours:
//!
//! - The plain value in an older event of a type without a `redact`, and a plain value in the
//!   metadata of an event.
//! - The person's ID. It stays in the events, and in `sourcery_people`, which keeps the person
//!   closed.
//! - The tables and the checkpoint of a projector that isn't in the program any more, or that names
//!   the event type no more. Drop its tables, and delete its rows of `sourcery_checkpoints` and
//!   `sourcery_projected`.
//! - An event with a plain value that is appended while the erasure runs. Erase the person again.
//! - A value that a reactor, a request, or a job writes to a table. A projector's own tables are
//!   cleaned by its `erase` or its `clear`, and only as far as that deletes the data.
//! - A `Personal` that you serialize yourself, as in a response, a log line, or a job: its JSON holds
//!   the value.
//! - A queued job holds a copy of the metadata of the code that dispatched it, with the values. It
//!   lies in the queue, and in the table of the failed jobs.
//! - The error of a reactor. The framework reports it, and stores it in the column `error` of
//!   `failed_jobs` when the reaction failed for good. So write no value of a person into an error.
//! - A mail, a log line, and what you sent to another service. The `Debug` of a `Personal`, of a
//!   [`Recorded`], and of the metadata of a [`PastEvent`] never shows the value.
//! - The backups of the database. After you restore one, run each erasure since that backup again. So
//!   keep a list of the erased IDs outside the database.
//!
//! An event that has a plain field today changes to a `Personal` as any event does: with a new
//! struct, and a `From` of the old one, as [`Event`] says. The old events keep the plain value, until
//! a [`redact`](Event#older-events-with-personal-data) blanks it.
//! Before the first `Personal`, each process must run a version of Sourcery that has it. Sourcery 0.3
//! writes the value into the event, when a job that carries it in its metadata runs there.
//!
//! # Tenants
//!
//! A tenancy package runs each piece of work in a tenant, or in central, which is work for the
//! platform and for no tenant. It says so through the crate `redhaven-tenant-contract`, which
//! Sourcery reads. Sourcery needs a Tenantry with the same `laravel-rust` version. Tenantry 0.12.1
//! can't let Sourcery's poller run work in its tenants: an application with it fails to boot with [`Error::NoVisits`],
//! before any SQL. A Tenantry before 0.12.1 says nothing through `redhaven-tenant-contract`. Adding
//! a crate doesn't update the lock file, so an application that already has Tenantry can keep an
//! earlier one when it adds Sourcery. The provider of an earlier Tenantry sets a section of the
//! application's config, and Sourcery finds the section. Then each [`state`](Stream::state), each
//! [`history`](Stream::history), each [`execute`](Stream::execute), each run of a projector, its restart and its replay, and each
//! step of the order returns [`Error::OldTenantry`], before any SQL.
//!
//! An application can call an earlier Tenantry's `run` and never add its provider. The work still
//! runs in the tenant. Sourcery sees no tenancy package, so the tenants share each stream, with no
//! error.
//!
//! Each [`state`](Stream::state), each [`history`](Stream::history), and each
//! [`execute`](Stream::execute) finds the stream's tenant before it sends any SQL. It reads where
//! the work is, and the aggregate's [`CENTRAL`](Aggregate::CENTRAL):
//!
//! - Without a tenancy package, work in a tenant has the tenant's streams. All other work has the
//!   streams of no tenant. `CENTRAL` changes nothing.
//! - With a tenancy package, an aggregate that isn't central has the tenant's streams in a tenant.
//!   In central, it is [`Error::TenantInCentral`].
//! - A central aggregate has the streams of no tenant in central. In a tenant, it is
//!   [`Error::CentralInTenant`].
//! - Work in no tenant and not in central is [`Error::Outside`]. A task from `tokio::spawn` or
//!   `laravel::task::spawn` starts there, and so does a queued job on a worker. Spawn the task with
//!   the tenancy package, as with `redhaven_tenantry::spawn`. Give the job its tenant, as with
//!   Tenantry's `in_tenant`.
//! - A scope that a later 1.x of `redhaven-tenant-contract` adds is [`Error::UnknownScope`], with a
//!   tenancy package or without one.
//! - A tenant's ID has 1 to 63 characters. Any other ID is [`Error::InvalidTenant`].
//!
//! The column `tenant_id` holds the tenant's ID, and is empty for a stream of no tenant. Each read
//! filters on it, and each append writes it. Each tenant has an order of its own. Sourcery names
//! each of its tables with the column to the tenancy package, so the delete of a tenant deletes the
//! tenant's events, its order, its snapshots, and its personal values.
//!
//! The migrations of [`create_tables!`], [`add_event_details!`],
//! [`add_reactions_and_snapshots!`], [`add_personal_values!`], and [`add_sync_projectors!`] go where
//! the tenants' tables go:
//!
//! - With one database for all tenants, in the application's migrations.
//! - With a database for each tenant, in the tenant migrations, such as the folder
//!   `database/migrations/tenant` of Tenantry's `tenant_migrations!`. Work in central uses the
//!   application's database. So with a central aggregate, the application's migrations need the
//!   tables too.
//!
//! Things to know:
//!
//! - An application that adds a tenancy package later holds events of no tenant. An aggregate that
//!   isn't central doesn't read them. So move each stream to its tenant first, with one database
//!   for all tenants as in
//!   `UPDATE sourcery_events SET tenant_id = 'acme' WHERE tenant_id = '' AND aggregate = 'order' AND stream_id IN ('7', '8')`.
//!   Then move the rows of their events in `sourcery_unpositioned`, as in
//!   `UPDATE sourcery_unpositioned SET tenant_id = 'acme' WHERE tenant_id = '' AND event_id IN (SELECT id FROM sourcery_events WHERE tenant_id = 'acme')`.
//!   Then delete the snapshots of the streams, as in
//!   `DELETE FROM sourcery_snapshots WHERE tenant_id = '' AND aggregate = 'order' AND stream_id IN ('7', '8')`.
//!   Then move the rows of their events in `sourcery_personal_values`, as in
//!   `UPDATE sourcery_personal_values SET tenant_id = 'acme' WHERE tenant_id = '' AND event_id IN (SELECT id FROM sourcery_events WHERE tenant_id = 'acme')`,
//!   and copy the rows of their people in `sourcery_people`, with the `erased_at`.
//!   With a database for each tenant, copy the rows into the tenant's database, with its ID in
//!   `tenant_id`.
//! - An event that a step gave a position keeps it in the order of no tenant. The move above
//!   leaves the event's row of `sourcery_positions` there, and the tenant's order never gets the
//!   event. So move each stream before any step runs for no tenant.
//! - Sourcery keeps every tenant's events in the application's database, on its default
//!   connection, where the poller reads the signals. An append that runs on another connection, as
//!   inside `laravel::db::using_connection`, returns [`Error::OtherConnection`] before any SQL: run
//!   it outside `using_connection`. So does an append in a tenant with a database of its own: a
//!   database for each tenant needs a later release of Sourcery. A Tenantry older than 0.13 runs a
//!   tenant with a database of its own on another connection, so its appends are refused too.
//!   A read runs on the connection of the call.
//! - The rules above hold in a program with a tenancy package. A test is a program of its own,
//!   and has one only when it uses the tenancy package. A test without it passes work that fails
//!   in production, such as work outside a tenant. So test an aggregate's work in tenants in a
//!   test that uses the tenancy package.
//! - With one database for all tenants, the tenancy package deletes a tenant's events in the
//!   transaction that removes the tenant. With many events, that transaction is long. On MySQL
//!   and MariaDB, the delete of a tenant with a large part of the events locks each row of the
//!   table. Each append of each tenant then waits for the end. That was so in a test with a tenth
//!   of the events. For a tenant with few events, only a new stream of a tenant whose ID sorts
//!   next to the deleted one can wait. On PostgreSQL, no append of another tenant waits. On
//!   SQLite, each writer waits for it.
//! - Run a projector in its tenant, as with Tenantry's `run`. Then its handler writes on the
//!   tenant's connection, and the tenancy package checks each query of a tenant table.
//! - The delete of a tenant can run beside a round of a projector in the tenant. Tenantry locks
//!   the tenant's gate first. Then it deletes the tenant's rows of `sourcery_checkpoints`,
//!   `sourcery_heads`, `sourcery_people`, and `sourcery_gates`, which Sourcery marks to be deleted first, and then
//!   those of the other tables. A round that held before the lock commits, and the delete waits for
//!   it, then deletes what it wrote. A round that holds after finds the gate locked: it rolls back
//!   with what its handler wrote. So no row of the deleted tenant remains, from Sourcery or from a
//!   handler that writes in its round.

#![warn(
    missing_docs,
    unreachable_pub,
    clippy::allow_attributes,
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::let_underscore_must_use,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

mod aggregate;
mod build;
mod erase;
mod error;
mod event;
mod gate;
mod lease;
mod list;
mod make;
mod marker;
pub mod metadata;
mod order;
mod poller;
mod projector;
mod queue;
mod reactor;
mod snapshot;
mod stop;
mod store;
mod tenant;
pub mod testing;

pub use self::aggregate::{Aggregate, Snapshots, fold};
pub use self::error::{Cause, Error, Reach, Work};
pub use self::event::{Event, EventSet, projector, reactor};
pub use self::marker::Personal;
pub use self::poller::SourceryServiceProvider;
pub use self::projector::Recorded;
pub use self::store::{Executed, Imported, PastEvent, Stream, stream};

pub mod personal {
    //! Values that belong to a person, such as a name or an email address, which an event refers to and
    //! never holds.
    //!
    //! An event stays for ever, and a person can ask that you erase their data. So give each personal
    //! value of an event the type [`Personal`], and say whose it is. [`erase`] erases a person:
    //!
    //! ```
    //! use redhaven_sourcery::{Event, Personal};
    //! use serde::{Deserialize, Serialize};
    //!
    //! #[derive(Event, Serialize, Deserialize)]
    //! #[event(name = "order.placed")]
    //! struct OrderPlaced {
    //!     total: u64,
    //!     email: Personal<String>,
    //! }
    //!
    //! let customer_id = 42;
    //! let event = OrderPlaced {
    //!     total: 2500,
    //!     email: Personal::new(customer_id, "ann@example.com".to_owned()),
    //! };
    //! assert_eq!(event.email.get().map(String::as_str), Some("ann@example.com"));
    //! assert_eq!(event.email.person(), "42");
    //! ```
    //!
    //! The [crate docs](crate#personal-data) say where the value lies, and what stays yours to look
    //! after.

    pub use crate::erase::erase;
    pub use crate::marker::Personal;
}

#[doc(hidden)]
pub mod __private {
    pub use crate::aggregate::snapshots_after;
    pub use crate::event::{Converts, same_name};
    pub use crate::lease::watch_at;
    pub use crate::order::{
        End, LIMITS, Limits, Ordered, Positioned, Round, position, read, round,
    };
    pub use crate::poller::Poller;
    pub use crate::projector::{
        Clear, Ended, Erase, Handle, Handled, Handling, Projector, Ran, Redact, Redaction,
        Returned, Takes, Unread, handled, inventory, projectors, recorded, replay, restart, run,
    };
    pub use crate::queue::{Claimed, Next, Read, claim, finish, read as read_signals};
    pub use crate::reactor::React;
    pub use crate::stop::Times;
    pub use serde_json;
}

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct Readme;
