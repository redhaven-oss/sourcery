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
//! The database keeps each stream, in the table `sourcery_events`. A migration of the application
//! creates the table with [`create_events_table!`], on the database that the migration runs on.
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
//! # Tenants
//!
//! A tenancy package runs each piece of work in a tenant, or in central, which is work for the
//! platform and for no tenant. It says so through the crate `redhaven-tenant`, which Sourcery
//! reads. Sourcery needs Tenantry 0.12.1 or later. An earlier Tenantry says nothing there. Adding a
//! crate doesn't update the lock file, so an application that already has Tenantry can keep an
//! earlier one when it adds Sourcery. The provider of an earlier Tenantry sets a section of the
//! application's config, and Sourcery finds the section. Then each [`state`](Stream::state) and
//! each [`execute`](Stream::execute) returns [`Error::OldTenantry`], before any SQL.
//!
//! An application can call an earlier Tenantry's `run` and never add its provider. The work still
//! runs in the tenant. Sourcery sees no tenancy package, so the tenants share each stream, with no
//! error.
//!
//! Each [`state`](Stream::state) and each [`execute`](Stream::execute) finds the stream's tenant
//! before it sends any SQL. It reads where the work is, and the aggregate's
//! [`CENTRAL`](Aggregate::CENTRAL):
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
//! - A scope that a later 1.x of `redhaven-tenant` adds is [`Error::UnknownScope`], with a tenancy
//!   package or without one.
//! - A tenant's ID has 1 to 63 characters. Any other ID is [`Error::InvalidTenant`].
//!
//! The column `tenant_id` holds the tenant's ID, and is empty for a stream of no tenant. Each read
//! filters on it, and each append writes it. Sourcery names its table to the tenancy package, so
//! the delete of a tenant deletes the tenant's events.
//!
//! The migration of [`create_events_table!`] goes where the tenants' tables go:
//!
//! - With one database for all tenants, in the application's migrations.
//! - With a database for each tenant, in the tenant migrations, such as the folder
//!   `database/migrations/tenant` of Tenantry's `tenant_migrations!`. Work in central uses the
//!   application's database. So with a central aggregate, the application's migrations need the
//!   table too.
//!
//! Things to know:
//!
//! - An application that adds a tenancy package later holds events of no tenant. An aggregate that
//!   isn't central doesn't read them. So move each stream to its tenant first, with one database
//!   for all tenants as in
//!   `UPDATE sourcery_events SET tenant_id = 'acme' WHERE tenant_id = '' AND aggregate = 'order' AND stream_id IN ('7', '8')`.
//!   With a database for each tenant, copy the rows into the tenant's database, with its ID in
//!   `tenant_id`.
//! - `laravel::db::using_connection` to another database inside a tenant is your own choice.
//!   Sourcery uses that connection, and writes the tenant's ID there too. The tenancy package
//!   deletes a tenant's events on the application's connection, or with the tenant's database. So
//!   the events on the other database stay. Delete them yourself.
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
mod error;
mod event;
mod store;
mod tenant;
pub mod testing;

pub use self::aggregate::{Aggregate, fold};
pub use self::error::Error;
pub use self::event::{Event, EventSet};
pub use self::store::{Executed, Stream, stream};

#[doc(hidden)]
pub mod __private {
    pub use crate::event::same_name;
    pub use serde_json;
}
