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
mod event;
pub mod testing;

pub use self::aggregate::{Aggregate, fold};
pub use self::event::{Event, EventSet};

#[doc(hidden)]
pub mod __private {
    pub use crate::event::same_name;
}
