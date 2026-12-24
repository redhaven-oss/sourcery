pub use redhaven_sourcery_macros::{Event, EventSet, projector};
use serde::Serialize;
use serde::de::DeserializeOwned;

pub(crate) const SHAPE: i32 = 1;

/// A fact that happened, such as an order that a customer placed.
///
/// An event is a struct with a stable stored name. Derive `Event` on the struct, and give the
/// stored name in `#[event(name = "...")]`. An event is serde's `Serialize` and `Deserialize`, so
/// derive those too.
///
/// ```
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlaced {
///     total: u64,
/// }
///
/// assert_eq!(OrderPlaced::NAME, "order.placed");
/// ```
///
/// The stored name of an event of an aggregate is the aggregate's stored name, a dot, and more,
/// as `order.placed` for the aggregate `order`. So no two aggregates share the stored name of an
/// event, and a projector that names an event gets the events of one aggregate. An aggregate's
/// stored name has no dot, so that `order` and `order.line` can't both own `order.line.added`.
/// An aggregate with events has a stored name of 126 characters at most, since an event's has 128.
/// [`stream`](crate::stream), [`fold`](crate::fold) and [`given`](crate::testing::given) check the
/// names when the program builds. So `cargo build` and `cargo test` check them, and `cargo check`
/// doesn't, nor does an editor that runs it, as rust-analyzer does. An event of one aggregate in
/// the event set of another doesn't build:
///
/// ```compile_fail,E0080
/// use redhaven_sourcery::{Aggregate, Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "created")]
/// struct CustomerCreated;
///
/// #[derive(EventSet)]
/// enum CustomerEvent {
///     Created(CustomerCreated),
/// }
///
/// #[derive(Default)]
/// struct Customer;
///
/// impl Aggregate for Customer {
///     const NAME: &'static str = "customer";
///     type Event = CustomerEvent;
///
///     fn apply(&mut self, _: &CustomerEvent) {}
/// }
///
/// let _ = redhaven_sourcery::stream::<Customer>("7");
/// ```
///
/// The stored name never comes from the name of the struct or from its path. So a rename of the
/// struct, or a move to another module, keeps its stored name. An event without a stored name
/// doesn't compile:
///
/// ```compile_fail
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// struct OrderPlaced {
///     total: u64,
/// }
/// ```
///
/// Nor does an event with an empty name:
///
/// ```compile_fail
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "")]
/// struct OrderPlaced {
///     total: u64,
/// }
/// ```
///
/// A stored name has 128 characters at most, so that a database column holds it. A longer name
/// doesn't compile:
///
/// ```compile_fail
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(
///     name = "order.placed.at.the.counter.of.the.shop.on.the.corner.of.the.street.by.the.river.in.the.old.town.on.a.monday.morning.in.the.rains"
/// )]
/// struct OrderPlaced {
///     total: u64,
/// }
/// ```
///
/// One stored name names one type. So an event has no generic parameters, and a generic struct
/// doesn't compile. Make a struct for each concrete event:
///
/// ```compile_fail
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.noted")]
/// struct OrderNoted<const LINES: usize> {
///     note: String,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an event",
    label = "expected an event",
    note = "derive it on the struct of the event: `#[derive(Event, Serialize, Deserialize)]`, \
            with `#[event(name = \"...\")]`"
)]
pub trait Event: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The stored name of the event, such as `"order.placed"`.
    const NAME: &'static str;
}

/// The events of one aggregate: an enum with one variant for each event struct.
///
/// Derive `EventSet` on the enum. Each variant holds one event struct, as in
/// `Placed(OrderPlaced)`. For each variant, the derive implements `From<E>` for the enum, where
/// `E` is the event struct of the variant. So `OrderPlaced { .. }.into()` is an event of the set.
///
/// ```
/// use redhaven_sourcery::{Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlaced {
///     total: u64,
/// }
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.shipped")]
/// struct OrderShipped;
///
/// #[derive(EventSet)]
/// enum OrderEvent {
///     Placed(OrderPlaced),
///     Shipped(OrderShipped),
/// }
///
/// let event: OrderEvent = OrderShipped.into();
/// assert_eq!(event.name(), "order.shipped");
/// assert_eq!(OrderEvent::NAMES, ["order.placed", "order.shipped"]);
/// ```
///
/// Each event of a set has a stored name of its own. Two events with the same name don't compile:
///
/// ```compile_fail,E0080
/// use redhaven_sourcery::{Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlaced {
///     total: u64,
/// }
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderShipped;
///
/// #[derive(EventSet)]
/// enum OrderEvent {
///     Placed(OrderPlaced),
///     Shipped(OrderShipped),
/// }
/// ```
///
/// Nor does a variant that doesn't hold one event struct:
///
/// ```compile_fail
/// use redhaven_sourcery::{Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlaced {
///     total: u64,
/// }
///
/// #[derive(EventSet)]
/// enum OrderEvent {
///     Placed(OrderPlaced),
///     Shipped,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an event set",
    label = "expected an event set",
    note = "derive `EventSet` on an enum with one variant for each event, as in \
            `enum OrderEvent {{ Placed(OrderPlaced) }}`"
)]
pub trait EventSet: Sized + Send + Sync + 'static {
    /// The stored names of the events of the set, in the order of the variants.
    const NAMES: &'static [&'static str];

    /// The stored name of the event that the value holds.
    fn name(&self) -> &'static str;

    /// The payload of the event that the value holds: the event struct as JSON, by its
    /// `Serialize`.
    ///
    /// ```
    /// # use redhaven_sourcery::{Event, EventSet};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Event, Serialize, Deserialize)]
    /// # #[event(name = "order.placed")]
    /// # struct OrderPlaced {
    /// #     total: u64,
    /// # }
    /// # #[derive(EventSet)]
    /// # enum OrderEvent {
    /// #     Placed(OrderPlaced),
    /// # }
    /// let event: OrderEvent = OrderPlaced { total: 2500 }.into();
    /// assert_eq!(event.payload()?, serde_json::json!({ "total": 2500 }));
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// When the struct's `Serialize` fails, or writes what JSON can't hold, such as a map whose
    /// keys aren't text.
    fn payload(&self) -> Result<serde_json::Value, serde_json::Error>;

    /// Builds the event with the stored name `name` from its payload, by its `Deserialize`.
    /// `None` when no event of the set has the stored name.
    ///
    /// ```
    /// # use redhaven_sourcery::{Event, EventSet};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
    /// # #[event(name = "order.placed")]
    /// # struct OrderPlaced {
    /// #     total: u64,
    /// # }
    /// # #[derive(EventSet, Debug, PartialEq)]
    /// # enum OrderEvent {
    /// #     Placed(OrderPlaced),
    /// # }
    /// let payload = serde_json::json!({ "total": 2500 });
    ///
    /// let event = OrderEvent::from_stored("order.placed", payload.clone());
    /// assert_eq!(event.transpose()?, Some(OrderPlaced { total: 2500 }.into()));
    /// assert!(OrderEvent::from_stored("order.refunded", payload).is_none());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// `Some` of an error when the payload doesn't deserialize into the event's struct.
    fn from_stored(
        name: &str,
        payload: serde_json::Value,
    ) -> Option<Result<Self, serde_json::Error>>;
}

/// Whether two stored names are the same. It runs at compile time, in the check of `EventSet`.
#[must_use]
pub const fn same_name(a: &str, b: &str) -> bool {
    let (mut a, mut b) = (a.as_bytes(), b.as_bytes());
    while let ([first_a, rest_a @ ..], [first_b, rest_b @ ..]) = (a, b) {
        if *first_a != *first_b {
            return false;
        }
        (a, b) = (rest_a, rest_b);
    }
    a.is_empty() && b.is_empty()
}

pub(crate) fn unknown_shape(shape: Option<i32>) -> Option<i32> {
    shape.filter(|shape| *shape != SHAPE)
}

pub(crate) const fn named_for(aggregate: &str, names: &[&str]) -> bool {
    let mut bytes = aggregate.as_bytes();
    while let [first, rest @ ..] = bytes {
        if *first == b'.' {
            return false;
        }
        bytes = rest;
    }
    let mut names = names;
    while let [first, rest @ ..] = names {
        if !of_the_aggregate(aggregate, first) {
            return false;
        }
        names = rest;
    }
    true
}

pub(crate) const fn of_some_aggregate(mut names: &[&str]) -> bool {
    while let [first, rest @ ..] = names {
        let mut after = first.as_bytes();
        while let [byte, rest @ ..] = after {
            after = rest;
            if *byte == b'.' {
                break;
            }
        }
        if after.is_empty() || after.len() + 1 == first.len() {
            return false;
        }
        names = rest;
    }
    true
}

pub(crate) const fn of_the_aggregate(aggregate: &str, event: &str) -> bool {
    let (mut aggregate, mut event) = (aggregate.as_bytes(), event.as_bytes());
    while let ([first_a, rest_a @ ..], [first_e, rest_e @ ..]) = (aggregate, event) {
        if *first_a != *first_e {
            return false;
        }
        (aggregate, event) = (rest_a, rest_e);
    }
    aggregate.is_empty() && matches!(event, [b'.', _, ..])
}

#[cfg(test)]
mod tests {
    use super::{named_for, of_some_aggregate, of_the_aggregate, same_name};

    #[test]
    fn an_event_of_an_aggregate_has_the_aggregate_s_name_a_dot_and_more() {
        assert!(of_the_aggregate("order", "order.placed"));
        assert!(of_the_aggregate("order", "order.line.added"));
        for event in [
            "order",
            "order.",
            "orderly.placed",
            "placed",
            "",
            "orde.placed",
        ] {
            assert!(!of_the_aggregate("order", event), "{event}");
        }
        assert!(named_for("order", &["order.placed", "order.shipped"]));
        assert!(named_for("order", &[]));
        assert!(!named_for("order", &["order.placed", "customer.created"]));
        assert!(!named_for("order.line", &["order.line.added"]));
        assert!(
            named_for("", &[]),
            "the store refuses an empty name when it runs"
        );
        assert!(of_some_aggregate(&[
            "order.placed",
            "customer.created",
            "a.b.c"
        ]));
        assert!(of_some_aggregate(&[]));
        for name in ["created", ".created", "order.", ""] {
            assert!(!of_some_aggregate(&["order.placed", name]), "{name}");
        }
    }

    #[test]
    fn same_name_compares_each_byte() {
        assert!(same_name("order.placed", "order.placed"));
        assert!(same_name("", ""));
        assert!(!same_name("order.placed", "order.shipped"));
        assert!(!same_name("order.placed", "Order.placed"));
        assert!(!same_name("order", "order.placed"));
        assert!(!same_name("order.placed", "order"));
        assert!(!same_name("", "order"));
    }
}
