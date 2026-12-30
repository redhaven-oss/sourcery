pub use redhaven_sourcery_macros::{Event, EventSet, projector, reactor};
use serde::Serialize;
use serde::de::DeserializeOwned;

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
///
/// # A struct that changes
///
/// A stored event never changes, except by a [`redact`](#older-events-with-personal-data) that you
/// write. So the struct of an event reads each payload that it stored.
///
/// A serde attribute is enough when it can read the old payloads too:
///
/// - A new field that has a value for the old events: `#[serde(default)]`.
/// - A renamed field: `#[serde(alias = "...")]` with the old name.
///
/// A process that runs the old struct reads the new payloads with that struct. It ignores a new
/// field, and it fails at a renamed one. So a new shape is the safer way to rename a field while
/// both versions of the program run.
///
/// Another change needs a new shape, as a field with another type or another meaning does. Keep the
/// old struct under another name, name it in `from`, and write the conversion:
///
/// ```
/// use redhaven_sourcery::{Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize, Debug, PartialEq)]
/// struct Money {
///     cents: u64,
///     currency: String,
/// }
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlacedV1 {
///     total: u64,
/// }
///
/// #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
/// #[event(name = "order.placed", from = OrderPlacedV1)]
/// struct OrderPlaced {
///     total: Money,
/// }
///
/// impl From<OrderPlacedV1> for OrderPlaced {
///     fn from(old: OrderPlacedV1) -> Self {
///         Self {
///             total: Money { cents: old.total, currency: "EUR".to_owned() },
///         }
///     }
/// }
///
/// #[derive(EventSet, Debug, PartialEq)]
/// enum OrderEvent {
///     Placed(OrderPlaced),
/// }
///
/// let old = serde_json::json!({ "total": 2500 });
/// let read = OrderEvent::from_stored("order.placed", 1, old).transpose()?;
/// let total = Money { cents: 2500, currency: "EUR".to_owned() };
/// assert_eq!(read, Some(OrderPlaced { total }.into()));
/// # Ok::<(), serde_json::Error>(())
/// ```
///
/// The shapes of an event have numbers. A struct without `from` has the shape 1. A struct with
/// `from` has the next shape after the struct that it names. So the next change names `OrderPlaced`
/// of today, under a new name, in `from`, and each older struct stays as it is.
///
/// Sourcery stores the number of the shape with each event. When it reads an event of an older
/// shape, it reads the payload into the struct of that shape, and converts it through each `From`
/// up to today's struct. It does so on each read, and writes nothing to the stored event. Aggregates
/// and projectors get today's struct alone, so each event set names today's struct alone. A
/// conversion can run many times for one event, so it does nothing but convert.
///
/// An old struct stays in the code for as long as an event of its shape is stored. Never change what
/// it reads.
///
/// Each process runs Sourcery 0.2 or later before the first event changes its shape. Sourcery 0.1
/// doesn't read the number of the shape, so it reads a newer payload with the old struct. During the
/// deploy of a new shape, a process that runs the old version of the program refuses the events of
/// the new shape. There, [`state`](crate::Stream::state) and [`execute`](crate::Stream::execute) on
/// a stream with such an event return [`Error::NewerShape`](crate::Error::NewerShape), and a
/// projector waits at the event until a process of the new version runs it. The same goes for a
/// program that goes back to its old version after the deploy.
///
/// An event whose `from` names a struct with another stored name doesn't compile, nor does one
/// without the `From`, nor one that names itself:
///
/// ```compile_fail
/// use redhaven_sourcery::Event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed", from = OrderPlaced)]
/// struct OrderPlaced {
///     total: u64,
/// }
/// ```
///
/// # An older event in a test
///
/// The example above tests a conversion without a database. To store an event of an older shape, for
/// a test of a page or a projector, write an aggregate with the same stored name for the test. Its
/// event set names the old struct:
///
/// ```no_run
/// use redhaven_sourcery::{Aggregate, Event, EventSet, stream};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlacedV1 {
///     total: u64,
/// }
///
/// #[derive(EventSet)]
/// enum OldOrderEvent {
///     Placed(OrderPlacedV1),
/// }
///
/// #[derive(Default)]
/// struct OldOrder;
///
/// impl Aggregate for OldOrder {
///     const NAME: &'static str = "order";
///     type Event = OldOrderEvent;
///
///     fn apply(&mut self, _: &OldOrderEvent) {}
/// }
///
/// # async fn example() -> laravel::Result<()> {
/// stream::<OldOrder>("7")
///     .execute(|_| Ok::<_, laravel::Error>(vec![OrderPlacedV1 { total: 2500 }.into()]))
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// # Older events with personal data
///
/// A new field with data of a person is a [`Personal`](crate::Personal), so its value never lies in
/// the event. An older event can hold the plain value. Name a function in `redact`, on the struct of
/// the shape that has the plain value:
///
/// ```
/// use redhaven_sourcery::{Event, Personal};
/// use serde::{Deserialize, Serialize};
/// use serde_json::Value;
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed", redact = redact_placed)]
/// struct OrderPlacedV1 {
///     customer_id: String,
///     email: String,
/// }
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed", from = OrderPlacedV1)]
/// struct OrderPlaced {
///     email: Personal<String>,
/// }
///
/// impl From<OrderPlacedV1> for OrderPlaced {
///     fn from(old: OrderPlacedV1) -> Self {
///         Self {
///             email: if old.email.is_empty() {
///                 Personal::erased(old.customer_id)
///             } else {
///                 Personal::new(old.customer_id, old.email)
///             },
///         }
///     }
/// }
///
/// fn redact_placed(person: &str, payload: &mut Value) {
///     if payload["customer_id"] == person {
///         payload["email"] = "".into();
///     }
/// }
/// ```
///
/// [`personal::erase`](crate::personal::erase) runs it on each stored event of the tenant that has
/// this name and this shape. No other code runs it.
///
/// - It blanks the values that belong to `person`, and leaves the rest.
/// - It can run many times for one event, so it changes nothing when the values are blank already.
/// - Sourcery writes the event back only when its payload changed. The event's ID, version, shape,
///   time, and metadata stay as they are.
/// - The changed payload must still deserialize into the struct. Otherwise the erasure stops with
///   [`Error::InvalidRedaction`](crate::Error::InvalidRedaction), and the event stays as it is.
/// - The change is for ever. Aggregates, and projectors that replay, read the blank value.
/// - Let the `From` give [`Personal::erased`](crate::Personal::erased) for a blank value, as above.
///   Then [`get`](crate::Personal::get) gives `None`, as for each erased value. With
///   `Personal::new`, the blank text counts as a new value of the person, and a command that copies
///   it into an event is refused with [`Error::PersonErased`](crate::Error::PersonErased).
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an event",
    label = "expected an event",
    note = "derive it on the struct of the event: `#[derive(Event, Serialize, Deserialize)]`, \
            with `#[event(name = \"...\")]`"
)]
pub trait Event: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The stored name of the event, such as `"order.placed"`.
    const NAME: &'static str;

    /// The number of the struct's shape: 1, or one more than the shape of the struct in `from`.
    const SHAPE: i32 = 1;

    /// Reads a payload of the shape `shape` into the struct. It reads an older shape into the
    /// struct of that shape, by its `Deserialize`, and converts it through each `From`. `None` when
    /// the struct doesn't know the shape, and then it never reads the payload.
    ///
    /// The derive writes it for a struct with `from`. An `impl` by hand with another
    /// [`SHAPE`](Self::SHAPE) than 1 writes it too: this one reads the struct's own shape alone.
    ///
    /// # Errors
    ///
    /// `Some` of an error when the payload doesn't deserialize into the struct of its shape.
    #[must_use]
    fn from_shape(
        shape: i32,
        payload: serde_json::Value,
    ) -> Option<Result<Self, serde_json::Error>> {
        (shape == Self::SHAPE).then(|| serde_json::from_value(payload))
    }
}

/// The conversion of an event from the struct of its older shape, which `#[event(from = ...)]`
/// names: its `From`.
///
/// An event without it doesn't compile, with a message that names the fix.
/// `compile-errors/tests/messages.rs` checks the message.
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no conversion from its older shape `{Old}`",
    label = "expected `impl From<{Old}> for {Self}`",
    note = "write `impl From<{Old}> for {Self}`, which converts each stored event of the older shape"
)]
pub trait Converts<Old> {
    /// The event of today's shape, from the event of the older one.
    fn converted(old: Old) -> Self;
}

#[diagnostic::do_not_recommend]
impl<Old, E: From<Old>> Converts<Old> for E {
    fn converted(old: Old) -> Self {
        old.into()
    }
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

    /// The number of the shape of the event that the value holds: the
    /// [`SHAPE`](Event::SHAPE) of its struct.
    fn shape(&self) -> i32;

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

    /// Builds the event with the stored name `name` from its payload of the shape `shape`, by
    /// [`Event::from_shape`]. `None` when no event of the set has the stored name, or when that
    /// event doesn't know the shape. [`NAMES`](Self::NAMES) says which.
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
    /// let event = OrderEvent::from_stored("order.placed", 1, payload.clone());
    /// assert_eq!(event.transpose()?, Some(OrderPlaced { total: 2500 }.into()));
    /// assert!(OrderEvent::from_stored("order.refunded", 1, payload.clone()).is_none());
    /// assert!(OrderEvent::from_stored("order.placed", 2, payload).is_none());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// `Some` of an error when the payload doesn't deserialize into the event's struct of the
    /// shape.
    fn from_stored(
        name: &str,
        shape: i32,
        payload: serde_json::Value,
    ) -> Option<Result<Self, serde_json::Error>>;
}

/// Whether two stored names are the same. It runs at compile time, in the checks of `Event` and
/// `EventSet`.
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

pub(crate) fn stored_shape(shape: Option<i32>) -> i32 {
    shape.unwrap_or(1)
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
