use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::event::EventSet;

/// State that Sourcery builds from one stream, plus the commands that decide new events.
///
/// An aggregate is a plain implementation of this trait. [`apply`](Aggregate::apply) changes the
/// state by one event, and [`fold`] builds the state from the events of a stream.
///
/// A command is a method of the aggregate's own type. It takes `&self`, and returns the new events
/// or the aggregate's own error, as in
/// `fn ship(&self) -> Result<Vec<OrderEvent>, OrderError>`. It writes nothing.
///
/// `apply` matches on the aggregate's events. So an `apply` that misses an event doesn't compile:
///
/// ```compile_fail,E0004
/// use redhaven_sourcery::{Aggregate, Event, EventSet};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Event, Serialize, Deserialize)]
/// #[event(name = "order.placed")]
/// struct OrderPlaced;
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
/// #[derive(Default)]
/// struct Order {
///     placed: bool,
/// }
///
/// impl Aggregate for Order {
///     const NAME: &'static str = "order";
///     type Event = OrderEvent;
///
///     fn apply(&mut self, event: &OrderEvent) {
///         match event {
///             OrderEvent::Placed(_) => self.placed = true,
///         }
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an aggregate",
    label = "expected an aggregate",
    note = "implement `redhaven_sourcery::Aggregate` for `{Self}`"
)]
pub trait Aggregate: Default + Send + Sync + 'static {
    /// The stored name of the aggregate, such as `"order"`.
    const NAME: &'static str;

    /// Whether the aggregate is central: it belongs to the platform, and to no tenant. It is
    /// `false` by default, so each tenant has its own streams of the aggregate.
    ///
    /// It counts only in a program with a tenancy package. There, a central aggregate works only
    /// in central, and each other aggregate only in a tenant. The [crate docs](crate#tenants) give
    /// the whole rule.
    ///
    /// Decide it before the aggregate has events. A central aggregate's events have no tenant, and
    /// the events of each other aggregate have one. So a later change of `CENTRAL` hides the stored
    /// events. An aggregate of the platform without `CENTRAL`, used only in tenants, has one stream
    /// in each tenant, with no error.
    ///
    /// ```
    /// # use redhaven_sourcery::{Aggregate, EventSet};
    /// # #[derive(EventSet)]
    /// # enum PlanEvent {}
    /// /// The plans that the platform sells to its tenants.
    /// #[derive(Default)]
    /// struct Plan;
    ///
    /// impl Aggregate for Plan {
    ///     const NAME: &'static str = "plan";
    ///     const CENTRAL: bool = true;
    ///     type Event = PlanEvent;
    ///
    ///     fn apply(&mut self, _: &PlanEvent) {}
    /// }
    /// ```
    const CENTRAL: bool = false;

    /// Whether Sourcery saves the state of a long stream, so that a load reads only the events after
    /// it. It is `None` by default, so each load reads the whole stream. [`Snapshots::ON`] turns it
    /// on.
    ///
    /// The [crate docs](crate#snapshots) say when to turn it on.
    const SNAPSHOTS: Option<Snapshots<Self>> = None;

    /// The events of the aggregate: an enum that derives [`EventSet`].
    type Event: EventSet;

    /// Changes the state by one event of its stream. It can't fail: the event is a fact that
    /// happened.
    fn apply(&mut self, event: &Self::Event);
}

const EVENTS_BEFORE_A_SNAPSHOT: usize = 1_000;

/// How Sourcery saves the state of an aggregate, for [`Aggregate::SNAPSHOTS`].
///
/// ```
/// # use redhaven_sourcery::{Event, EventSet};
/// use redhaven_sourcery::{Aggregate, Snapshots};
/// use serde::{Deserialize, Serialize};
///
/// # #[derive(Event, Serialize, Deserialize)]
/// # #[event(name = "account.credited")]
/// # struct Credited { cents: i64 }
/// # #[derive(EventSet)]
/// # enum AccountEvent { Credited(Credited) }
/// #[derive(Default, PartialEq, Serialize, Deserialize)]
/// struct Account {
///     cents: i64,
/// }
///
/// impl Aggregate for Account {
///     const NAME: &'static str = "account";
///     const SNAPSHOTS: Option<Snapshots<Self>> = Snapshots::ON;
///     type Event = AccountEvent;
///
///     fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
///         self.cents += credited.cents;
///     }
/// }
/// ```
pub struct Snapshots<A> {
    pub(crate) after: usize,
    pub(crate) write: fn(&A) -> Option<String>,
    pub(crate) read: fn(&str) -> Option<A>,
}

impl<A: Serialize + DeserializeOwned + PartialEq> Snapshots<A> {
    /// Saves the state when a load read 1,000 events or more.
    ///
    /// The aggregate derives `Serialize`, `Deserialize`, and `PartialEq`. Sourcery reads each state
    /// back from its JSON before it saves it, and compares the two. So `PartialEq` compares each
    /// field, as the derived one does.
    pub const ON: Option<Self> = snapshots_after(EVENTS_BEFORE_A_SNAPSHOT);
}

/// [`Snapshots::ON`] with another number of events, which a test can lower.
#[must_use]
pub const fn snapshots_after<A>(events: usize) -> Option<Snapshots<A>>
where
    A: Serialize + DeserializeOwned + PartialEq,
{
    Some(Snapshots {
        after: events,
        write: json_that_reads_back,
        read: read_json,
    })
}

fn json_that_reads_back<A: Serialize + DeserializeOwned + PartialEq>(state: &A) -> Option<String> {
    let json = serde_json::to_string(state).ok()?;
    (read_json::<A>(&json)? == *state).then_some(json)
}

fn read_json<A: DeserializeOwned>(json: &str) -> Option<A> {
    serde_json::from_str(json).ok()
}

/// Builds the state of an aggregate from the events of its stream. It starts from `Default`, and
/// applies each event in order.
///
/// The [crate docs](crate) show it in a whole aggregate.
#[must_use]
pub fn fold<'a, A: Aggregate>(events: impl IntoIterator<Item = &'a A::Event>) -> A {
    let () = Named::<A>::CHECKED;
    let mut state = A::default();
    for event in events {
        state.apply(event);
    }
    state
}

pub(crate) struct Named<A>(PhantomData<fn() -> A>);

impl<A: Aggregate> Named<A> {
    pub(crate) const CHECKED: () = assert!(
        crate::event::named_for(A::NAME, <A::Event as EventSet>::NAMES),
        "the stored name of each event of an aggregate starts with the aggregate's stored name \
         and a dot, as `order.placed` for the aggregate `order`, and the aggregate's stored name \
         has no dot; rename them in `#[event(name = \"...\")]` and in `const NAME`, so that no \
         two aggregates share the stored name of an event"
    );
}
