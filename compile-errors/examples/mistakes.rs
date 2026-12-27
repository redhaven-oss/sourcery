//! Each mistake that a feature of the package turns on. Without a mistake, it compiles.

use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, projector};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed")]
struct OrderPlaced;

#[derive(EventSet)]
enum Sales {
    Placed(OrderPlaced),
}

#[cfg(feature = "recorded_by_value")]
#[projector(name = "recorded_by_value")]
async fn recorded_by_value(_: Sales, _: Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "recorded_str")]
#[projector(name = "recorded_str")]
async fn recorded_str(_: Sales, _: &str) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "returns_string")]
#[projector(name = "returns_string")]
async fn returns_string(_: Sales, _: &Recorded) -> Result<(), String> {
    Ok(())
}

#[cfg(feature = "returns_u32")]
#[projector(name = "returns_u32")]
async fn returns_u32(_: Sales, _: &Recorded) -> laravel::Result<u32> {
    Ok(1)
}

#[cfg(feature = "returns_nothing")]
#[projector(name = "returns_nothing")]
async fn returns_nothing(_: Sales, _: &Recorded) {}

#[cfg(feature = "takes_self")]
struct Service;

#[cfg(feature = "takes_self")]
impl Service {
    #[projector(name = "takes_self")]
    async fn takes_self(&self, _: Sales, _: &Recorded) -> laravel::Result<()> {
        Ok(())
    }
}

#[cfg(feature = "one_event")]
#[projector(name = "one_event")]
async fn one_event(_: OrderPlaced, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_revision")]
#[redhaven_sourcery::reactor(name = "reactor_revision", revision = 2)]
async fn reactor_revision(_: Sales, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_clear")]
#[redhaven_sourcery::reactor(name = "reactor_clear", clear = clear)]
async fn reactor_clear(_: Sales, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_sync")]
#[redhaven_sourcery::reactor(name = "reactor_sync", sync)]
async fn reactor_sync(_: Sales, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_recorded_by_value")]
#[redhaven_sourcery::reactor(name = "reactor_recorded_by_value")]
async fn reactor_recorded_by_value(_: Sales, _: Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_returns_nothing")]
#[redhaven_sourcery::reactor(name = "reactor_returns_nothing")]
async fn reactor_returns_nothing(_: Sales, _: &Recorded) {}

#[cfg(feature = "reactor_takes_self")]
struct Mailer;

#[cfg(feature = "reactor_takes_self")]
impl Mailer {
    #[redhaven_sourcery::reactor(name = "reactor_takes_self")]
    async fn reactor_takes_self(&self, _: Sales, _: &Recorded) -> laravel::Result<()> {
        Ok(())
    }
}

#[cfg(feature = "reactor_not_async")]
#[redhaven_sourcery::reactor(name = "reactor_not_async")]
fn reactor_not_async(_: Sales, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(any(
    feature = "event_of_no_aggregate",
    feature = "reactor_event_of_no_aggregate"
))]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "created")]
struct Created;

#[cfg(any(
    feature = "event_of_no_aggregate",
    feature = "reactor_event_of_no_aggregate"
))]
#[derive(EventSet)]
enum Customers {
    Created(Created),
}

#[cfg(feature = "event_of_no_aggregate")]
#[projector(name = "event_of_no_aggregate")]
async fn event_of_no_aggregate(_: Customers, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "reactor_event_of_no_aggregate")]
#[redhaven_sourcery::reactor(name = "reactor_event_of_no_aggregate")]
async fn reactor_event_of_no_aggregate(_: Customers, _: &Recorded) -> laravel::Result<()> {
    Ok(())
}

#[cfg(feature = "no_conversion")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = OrderPlaced)]
struct OrderPlacedV2;

#[cfg(feature = "another_name")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.made", from = OrderPlaced)]
struct OrderMade;

#[cfg(feature = "another_name")]
impl From<OrderPlaced> for OrderMade {
    fn from(_: OrderPlaced) -> Self {
        Self
    }
}

#[cfg(feature = "from_no_event")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = Order)]
struct OrderPlacedV2;

#[cfg(feature = "from_no_event")]
impl From<Order> for OrderPlacedV2 {
    fn from(_: Order) -> Self {
        Self
    }
}

#[cfg(feature = "from_itself")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = OrderPlacedV2)]
struct OrderPlacedV2;

#[cfg(feature = "from_each_other")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = OrderPlacedV3)]
struct OrderPlacedV2;

#[cfg(feature = "from_each_other")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = OrderPlacedV2)]
struct OrderPlacedV3;

#[cfg(feature = "from_each_other")]
impl From<OrderPlacedV3> for OrderPlacedV2 {
    fn from(_: OrderPlacedV3) -> Self {
        Self
    }
}

#[cfg(feature = "from_each_other")]
impl From<OrderPlacedV2> for OrderPlacedV3 {
    fn from(_: OrderPlacedV2) -> Self {
        Self
    }
}

#[derive(Default)]
struct Order;

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = Sales;

    fn apply(&mut self, _: &Sales) {}
}

#[cfg(any(
    feature = "event_of_another_aggregate",
    feature = "fold_of_another_aggregate",
    feature = "given_of_another_aggregate"
))]
#[derive(Default)]
struct Customer;

#[cfg(any(
    feature = "event_of_another_aggregate",
    feature = "fold_of_another_aggregate",
    feature = "given_of_another_aggregate"
))]
impl Aggregate for Customer {
    const NAME: &'static str = "customer";
    type Event = Sales;

    fn apply(&mut self, _: &Sales) {}
}

#[cfg(any(
    feature = "snapshots_without_serialize",
    feature = "snapshots_without_deserialize",
    feature = "snapshots_without_partial_eq"
))]
#[derive(Default)]
#[cfg_attr(not(feature = "snapshots_without_serialize"), derive(Serialize))]
#[cfg_attr(not(feature = "snapshots_without_deserialize"), derive(Deserialize))]
#[cfg_attr(not(feature = "snapshots_without_partial_eq"), derive(PartialEq))]
struct Account;

#[cfg(any(
    feature = "snapshots_without_serialize",
    feature = "snapshots_without_deserialize",
    feature = "snapshots_without_partial_eq"
))]
impl Aggregate for Account {
    const NAME: &'static str = "order";
    const SNAPSHOTS: Option<redhaven_sourcery::Snapshots<Self>> = redhaven_sourcery::Snapshots::ON;
    type Event = Sales;

    fn apply(&mut self, _: &Sales) {}
}

#[cfg(feature = "a_lifetime")]
#[projector(name = "a_lifetime")]
async fn a_lifetime<'a>(_: Sales, recorded: &'a Recorded) -> laravel::Result<()> {
    std::future::ready(()).await;
    let _ = recorded.position;
    Ok(())
}

fn main() {
    let _ = redhaven_sourcery::stream::<Order>("7");
    #[cfg(feature = "event_of_another_aggregate")]
    let _ = redhaven_sourcery::stream::<Customer>("7");
    #[cfg(feature = "fold_of_another_aggregate")]
    let _: Customer = redhaven_sourcery::fold(&[]);
    #[cfg(feature = "given_of_another_aggregate")]
    let _ = redhaven_sourcery::testing::given::<Customer>([]);
}
