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

#[cfg(feature = "event_of_no_aggregate")]
#[derive(Event, Serialize, Deserialize)]
#[event(name = "created")]
struct Created;

#[cfg(feature = "event_of_no_aggregate")]
#[derive(EventSet)]
enum Customers {
    Created(Created),
}

#[cfg(feature = "event_of_no_aggregate")]
#[projector(name = "event_of_no_aggregate")]
async fn event_of_no_aggregate(_: Customers, _: &Recorded) -> laravel::Result<()> {
    Ok(())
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
