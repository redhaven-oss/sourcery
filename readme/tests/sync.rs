//! The Rust example of a synchronous projector in `README.md`.

mod app;

use laravel::db::{self, values};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, projector, stream};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: i64,
}

#[derive(EventSet)]
enum OrderEvent {
    Placed(OrderPlaced),
}

#[derive(Default)]
struct Order;

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, _: &OrderEvent) {}
}

#[projector(name = "orders", sync)]
async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    db::table("orders")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            id: recorded.stream_id.as_str(),
            total: placed.total,
        })
        .await?;
    Ok(())
}

#[laravel::test(app = app::create)]
async fn the_change_is_there_after_the_command() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|_| Ok::<_, laravel::Error>(vec![OrderPlaced { total: 2500 }.into()]))
        .await?;

    assert_eq!(db::table("orders").count().await?, 1);
    Ok(())
}
