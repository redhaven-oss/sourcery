use redhaven_sourcery::{EventSet, Recorded, projector};

use crate::aggregates::order::OrderEvent;

/// Runs in the background. With `sync` after the name, it runs inside the save.
#[projector(name = "order-summary")]
pub async fn order_summary(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    todo!("handle {} of {}", event.name(), recorded.stream_id)
}
