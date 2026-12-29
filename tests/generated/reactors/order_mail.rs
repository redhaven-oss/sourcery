use redhaven_sourcery::{EventSet, Recorded, reactor};

use crate::aggregates::order::OrderEvent;

/// Runs in a job on the queue. A replay never runs it.
#[reactor(name = "order-mail")]
pub async fn order_mail(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    todo!("handle {} of {}", event.name(), recorded.stream_id)
}
