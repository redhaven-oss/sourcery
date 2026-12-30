use laravel::mail::{self, Message};
use redhaven_sourcery::{EventSet, Recorded, reactor, stream};

use crate::aggregates::order::{Order, OrderShipped};

#[derive(EventSet)]
pub enum Shipped {
    Shipped(OrderShipped),
}

/// Mails the customer, in a job on the queue. A replay never runs it.
#[reactor(name = "shipped-mail")]
pub async fn shipped_mail(_: Shipped, recorded: &Recorded) -> laravel::Result<()> {
    let order = stream::<Order>(&recorded.stream_id).state().await?;
    // An erased customer has no address any more.
    let Some(email) = order.email else {
        return Ok(());
    };
    mail::to(email)
        .send(
            Message::new()
                .subject("Your order has shipped")
                .text(format!("{} is on its way to you.", order.item)),
        )
        .await?;
    Ok(())
}
