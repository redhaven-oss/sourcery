use laravel::model::create;
use redhaven_sourcery::{Recorded, projector};
use redhaven_tenantry::TenantModel;

use crate::aggregates::order::OrderEvent;
use crate::models::OrderSummary;

/// Keeps the list of the orders. With `sync`, it runs inside the save of the events, so the next
/// page shows the change.
#[projector(name = "orders", sync, erase = forget_customer)]
pub async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let status = match event {
        OrderEvent::Placed(placed) => {
            create!(OrderSummary {
                id: &recorded.stream_id,
                customer_id: placed.email.person(),
                name: placed.name.get().cloned(),
                email: placed.email.get().cloned(),
                item: placed.item,
                total: placed.total,
                status: "placed",
                placed_at: recorded.appended_at,
            })
            .await?;
            return Ok(());
        }
        OrderEvent::Paid(_) => "paid",
        OrderEvent::Shipped(_) => "shipped",
        OrderEvent::Cancelled(_) => "cancelled",
    };
    OrderSummary::ours()
        .filter(OrderSummary::id.eq(&recorded.stream_id))
        .update()
        .status(status)
        .await?;
    Ok(())
}

/// `sourcery:erase` and the page of the customers run it. The order stays, without the person.
async fn forget_customer(_tenant: &str, customer: &str) -> laravel::Result<()> {
    OrderSummary::ours()
        .filter(OrderSummary::customer_id.eq(customer))
        .update()
        .name(None::<String>)
        .email(None::<String>)
        .await?;
    Ok(())
}
