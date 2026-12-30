use laravel::model::create;
use redhaven_sourcery::{EventSet, Recorded, projector};
use redhaven_tenantry::TenantModel;

use crate::aggregates::order::{OrderCancelled, OrderPaid};
use crate::models::DailySale;
use crate::money::Money;

/// The events that move money. The projector never sees the others.
#[derive(EventSet)]
pub enum Sales {
    Paid(OrderPaid),
    Cancelled(OrderCancelled),
}

/// Adds up the sales of each day, in the background. `sourcery:replay sales` clears the table, and
/// writes it again from the first event.
#[projector(name = "sales", clear = clear_sales)]
pub async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
    let total = match event {
        Sales::Paid(OrderPaid { amount }) => amount,
        Sales::Cancelled(OrderCancelled { refund: Some(refund) }) => Money {
            cents: -refund.cents,
            ..refund
        },
        Sales::Cancelled(OrderCancelled { refund: None }) => return Ok(()),
    };
    let day = recorded.appended_at.in_tz("UTC")?.date();
    // One process at a time runs a projector for a shop, so no other can insert the day in between.
    let updated = DailySale::ours()
        .filter(DailySale::day.eq(day))
        .filter(DailySale::total.currency.eq(total.currency))
        .increment(DailySale::total.cents, total.cents)
        .await?;
    if updated == 0 {
        create!(DailySale { day, total }).await?;
    }
    Ok(())
}

async fn clear_sales(_tenant: &str) -> laravel::Result<()> {
    DailySale::ours().delete().await?;
    Ok(())
}
