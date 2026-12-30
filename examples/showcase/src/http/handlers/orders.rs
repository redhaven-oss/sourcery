use laravel::numeric::Decimal;
use laravel::prelude::*;
use laravel::str;
use laravel::view::View;
use redhaven_sourcery::{Personal, stream};
use redhaven_tenantry::{Ours, TenantModel};
use serde_json::{Value, json};

use crate::aggregates::order::{Order, OrderEvent, OrderPlaced};
use crate::models::OrderSummary;
use crate::money::{Currency, Money};
use crate::staff::Staff;

#[laravel::input]
#[validate(anyone)]
pub struct PlaceOrder {
    #[validate(required, max_length(255))]
    name: String,
    #[transform(lowercase)]
    #[validate(required, email, max_length(255))]
    email: String,
    #[validate(required, max_length(255))]
    item: String,
    #[validate(required, decimal(0, 2), between(0.01, 1_000_000))]
    total: Decimal,
    currency: Currency,
}

pub async fn index() -> laravel::Result<View> {
    let orders = OrderSummary::ours()
        .order_by(OrderSummary::placed_at.desc())
        .limit(50)
        .get()
        .await?;

    Ok(view("orders.index", data! { orders }))
}

pub async fn store(Valid(form): Valid<PlaceOrder>) -> laravel::Result<Redirect> {
    // The events keep the customer's ID for ever, so it is a random one, and never the address.
    // shortcut: two first orders of one address at the same moment make two customers, each to erase
    // on its own. Give the customers a table with a unique address when that matters.
    let customer_id = OrderSummary::ours()
        .filter(OrderSummary::email.eq(&form.email))
        .value(OrderSummary::customer_id)
        .await?
        .unwrap_or_else(|| str::uuid().to_string());
    let placed = OrderPlaced {
        name: Personal::new(&customer_id, form.name),
        email: Personal::new(&customer_id, form.email),
        item: form.item,
        total: Money {
            cents: (form.total * Decimal::from(100)).to_i64().or_abort(422)?,
            currency: form.currency,
        },
    };

    // `execute` can run the command again after a conflict, so it takes a copy each time.
    stream::<Order>(str::uuid7())
        .execute(|order| order.place(placed.clone()))
        .await?;

    Ok(redirect!(index).with("status", "The order is placed."))
}

pub async fn show(order: Ours<OrderSummary>) -> laravel::Result<View> {
    let history: Vec<Value> = stream::<Order>(&order.id)
        .history(50)
        .await?
        .iter()
        .map(|past| {
            let (what, money) = match &past.event {
                Ok(OrderEvent::Placed(placed)) => ("placed the order", Some(placed.total)),
                Ok(OrderEvent::Paid(paid)) => ("took the payment", Some(paid.amount)),
                Ok(OrderEvent::Shipped(_)) => ("shipped the order", None),
                Ok(OrderEvent::Cancelled(cancelled)) => ("cancelled the order", cancelled.refund),
                Err(_) => ("did what this version can't show", None),
            };
            json!({
                "at": past.appended_at,
                "staff": past.metadata::<Staff>("staff"),
                "what": what,
                "money": money,
            })
        })
        .collect();

    Ok(view("orders.show", data! { order => order.into_inner(), history }))
}

pub async fn pay(order: Ours<OrderSummary>) -> laravel::Result<Redirect> {
    stream::<Order>(&order.id).execute(Order::pay).await?;

    Ok(redirect!(show, &order.id).with("status", "The order is paid."))
}

pub async fn ship(order: Ours<OrderSummary>) -> laravel::Result<Redirect> {
    stream::<Order>(&order.id).execute(Order::ship).await?;

    Ok(redirect!(show, &order.id).with("status", "The order is on its way."))
}

pub async fn cancel(order: Ours<OrderSummary>) -> laravel::Result<Redirect> {
    stream::<Order>(&order.id).execute(Order::cancel).await?;

    Ok(redirect!(show, &order.id).with("status", "The order is cancelled."))
}
