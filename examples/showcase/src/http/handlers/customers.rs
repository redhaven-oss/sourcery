use laravel::db::{self, col};
use laravel::prelude::*;
use laravel::view::View;
use redhaven_sourcery::personal;
use redhaven_tenantry::TenantModel;
use serde::Serialize;

use crate::models::OrderSummary;

#[derive(Serialize, db::FromRow)]
struct Customer {
    id: String,
    name: String,
    email: String,
    orders: i64,
}

pub async fn index() -> laravel::Result<View> {
    let customers: Vec<Customer> = db::table("order_summaries")
        .select((
            "customer_id as id",
            col("name").max().alias("name"),
            col("email").max().alias("email"),
            col("*").count().alias("orders"),
        ))
        .filter(OrderSummary::scope())
        .filter(col("email").is_not_null())
        .group_by(["customer_id"])
        .order_by("name")
        .get()
        .await?;

    Ok(view("customers", data! { customers }))
}

/// Erases the customer for ever: the values of the events, and the columns of the read table.
pub async fn destroy(Params(customer): Params<String>) -> laravel::Result<Redirect> {
    let known = OrderSummary::ours()
        .filter(OrderSummary::customer_id.eq(&customer))
        .exists()
        .await?;
    laravel::abort_unless(known, 404)?;

    personal::erase(customer).await?;

    Ok(redirect!(index).with("status", "The customer is erased."))
}
