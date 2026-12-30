use laravel::prelude::*;
use redhaven_tenantry::tenants;
use serde_json::json;

use crate::http::handlers::orders;

/// The central host lists the shops. The host of a shop goes to its orders.
pub async fn show() -> laravel::Result<Response> {
    if redhaven_tenantry::id::<String>().is_ok() {
        return Ok(redirect!(orders::index).into_response());
    }

    let shops: Vec<_> = tenants::all()
        .await?
        .iter()
        .map(|shop| json!({ "name": shop.get::<String>("name"), "url": shop.url("/orders") }))
        .collect();

    Ok(view("shops", data! { shops }).into_response())
}
