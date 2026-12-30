use laravel::http::{Next, Request, Response, middleware};
use laravel::prelude::*;
use redhaven_sourcery::metadata;

use crate::http::handlers::staff;
use crate::staff::Staff;

/// Each event of the request carries who acts, in its metadata.
#[middleware]
pub async fn act_as_staff(request: Request, next: Next) -> laravel::Result<Response> {
    let Some(staff) = request.session()?.get::<Staff>("staff") else {
        return Ok(redirect!(staff::create).into_response());
    };
    metadata::add("staff", staff);
    laravel::view::share("staff", staff);
    laravel::view::share("shop", redhaven_tenantry::tenant().await?.get::<String>("name"));

    Ok(next.run(request).await)
}
