use laravel::prelude::*;
use redhaven_tenantry::require_tenant;

use crate::http::handlers::{customers, home, orders, sales, staff};
use crate::http::middleware::act_as_staff;

pub fn routes(route: &mut Router) {
    route.get("/", home::show);

    route.middleware(require_tenant).group(|route| {
        route.get("/staff", staff::create);
        route.post("/staff", staff::store);

        route.middleware(act_as_staff).group(|route| {
            route.get("/orders", orders::index);
            route.post("/orders", orders::store);
            route.get("/orders/{order_summary}", orders::show);
            route.post("/orders/{order_summary}/pay", orders::pay);
            route.post("/orders/{order_summary}/ship", orders::ship);
            route.post("/orders/{order_summary}/cancel", orders::cancel);

            route.get("/sales", sales::index);

            route.get("/customers", customers::index);
            route.delete("/customers/{customer}", customers::destroy);
        });
    });

    route.fallback(async || laravel::abort(404));
}
