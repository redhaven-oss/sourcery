use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::{MakesHttpRequests, TestResponse};
use redhaven_sourcery::{Personal, stream};
use redhaven_tenantry::{TenantId, tenants};
use serde_json::json;

use crate::aggregates::order::{Order, OrderPlaced};
use crate::money::{Currency, Money};

/// A fresh application for tests, on SQLite, or on the database of `DATABASE_URL` in the shell.
pub fn create() -> Application {
    configure().create()
}

pub fn configure() -> ApplicationBuilder {
    let database =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite://storage/app/test.sqlite?mode=rwc".to_owned());

    crate::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("APP_ENV", "testing"),
            ("APP_DEBUG", "true"),
            ("APP_URL", "http://localhost"),
            ("CACHE_STORE", "memory"),
            ("DATABASE_URL", &database),
            ("MAIL_MAILER", "log"),
            ("QUEUE_CONNECTION", "sync"),
            ("SESSION_DRIVER", "memory"),
        ])
        .refresh_database()
}

/// Creates the test shop `id`, on the host `<id>.localhost`.
pub async fn shop(id: &str) -> laravel::Result<TenantId> {
    let shop = tenants::create()
        .id(&id.parse::<TenantId>()?)
        .domain(id)
        .data(json!({ "name": id }))
        .await?;

    Ok(shop.id)
}

/// Starts the session of a member of the staff at a shop. Pass the response to `with_cookies_from`.
pub async fn sign_in(app: &Application, shop: &str, staff: &str) -> TestResponse {
    let response = app
        .post(format!("http://{shop}.localhost/staff"))
        .form([("staff", staff)])
        .await;
    response.assert_redirect_to("/orders");
    response
}

/// Places the order `id` of a teapot for 39.00 USD at the current shop. The customer is `grace`.
pub async fn place(id: &str) -> laravel::Result<()> {
    let placed = OrderPlaced {
        name: Personal::new("grace", "Grace Hill".to_owned()),
        email: Personal::new("grace", "grace@example.com".to_owned()),
        item: "Teapot".to_owned(),
        total: Money {
            cents: 3900,
            currency: Currency::Usd,
        },
    };
    stream::<Order>(id).execute(|order| order.place(placed.clone())).await?;
    Ok(())
}
