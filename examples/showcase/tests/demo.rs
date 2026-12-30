//! The command `demo:install`, with an order in the shape of an older version of the app.

use app::models::OrderSummary;
use app::testing::sign_in;
use laravel::testing::prelude::*;
use redhaven_tenantry::{TenantModel, central, run};

#[laravel::test]
async fn demo_install_can_run_twice(app: Application) -> laravel::Result<()> {
    for _ in 0..2 {
        app.command("demo:install")
            .await
            .assert_successful()
            .assert_error_output_contains("Initech is ready.");

        for shop in ["acme", "globex", "initech"] {
            assert_eq!(run(&shop.parse()?, || OrderSummary::ours().count()).await?, 3);
        }
    }

    Ok(())
}

#[laravel::test]
async fn an_order_of_the_older_shape_reads_as_one_in_euros(app: Application) -> laravel::Result<()> {
    app.command("demo:install").await.assert_successful();

    central(async || {
        app.assert_database_has(
            "sourcery_events",
            json!({ "tenant_id": "acme", "stream_id": "demo-1", "event": "order.placed", "shape": 1 }),
        )
        .await;
    })
    .await;

    let ada = sign_in(&app, "acme", "ada").await;
    app.get("http://acme.localhost/orders/demo-1")
        .with_cookies_from(&ada)
        .await
        .assert_ok()
        .assert_see_text("24.50 EUR")
        .assert_see_text("Ada placed the order (24.50 EUR)");

    Ok(())
}
