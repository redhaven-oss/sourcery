//! The erasure of a customer: the order stays, without the name and the address.

use app::models::OrderSummary;
use app::testing::{place, shop, sign_in};
use laravel::testing::prelude::*;
use redhaven_tenantry::{TenantModel, central, run};

#[laravel::test]
async fn an_erased_customer_is_gone_and_the_order_stays(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let globex = shop("globex").await?;
    run(&acme, || place("1")).await?;
    run(&globex, || place("1")).await?;
    let ada = sign_in(&app, "acme", "ada").await;
    app.get("http://acme.localhost/customers")
        .with_cookies_from(&ada)
        .await
        .assert_ok()
        .assert_see_text_in_order(&["Grace Hill", "grace@example.com", "1"]);

    app.post("http://acme.localhost/customers/grace")
        .with_cookies_from(&ada)
        .form([("_method", "DELETE")])
        .await
        .assert_redirect_to("/customers");

    for page in ["customers", "orders", "orders/1"] {
        app.get(format!("http://acme.localhost/{page}"))
            .with_cookies_from(&ada)
            .await
            .assert_ok()
            .assert_dont_see_text("Grace Hill")
            .assert_dont_see_text("grace@example.com");
    }
    let order = run(&acme, || OrderSummary::ours().first()).await?.expect("the order");
    assert_eq!((order.item.as_str(), order.name, order.email), ("Teapot", None, None));
    // The events of Acme hold her no more, and the customer `grace` of Globex is another person.
    central(async || {
        app.assert_database_missing("sourcery_personal_values", json!({ "tenant_id": "acme" }))
            .await;
        app.assert_database_has("sourcery_personal_values", json!({ "tenant_id": "globex" }))
            .await;
    })
    .await;

    Ok(())
}
