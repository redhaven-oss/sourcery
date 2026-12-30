//! The shops as tenants: the central page, and that no shop sees or changes the order of another.

use app::models::OrderSummary;
use app::testing::{place, shop, sign_in};
use laravel::testing::prelude::*;
use redhaven_tenantry::{TenantModel, run};

#[laravel::test]
async fn the_central_host_links_to_each_shop(app: Application) -> laravel::Result<()> {
    shop("acme").await?;
    shop("globex").await?;

    app.get("http://localhost/")
        .await
        .assert_ok()
        .assert_see_html(r#"href="http://acme.localhost/orders""#)
        .assert_see_html(r#"href="http://globex.localhost/orders""#);
    app.get("http://localhost/orders").await.assert_not_found();

    Ok(())
}

#[laravel::test]
async fn the_desk_asks_who_you_are(app: Application) -> laravel::Result<()> {
    shop("acme").await?;

    app.get("http://acme.localhost/orders")
        .await
        .assert_redirect_to("/staff");
    app.get("http://acme.localhost/staff")
        .await
        .assert_ok()
        .assert_see_text_in_order(&["Ada", "Ben", "Cleo"]);
    app.post("http://acme.localhost/staff")
        .from("/staff")
        .form([("staff", "mallory")])
        .await
        .assert_redirect_back_with_errors(&["staff"]);

    Ok(())
}

#[laravel::test]
async fn a_shop_never_sees_or_changes_the_order_of_another(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    shop("globex").await?;
    run(&acme, || place("1")).await?;
    let globex = sign_in(&app, "globex", "ada").await;

    for page in ["orders", "customers"] {
        app.get(format!("http://globex.localhost/{page}"))
            .with_cookies_from(&globex)
            .await
            .assert_ok()
            .assert_dont_see_text("Grace Hill");
    }
    app.get("http://globex.localhost/orders/1")
        .with_cookies_from(&globex)
        .await
        .assert_not_found();
    for command in ["pay", "ship", "cancel"] {
        app.post(format!("http://globex.localhost/orders/1/{command}"))
            .with_cookies_from(&globex)
            .await
            .assert_not_found();
    }
    app.delete("http://globex.localhost/customers/grace")
        .with_cookies_from(&globex)
        .await
        .assert_not_found();

    let order = run(&acme, || OrderSummary::ours().first()).await?.expect("the order");
    assert_eq!(
        (order.status.as_str(), order.name.as_deref()),
        ("placed", Some("Grace Hill"))
    );

    Ok(())
}

#[laravel::test]
async fn two_shops_can_have_an_order_with_the_same_id(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let globex = shop("globex").await?;
    run(&acme, || place("1")).await?;
    run(&globex, || place("1")).await?;
    let ada = sign_in(&app, "acme", "ada").await;

    app.post("http://acme.localhost/orders/1/pay")
        .with_cookies_from(&ada)
        .await
        .assert_redirect_to("/orders/1");

    for (shop, status) in [(&acme, "paid"), (&globex, "placed")] {
        let order = run(shop, || OrderSummary::ours().first()).await?.expect("an order");
        assert_eq!(order.status, status);
    }

    Ok(())
}
