//! The pages of the orders: the form, the list, the commands, and the history.

use app::models::OrderSummary;
use app::testing::{place, shop, sign_in};
use laravel::testing::prelude::*;
use redhaven_tenantry::{TenantModel, run};

#[laravel::test]
async fn a_placed_order_is_in_the_list_at_once(app: Application) -> laravel::Result<()> {
    shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;

    app.post("http://acme.localhost/orders")
        .with_cookies_from(&ada)
        .form([
            ("name", "<b>Grace</b>"),
            ("email", "Grace@Example.com"),
            ("item", "Teapot"),
            ("total", "39.05"),
            ("currency", "USD"),
        ])
        .await
        .assert_redirect_to("/orders")
        .assert_session_has("status", "The order is placed.");

    app.get("http://acme.localhost/orders")
        .with_cookies_from(&ada)
        .await
        .assert_ok()
        .assert_see_text_in_order(&["Teapot", "<b>Grace</b>", "placed", "39.05 USD"])
        .assert_dont_see_html("<b>Grace</b>");

    Ok(())
}

#[laravel::test]
async fn an_invalid_order_is_not_placed(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;

    app.post("http://acme.localhost/orders")
        .with_cookies_from(&ada)
        .from("/orders")
        .form([
            ("name", ""),
            ("email", "grace"),
            ("item", ""),
            ("total", "0.001"),
            ("currency", "GBP"),
        ])
        .await
        .assert_redirect_back_with_errors(&["name", "email", "item", "total", "currency"]);

    assert!(!run(&acme, || OrderSummary::ours().exists()).await?);

    Ok(())
}

#[laravel::test]
async fn orders_of_one_address_belong_to_one_customer(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;

    for email in ["grace@example.com", "GRACE@example.com", "omar@example.com"] {
        app.post("http://acme.localhost/orders")
            .with_cookies_from(&ada)
            .form([
                ("name", "Customer"),
                ("email", email),
                ("item", "Teapot"),
                ("total", "39"),
                ("currency", "EUR"),
            ])
            .await
            .assert_redirect_to("/orders");
    }

    let orders = run(&acme, || OrderSummary::ours().order_by(OrderSummary::id).get()).await?;
    assert_eq!(orders[0].customer_id, orders[1].customer_id);
    assert_ne!(orders[0].customer_id, orders[2].customer_id);

    Ok(())
}

#[laravel::test]
async fn the_history_shows_who_did_what(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;
    let ben = sign_in(&app, "acme", "ben").await;
    run(&acme, || place("1")).await?;

    for (staff, command) in [(&ada, "pay"), (&ben, "ship")] {
        app.post(format!("http://acme.localhost/orders/1/{command}"))
            .with_cookies_from(staff)
            .await
            .assert_redirect_to("/orders/1")
            .assert_session_missing("refused");
    }

    app.get("http://acme.localhost/orders/1")
        .with_cookies_from(&ada)
        .await
        .assert_ok()
        .assert_see_text_in_order(&[
            "shipped",
            "History",
            "Ben shipped the order",
            "Ada took the payment (39.00 USD)",
        ]);

    Ok(())
}

/// Both have the page of the unpaid order open, and both press "Pay".
#[laravel::test]
async fn the_second_of_two_people_learns_that_the_first_was_faster(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;
    let ben = sign_in(&app, "acme", "ben").await;
    run(&acme, || place("1")).await?;

    app.post("http://acme.localhost/orders/1/pay")
        .with_cookies_from(&ben)
        .await
        .assert_session_has("status", "The order is paid.");
    app.post("http://acme.localhost/orders/1/pay")
        .with_cookies_from(&ada)
        .from("/orders/1")
        .await
        .assert_redirect_to("/orders/1")
        .assert_session_has("refused", "This order is paid already.");

    app.get("http://acme.localhost/orders/1")
        .with_cookies_from(&ada)
        .await
        .assert_see_text("This order is paid already.")
        .assert_see_text("Ben took the payment")
        .assert_dont_see_text("Ada took the payment");

    Ok(())
}

#[laravel::test]
async fn a_cancelled_order_is_refunded(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;
    run(&acme, || place("1")).await?;

    for command in ["pay", "cancel"] {
        app.post(format!("http://acme.localhost/orders/1/{command}"))
            .with_cookies_from(&ada)
            .await
            .assert_session_missing("refused");
    }

    app.get("http://acme.localhost/orders/1")
        .with_cookies_from(&ada)
        .await
        .assert_see_text("Ada cancelled the order (39.00 USD)");

    Ok(())
}
