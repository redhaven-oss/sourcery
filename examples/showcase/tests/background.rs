//! What runs after the save: the projector of the sales, and the reactor that mails the customer.

use app::aggregates::order::Order;
use app::models::DailySale;
use app::money::{Currency, Money};
use app::testing::{place, shop, sign_in};
use laravel::mail::{self, Message};
use laravel::testing::prelude::*;
use redhaven_sourcery::{personal, stream, testing};
use redhaven_tenantry::{TenantModel, run};

#[laravel::test]
async fn the_sales_of_a_day_follow_in_the_background(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    let ada = sign_in(&app, "acme", "ada").await;
    let sales = || app.get("http://acme.localhost/sales").with_cookies_from(&ada);

    app.travel_to(at("2026-03-01T23:30:00Z"));
    run(&acme, async || {
        for id in ["1", "2"] {
            place(id).await?;
            stream::<Order>(id).execute(Order::pay).await?;
        }
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.travel_to(at("2026-03-02T00:30:00Z"));
    run(&acme, async || {
        place("3").await?;
        stream::<Order>("3").execute(Order::pay).await?;
        stream::<Order>("3").execute(Order::cancel).await
    })
    .await?;
    sales().await.assert_ok().assert_see_text("No sales yet.");

    run(&acme, testing::project).await?;

    sales()
        .await
        .assert_see_text_in_order(&["2026-03-02", "0.00 USD", "2026-03-01", "78.00 USD"]);

    Ok(())
}

#[laravel::test]
async fn a_replay_writes_the_sales_again(app: Application) -> laravel::Result<()> {
    let acme = shop("acme").await?;
    run(&acme, async || {
        place("1").await?;
        stream::<Order>("1").execute(Order::pay).await?;
        testing::project().await?;
        DailySale::ours()
            .update()
            .total(Money {
                cents: 1,
                currency: Currency::Usd,
            })
            .await
    })
    .await?;

    app.command("sourcery:replay sales").await.assert_successful();
    run(&acme, testing::project).await?;

    let sales = run(&acme, || DailySale::ours().get()).await?;
    assert_eq!(sales.len(), 1);
    assert_eq!(sales[0].total.cents, 3900);

    Ok(())
}

#[laravel::test]
async fn a_shipped_order_mails_its_customer(app: Application) -> laravel::Result<()> {
    let _ = app;
    let acme = shop("acme").await?;
    let mail = mail::fake();
    run(&acme, async || {
        place("1").await?;
        stream::<Order>("1").execute(Order::pay).await?;
        testing::react().await?;
        mail.assert_nothing_sent();

        stream::<Order>("1").execute(Order::ship).await?;
        testing::react().await
    })
    .await?;

    mail.assert_sent_times::<Message>(1);
    mail.assert_sent_where::<Message>(|sent| {
        sent.has_to("grace@example.com")
            && sent.subject() == "Your order has shipped"
            && sent.text() == Some("Teapot is on its way to you.")
    });

    Ok(())
}

#[laravel::test]
async fn an_erased_customer_gets_no_mail(app: Application) -> laravel::Result<()> {
    let _ = app;
    let acme = shop("acme").await?;
    let mail = mail::fake();
    run(&acme, async || {
        place("1").await?;
        stream::<Order>("1").execute(Order::pay).await?;
        stream::<Order>("1").execute(Order::ship).await?;
        personal::erase("grace").await?;
        testing::react().await
    })
    .await?;

    mail.assert_nothing_sent();

    Ok(())
}

fn at(time: &str) -> laravel::time::Timestamp {
    time.parse().expect("a time")
}
