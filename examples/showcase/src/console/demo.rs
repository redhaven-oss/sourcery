use laravel::console::{Console, command};
use laravel::db;
use laravel::time::Timestamp;
use redhaven_sourcery::{Aggregate, EventSet, Imported, Personal, metadata, stream};
use redhaven_tenantry::{TenantId, TenantModel, run, tenants};
use serde_json::json;

use crate::aggregates::order::{Order, OrderPaid, OrderPlaced, OrderPlacedV1, OrderShipped};
use crate::models::OrderSummary;
use crate::money::{Currency, Money};
use crate::staff::Staff;

const SHOPS: [(&str, &str); 3] = [("acme", "Acme"), ("globex", "Globex"), ("initech", "Initech")];

/// Create the three shops with their demo orders.
#[command("demo:install")]
pub async fn install(console: &mut Console) -> laravel::Result<()> {
    for (id, name) in SHOPS {
        let id: TenantId = id.parse()?;
        if tenants::find(&id).await?.is_none() {
            tenants::create()
                .id(&id)
                .domain(id.as_str())
                .data(json!({ "name": name }))
                .await?;
        }
        // One transaction, so a run that stops in the middle leaves no half of the orders.
        run(&id, || db::transaction(async |_| orders().await)).await?;
        console.success(format!("{name} is ready."));
    }
    Ok(())
}

/// The demo orders of the current shop, unless it has orders.
async fn orders() -> laravel::Result<()> {
    if OrderSummary::ours().exists().await? {
        return Ok(());
    }

    import().await?;

    metadata::add("staff", Staff::Ada);
    stream::<OldOrder>("demo-1")
        .execute(|_| {
            Ok::<_, laravel::Error>(vec![
                OrderPlacedV1 {
                    name: Personal::new("demo-grace", "Grace Hill".to_owned()),
                    email: Personal::new("demo-grace", "grace@example.com".to_owned()),
                    item: "Coffee beans, 1 kg".to_owned(),
                    cents: 2450,
                }
                .into(),
            ])
        })
        .await?;
    stream::<Order>("demo-1").execute(Order::pay).await?;
    metadata::add("staff", Staff::Ben);
    stream::<Order>("demo-1").execute(Order::ship).await?;

    for (id, customer, name, item, cents) in [
        ("demo-2", "demo-omar", "Omar Reyes", "Teapot", 3900),
        ("demo-3", "demo-grace", "Grace Hill", "Paper filters", 650),
    ] {
        let placed = OrderPlaced {
            name: Personal::new(customer, name.to_owned()),
            email: Personal::new(
                customer,
                format!("{}@example.com", customer.trim_start_matches("demo-")),
            ),
            item: item.to_owned(),
            total: Money {
                cents,
                currency: Currency::Usd,
            },
        };
        stream::<Order>(id).execute(|order| order.place(placed.clone())).await?;
    }
    stream::<Order>("demo-2").execute(Order::pay).await?;

    Ok(())
}

/// An order of the shop's system before this app, with its real days. No reactor sees it, so its
/// customer gets no mail.
async fn import() -> laravel::Result<()> {
    let at = |text: &str| text.parse::<Timestamp>();
    let total = Money {
        cents: 1800,
        currency: Currency::Usd,
    };
    let placed = OrderPlaced {
        name: Personal::new("demo-ines", "Ines Costa".to_owned()),
        email: Personal::new("demo-ines", "ines@example.com".to_owned()),
        item: "Milk jug".to_owned(),
        total,
    };
    let imported = stream::<Order>("old-1")
        .import([
            (at("2019-11-28T15:20:00Z")?, placed.into()),
            (at("2019-11-29T09:05:00Z")?, OrderPaid { amount: total }.into()),
            (at("2019-12-02T13:40:00Z")?, OrderShipped {}.into()),
        ])
        .await?;
    if imported == Imported::StreamExists {
        return Err(laravel::Error::msg("the order `old-1` is there already"));
    }
    Ok(())
}

/// The orders as an older version of the app knew them. It placed them without a currency, in the
/// same streams.
#[derive(Default)]
struct OldOrder;

#[derive(EventSet)]
enum OldOrderEvent {
    Placed(OrderPlacedV1),
}

impl Aggregate for OldOrder {
    const NAME: &'static str = "order";
    type Event = OldOrderEvent;

    fn apply(&mut self, _: &OldOrderEvent) {}
}
