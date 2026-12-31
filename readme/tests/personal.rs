//! The Rust examples of personal data in `README.md`.

mod app;

use laravel::db::{self, col, values};
use redhaven_sourcery::{Aggregate, Event, EventSet, Personal, Recorded, projector, stream};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: i64,
    email: Personal<String>,
}

#[derive(EventSet)]
enum OrderEvent {
    Placed(OrderPlaced),
}

#[derive(Default)]
struct Order;

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, _: &OrderEvent) {}
}

struct Customer {
    id: i64,
}

fn placed(total: i64, customer: &Customer, email: String) -> OrderPlaced {
    OrderPlaced {
        total,
        email: Personal::new(customer.id, email),
    }
}

#[projector(name = "orders", erase = forget)]
async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    db::table("orders")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            id: recorded.stream_id.as_str(),
            total: placed.total,
            customer_id: placed.email.person(),
            email: placed.email.get(),
        })
        .await?;
    Ok(())
}

async fn forget(tenant: &str, person: &str) -> laravel::Result<()> {
    db::table("orders")
        .filter(col("tenant_id").eq(tenant) & col("customer_id").eq(person))
        .delete()
        .await?;
    Ok(())
}

async fn emails() -> laravel::Result<Vec<(String, Option<String>)>> {
    db::table("orders").select(["id", "email"]).get().await
}

#[laravel::test(app = app::create)]
async fn an_erasure_takes_the_person_out_of_the_projection() -> laravel::Result<()> {
    let customer = Customer { id: 42 };
    for (id, customer) in [("7", &customer), ("8", &Customer { id: 43 })] {
        let email = format!("{}@example.com", customer.id);
        stream::<Order>(id)
            .execute(|_| {
                Ok::<_, laravel::Error>(vec![placed(2500, customer, email.clone()).into()])
            })
            .await?;
    }
    redhaven_sourcery::testing::project().await?;
    assert_eq!(emails().await?.len(), 2);

    redhaven_sourcery::personal::erase(customer.id).await?;

    let left = ("8".to_owned(), Some("43@example.com".to_owned()));
    assert_eq!(emails().await?, [left]);
    Ok(())
}
