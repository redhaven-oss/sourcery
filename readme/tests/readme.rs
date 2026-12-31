//! The Rust examples of `README.md`, each in a test or in code that a test runs. `sync.rs` and
//! `personal.rs` hold the ones that name the projector `orders` again.

mod app;

use laravel::db::{self, values};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, projector};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: i64,
}

#[derive(EventSet, Debug, PartialEq)]
enum OrderEvent {
    Placed(OrderPlaced),
}

#[derive(Default)]
struct Order {
    placed: bool,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Placed(_) => self.placed = true,
        }
    }
}

impl Order {
    fn place(&self, total: i64) -> laravel::Result<Vec<OrderEvent>> {
        if self.placed {
            return Err(laravel::Error::msg("the order is placed already"));
        }
        Ok(vec![OrderPlaced { total }.into()])
    }
}

/// Keeps the application's table `orders`.
#[projector(name = "orders")]
async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    match event {
        OrderEvent::Placed(placed) => {
            db::table("orders")
                .insert(values! {
                    tenant_id: recorded.tenant.as_str(),
                    id: recorded.stream_id.as_str(),
                    total: placed.total,
                })
                .await?;
        }
    }
    Ok(())
}

#[laravel::test(app = app::create)]
async fn a_command_places_an_order_once() -> laravel::Result<()> {
    let id = 7;
    redhaven_sourcery::stream::<Order>(id)
        .execute(|order| order.place(2500))
        .await?;

    let order = redhaven_sourcery::stream::<Order>(id);
    let error = order.execute(|order| order.place(2500)).await.unwrap_err();
    assert_eq!(error.to_string(), "the order is placed already");
    Ok(())
}

mod a_reactor {
    use std::sync::Mutex;

    use redhaven_sourcery::{reactor, stream, testing};

    use super::*;

    static SENT: Mutex<Vec<(String, i64)>> = Mutex::new(Vec::new());

    async fn send_receipt(order: &str, total: i64) -> laravel::Result<()> {
        SENT.lock().unwrap().push((order.to_owned(), total));
        std::future::ready(Ok(())).await
    }

    #[reactor(name = "order-mail")]
    async fn order_mail(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
        let OrderEvent::Placed(placed) = event;
        send_receipt(&recorded.stream_id, placed.total).await
    }

    #[laravel::test(app = app::create)]
    async fn an_order_sends_one_receipt() -> laravel::Result<()> {
        stream::<Order>("7")
            .execute(|order| order.place(2500))
            .await?;
        testing::react().await?;
        testing::react().await?;

        assert_eq!(*SENT.lock().unwrap(), [("7".to_owned(), 2500)]);
        Ok(())
    }
}

mod who_did_it_and_history {
    use std::sync::Mutex;

    use laravel::db::col;
    use redhaven_sourcery::{stream, testing};

    use super::*;

    struct User {
        id: i64,
    }

    static READ: Mutex<Vec<Option<i64>>> = Mutex::new(Vec::new());

    #[projector(name = "users")]
    async fn users(_: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
        let user: Option<i64> = recorded.metadata("user_id");
        READ.lock().unwrap().push(user);
        std::future::ready(Ok(())).await
    }

    #[projector(name = "activity", clear = clear_activity)]
    async fn activity(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
        let Some(user) = recorded.metadata::<i64>("user_id") else {
            return Ok(());
        };
        let OrderEvent::Placed(placed) = event;
        db::table("activity")
            .insert(values! {
                tenant_id: recorded.tenant.as_str(),
                position: recorded.position,
                user_id: user,
                what: format!("placed order {} of {}", recorded.stream_id, placed.total),
            })
            .await?;
        Ok(())
    }

    async fn clear_activity(tenant: &str) -> laravel::Result<()> {
        db::table("activity")
            .filter(col("tenant_id").eq(tenant))
            .delete()
            .await?;
        Ok(())
    }

    async fn show(id: i64) -> laravel::Result<()> {
        let page = stream::<Order>(id).history(50).await?;
        for past in &page {
            let user: Option<i64> = past.metadata("user_id");
            match &past.event {
                Ok(OrderEvent::Placed(placed)) => {
                    println!("{} {user:?} placed {}", past.appended_at, placed.total);
                }
                Err(_) => println!("{} an event that this version can't show", past.appended_at),
            }
        }
        if let Some(last) = page.last() {
            let older = stream::<Order>(id).history_before(last.version, 50).await?;
            println!("the next page has {} events", older.len());
        }
        Ok(())
    }

    #[laravel::test(app = app::create)]
    async fn the_projectors_read_who_placed_the_order() -> laravel::Result<()> {
        let user = User { id: 7 };
        redhaven_sourcery::metadata::add("user_id", user.id);
        stream::<Order>(1)
            .execute(|order| order.place(2500))
            .await?;
        testing::project().await?;

        show(1).await?;
        assert!(READ.lock().unwrap().contains(&Some(7)));
        let rows: Vec<(i64, String)> = db::table("activity")
            .select(["user_id", "what"])
            .get()
            .await?;
        assert_eq!(rows, [(7, "placed order 1 of 2500".to_owned())]);
        clear_activity("").await?;
        assert_eq!(db::table("activity").count().await?, 0);
        Ok(())
    }
}

mod import_old_data {
    use laravel::time::Timestamp;
    use redhaven_sourcery::{Imported, stream};

    use super::{Aggregate, Deserialize, Event, EventSet, OrderPlaced, Serialize, app};

    #[derive(Event, Serialize, Deserialize)]
    #[event(name = "order.shipped")]
    struct OrderShipped {}

    #[derive(EventSet)]
    enum OrderEvent {
        Placed(OrderPlaced),
        Shipped(OrderShipped),
    }

    #[derive(Default)]
    struct Order {
        total: i64,
        shipped: bool,
    }

    impl Aggregate for Order {
        const NAME: &'static str = "order";
        type Event = OrderEvent;

        fn apply(&mut self, event: &OrderEvent) {
            match event {
                OrderEvent::Placed(placed) => self.total += placed.total,
                OrderEvent::Shipped(_) => self.shipped = true,
            }
        }
    }

    /// A row of the older system.
    struct Old {
        id: i64,
        total: i64,
        placed_at: Timestamp,
        shipped_at: Timestamp,
    }

    async fn import(old: &Old) -> laravel::Result<()> {
        let imported = stream::<Order>(old.id)
            .import([
                (old.placed_at, OrderPlaced { total: old.total }.into()),
                (old.shipped_at, OrderShipped {}.into()),
            ])
            .await?;
        if imported == Imported::StreamExists {
            println!("the order {} is there already", old.id);
        }
        Ok(())
    }

    #[laravel::test(app = app::create)]
    async fn an_old_order_comes_in_once() -> laravel::Result<()> {
        let old = Old {
            id: 7,
            total: 2500,
            placed_at: "2015-03-01T10:00:00Z".parse()?,
            shipped_at: "2015-03-02T10:00:00Z".parse()?,
        };
        import(&old).await?;
        import(&old).await?;

        let order = stream::<Order>(7).state().await?;
        assert_eq!((order.total, order.shipped), (2500, true));
        Ok(())
    }
}

mod snapshots {
    use redhaven_sourcery::{Snapshots, stream};

    use super::*;

    #[derive(Event, Serialize, Deserialize)]
    #[event(name = "account.credited")]
    struct Credited {
        cents: i64,
    }

    #[derive(EventSet)]
    enum AccountEvent {
        Credited(Credited),
    }

    #[derive(Default, PartialEq, Serialize, Deserialize)]
    struct Account {
        cents: i64,
    }

    impl Aggregate for Account {
        const NAME: &'static str = "account";
        const SNAPSHOTS: Option<Snapshots<Self>> = Snapshots::ON;
        type Event = AccountEvent;

        fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
            self.cents += credited.cents;
        }
    }

    #[laravel::test(app = app::create)]
    async fn a_long_stream_loads_from_its_saved_state() -> laravel::Result<()> {
        let account = stream::<Account>("7");
        account
            .execute(|_| {
                Ok::<_, laravel::Error>((0..1000).map(|_| Credited { cents: 1 }.into()).collect())
            })
            .await?;

        assert_eq!(account.state().await?.cents, 1000);
        assert_eq!(db::table("sourcery_snapshots").count().await?, 1);
        assert_eq!(account.state().await?.cents, 1000);
        Ok(())
    }
}

mod tests {
    use redhaven_sourcery::stream;

    use super::*;

    #[laravel::test(app = app::create)]
    async fn the_projector_writes_the_order() -> laravel::Result<()> {
        stream::<Order>("7")
            .execute(|order| order.place(2500))
            .await?;
        redhaven_sourcery::testing::project().await?;
        assert_eq!(db::table("orders").count().await?, 1);
        Ok(())
    }
}
