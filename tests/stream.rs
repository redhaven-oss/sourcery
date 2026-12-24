//! A stream's state, and the events that `execute` appends to it.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::*;
use laravel::db::{self, values};
use laravel::http::StatusCode;
use redhaven_sourcery::{Aggregate, Error, Event, EventSet, Executed, stream};
use serde::{Deserialize, Serialize};

#[laravel::test(app = common::create)]
async fn the_versions_of_a_stream_start_at_1_and_have_no_gaps() -> laravel::Result<()> {
    let order = stream::<Order>("7");

    order.execute(|order| order.place(2500)).await?;
    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);

    order
        .execute(|_| {
            Ok::<_, OrderError>(vec![OrderPlaced { total: 500 }.into(), OrderShipped.into()])
        })
        .await?;
    let versions = stored("7").await?;
    assert_eq!(
        versions,
        [
            (1, "order.placed".to_owned()),
            (2, "order.placed".to_owned()),
            (3, "order.shipped".to_owned()),
        ],
    );

    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_state_folds_the_events_of_the_stream_in_order() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    stream::<Order>("7")
        .execute(|order| order.place(500))
        .await?;
    stream::<Order>("7").execute(Order::ship).await?;
    stream::<Order>("8")
        .execute(|order| order.place(100))
        .await?;

    let order: Order = stream::<Order>("7").state().await?;
    assert_eq!(
        order,
        Order {
            total: 3000,
            shipped: true,
            events: 3,
        },
    );
    let other = stream::<Order>("8").state().await?;
    assert_eq!((other.total, other.events), (100, 1));

    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_stream_without_events_has_the_default_state() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;

    let order: Order = stream::<Order>("8").state().await?;

    assert_eq!(order, Order::default());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_command_runs_on_the_state_of_the_stream() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;

    stream::<Order>("7")
        .execute(|order| {
            assert_eq!((order.total, order.events), (2500, 1));
            order.ship()
        })
        .await?;
    let shipped = stream::<Order>("7").execute(Order::ship).await;

    let error = shipped.expect_err("an order ships once");
    assert_eq!(error.downcast_ref(), Some(&OrderError::AlreadyShipped));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_command_without_events_appends_nothing() -> laravel::Result<()> {
    let statements = statements();

    let executed: Executed = stream::<Order>("7")
        .execute(|_| Ok::<_, OrderError>(Vec::new()))
        .await?;

    assert!(format!("{executed:?}").starts_with("Executed"));
    assert_eq!(stored("7").await?, NONE);
    let statements = statements.lock().unwrap();
    assert!(
        !statements.iter().any(|sql| appends(sql)),
        "{statements:#?}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_command_s_error_reaches_the_caller_with_its_type_and_status() -> laravel::Result<()> {
    let error = stream::<Order>("7")
        .execute(Order::ship)
        .await
        .expect_err("an order that isn't placed doesn't ship");

    assert_eq!(error.downcast_ref(), Some(&OrderError::NotPlaced));
    assert_eq!(error.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(error.to_string(), "the order isn't placed");
    assert_eq!(stored("7").await?, NONE);

    let forbidden = stream::<Order>("7")
        .execute(|_| -> laravel::Result<Vec<OrderEvent>> { Err(laravel::abort(403)) })
        .await
        .expect_err("the command aborts");
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    Ok(())
}

async fn ship(id: &str) -> laravel::Result<StatusCode> {
    stream::<Order>(id).execute(Order::ship).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[laravel::test(app = common::create)]
async fn a_handler_returns_the_command_s_error_with_a_question_mark() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    assert_eq!(ship("7").await?, StatusCode::NO_CONTENT);

    let error = ship("7").await.expect_err("an order ships once");

    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert!(error.is::<OrderError>());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_unknown_stored_name_is_an_error_that_names_it() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    write_row("order", "7", 2, "order.refunded", serde_json::json!({})).await?;
    let ran = AtomicUsize::new(0);

    let read = stream::<Order>("7")
        .state()
        .await
        .expect_err("an unknown name");
    let executed = stream::<Order>("7")
        .execute(|order| {
            ran.fetch_add(1, Ordering::Relaxed);
            order.ship()
        })
        .await
        .expect_err("an unknown name");

    for error in [&read, &executed] {
        assert!(
            matches!(
                sourcery(error),
                Error::UnknownEvent { aggregate: "order", event } if event == "order.refunded"
            ),
            "{error}",
        );
        assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    assert_eq!(
        read.to_string(),
        "a stream of `order` holds an event with the stored name `order.refunded`, which no event \
         of the aggregate has; add an event with `#[event(name = \"order.refunded\")]` to its \
         event set",
    );
    assert_eq!(ran.load(Ordering::Relaxed), 0);
    assert_eq!(stored("7").await?.len(), 2);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_payload_that_does_not_fit_its_struct_is_an_error() -> laravel::Result<()> {
    write_row(
        "order",
        "7",
        1,
        "order.placed",
        serde_json::json!({ "total": "many" }),
    )
    .await?;

    let error = stream::<Order>("7")
        .state()
        .await
        .expect_err("a payload that doesn't fit");

    assert!(
        matches!(
            sourcery(&error),
            Error::InvalidPayload { aggregate: "order", event, .. } if event == "order.placed"
        ),
        "{error}",
    );
    assert!(
        error.to_string().starts_with(
            "a stream of `order` holds an event `order.placed` whose payload of shape 1 doesn't \
             deserialize into the struct of that shape: invalid type: string \"many\", expected u64"
        ),
        "{error}",
    );
    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_event_of_a_shape_that_the_program_does_not_know_is_an_error() -> laravel::Result<()> {
    let payload = serde_json::json!({ "total": 1 });
    write_row("order", "7", 1, "order.placed", payload).await?;
    let shaped = async |shape: Option<i32>| {
        db::table("sourcery_events")
            .update(values! { shape: shape })
            .await
    };

    for shape in [2, 0] {
        shaped(Some(shape)).await?;
        let read = stream::<Order>("7").state().await.unwrap_err();
        let command = |order: &Order| order.place(2);
        let executed = stream::<Order>("7").execute(command).await.unwrap_err();
        for error in [&read, &executed] {
            assert_eq!(
                error.to_string(),
                format!(
                    "an event `order.placed` of `order` has the shape {shape}, which this program \
                     doesn't know: a newer version of the program appended it; finish the deploy, \
                     so that each process runs the newer version, and name today's struct of the \
                     event in each event set"
                ),
            );
            assert!(matches!(sourcery(error), Error::NewerShape { .. }));
        }
    }
    assert_eq!(stored("7").await?.len(), 1);
    for shape in [None, Some(1)] {
        shaped(shape).await?;
        assert_eq!(stream::<Order>("7").state().await?.total, 1, "{shape:?}");
    }
    Ok(())
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "grid.marked")]
struct GridMarked {
    cells: BTreeMap<(u8, u8), bool>,
}

#[derive(EventSet, Debug, PartialEq)]
enum GridEvent {
    Marked(GridMarked),
}

#[derive(Default)]
struct Grid;

impl Aggregate for Grid {
    const NAME: &'static str = "grid";
    type Event = GridEvent;

    fn apply(&mut self, _: &GridEvent) {}
}

#[laravel::test(app = common::create)]
async fn an_event_that_does_not_serialize_to_json_is_an_error() -> laravel::Result<()> {
    let statements = statements();
    let marked = GridMarked {
        cells: BTreeMap::from([((1, 2), true)]),
    };
    let events = std::sync::Mutex::new(Some(vec![marked.into()]));

    let error = stream::<Grid>("1")
        .execute(|_| Ok::<_, OrderError>(events.lock().unwrap().take().unwrap_or_default()))
        .await
        .expect_err("a map with tuple keys isn't JSON");

    assert!(
        matches!(
            sourcery(&error),
            Error::InvalidEvent {
                aggregate: "grid",
                event: "grid.marked",
                ..
            }
        ),
        "{error}",
    );
    assert_eq!(
        error.to_string(),
        "the event `grid.marked` of `grid` doesn't serialize to JSON: key must be a string; give \
         its struct a `Serialize` that writes JSON, with text as the keys of each map",
    );
    let statements = statements.lock().unwrap();
    assert!(
        !statements.iter().any(|sql| appends(sql)),
        "{statements:#?}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_id_of_a_string_a_uuid_a_ulid_or_an_integer_names_a_stream() -> laravel::Result<()> {
    let uuid7 = laravel::str::uuid7();
    let ulid = laravel::str::ulid();
    let ids = [
        "order-7".to_owned(),
        uuid7.to_string(),
        ulid.to_string(),
        "42".to_owned(),
        "-1".to_owned(),
    ];

    stream::<Order>("order-7")
        .execute(|order| order.place(1))
        .await?;
    stream::<Order>(uuid7)
        .execute(|order| order.place(2))
        .await?;
    stream::<Order>(ulid)
        .execute(|order| order.place(3))
        .await?;
    stream::<Order>(42_u64)
        .execute(|order| order.place(4))
        .await?;
    stream::<Order>(-1_i64)
        .execute(|order| order.place(5))
        .await?;

    for (id, total) in ids.iter().zip(1..) {
        assert_eq!(stored(id).await?.len(), 1, "{id}");
        assert_eq!(stream::<Order>(id).state().await?.total, total, "{id}");
    }
    assert_eq!(stream::<Order>(&ids[1]).state().await?.total, 2);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_stream_s_id_has_1_to_255_characters() -> laravel::Result<()> {
    let longest = "é".repeat(255);
    stream::<Order>(&longest)
        .execute(|order| order.place(2500))
        .await?;
    assert_eq!(stored(&longest).await?.len(), 1);
    assert_eq!(stream::<Order>(&longest).state().await?.total, 2500);
    stream::<Order>("x").execute(|order| order.place(1)).await?;

    let ran = AtomicUsize::new(0);
    for (id, length) in [(String::new(), 0), ("é".repeat(256), 256)] {
        let read = stream::<Order>(&id)
            .state()
            .await
            .expect_err("an invalid ID");
        let executed = stream::<Order>(&id)
            .execute(|order| {
                ran.fetch_add(1, Ordering::Relaxed);
                order.place(1)
            })
            .await
            .expect_err("an invalid ID");

        for error in [&read, &executed] {
            assert!(
                matches!(sourcery(error), Error::InvalidId { aggregate: "order", length: found } if *found == length),
                "{error}",
            );
            assert_eq!(error.status(), StatusCode::NOT_FOUND);
            assert_eq!(
                error.to_string(),
                format!(
                    "the ID of a stream of `order` has {length} characters, and a stream's ID has \
                     1 to 255; name the stream with a shorter ID, such as a UUID"
                ),
            );
        }
    }
    assert_eq!(ran.load(Ordering::Relaxed), 0);
    Ok(())
}

macro_rules! aggregate_named {
    ($aggregate:ident, $name:expr, $set:ty) => {
        #[derive(Default)]
        struct $aggregate {
            events: usize,
        }

        impl Aggregate for $aggregate {
            const NAME: &'static str = $name;
            type Event = $set;

            fn apply(&mut self, _: &$set) {
                self.events += 1;
            }
        }
    };
}

/// An event set without events, for an aggregate whose stored name no event can start with.
#[derive(EventSet)]
enum Nothing {}

#[derive(Event, Serialize, Deserialize)]
#[event(
    name = "éééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé.p"
)]
struct LongestPlaced;

#[derive(EventSet)]
enum LongestEvent {
    Placed(LongestPlaced),
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "o.placed")]
struct ShortPlaced;

#[derive(EventSet)]
enum ShortEvent {
    Placed(ShortPlaced),
}

const LONGEST_NAME: &str = "éééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé";
const LONGEST_WITH_EVENTS: &str = "éééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé";
const LONGER_NAME: &str = "ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé";

aggregate_named!(Unnamed, "", Nothing);
aggregate_named!(Longest, LONGEST_NAME, Nothing);
aggregate_named!(LongestWithEvents, LONGEST_WITH_EVENTS, LongestEvent);
aggregate_named!(Longer, LONGER_NAME, Nothing);
aggregate_named!(Short, "o", ShortEvent);

fn none<A>() -> impl Fn(&A) -> Result<Vec<Nothing>, OrderError> {
    |_| Ok(vec![])
}

#[laravel::test(app = common::create)]
async fn an_aggregate_s_stored_name_has_1_to_128_characters() -> laravel::Result<()> {
    assert_eq!(LONGEST_NAME.chars().count(), 128);
    assert_eq!(LONGER_NAME.chars().count(), 129);
    assert_eq!(LongestPlaced::NAME.chars().count(), 128);
    stream::<Longest>("7").execute(none()).await?;
    assert_eq!(stream::<Longest>("7").state().await?.events, 0);
    stream::<LongestWithEvents>("7")
        .execute(|_| Ok::<_, OrderError>(vec![LongestPlaced.into()]))
        .await?;
    assert_eq!(stream::<LongestWithEvents>("7").state().await?.events, 1);
    stream::<Short>("7")
        .execute(|_| Ok::<_, OrderError>(vec![ShortPlaced.into()]))
        .await?;
    assert_eq!(stream::<Short>("7").state().await?.events, 1);

    let unnamed = [
        stream::<Unnamed>("7").state().await.err(),
        stream::<Unnamed>("7").execute(none()).await.err(),
        stream::<Unnamed>("").execute(none()).await.err(),
    ];
    let longer = [
        stream::<Longer>("7").state().await.err(),
        stream::<Longer>("7").execute(none()).await.err(),
    ];

    for (errors, name) in [(&unnamed[..], ""), (&longer[..], LONGER_NAME)] {
        for error in errors {
            let error = error.as_ref().expect("an invalid name");
            assert!(
                matches!(sourcery(error), Error::InvalidName { name: found } if *found == name),
                "{error}",
            );
            assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }
    assert_eq!(
        unnamed[0].as_ref().unwrap().to_string(),
        "the stored name of the aggregate `` has 0 characters, and a stored name has 1 to 128; \
         give the aggregate a `NAME` of 1 to 128 characters, such as `\"order\"`",
    );
    assert!(
        longer[0]
            .as_ref()
            .unwrap()
            .to_string()
            .contains("has 129 characters, and a stored name has 1 to 128"),
    );
    Ok(())
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(
    name = "long.ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé"
)]
struct LongNamed;

#[derive(EventSet, Debug, PartialEq)]
enum LongEvent {
    Named(LongNamed),
}

#[derive(Default)]
struct Long {
    events: usize,
}

impl Aggregate for Long {
    const NAME: &'static str = "long";
    type Event = LongEvent;

    fn apply(&mut self, _: &LongEvent) {
        self.events += 1;
    }
}

#[laravel::test(app = common::create)]
async fn an_event_s_stored_name_of_128_characters_reads_back() -> laravel::Result<()> {
    assert_eq!(LongNamed::NAME.chars().count(), 128);

    stream::<Long>("7")
        .execute(|_| Ok::<_, OrderError>(vec![LongNamed.into()]))
        .await?;

    assert_eq!(stream::<Long>("7").state().await?.events, 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn events_appended_in_a_transaction_that_rolls_back_are_gone() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;

    let rolled_back: laravel::Result<()> = db::transaction(async |_| {
        stream::<Order>("7").execute(Order::ship).await?;
        assert!(stream::<Order>("7").state().await?.shipped);
        Err(laravel::abort(500))
    })
    .await;

    assert!(rolled_back.is_err());
    let order = stream::<Order>("7").state().await?;
    assert_eq!((order.shipped, order.events), (false, 1));
    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_append_runs_inside_a_transaction() -> laravel::Result<()> {
    let statements = statements();

    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    db::transaction(async |_| stream::<Order>("7").execute(Order::ship).await).await?;

    let statements = statements.lock().unwrap();
    let opens = |sql: &str| sql.starts_with("BEGIN") || sql.starts_with("SAVEPOINT");
    let closes = |sql: &str| sql.starts_with("COMMIT") || sql.starts_with("RELEASE");
    let mut depth = 0;
    let mut appended = 0;
    for sql in statements.iter() {
        if opens(sql) {
            depth += 1;
        } else if closes(sql) {
            depth -= 1;
        } else if appends(sql) {
            appended += 1;
            assert!(
                depth > 0,
                "an append outside a transaction: {statements:#?}"
            );
        }
    }
    assert_eq!(appended, 2, "{statements:#?}");
    assert_eq!(depth, 0, "{statements:#?}");
    Ok(())
}

#[test]
fn the_future_of_execute_and_of_state_can_move_to_another_thread() {
    fn sends<T: Send>(_: &T) {}
    let order = stream::<Order>("7");

    sends(&order.execute(|order| order.place(2500)));
    sends(&order.state());
}
