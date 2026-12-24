//! Events and event sets, through the derives.

use redhaven_sourcery::{Event, EventSet};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: u64,
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.shipped")]
struct OrderShipped;

mod refunds {
    use redhaven_sourcery::Event;
    use serde::{Deserialize, Serialize};

    #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
    #[event(name = "order.refunded")]
    pub struct OrderRefunded(pub u64);
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.noted")]
struct OrderNoted {
    note: String,
}

#[derive(EventSet, Debug, PartialEq)]
enum OrderEvent {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
    Refunded(refunds::OrderRefunded),
    Noted(OrderNoted),
}

#[derive(EventSet)]
enum NoEvent {}

#[test]
fn an_event_has_the_stored_name_of_its_attribute() {
    assert_eq!(OrderPlaced::NAME, "order.placed");
    assert_eq!(OrderShipped::NAME, "order.shipped");
    assert_eq!(refunds::OrderRefunded::NAME, "order.refunded");
    assert_eq!(OrderNoted::NAME, "order.noted");
}

#[test]
fn an_event_set_names_its_events_in_the_order_of_its_variants() {
    assert_eq!(
        OrderEvent::NAMES,
        [
            "order.placed",
            "order.shipped",
            "order.refunded",
            "order.noted"
        ],
    );
    assert_eq!(NoEvent::NAMES, [] as [&str; 0]);
}

#[test]
fn an_event_of_a_set_has_the_stored_name_of_the_event_it_holds() {
    let events = [
        OrderEvent::Placed(OrderPlaced { total: 2500 }),
        OrderEvent::Shipped(OrderShipped),
        OrderEvent::Refunded(refunds::OrderRefunded(2500)),
        OrderEvent::Noted(OrderNoted {
            note: "Leave it at the door".to_owned(),
        }),
    ];

    let names: Vec<_> = events.iter().map(EventSet::name).collect();
    assert_eq!(names, OrderEvent::NAMES);
}

#[test]
fn an_event_set_converts_from_each_of_its_events() {
    assert_eq!(
        OrderEvent::from(OrderPlaced { total: 2500 }),
        OrderEvent::Placed(OrderPlaced { total: 2500 }),
    );
    assert_eq!(
        OrderEvent::from(OrderShipped),
        OrderEvent::Shipped(OrderShipped)
    );
    let refunded: OrderEvent = refunds::OrderRefunded(2500).into();
    assert_eq!(refunded, OrderEvent::Refunded(refunds::OrderRefunded(2500)));
    let noted: OrderEvent = OrderNoted {
        note: "Leave it at the door".to_owned(),
    }
    .into();
    assert_eq!(
        noted,
        OrderEvent::Noted(OrderNoted {
            note: "Leave it at the door".to_owned(),
        }),
    );
}

#[test]
fn an_event_of_a_set_gives_its_payload_as_json() {
    let payloads: Vec<_> = [
        OrderEvent::Placed(OrderPlaced { total: 2500 }),
        OrderEvent::Shipped(OrderShipped),
        OrderEvent::Refunded(refunds::OrderRefunded(2500)),
        OrderEvent::Noted(OrderNoted {
            note: "Leave it at the door".to_owned(),
        }),
    ]
    .iter()
    .map(|event| event.payload().unwrap())
    .collect();

    assert_eq!(
        payloads,
        [
            serde_json::json!({ "total": 2500 }),
            serde_json::Value::Null,
            serde_json::json!(2500),
            serde_json::json!({ "note": "Leave it at the door" }),
        ],
    );
}

#[test]
fn an_event_set_builds_each_event_from_its_stored_name_and_payload() {
    let events = [
        OrderEvent::Placed(OrderPlaced { total: 2500 }),
        OrderEvent::Shipped(OrderShipped),
        OrderEvent::Refunded(refunds::OrderRefunded(2500)),
        OrderEvent::Noted(OrderNoted {
            note: "Leave it at the door".to_owned(),
        }),
    ];

    for event in events {
        let read = OrderEvent::from_stored(event.name(), event.shape(), event.payload().unwrap());
        assert_eq!(read.map(Result::unwrap), Some(event));
    }
}

#[test]
fn an_event_set_knows_only_the_stored_names_of_its_events() {
    let payload = serde_json::json!({ "total": 2500 });

    for unknown in ["order.cancelled", "Order.placed", "order.placed ", ""] {
        assert!(
            OrderEvent::from_stored(unknown, 1, payload.clone()).is_none(),
            "{unknown:?}"
        );
    }
    assert!(NoEvent::from_stored("order.placed", 1, payload).is_none());
}

#[test]
fn a_payload_that_does_not_fit_the_struct_of_its_event_is_an_error() {
    let read = OrderEvent::from_stored("order.placed", 1, serde_json::json!({ "total": "many" }));

    let error = read
        .expect("a known name")
        .expect_err("a payload that doesn't fit");
    assert_eq!(
        error.to_string(),
        "invalid type: string \"many\", expected u64"
    );
}
