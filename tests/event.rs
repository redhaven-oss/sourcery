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
