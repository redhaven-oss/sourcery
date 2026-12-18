//! The harness: given events, when a command runs, then expect events or an error.

use std::fmt;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};

use redhaven_sourcery::testing::given;
use redhaven_sourcery::{Aggregate, Event, EventSet};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: u64,
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.shipped")]
struct OrderShipped;

#[derive(EventSet, Debug, PartialEq)]
enum OrderEvent {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

#[derive(Default)]
struct Order {
    total: u64,
    shipped: bool,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Placed(placed) => self.total = placed.total,
            OrderEvent::Shipped(_) => self.shipped = true,
        }
    }
}

#[derive(Debug, PartialEq)]
enum OrderError {
    NotPlaced,
    AlreadyPlaced,
    AlreadyShipped,
}

impl Order {
    fn ship(&self) -> Result<Vec<OrderEvent>, OrderError> {
        if self.total == 0 {
            return Err(OrderError::NotPlaced);
        }
        if self.shipped {
            return Err(OrderError::AlreadyShipped);
        }
        Ok(vec![OrderShipped.into()])
    }

    fn place(&self, total: u64) -> Result<Vec<OrderEvent>, OrderError> {
        if self.total > 0 {
            return Err(OrderError::AlreadyPlaced);
        }
        if total == 0 {
            return Ok(Vec::new());
        }
        Ok(vec![OrderPlaced { total }.into()])
    }

    fn ship_with_label(&self, printer: &str) -> Result<Vec<OrderEvent>, LabelError> {
        if printer.is_empty() {
            return Err(LabelError(io::Error::other("no printer")));
        }
        self.ship()
            .map_err(|error| LabelError(io::Error::other(format!("{error:?}"))))
    }
}

/// An error with `Debug` and no `PartialEq`, as an error that wraps `io::Error` is.
#[derive(Debug)]
struct LabelError(io::Error);

impl fmt::Display for LabelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the label didn't print: {}", self.0)
    }
}

/// The message of the failure of `test`.
fn failure(test: impl FnOnce()) -> String {
    let panic = catch_unwind(AssertUnwindSafe(test)).expect_err("the expectation fails");
    panic
        .downcast_ref::<String>()
        .cloned()
        .expect("the failure is a message")
}

#[test]
fn then_passes_when_the_command_returns_the_events() {
    given::<Order>([OrderPlaced { total: 2500 }.into()])
        .when(Order::ship)
        .then([OrderShipped.into()]);
    given::<Order>([])
        .when(|order| order.place(2500))
        .then([OrderPlaced { total: 2500 }.into()]);
    given::<Order>([]).when(|order| order.place(0)).then([]);
}

#[test]
fn then_error_passes_when_the_command_fails_with_the_error() {
    given::<Order>([])
        .when(Order::ship)
        .then_error(OrderError::NotPlaced);
    given::<Order>([OrderPlaced { total: 2500 }.into(), OrderShipped.into()])
        .when(Order::ship)
        .then_error(OrderError::AlreadyShipped);
    given::<Order>([OrderPlaced { total: 2500 }.into()])
        .when(|order| order.place(4000))
        .then_error(OrderError::AlreadyPlaced);
}

#[test]
fn the_command_runs_on_the_state_of_each_given_event_in_order() {
    given::<Order>([
        OrderPlaced { total: 2500 }.into(),
        OrderShipped.into(),
        OrderPlaced { total: 4000 }.into(),
    ])
    .when(|order| {
        assert_eq!((order.total, order.shipped), (4000, true));
        order.ship()
    })
    .then_error(OrderError::AlreadyShipped);
}

#[test]
fn then_fails_when_the_command_returns_other_events() {
    let other = failure(|| {
        given::<Order>([OrderPlaced { total: 2500 }.into()])
            .when(Order::ship)
            .then([]);
    });
    let more = failure(|| {
        given::<Order>([OrderPlaced { total: 2500 }.into()])
            .when(Order::ship)
            .then([OrderShipped.into(), OrderShipped.into()]);
    });

    assert_eq!(
        other,
        "the command returned other events than the test expected\n  \
         expected events: []\n  \
         returned events: [Shipped(OrderShipped)]",
    );
    assert_eq!(
        more,
        "the command returned other events than the test expected\n  \
         expected events: [Shipped(OrderShipped), Shipped(OrderShipped)]\n  \
         returned events: [Shipped(OrderShipped)]",
    );
}

#[test]
fn then_fails_when_the_command_fails() {
    let message = failure(|| {
        given::<Order>([])
            .when(Order::ship)
            .then([OrderShipped.into()]);
    });

    assert_eq!(
        message,
        "the command failed, and the test expected events\n  \
         expected events: [Shipped(OrderShipped)]\n  \
         failed with:     NotPlaced",
    );
}

#[test]
fn then_error_fails_when_the_command_returns_events() {
    let message = failure(|| {
        given::<Order>([OrderPlaced { total: 2500 }.into()])
            .when(Order::ship)
            .then_error(OrderError::AlreadyShipped);
    });

    assert_eq!(
        message,
        "the command returned events, and the test expected an error\n  \
         expected error:  AlreadyShipped\n  \
         returned events: [Shipped(OrderShipped)]",
    );
}

#[test]
fn then_error_fails_when_the_command_fails_with_another_error() {
    let message = failure(|| {
        given::<Order>([])
            .when(Order::ship)
            .then_error(OrderError::AlreadyShipped);
    });

    assert_eq!(
        message,
        "the command failed with another error than the test expected\n  \
         expected error:  AlreadyShipped\n  \
         failed with:     NotPlaced",
    );
}

#[test]
fn then_takes_a_command_whose_error_has_no_partial_eq() {
    given::<Order>([OrderPlaced { total: 2500 }.into()])
        .when(|order| order.ship_with_label("front desk"))
        .then([OrderShipped.into()]);
    let message = failure(|| {
        given::<Order>([OrderPlaced { total: 2500 }.into()])
            .when(|order| order.ship_with_label(""))
            .then([OrderShipped.into()]);
    });

    assert_eq!(
        message,
        "the command failed, and the test expected events\n  \
         expected events: [Shipped(OrderShipped)]\n  \
         failed with:     LabelError(Custom { kind: Other, error: \"no printer\" })",
    );
    assert_eq!(
        LabelError(io::Error::other("no printer")).to_string(),
        "the label didn't print: no printer",
    );
}
