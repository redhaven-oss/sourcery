//! The rules of an order, without a database: events, a command, and what it returns.

use app::aggregates::order::{
    Order, OrderCancelled, OrderError, OrderEvent, OrderPaid, OrderPlaced, OrderPlacedV1, OrderShipped,
};
use app::money::{Currency, Money};
use redhaven_sourcery::Personal;
use redhaven_sourcery::testing::given;

const TOTAL: Money = Money {
    cents: 3900,
    currency: Currency::Usd,
};

fn order_placed() -> OrderPlaced {
    OrderPlaced {
        name: Personal::new("grace", "Grace Hill".to_owned()),
        email: Personal::new("grace", "grace@example.com".to_owned()),
        item: "Teapot".to_owned(),
        total: TOTAL,
    }
}

fn placed() -> OrderEvent {
    order_placed().into()
}

fn paid() -> OrderEvent {
    OrderPaid { amount: TOTAL }.into()
}

fn shipped() -> OrderEvent {
    OrderShipped {}.into()
}

fn cancelled(refund: Option<Money>) -> OrderEvent {
    OrderCancelled { refund }.into()
}

#[test]
fn an_order_is_placed_once() {
    given::<Order>([])
        .when(|order| order.place(order_placed()))
        .then([placed()]);
    given::<Order>([placed()])
        .when(|order| order.place(order_placed()))
        .then_error(OrderError::AlreadyPlaced);
}

#[test]
fn an_order_is_paid_once() {
    given::<Order>([]).when(Order::pay).then_error(OrderError::NotPlaced);
    given::<Order>([placed()]).when(Order::pay).then([paid()]);
    given::<Order>([placed(), paid()])
        .when(Order::pay)
        .then_error(OrderError::AlreadyPaid);
    given::<Order>([placed(), cancelled(None)])
        .when(Order::pay)
        .then_error(OrderError::Cancelled);
}

#[test]
fn an_order_ships_once_and_only_after_the_payment() {
    given::<Order>([]).when(Order::ship).then_error(OrderError::NotPlaced);
    given::<Order>([placed()])
        .when(Order::ship)
        .then_error(OrderError::NotPaid);
    given::<Order>([placed(), paid()]).when(Order::ship).then([shipped()]);
    given::<Order>([placed(), paid(), shipped()])
        .when(Order::ship)
        .then_error(OrderError::AlreadyShipped);
    given::<Order>([placed(), paid(), cancelled(Some(TOTAL))])
        .when(Order::ship)
        .then_error(OrderError::Cancelled);
}

#[test]
fn an_order_can_be_cancelled_until_it_ships() {
    given::<Order>([]).when(Order::cancel).then_error(OrderError::NotPlaced);
    given::<Order>([placed()]).when(Order::cancel).then([cancelled(None)]);
    given::<Order>([placed(), paid()])
        .when(Order::cancel)
        .then([cancelled(Some(TOTAL))]);
    given::<Order>([placed(), paid(), shipped()])
        .when(Order::cancel)
        .then_error(OrderError::AlreadyShipped);
    given::<Order>([placed(), cancelled(None)])
        .when(Order::cancel)
        .then_error(OrderError::Cancelled);
}

#[test]
fn an_order_without_a_currency_was_in_euros() {
    let old = OrderPlacedV1 {
        name: Personal::new("grace", "Grace Hill".to_owned()),
        email: Personal::new("grace", "grace@example.com".to_owned()),
        item: "Teapot".to_owned(),
        cents: 3900,
    };

    assert_eq!(
        OrderPlaced::from(old).total,
        Money {
            cents: 3900,
            currency: Currency::Eur
        }
    );
}
