//! The fold of an aggregate's events into its state.

use redhaven_sourcery::{Aggregate, Event, EventSet, fold};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize)]
#[event(name = "cart.item_added")]
struct ItemAdded {
    item: String,
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "cart.emptied")]
struct CartEmptied;

#[derive(EventSet)]
enum CartEvent {
    ItemAdded(ItemAdded),
    Emptied(CartEmptied),
}

#[derive(Default, Debug, PartialEq)]
struct Cart {
    items: Vec<String>,
}

impl Aggregate for Cart {
    const NAME: &'static str = "cart";
    type Event = CartEvent;

    fn apply(&mut self, event: &CartEvent) {
        match event {
            CartEvent::ItemAdded(added) => self.items.push(added.item.clone()),
            CartEvent::Emptied(_) => self.items.clear(),
        }
    }
}

fn added(item: &str) -> CartEvent {
    ItemAdded {
        item: item.to_owned(),
    }
    .into()
}

#[test]
fn the_fold_of_no_events_is_the_default_state() {
    let cart: Cart = fold(&[]);

    assert_eq!(cart, Cart::default());
}

#[test]
fn the_fold_applies_each_event_in_order() {
    let cart: Cart = fold(&[added("tea"), added("milk")]);
    assert_eq!(cart.items, ["tea", "milk"]);

    let emptied: Cart = fold(&[added("tea"), CartEmptied.into(), added("milk")]);
    assert_eq!(emptied.items, ["milk"]);
}

#[test]
fn the_fold_takes_the_events_of_a_stream() {
    let stream = vec![added("tea"), added("milk")];

    let cart = fold::<Cart>(&stream);

    assert_eq!(cart.items, ["tea", "milk"]);
    assert_eq!(Cart::NAME, "cart");
}
