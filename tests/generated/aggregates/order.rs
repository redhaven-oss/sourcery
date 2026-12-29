use redhaven_sourcery::{Aggregate, Event, EventSet};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.created")]
pub struct OrderCreated {}

#[derive(Debug, PartialEq, EventSet)]
pub enum OrderEvent {
    Created(OrderCreated),
}

#[derive(Default)]
pub struct Order {
    created: bool,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Created(_) => self.created = true,
        }
    }
}

impl Order {
    pub fn create(&self) -> laravel::Result<Vec<OrderEvent>> {
        if self.created {
            return Err(laravel::Error::msg("the order exists already"));
        }
        Ok(vec![OrderCreated {}.into()])
    }
}

#[cfg(test)]
mod tests {
    use redhaven_sourcery::testing::given;

    use super::*;

    #[test]
    fn a_new_order_is_created() {
        given::<Order>([])
            .when(Order::create)
            .then([OrderCreated {}.into()]);
    }
}
