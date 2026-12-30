use laravel::errors::Status;
use redhaven_sourcery::{Aggregate, Event, EventSet, Personal};
use serde::{Deserialize, Serialize};

use crate::money::{Currency, Money};

/// The shape of `order.placed` before the shops sold in another currency than the euro. The events
/// of that time are still stored in this shape, so never change it.
#[derive(Clone, Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.placed")]
pub struct OrderPlacedV1 {
    pub name: Personal<String>,
    pub email: Personal<String>,
    pub item: String,
    pub cents: i64,
}

#[derive(Clone, Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.placed", from = OrderPlacedV1)]
pub struct OrderPlaced {
    pub name: Personal<String>,
    pub email: Personal<String>,
    pub item: String,
    pub total: Money,
}

impl From<OrderPlacedV1> for OrderPlaced {
    fn from(old: OrderPlacedV1) -> Self {
        Self {
            name: old.name,
            email: old.email,
            item: old.item,
            total: Money {
                cents: old.cents,
                currency: Currency::Eur,
            },
        }
    }
}

#[derive(Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.paid")]
pub struct OrderPaid {
    pub amount: Money,
}

#[derive(Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.shipped")]
pub struct OrderShipped {}

#[derive(Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "order.cancelled")]
pub struct OrderCancelled {
    /// What the customer gets back, if the order was paid.
    pub refund: Option<Money>,
}

#[derive(Debug, PartialEq, EventSet)]
pub enum OrderEvent {
    Placed(OrderPlaced),
    Paid(OrderPaid),
    Shipped(OrderShipped),
    Cancelled(OrderCancelled),
}

#[derive(Default)]
pub struct Order {
    pub item: String,
    /// `None` once the customer is erased.
    pub email: Option<String>,
    stage: Stage,
}

#[derive(Default)]
enum Stage {
    #[default]
    New,
    Placed(Money),
    Paid(Money),
    Shipped,
    Cancelled,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        self.stage = match event {
            OrderEvent::Placed(placed) => {
                self.item.clone_from(&placed.item);
                self.email = placed.email.get().cloned();
                Stage::Placed(placed.total)
            }
            OrderEvent::Paid(paid) => Stage::Paid(paid.amount),
            OrderEvent::Shipped(_) => Stage::Shipped,
            OrderEvent::Cancelled(_) => Stage::Cancelled,
        }
    }
}

/// Why an order refuses a command. `src/app.rs` shows it to the user.
#[derive(Debug, PartialEq, thiserror::Error, Status)]
#[status(409)]
pub enum OrderError {
    #[error("This order isn't placed yet.")]
    NotPlaced,
    #[error("This order is placed already.")]
    AlreadyPlaced,
    #[error("This order isn't paid yet.")]
    NotPaid,
    #[error("This order is paid already.")]
    AlreadyPaid,
    #[error("This order has shipped already.")]
    AlreadyShipped,
    #[error("This order is cancelled.")]
    Cancelled,
}

impl Order {
    pub fn place(&self, placed: OrderPlaced) -> Result<Vec<OrderEvent>, OrderError> {
        match self.stage {
            Stage::New => Ok(vec![placed.into()]),
            _ => Err(OrderError::AlreadyPlaced),
        }
    }

    pub fn pay(&self) -> Result<Vec<OrderEvent>, OrderError> {
        match self.stage {
            Stage::Placed(amount) => Ok(vec![OrderPaid { amount }.into()]),
            Stage::New => Err(OrderError::NotPlaced),
            Stage::Paid(_) | Stage::Shipped => Err(OrderError::AlreadyPaid),
            Stage::Cancelled => Err(OrderError::Cancelled),
        }
    }

    pub fn ship(&self) -> Result<Vec<OrderEvent>, OrderError> {
        match self.stage {
            Stage::Paid(_) => Ok(vec![OrderShipped {}.into()]),
            Stage::New => Err(OrderError::NotPlaced),
            Stage::Placed(_) => Err(OrderError::NotPaid),
            Stage::Shipped => Err(OrderError::AlreadyShipped),
            Stage::Cancelled => Err(OrderError::Cancelled),
        }
    }

    pub fn cancel(&self) -> Result<Vec<OrderEvent>, OrderError> {
        let refund = match self.stage {
            Stage::Placed(_) => None,
            Stage::Paid(amount) => Some(amount),
            Stage::New => return Err(OrderError::NotPlaced),
            Stage::Shipped => return Err(OrderError::AlreadyShipped),
            Stage::Cancelled => return Err(OrderError::Cancelled),
        };
        Ok(vec![OrderCancelled { refund }.into()])
    }
}
