use laravel::model::model;
use laravel::time::Timestamp;

use crate::money::Money;

/// What the pages show of an order. The projector `orders` alone writes it.
#[redhaven_tenantry::tenant_model]
#[model]
pub struct OrderSummary {
    /// The ID of the order's stream.
    pub id: String,
    pub tenant_id: String,
    pub customer_id: String,
    pub name: Option<String>,
    pub email: Option<String>,
    pub item: String,
    #[embed]
    pub total: Money,
    pub status: String,
    pub placed_at: Timestamp,
}
