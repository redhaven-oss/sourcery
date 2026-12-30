use laravel::model::model;
use laravel::time::civil::Date;

use crate::money::Money;

/// The payments of a day less its refunds, in one currency. The projector `sales` alone writes it.
#[redhaven_tenantry::tenant_model]
#[model]
pub struct DailySale {
    pub id: i64,
    pub tenant_id: String,
    pub day: Date,
    #[embed]
    pub total: Money,
}
