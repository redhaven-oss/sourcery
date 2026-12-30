use laravel::prelude::*;
use laravel::view::View;
use redhaven_tenantry::TenantModel;

use crate::models::DailySale;

pub async fn index() -> laravel::Result<View> {
    let sales = DailySale::ours()
        .order_by(DailySale::day.desc())
        .order_by(DailySale::total.currency)
        .limit(50)
        .get()
        .await?;

    Ok(view("sales", data! { sales }))
}
