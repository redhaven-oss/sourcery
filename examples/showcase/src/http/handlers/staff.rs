use laravel::prelude::*;
use laravel::view::View;

use crate::http::handlers::orders;
use crate::staff::Staff;

#[laravel::input]
#[validate(anyone)]
pub struct ChooseStaff {
    staff: Staff,
}

pub async fn create() -> View {
    view("staff", data! { everyone => Staff::ALL })
}

pub async fn store(session: Session, Valid(form): Valid<ChooseStaff>) -> Redirect {
    session.put("staff", form.staff);

    redirect!(orders::index)
}
