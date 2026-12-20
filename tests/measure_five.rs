//! The measurements of §15 with 5 projectors. See `tests/measure/visits.rs`.

mod common;
#[path = "measure/visits.rs"]
#[allow(
    dead_code,
    reason = "the gap and the idle cost are measured with one projector"
)]
mod visits;

use common::{OrderPlaced, OrderShipped};
use redhaven_sourcery::{EventSet, Recorded, projector};

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
    Shipped(OrderShipped),
}

#[projector(name = "p0")]
async fn p0(_: Placed, _: &Recorded) -> laravel::Result<()> {
    visits::handled().await;
    Ok(())
}

#[projector(name = "p1")]
async fn p1(_: Placed, _: &Recorded) -> laravel::Result<()> {
    visits::handled().await;
    Ok(())
}

#[projector(name = "p2")]
async fn p2(_: Placed, _: &Recorded) -> laravel::Result<()> {
    visits::handled().await;
    Ok(())
}

#[projector(name = "p3")]
async fn p3(_: Placed, _: &Recorded) -> laravel::Result<()> {
    visits::handled().await;
    Ok(())
}

#[projector(name = "p4")]
async fn p4(_: Placed, _: &Recorded) -> laravel::Result<()> {
    visits::handled().await;
    Ok(())
}

#[laravel::test]
#[ignore = "a measurement: run it with `-- --ignored --nocapture`"]
async fn t0_of_a_visit_with_five_projectors() {
    visits::t0("measure_t0_five", 5).await;
}
