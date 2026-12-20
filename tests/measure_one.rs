//! The measurements of §15 with 1 projector. See `tests/measure/visits.rs`.

mod common;
#[path = "measure/visits.rs"]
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

#[laravel::test]
#[ignore = "a measurement: run it with `-- --ignored --nocapture`"]
async fn t0_of_a_visit_with_one_projector() {
    visits::t0("measure_t0_one", 1).await;
}

#[laravel::test]
#[ignore = "a measurement: run it with `-- --ignored --nocapture`"]
async fn the_gap_between_two_visits_on_one_slot() {
    visits::gap("measure_gap").await;
}

#[laravel::test]
#[ignore = "a measurement: run it with `-- --ignored --nocapture`"]
async fn the_cost_of_4_idle_slots_over_60_seconds() {
    visits::idle("measure_idle").await;
}
