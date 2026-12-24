//! A program with two projectors of one stored name. They would share one checkpoint for each
//! tenant, so no projector of the program runs.

mod common;

use common::scoped::{restart, run};
use common::{OrderEvent, sourcery};
use redhaven_sourcery::__private::{LIMITS, projectors};
use redhaven_sourcery::{Error, Recorded, projector};

#[projector(name = "sales")]
async fn sales(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[projector(name = "sales")]
async fn sales_again(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[projector(name = "shipments")]
async fn shipments(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[laravel::test(app = common::create)]
async fn two_projectors_of_one_stored_name_stop_each_run_before_any_sql_and_name_the_fix() {
    let statements = common::statements();

    let error = projectors().unwrap_err();
    let ran = run("shipments", "acme", LIMITS).await.unwrap_err();
    let restarted = restart("shipments", "acme").await.unwrap_err();

    let message = "two projectors or reactors have the stored name `sales`, at tests/projector_names.rs:11 \
                   and at tests/projector_names.rs:16; give each its own name in \
                   `#[projector(name = \"...\")]` or `#[reactor(name = \"...\")]`";
    assert_eq!(error.to_string(), message);
    assert!(matches!(
        error,
        Error::SameProjectorName { name: "sales", .. }
    ));
    assert_eq!(sourcery(&ran).to_string(), message);
    assert_eq!(sourcery(&restarted).to_string(), message);
    assert_eq!(*statements.lock().unwrap(), [] as [String; 0]);
}
