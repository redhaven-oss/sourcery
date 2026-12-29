//! What `make:aggregate`, `make:projector` and `make:reactor` write, as modules of this program. So
//! it compiles, and its own test runs. `tests/make.rs` checks that the commands write these files.
//!
//! `sourcery:list` lists the two handlers here, beside one of each other kind.

#[path = "generated/aggregates/mod.rs"]
mod aggregates;
mod common;
#[path = "generated/projectors/mod.rs"]
mod projectors;
#[path = "generated/reactors/mod.rs"]
mod reactors;

use common::OrderEvent;
use laravel::testing::MakesConsoleRequests;
use laravel::testing::prelude::*;
use redhaven_sourcery::{Recorded, projector};

#[projector(name = "sales", revision = 3, clear = clear_sales)]
async fn sales(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

async fn clear_sales(_: &str) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[projector(name = "totals", sync)]
async fn totals(_: OrderEvent, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[laravel::test(app = common::create)]
async fn the_list_has_a_row_for_each_projector_and_reactor_and_sends_no_sql(app: Application) {
    let statements = common::statements();

    let table = app.command("sourcery:list").await;
    let json = app.command("sourcery:list --json").await;

    table.assert_successful();
    let rows: Vec<Vec<&str>> = table
        .output()
        .lines()
        .filter(|line| line.starts_with('│'))
        .map(|line| line.trim_matches('│').split('┆').map(str::trim).collect())
        .collect();
    assert_eq!(
        rows,
        [
            ["Name", "Kind", "Runs", "Revision", "Events", "Source"],
            [
                "order-mail",
                "reactor",
                "on the queue",
                "-",
                "order.created",
                "tests/generated/reactors/order_mail.rs:6",
            ],
            [
                "order-summary",
                "projector",
                "in the background",
                "1",
                "order.created",
                "tests/generated/projectors/order_summary.rs:6",
            ],
            [
                "sales",
                "projector",
                "in the background",
                "3",
                "order.placed, order.shipped",
                "tests/generated.rs:19",
            ],
            [
                "totals",
                "projector",
                "in the save",
                "1",
                "order.placed, order.shipped",
                "tests/generated.rs:28",
            ],
        ]
    );
    json.assert_successful();
    let listed: serde_json::Value = serde_json::from_str(json.output()).unwrap();
    assert_eq!(
        listed,
        serde_json::json!([
            {
                "name": "order-mail",
                "kind": "reactor",
                "runs": "on the queue",
                "revision": null,
                "events": ["order.created"],
                "source": "tests/generated/reactors/order_mail.rs:6",
            },
            {
                "name": "order-summary",
                "kind": "projector",
                "runs": "in the background",
                "revision": 1,
                "events": ["order.created"],
                "source": "tests/generated/projectors/order_summary.rs:6",
            },
            {
                "name": "sales",
                "kind": "projector",
                "runs": "in the background",
                "revision": 3,
                "events": ["order.placed", "order.shipped"],
                "source": "tests/generated.rs:19",
            },
            {
                "name": "totals",
                "kind": "projector",
                "runs": "in the save",
                "revision": 1,
                "events": ["order.placed", "order.shipped"],
                "source": "tests/generated.rs:28",
            },
        ])
    );
    assert_eq!(*statements.lock().unwrap(), [] as [String; 0]);
}

#[laravel::test]
async fn a_handler_whose_stored_name_is_taken_is_not_made() {
    let base = std::env::temp_dir().join(format!("sourcery-taken-{}", laravel::str::uuid7()));
    std::fs::create_dir_all(base.join("src")).unwrap();
    std::fs::write(base.join("src/lib.rs"), "").unwrap();
    let path = base.clone();
    let app = common::configure()
        .with_config(move |config, _| config.app.base_path.clone_from(&path))
        .create();

    for command in [
        "make:projector OrderMail Order",
        "make:reactor order_mail Order",
    ] {
        let result = app.command(command).await;
        result.assert_failed();
        result.assert_error_output_contains(
            "the stored name `order-mail` is taken at tests/generated/reactors/order_mail.rs:6; \
             give the ",
        );
    }

    let files: Vec<_> = std::fs::read_dir(base.join("src"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(files, ["lib.rs"]);
    assert_eq!(
        std::fs::read_to_string(base.join("src/lib.rs")).unwrap(),
        ""
    );
    std::fs::remove_dir_all(base).unwrap();
}
