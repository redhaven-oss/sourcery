//! The `sourcery_events` table: what `create_events_table!` creates, and what an append writes.

mod common;

use common::*;
use laravel::db::{self, Driver, col};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use redhaven_sourcery::stream;

#[derive(db::FromRow, Debug)]
struct Row {
    id: Uuid,
    tenant_id: String,
    aggregate: String,
    stream_id: String,
    version: i64,
    event: String,
    payload: serde_json::Value,
    appended_at: Timestamp,
}

#[laravel::test(app = common::create)]
async fn the_table_has_a_column_for_each_fact_of_an_event() -> laravel::Result<()> {
    let connection = db::default_connection()?;

    let mut columns: Vec<(String, String)> = connection
        .schema()
        .columns("sourcery_events")
        .await?
        .into_iter()
        .map(|column| (column.name, column.type_name))
        .collect();
    columns.sort();

    let names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "aggregate",
            "appended_at",
            "event",
            "id",
            "payload",
            "stream_id",
            "tenant_id",
            "version"
        ],
    );
    let lengths = [
        ("aggregate", "(128)"),
        ("event", "(128)"),
        ("stream_id", "(255)"),
        ("tenant_id", "(63)"),
    ];
    for (name, length) in lengths
        .iter()
        .filter(|_| connection.driver() != Driver::Sqlite)
    {
        let (_, type_name) = columns.iter().find(|(column, _)| column == name).unwrap();
        assert!(type_name.ends_with(length), "{name}: {type_name}");
    }
    let unique = ["tenant_id", "aggregate", "stream_id", "version"];
    assert!(
        connection
            .schema()
            .has_unique("sourcery_events", unique)
            .await?
    );
    let foreign_keys = connection.schema().foreign_keys("sourcery_events").await?;
    assert!(foreign_keys.is_empty(), "{foreign_keys:?}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_append_writes_the_event_s_id_names_version_payload_and_time(
    app: Application,
) -> laravel::Result<()> {
    let now: Timestamp = "2026-12-18T15:30:00Z".parse()?;
    app.travel_to(now);

    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    stream::<Order>("7").execute(Order::ship).await?;

    let rows: Vec<Row> = db::table("sourcery_events")
        .filter(col("stream_id").eq("7"))
        .order_by("version")
        .get()
        .await?;
    let [placed, shipped] = &rows[..] else {
        panic!("two rows: {rows:?}");
    };
    assert_eq!(
        (
            placed.aggregate.as_str(),
            placed.stream_id.as_str(),
            placed.version
        ),
        ("order", "7", 1),
    );
    assert_eq!(placed.tenant_id, "");
    assert_eq!(placed.event, "order.placed");
    assert_eq!(placed.payload, serde_json::json!({ "total": 2500 }));
    assert_eq!(placed.appended_at, now);
    assert_eq!(
        (shipped.version, shipped.event.as_str()),
        (2, "order.shipped")
    );
    assert_eq!(shipped.payload, serde_json::Value::Null);
    for row in &rows {
        assert_eq!(row.id.get_version_num(), 7);
    }
    assert_ne!(placed.id, shipped.id);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_ids_and_names_of_streams_compare_each_character_exactly() -> laravel::Result<()> {
    let ids = ["order-7", "Order-7", "order-7 ", "ördér-7"];

    for (id, total) in ids.iter().zip(1..) {
        stream::<Order>(id)
            .execute(|order| order.place(total))
            .await?;
    }

    for (id, total) in ids.iter().zip(1..) {
        let order = stream::<Order>(id).state().await?;
        assert_eq!((order.total, order.events), (total, 1), "{id:?}");
        assert_eq!(
            stored(id).await?,
            [(1, "order.placed".to_owned())],
            "{id:?}"
        );
    }
    Ok(())
}
