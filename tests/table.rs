//! The tables of `create_tables!` and `add_event_details!`, and what an append writes.

mod common;

use common::*;
use laravel::db::{self, Driver, col, values};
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
    metadata: Option<serde_json::Value>,
    shape: Option<i32>,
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
            "metadata",
            "payload",
            "shape",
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
        let metadata = row.metadata.as_ref().unwrap();
        assert!(metadata["correlation_id"].is_string(), "{metadata}");
        assert_eq!(row.shape, Some(1));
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

/// The columns of `table`, each with its type, by name.
async fn columns(table: &str) -> laravel::Result<Vec<(String, String)>> {
    let mut columns: Vec<(String, String)> = db::default_connection()?
        .schema()
        .columns(table)
        .await?
        .into_iter()
        .map(|column| (column.name, column.type_name))
        .collect();
    columns.sort();
    Ok(columns)
}

/// The keys of `table`: the columns of each unique index, with whether it is the primary key.
async fn keys(table: &str) -> laravel::Result<Vec<(bool, Vec<String>)>> {
    let mut keys: Vec<(bool, Vec<String>)> = db::default_connection()?
        .schema()
        .indexes(table)
        .await?
        .into_iter()
        .filter(|index| index.unique)
        .map(|index| (index.primary, index.columns))
        .collect();
    keys.sort();
    Ok(keys)
}

fn key(primary: bool, columns: &[&str]) -> (bool, Vec<String>) {
    (
        primary,
        columns.iter().map(|&column| column.to_owned()).collect(),
    )
}

#[laravel::test(app = common::create)]
async fn the_tables_of_the_order_have_the_tenant_first_in_each_key_and_its_type_of_the_events()
-> laravel::Result<()> {
    let events = columns("sourcery_events").await?;
    let tenant_type = events
        .iter()
        .find(|(name, _)| name == "tenant_id")
        .map(|(_, type_name)| type_name.clone());

    let unpositioned = columns("sourcery_unpositioned").await?;
    let positions = columns("sourcery_positions").await?;
    let heads = columns("sourcery_heads").await?;

    let names = |columns: &[(String, String)]| -> Vec<String> {
        columns.iter().map(|(name, _)| name.clone()).collect()
    };
    assert_eq!(names(&unpositioned), ["event_id", "id", "tenant_id"]);
    assert_eq!(names(&positions), ["event_id", "position", "tenant_id"]);
    assert_eq!(names(&heads), ["position", "tenant_id"]);
    for columns in [&unpositioned, &positions, &heads] {
        let tenant = columns.iter().find(|(name, _)| name == "tenant_id");
        assert_eq!(tenant.map(|(_, type_name)| type_name.clone()), tenant_type);
    }
    let auto_increment: Vec<String> = db::default_connection()?
        .schema()
        .columns("sourcery_unpositioned")
        .await?
        .into_iter()
        .filter(|column| column.auto_increment)
        .map(|column| column.name)
        .collect();
    assert_eq!(auto_increment, ["id"]);
    assert_eq!(
        keys("sourcery_unpositioned").await?,
        [key(false, &["tenant_id", "id"]), key(true, &["id"])]
    );
    assert_eq!(
        keys("sourcery_positions").await?,
        [
            key(false, &["tenant_id", "event_id"]),
            key(true, &["tenant_id", "position"])
        ]
    );
    assert_eq!(keys("sourcery_heads").await?, [key(true, &["tenant_id"])]);

    let checkpoints = columns("sourcery_checkpoints").await?;
    assert_eq!(
        names(&checkpoints),
        [
            "attempts",
            "building_since",
            "event_id",
            "failed_revision",
            "last_error",
            "next_attempt_at",
            "position",
            "projector",
            "revision",
            "stopped",
            "tenant_id"
        ]
    );
    let tenant = checkpoints.iter().find(|(name, _)| name == "tenant_id");
    assert_eq!(tenant.map(|(_, type_name)| type_name.clone()), tenant_type);
    assert_eq!(
        keys("sourcery_checkpoints").await?,
        [key(true, &["tenant_id", "projector"])]
    );
    let building = db::default_connection()?
        .schema()
        .indexes("sourcery_checkpoints")
        .await?
        .into_iter()
        .find(|index| index.name == "sourcery_checkpoints_building")
        .map(|index| (index.unique, index.columns));
    assert_eq!(
        building,
        Some(key(false, &["building_since", "tenant_id", "projector"]))
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_tenants_and_the_names_of_checkpoints_compare_each_character_exactly()
-> laravel::Result<()> {
    let keys = [
        ("acme", "sales"),
        ("acme", "Sales"),
        ("acme", "sales "),
        ("acme", "sälés"),
        ("Acme", "sales"),
        ("acme ", "sales"),
    ];

    for (tenant, projector) in keys {
        db::table("sourcery_checkpoints")
            .insert(values! {
                tenant_id: tenant,
                projector: projector,
                position: 0_i64,
                attempts: 0_i32,
                stopped: false,
            })
            .await?;
    }

    let count = db::table("sourcery_checkpoints").count().await?;
    assert_eq!(count, 6);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn on_postgresql_the_sequence_of_the_keys_without_a_position_caches_no_key()
-> laravel::Result<()> {
    let connection = db::default_connection()?;
    if connection.driver() != Driver::Postgres {
        return Ok(());
    }
    let sql = "SELECT CAST(cache_size AS BIGINT) FROM pg_sequences \
               WHERE sequencename = 'sourcery_unpositioned_id_seq'";

    let cache = connection.query(sql).scalar::<i64>().await?;

    assert_eq!(
        cache,
        Some(1),
        "\nThe sequence of `sourcery_unpositioned` caches keys for each session, so a later \
         append can take a lower key, and the step gives positions in the order of the keys. Give \
         the sequence a cache of 1, as PostgreSQL does unless the migration says otherwise.\n"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_append_writes_a_row_without_a_position_for_each_event_in_the_order_of_its_versions()
-> laravel::Result<()> {
    stream::<Order>("7").execute(|order| order.place(1)).await?;
    stream::<Order>("8")
        .execute(|_| {
            Ok::<_, OrderError>((1..=3).map(|total| OrderPlaced { total }.into()).collect())
        })
        .await?;

    let rows: Vec<(i64, String, String, i64)> = db::table("sourcery_unpositioned")
        .join(
            "sourcery_events",
            col("sourcery_events.id").eq(col("sourcery_unpositioned.event_id")),
        )
        .select([
            "sourcery_unpositioned.id",
            "sourcery_unpositioned.tenant_id",
            "sourcery_events.stream_id",
            "sourcery_events.version",
        ])
        .order_by("sourcery_unpositioned.id")
        .get()
        .await?;

    let streams: Vec<(&str, &str, i64)> = rows
        .iter()
        .map(|(_, tenant, stream, version)| (tenant.as_str(), stream.as_str(), *version))
        .collect();
    assert_eq!(
        streams,
        [("", "7", 1), ("", "8", 1), ("", "8", 2), ("", "8", 3)]
    );
    assert!(
        rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "{rows:?}"
    );
    Ok(())
}
