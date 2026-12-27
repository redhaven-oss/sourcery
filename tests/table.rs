//! The tables of `create_tables!`, `add_event_details!`, `add_reactions_and_snapshots!`,
//! `add_personal_values!`, and `add_sync_projectors!`, and what an append writes.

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

/// The columns of `table` that allow NULL, by name.
async fn nullable(table: &str) -> laravel::Result<Vec<String>> {
    let mut nullable: Vec<String> = db::default_connection()?
        .schema()
        .columns(table)
        .await?
        .into_iter()
        .filter(|column| column.nullable)
        .map(|column| column.name)
        .collect();
    nullable.sort();
    Ok(nullable)
}

#[laravel::test(app = common::create)]
async fn the_tables_of_the_reactions_and_the_snapshots_have_their_columns_and_keys()
-> laravel::Result<()> {
    let connection = db::default_connection()?;
    let events = columns("sourcery_events").await?;
    let type_of = |name: &str| {
        let (_, type_name) = events.iter().find(|(column, _)| column == name).unwrap();
        type_name.clone()
    };
    let name = type_of("aggregate");
    let (id, tenant, stream) = (type_of("id"), type_of("tenant_id"), type_of("stream_id"));
    let (whole, time) = (type_of("version"), type_of("appended_at"));
    let (build, state) = match connection.driver() {
        Driver::Sqlite => (name.clone(), "TEXT"),
        Driver::Postgres => (name.replace("128", "64"), "text"),
        Driver::MySql | Driver::MariaDb => (name.replace("128", "64"), "longtext"),
    };
    let typed = |columns: &[(&str, &str)]| -> Vec<(String, String)> {
        let owned = |&(name, kind): &(&str, &str)| (name.to_owned(), kind.to_owned());
        columns.iter().map(owned).collect()
    };

    assert_eq!(
        columns("sourcery_reactors").await?,
        typed(&[("reactor", &name), ("started_at", &time)])
    );
    assert_eq!(
        columns("sourcery_reactions").await?,
        typed(&[
            ("claimed_until", &whole),
            ("event_id", &id),
            ("position", &whole),
            ("queue_at", &whole),
            ("reactor", &name),
            ("tenant_id", &tenant),
        ])
    );
    assert_eq!(
        columns("sourcery_snapshots").await?,
        typed(&[
            ("aggregate", &name),
            ("build", &build),
            ("state", state),
            ("stream_id", &stream),
            ("tenant_id", &tenant),
            ("version", &whole),
        ])
    );
    assert_eq!(nullable("sourcery_reactors").await?, [""; 0]);
    assert_eq!(
        nullable("sourcery_reactions").await?,
        ["claimed_until", "queue_at"]
    );
    assert_eq!(nullable("sourcery_snapshots").await?, [""; 0]);

    assert_eq!(keys("sourcery_reactors").await?, [key(true, &["reactor"])]);
    assert_eq!(
        keys("sourcery_reactions").await?,
        [key(true, &["tenant_id", "reactor", "event_id"])]
    );
    assert_eq!(
        keys("sourcery_snapshots").await?,
        [key(true, &["tenant_id", "aggregate", "stream_id"])]
    );
    let queue_at = connection
        .schema()
        .indexes("sourcery_reactions")
        .await?
        .into_iter()
        .find(|index| index.name == "sourcery_reactions_queue_at")
        .map(|index| (index.unique, index.columns));
    assert_eq!(
        queue_at,
        Some(key(
            false,
            &["queue_at", "tenant_id", "reactor", "event_id"]
        ))
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_names_and_ids_of_reactions_and_snapshots_compare_each_character_exactly()
-> laravel::Result<()> {
    let names = ["sales", "Sales", "sales ", "sälés"];
    let event = laravel::str::uuid7();
    let reaction = async |tenant: &str, reactor: &str| {
        db::table("sourcery_reactions")
            .insert(values! {
                tenant_id: tenant,
                reactor: reactor,
                event_id: event,
                position: 1_i64,
            })
            .await
    };
    let snapshot = async |tenant: &str, aggregate: &str, id: &str, build: &str| {
        db::table("sourcery_snapshots")
            .insert(values! {
                tenant_id: tenant,
                aggregate: aggregate,
                stream_id: id,
                version: 1_i64,
                build: build,
                state: build,
            })
            .await
    };

    for name in names {
        db::table("sourcery_reactors")
            .insert(values! { reactor: name, started_at: laravel::now().timestamp() })
            .await?;
        reaction("acme", name).await?;
        reaction(name, "acme").await?;
        snapshot(name, "order", "7", name).await?;
        snapshot("acme", name, "7", name).await?;
        snapshot("acme", "order", name, name).await?;
    }

    for (table, column, rows) in [
        ("sourcery_reactors", "reactor", 1),
        ("sourcery_reactions", "tenant_id", 1),
        ("sourcery_reactions", "reactor", 1),
        ("sourcery_snapshots", "tenant_id", 1),
        ("sourcery_snapshots", "aggregate", 1),
        ("sourcery_snapshots", "stream_id", 1),
        ("sourcery_snapshots", "build", 3),
        ("sourcery_snapshots", "state", 3),
    ] {
        for name in names {
            let count = db::table(table)
                .filter(col(column).eq(name))
                .count()
                .await?;
            assert_eq!(count, rows, "{table}.{column}: {name:?}");
        }
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_tables_of_the_personal_values_have_their_columns_and_keys() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    let events = columns("sourcery_events").await?;
    let typed = |columns: &[(&str, &str)]| -> Vec<(String, String)> {
        let typed = |&(name, like): &(&str, &str)| {
            let found = events.iter().find(|(column, _)| column == like);
            let kind = found.map_or(like, |(_, type_name)| type_name);
            (name.to_owned(), kind.to_owned())
        };
        columns.iter().map(typed).collect()
    };
    let text = match connection.driver() {
        Driver::Sqlite => "TEXT",
        Driver::Postgres => "text",
        Driver::MySql | Driver::MariaDb => "longtext",
    };
    assert_eq!(
        columns("sourcery_people").await?,
        typed(&[
            ("erased_at", "appended_at"),
            ("person", "aggregate"),
            ("tenant_id", "tenant_id"),
        ])
    );
    assert_eq!(
        columns("sourcery_personal_values").await?,
        typed(&[
            ("data", text),
            ("event_id", "id"),
            ("person", "aggregate"),
            ("tenant_id", "tenant_id"),
        ])
    );
    assert_eq!(nullable("sourcery_people").await?, ["erased_at"]);
    assert_eq!(nullable("sourcery_personal_values").await?, [""; 0]);
    assert_eq!(
        keys("sourcery_people").await?,
        [key(true, &["tenant_id", "person"])]
    );
    assert_eq!(
        keys("sourcery_personal_values").await?,
        [key(true, &["tenant_id", "person", "event_id"])]
    );
    let of_an_event = connection
        .schema()
        .indexes("sourcery_personal_values")
        .await?
        .into_iter()
        .find(|index| index.name == "sourcery_personal_values_event")
        .map(|index| (index.unique, index.columns));
    assert_eq!(of_an_event, Some(key(false, &["tenant_id", "event_id"])));

    let names = ["sales", "Sales", "sales ", "sälés"];
    let event = laravel::str::uuid7();
    for name in names {
        for (tenant, person) in [("acme", name), (name, "acme")] {
            db::table("sourcery_people")
                .insert(values! { tenant_id: tenant, person: person })
                .await?;
            db::table("sourcery_personal_values")
                .insert(values! {
                    tenant_id: tenant, person: person, event_id: event, data: name,
                })
                .await?;
        }
    }
    for (table, column, rows) in [
        ("sourcery_people", "tenant_id", 1),
        ("sourcery_people", "person", 1),
        ("sourcery_personal_values", "tenant_id", 1),
        ("sourcery_personal_values", "person", 1),
        ("sourcery_personal_values", "data", 2),
    ] {
        for name in names {
            let found = db::table(table).filter(col(column).eq(name));
            assert_eq!(found.count().await?, rows, "{table}.{column}: {name:?}");
        }
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_tables_of_the_synchronous_projectors_have_their_columns_and_keys()
-> laravel::Result<()> {
    let events = columns("sourcery_events").await?;
    let typed = |columns: &[(&str, &str)]| -> Vec<(String, String)> {
        let typed = |&(name, like): &(&str, &str)| {
            let found = events.iter().find(|(column, _)| column == like).unwrap();
            (name.to_owned(), found.1.clone())
        };
        columns.iter().map(typed).collect()
    };
    let projected = [
        ("event_id", "id"),
        ("projector", "aggregate"),
        ("tenant_id", "tenant_id"),
    ];
    assert_eq!(columns("sourcery_projected").await?, typed(&projected));
    let gates = [("cleared", "version"), ("tenant_id", "tenant_id")];
    assert_eq!(columns("sourcery_gates").await?, typed(&gates));
    for table in ["sourcery_projected", "sourcery_gates"] {
        assert_eq!(nullable(table).await?, [""; 0], "{table}");
    }
    let of_a_mark = key(true, &["tenant_id", "projector", "event_id"]);
    assert_eq!(keys("sourcery_projected").await?, [of_a_mark]);
    assert_eq!(keys("sourcery_gates").await?, [key(true, &["tenant_id"])]);

    let names = ["sales", "Sales", "sales ", "sälés"];
    let event = laravel::str::uuid7();
    for name in names {
        for (tenant, projector) in [("acme", name), (name, "acme")] {
            db::table("sourcery_projected")
                .insert(values! { tenant_id: tenant, projector: projector, event_id: event })
                .await?;
        }
        db::table("sourcery_gates")
            .insert(values! { tenant_id: name, cleared: 0_i64 })
            .await?;
    }
    for (table, column) in [
        ("sourcery_projected", "tenant_id"),
        ("sourcery_projected", "projector"),
        ("sourcery_gates", "tenant_id"),
    ] {
        for name in names {
            let found = db::table(table).filter(col(column).eq(name));
            assert_eq!(found.count().await?, 1, "{table}.{column}: {name:?}");
        }
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_state_of_a_snapshot_comes_back_as_the_program_wrote_it() -> laravel::Result<()> {
    let state = r#"{"b": 1.10, "a": 340282366920938463463374607431768211455, "a": "\u0000 😀"}"#;

    db::table("sourcery_snapshots")
        .insert(values! {
            tenant_id: "",
            aggregate: "order",
            stream_id: "7",
            version: 1_i64,
            build: "1",
            state: state,
        })
        .await?;

    let read: Option<String> = db::table("sourcery_snapshots")
        .select(["state"])
        .first()
        .await?;
    assert_eq!(read.as_deref(), Some(state));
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
