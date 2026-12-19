//! Which connection a stream reads and appends on.

mod common;

use common::*;
use laravel::config::database::{ConnectionConfig, Endpoint};
use laravel::db;
use laravel::testing::prelude::*;
use redhaven_sourcery::stream;

/// The application of `common::create`, with a second connection, `other`: a SQLite database in
/// memory, whatever `SOURCERY_TEST_DATABASE` names.
fn with_other() -> Application {
    configure()
        .with_config(|config, _| {
            config.database.add_connection("other", memory());
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = with_other)]
async fn a_stream_reads_and_appends_on_the_default_connection_of_the_call() -> laravel::Result<()> {
    let order = stream::<Order>("7");
    order.execute(|order| order.place(2500)).await?;

    let other = db::using_connection(
        "other",
        Box::pin(async {
            db::migrate().await?;
            order.execute(|order| order.place(100)).await?;
            order.execute(Order::ship).await?;
            let state = order.state().await?;
            let rows = stored("7").await?;
            Ok::<_, laravel::Error>((state, rows))
        }),
    )
    .await?;

    assert_eq!(
        (other.0.total, other.0.shipped, other.0.events),
        (100, true, 2)
    );
    assert_eq!(
        other.1,
        [
            (1, "order.placed".to_owned()),
            (2, "order.shipped".to_owned())
        ],
    );
    let app = order.state().await?;
    assert_eq!((app.total, app.shipped, app.events), (2500, false, 1));
    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);
    Ok(())
}

/// An application whose database is a SQLite file, with a read replica that is a new, empty
/// database in memory. Reads that don't name the writer go to the replica, even after a write.
fn with_replica() -> Application {
    let directory = format!("{}/with_replica", env!("CARGO_TARGET_TMPDIR"));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let mut writer = ConnectionConfig::new(format!("sqlite://{directory}/app.sqlite?mode=rwc"))
        .read(Endpoint::new("sqlite::memory:"));
    writer.sticky = false;

    configure()
        .with_config(move |config, _| {
            config.database.add_connection("app", writer.clone());
        })
        .create()
}

#[laravel::test(app = with_replica)]
async fn the_state_reads_from_the_writer() -> laravel::Result<()> {
    db::migrate().await?;
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;

    let replica = db::table("sourcery_events").count().await;
    let order = stream::<Order>("7").state().await?;

    let error = replica.expect_err("the replica has no table");
    assert!(error.to_string().contains("no such table"), "{error}");
    assert_eq!((order.total, order.events), (2500, 1));
    Ok(())
}
