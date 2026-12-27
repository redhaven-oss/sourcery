//! The migration of `add_event_details!`, on tables of `create_tables!` that hold rows. And the
//! work of a program on tables without it. And the migration of `add_reactions_and_snapshots!`
//! after both.

mod common;

use common::deployment::Deployment;
use common::{Order, OrderPlaced, sourcery, stored, write_row};
use laravel::db::{self, Driver, col, values};
use redhaven_sourcery::__private::{Ended, LIMITS, Ran, position, read, run};
use redhaven_sourcery::{Error, EventSet, Recorded, projector, stream};

mod before {
    redhaven_sourcery::create_tables!();
}

/// The provider's migration, whose tables an append signals through.
mod poller {
    include!("../migrations/2026_12_20_000000_create_sourcery_poller_tables.rs");
}

mod after {
    redhaven_sourcery::add_event_details!();
}

mod last {
    redhaven_sourcery::add_reactions_and_snapshots!();
}

#[derive(EventSet, Debug)]
enum Placed {
    Placed(OrderPlaced),
}

#[projector(name = "nothing")]
async fn nothing(_: Placed, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

/// The projector of a table that lacks the column that it writes.
#[projector(name = "lacking")]
async fn lacking(_: Placed, _: &Recorded) -> laravel::Result<()> {
    db::table("lacks").insert(values! { shape: 1_i32 }).await?;
    Ok(())
}

/// Runs `test` on a new database with the tables of `create_tables!` alone, which hold one event
/// of the stream `7`, its place in the order, and the checkpoint of `nothing` at 0.
async fn before_the_migration(name: &'static str, test: impl AsyncFnOnce() -> laravel::Result<()>) {
    let deployment = Deployment::new(name);
    let app = deployment.configure().create();
    app.scope(async || {
        deployment.reset().await.unwrap();
        let done = async {
            db::transaction(async |tx| {
                before::migrate(tx).await?;
                poller::migrate(tx).await
            })
            .await?;
            let payload = serde_json::json!({ "total": 5 });
            write_row("order", "7", 1, "order.placed", payload).await?;
            let id: Option<laravel::str::Uuid> =
                db::table("sourcery_events").select(["id"]).first().await?;
            db::table("sourcery_unpositioned")
                .insert(values! { tenant_id: "", event_id: id.unwrap() })
                .await?;
            position(LIMITS).await?;
            db::table("sourcery_checkpoints")
                .insert(values! {
                    tenant_id: "",
                    projector: "nothing",
                    position: 0_i64,
                    attempts: 0_i32,
                    stopped: false,
                })
                .await?;
            test().await
        }
        .await;
        deployment.drop().await.unwrap();
        done.unwrap();
    })
    .await;
}

async fn migrate() -> laravel::Result<()> {
    db::transaction(async |tx| after::migrate(tx).await).await
}

/// The position, the attempts, the stop, and the revision of the checkpoint of `projector`.
async fn checkpoint(projector: &str) -> laravel::Result<Option<(i64, i32, bool, Option<i32>)>> {
    db::table("sourcery_checkpoints")
        .select(["position", "attempts", "stopped", "revision"])
        .filter(col("projector").eq(projector))
        .first()
        .await
}

#[laravel::test]
async fn the_migration_keeps_each_row_and_the_program_reads_and_appends_after_it() {
    before_the_migration("details_migration", async || {
        migrate().await?;

        assert_eq!(stream::<Order>("7").state().await?.total, 5);
        stream::<Order>("7").execute(|order| order.place(2)).await?;
        let order = stream::<Order>("7").state().await?;
        assert_eq!((order.total, order.events), (7, 2));
        position(LIMITS).await?;
        let events = read(0, 10).await?;
        let details: Vec<_> = events
            .iter()
            .map(|event| (event.version, event.metadata.is_some(), event.shape))
            .collect();
        assert_eq!(details, [(1, false, None), (2, true, Some(1))]);

        let done = Ran {
            events: 2,
            end: Ended::Done,
        };
        assert_eq!(run("nothing", LIMITS).await?, done);
        assert_eq!(checkpoint("nothing").await?, Some((2, 0, false, None)));

        let without: u64 = db::table("sourcery_events")
            .filter(col("metadata").is_null())
            .count()
            .await?;
        assert_eq!(without, 1, "an event of before the migration has NULL");
        db::table("sourcery_events")
            .filter(col("version").eq(1_i64))
            .update(values! { metadata: serde_json::json!({ "user": 3 }) })
            .await?;
        assert_eq!(
            read(0, 1).await?[0].metadata,
            Some(serde_json::json!({ "user": 3 }))
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn before_the_migration_each_error_names_it_and_no_projector_counts_an_attempt() {
    before_the_migration("details_missing", async || {
        let state = stream::<Order>("7").state().await.unwrap_err();
        let command = |order: &Order| order.place(2);
        let execute = stream::<Order>("7").execute(command).await.unwrap_err();
        let existing = run("nothing", LIMITS).await.unwrap_err();
        let new = run("lacking", LIMITS).await.unwrap_err();
        for error in [&state, &execute, &existing, &new] {
            assert!(matches!(sourcery(error), Error::NotMigrated), "{error}");
        }
        assert_eq!(
            state.to_string(),
            "the database lacks columns or tables that this version of Sourcery needs; add the \
             one of these migrations that the application lacks, each in a file of its own, then \
             run `laravel migrate`: `redhaven_sourcery::add_event_details!();`, such as \
             `database/migrations/2026_12_24_000000_add_sourcery_event_details.rs`, and \
             `redhaven_sourcery::add_reactions_and_snapshots!();`, such as \
             `database/migrations/2026_12_25_000000_add_sourcery_reactions_and_snapshots.rs`, and, \
             for events with a `Personal`, `redhaven_sourcery::add_personal_values!();`, such as \
             `database/migrations/2026_12_26_000000_add_sourcery_personal_values.rs`, and, for \
             a `sync` projector, `redhaven_sourcery::add_sync_projectors!();`, such as \
             `database/migrations/2026_12_27_000000_add_sourcery_sync_projectors.rs`"
        );
        assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);

        migrate().await?;
        assert_eq!(checkpoint("nothing").await?, Some((0, 0, false, None)));
        assert_eq!(checkpoint("lacking").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_column_that_a_table_of_the_handler_lacks_counts_as_a_failure_of_the_handler() {
    before_the_migration("details_handler", async || {
        migrate().await?;
        db::default_connection()?
            .query("CREATE TABLE lacks (id BIGINT)")
            .statement()
            .await?;

        let waits = Ran {
            events: 0,
            end: Ended::Waits,
        };
        assert_eq!(run("lacking", LIMITS).await?, waits);
        assert_eq!(checkpoint("lacking").await?, Some((0, 1, false, Some(1))));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn on_mysql_and_mariadb_the_migration_copies_no_table() {
    before_the_migration("details_instant", async || {
        let statements = common::statements();
        migrate().await?;

        let statements = statements.lock().unwrap().clone();
        let alters: Vec<_> = statements
            .iter()
            .map(|sql| sql.to_ascii_lowercase())
            .filter(|sql| sql.starts_with("alter table"))
            .collect();
        let instant = matches!(
            db::default_connection()?.driver(),
            Driver::MySql | Driver::MariaDb
        );
        assert_eq!(alters.len(), 4, "{alters:?}");
        for sql in alters {
            assert_eq!(sql.ends_with("algorithm=instant"), instant, "{sql}");
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_migration_of_the_reactions_and_the_snapshots_touches_no_table_that_is_there() {
    before_the_migration("details_reactions", async || {
        migrate().await?;
        stream::<Order>("7").execute(|order| order.place(2)).await?;
        position(LIMITS).await?;
        assert_eq!(run("nothing", LIMITS).await?.events, 2);
        let events = stored("7").await?;

        let statements = common::statements();
        db::transaction(async |tx| last::migrate(tx).await).await?;
        let statements = statements.lock().unwrap().clone();

        let named: Vec<_> = statements
            .iter()
            // The first append reads the lease in the background, at any moment.
            .filter(|sql| sql.contains("sourcery_") && !sql.contains("sourcery_poller"))
            .collect();
        assert!(named.len() >= 3, "{named:?}");
        for sql in named {
            let new = ["reactors", "reactions", "snapshots"]
                .iter()
                .any(|table| sql.contains(&format!("sourcery_{table}")));
            assert!(new, "{sql}");
        }
        assert_eq!(stored("7").await?, events);
        assert_eq!(checkpoint("nothing").await?, Some((2, 0, false, None)));
        stream::<Order>("7").execute(|order| order.place(3)).await?;
        position(LIMITS).await?;
        assert_eq!(run("nothing", LIMITS).await?.events, 1);
        Ok(())
    })
    .await;
}
