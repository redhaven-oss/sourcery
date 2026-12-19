//! Conflicts: another writer appended to the stream first. A test has one connection, so a second
//! writer can't run beside it. `fail_appends` stops Sourcery's append with the database's own
//! error, as a second writer that appended first makes the database return it.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};

use common::*;
use laravel::db::{self, DatabaseError, ErrorKind};
use laravel::http::StatusCode;
use redhaven_sourcery::{Error, stream};

/// A command that places an order, and counts its runs in `runs`.
fn counted(runs: &AtomicUsize) -> impl Fn(&Order) -> Result<Vec<OrderEvent>, OrderError> + '_ {
    move |order| {
        runs.fetch_add(1, Ordering::Relaxed);
        order.place(2500)
    }
}

fn is_conflict(error: &laravel::Error) -> bool {
    matches!(
        sourcery(error),
        Error::Conflict { aggregate: "order", id } if id == "7"
    )
}

#[laravel::test(app = common::create)]
async fn the_unique_index_stops_a_second_writer_of_one_version() -> laravel::Result<()> {
    let error = unique_violation().await;

    assert!(db::is_unique_violation(&error));
    assert_eq!(stored("scratch").await?.len(), 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn execute_runs_the_command_again_after_a_conflict() -> laravel::Result<()> {
    let conflict = unique_violation().await;
    fail_appends([conflict.clone(), conflict]);
    let runs = AtomicUsize::new(0);

    stream::<Order>("7").execute(counted(&runs)).await?;

    assert_eq!(runs.load(Ordering::Relaxed), 3);
    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn execute_reads_the_stream_again_before_it_runs_the_command_again() -> laravel::Result<()> {
    stream::<Order>("7")
        .execute(|order| order.place(2500))
        .await?;
    let conflict = unique_violation().await;
    fail_appends([conflict]);
    let runs = AtomicUsize::new(0);

    stream::<Order>("7")
        .execute(|order| {
            runs.fetch_add(1, Ordering::Relaxed);
            assert_eq!(order.events, 1);
            order.ship()
        })
        .await?;

    assert_eq!(runs.load(Ordering::Relaxed), 2);
    assert_eq!(
        stored("7").await?,
        [
            (1, "order.placed".to_owned()),
            (2, "order.shipped".to_owned())
        ],
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn execute_gives_up_after_3_attempts_with_a_conflict() -> laravel::Result<()> {
    let conflict = unique_violation().await;
    fail_appends(vec![conflict; 4]);
    let runs = AtomicUsize::new(0);

    let error = stream::<Order>("7")
        .execute(counted(&runs))
        .await
        .expect_err("each attempt conflicts");

    assert!(is_conflict(&error), "{error}");
    assert_eq!(runs.load(Ordering::Relaxed), 3);
    assert_eq!(stored("7").await?, NONE);
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(
        error.to_string(),
        "another writer appended to a stream of `order` first; run the work again from the start \
         of its transaction, so that the command decides on the new events",
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn execute_runs_the_command_again_when_the_database_cancels_the_transaction()
-> laravel::Result<()> {
    let base = unique_violation().await;
    let cancels = [
        server_error(&base, ErrorKind::Deadlock, None),
        server_error(&base, ErrorKind::SerializationFailure, None),
        server_error(&base, ErrorKind::Other, Some(1020)),
    ];

    // On MySQL and MariaDB, error 1020 ends the whole transaction, the test's too, and the rows
    // that the test wrote before it. So each part of the test writes a stream of its own.
    for (cancel, id) in cancels.iter().zip(["7", "8", "9"]) {
        fail_appends([cancel.clone()]);
        let runs = AtomicUsize::new(0);

        stream::<Order>(id).execute(counted(&runs)).await?;

        assert_eq!(runs.load(Ordering::Relaxed), 2, "{cancel}");
        assert_eq!(stored(id).await?.len(), 1, "{cancel}");
    }

    fail_appends(vec![cancels[0].clone(); 3]);
    let runs = AtomicUsize::new(0);
    let error = stream::<Order>("7")
        .execute(counted(&runs))
        .await
        .expect_err("each attempt deadlocks");
    assert!(is_conflict(&error), "{error}");
    assert_eq!(runs.load(Ordering::Relaxed), 3);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn execute_returns_another_error_of_the_database_at_once() -> laravel::Result<()> {
    let base = unique_violation().await;
    let others = [
        server_error(&base, ErrorKind::Other, None),
        server_error(&base, ErrorKind::Other, Some(1205)),
        server_error(&base, ErrorKind::ForeignKeyViolation, None),
    ];

    for other in others {
        fail_appends([other.clone()]);
        let runs = AtomicUsize::new(0);

        let error = stream::<Order>("7")
            .execute(counted(&runs))
            .await
            .expect_err("the append fails");

        assert!(!error.is::<Error>(), "{error}");
        assert_eq!(error.to_string(), other.to_string());
        assert_eq!(runs.load(Ordering::Relaxed), 1);
    }
    assert_eq!(stored("7").await?, NONE);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn inside_a_transaction_execute_returns_a_conflict_at_once() -> laravel::Result<()> {
    let conflict = unique_violation().await;
    fail_appends([conflict]);
    let runs = AtomicUsize::new(0);

    db::transaction(async |_| {
        let error = stream::<Order>("7")
            .execute(counted(&runs))
            .await
            .expect_err("the append conflicts");
        assert!(is_conflict(&error), "{error}");
        assert_eq!(runs.load(Ordering::Relaxed), 1);

        stream::<Order>("7")
            .execute(|order| order.place(100))
            .await?;
        assert_eq!(stream::<Order>("7").state().await?.total, 100);
        Ok(())
    })
    .await?;

    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn inside_a_transaction_execute_returns_a_cancel_of_the_database_as_it_is()
-> laravel::Result<()> {
    let base = unique_violation().await;
    let deadlock = server_error(&base, ErrorKind::Deadlock, None);
    fail_appends([deadlock]);
    let runs = AtomicUsize::new(0);

    let error = db::transaction(async |_| stream::<Order>("7").execute(counted(&runs)).await)
        .await
        .expect_err("the append deadlocks");

    let cause = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .map(|server| server.kind);
    assert_eq!(cause, Some(ErrorKind::Deadlock), "{error}");
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    Ok(())
}

/// `tests/production.rs` meets MariaDB's error 1020 on MariaDB with snapshot isolation only. This
/// test checks the same rule on each database.
#[laravel::test(app = common::create)]
async fn inside_a_transaction_execute_returns_the_snapshot_conflict_of_mariadb_as_a_conflict()
-> laravel::Result<()> {
    let base = unique_violation().await;
    fail_appends([server_error(&base, ErrorKind::Other, Some(1020))]);
    let runs = AtomicUsize::new(0);

    let error = db::transaction(async |_| stream::<Order>("7").execute(counted(&runs)).await)
        .await
        .expect_err("the append conflicts");

    assert!(is_conflict(&error), "{error}");
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    Ok(())
}

/// After error 1020, the other writer's transaction is still open, so `execute` waits before it
/// tries again: at least 4 milliseconds, and then at least 8. The time can only be longer.
#[laravel::test(app = common::create)]
async fn after_the_snapshot_conflict_of_mariadb_execute_waits_before_it_tries_again()
-> laravel::Result<()> {
    let base = unique_violation().await;
    let open = server_error(&base, ErrorKind::Other, Some(1020));
    fail_appends([open.clone(), open]);
    let runs = AtomicUsize::new(0);

    let started = std::time::Instant::now();
    stream::<Order>("7").execute(counted(&runs)).await?;

    assert!(
        started.elapsed() >= std::time::Duration::from_millis(12),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(runs.load(Ordering::Relaxed), 3);
    assert_eq!(stored("7").await?, [(1, "order.placed".to_owned())]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_unique_violation_after_the_events_is_the_database_s_error_and_no_conflict()
-> laravel::Result<()> {
    let base = unique_violation().await;
    let errors = std::sync::Mutex::new(vec![base]);
    db::manager().before_executing(move |query| {
        let sql = query.sql.to_ascii_lowercase();
        let mut errors = errors.lock().unwrap();
        if !(sql.starts_with("insert") && sql.contains("sourcery_unpositioned"))
            || errors.is_empty()
        {
            return Ok(());
        }
        Err(errors.remove(0))
    });
    let runs = AtomicUsize::new(0);

    let error = stream::<Order>("7")
        .execute(counted(&runs))
        .await
        .expect_err("the insert of the rows without a position fails");

    assert!(db::is_unique_violation(&error), "{error}");
    assert!(
        error.downcast_ref::<Error>().is_none(),
        "no conflict: {error}"
    );
    assert_eq!(runs.load(Ordering::Relaxed), 1, "no second run");
    assert_eq!(stored("7").await?, Vec::<(i64, String)>::new());
    Ok(())
}
