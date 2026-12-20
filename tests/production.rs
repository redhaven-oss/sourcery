//! Tests of what only a deployment shows: writers on connections of their own, whose transactions
//! commit. An application in a test has one connection and never commits. So each test here has an
//! application in the `production` environment, on a database of its own.

mod common;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use common::deployment::{Deployment, driver, lock_waits, signalled, snapshot_isolation, together};
use common::{Order, OrderError, stored, write_row};
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, AfterCommitError, Driver, ErrorKind};
use redhaven_sourcery::{Error, stream};
use serde_json::json;
use tokio::sync::Notify;

/// The versions of the stream of `order` with the ID `id`, in order.
async fn versions(id: &str) -> laravel::Result<Vec<i64>> {
    Ok(stored(id)
        .await?
        .into_iter()
        .map(|(version, _)| version)
        .collect())
}

fn is_conflict(error: &laravel::Error) -> bool {
    matches!(
        error.downcast_ref::<Error>(),
        Some(Error::Conflict {
            aggregate: "order",
            ..
        })
    )
}

/// A command that counts its runs.
fn counted<'a, T>(
    runs: &'a AtomicUsize,
    command: impl Fn(&Order) -> T + 'a,
) -> impl Fn(&Order) -> T + 'a {
    move |order| {
        runs.fetch_add(1, Ordering::Relaxed);
        command(order)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the test rolls the transaction back")]
struct RolledBack;

#[laravel::test]
async fn many_writers_of_one_stream_append_each_version_once() {
    let deployment = Deployment::new("race");
    deployment
        .run(deployment.configure().create(), async || {
            let (rounds, writers) = (6, 12);
            let runs = Arc::new(AtomicUsize::new(0));
            for round in 0..rounds {
                let id = format!("race-{round}");
                let work = (0..writers).map(|_| {
                    let (id, runs) = (id.clone(), Arc::clone(&runs));
                    async move {
                        stream::<Order>(id)
                            .execute(counted(&runs, |order| order.place(1)))
                            .await
                    }
                });
                let done = together(work).await;

                let appended = done.iter().filter(|done| done.is_ok()).count();
                for error in done.iter().filter_map(|done| done.as_ref().err()) {
                    assert!(is_conflict(error), "{error}");
                }
                let expected: Vec<i64> = (1..=i64::try_from(appended).unwrap()).collect();
                assert_eq!(versions(&id).await?, expected);
            }

            let runs = runs.load(Ordering::Relaxed);
            if driver() == Driver::Sqlite {
                // A transaction of SQLite takes the file's lock at its start, so writers wait for
                // each other, and none conflicts.
                assert_eq!(runs, rounds * writers);
            } else {
                assert!(runs > rounds * writers, "no writer ran its command again");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_writer_that_runs_its_command_again_decides_on_the_new_events() {
    let deployment = Deployment::new("ship");
    deployment
        .run(deployment.configure().create(), async || {
            let (rounds, writers) = (6, 8);
            let mut decided_again = 0;
            for round in 0..rounds {
                let id = format!("ship-{round}");
                stream::<Order>(&id)
                    .execute(|order| order.place(100))
                    .await?;
                let work = (0..writers).map(|_| {
                    let id = id.clone();
                    async move {
                        let runs = AtomicUsize::new(0);
                        let done = stream::<Order>(id)
                            .execute(counted(&runs, Order::ship))
                            .await;
                        (runs.into_inner(), done)
                    }
                });
                let done = together(work).await;

                assert_eq!(done.iter().filter(|(_, done)| done.is_ok()).count(), 1);
                for (runs, done) in &done {
                    let Err(error) = done else { continue };
                    let shipped =
                        error.downcast_ref::<OrderError>() == Some(&OrderError::AlreadyShipped);
                    assert!(shipped || is_conflict(error), "{error}");
                    if shipped && *runs > 1 {
                        decided_again += 1;
                    }
                }
                let events: Vec<_> = stored(&id)
                    .await?
                    .into_iter()
                    .map(|(_, event)| event)
                    .collect();
                assert_eq!(events, ["order.placed", "order.shipped"]);
            }

            if driver() != Driver::Sqlite {
                assert!(
                    decided_again > 0,
                    "no writer ran `ship` again after a conflict"
                );
            }
            Ok(())
        })
        .await;
}

/// Writer B, which holds version 2 of the stream `7` in an open transaction.
struct Holder {
    writer: tokio::task::JoinHandle<laravel::Result<()>>,
    release: Arc<Notify>,
}

/// Writer B appends 5 to the stream `7` in a transaction of its own, and holds the transaction
/// open until it is released. Then it commits, or rolls back.
async fn hold(commit: bool) -> Holder {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut writer = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            let done = db::transaction(async |_| {
                stream::<Order>("7").execute(|order| order.place(5)).await?;
                held.notify_one();
                release.notified().await;
                if commit {
                    Ok(())
                } else {
                    Err(RolledBack.into())
                }
            })
            .await;
            match done {
                Err(error) if error.is::<RolledBack>() => Ok(()),
                done => done,
            }
        }
    });
    signalled(&held, &mut writer).await;

    Holder { writer, release }
}

impl Holder {
    async fn release(self) -> laravel::Result<()> {
        self.release.notify_one();
        self.writer.await?
    }

    /// Releases B once `waiting` other transactions wait for its lock.
    fn release_when(self, waiting: usize) -> tokio::task::JoinHandle<laravel::Result<()>> {
        laravel::task::spawn(async move {
            lock_waits(waiting).await?;
            self.release().await
        })
    }
}

/// The server's own error in `error`.
fn server_error(error: &laravel::Error) -> &laravel::db::ServerError {
    error
        .downcast_ref::<laravel::db::DatabaseError>()
        .and_then(laravel::db::DatabaseError::as_server_error)
        .unwrap_or_else(|| panic!("a database error, not: {error:?}"))
}

#[laravel::test]
async fn the_insert_of_a_second_writer_of_a_version_fails_with_the_error_of_its_database() {
    let deployment = Deployment::new("loser");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            let mut errors = Vec::new();

            // B appends version 2 and commits after A reads the stream. Then A inserts version 2.
            let (read, appended) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut caller = laravel::task::spawn({
                let (read, appended) = (Arc::clone(&read), Arc::clone(&appended));
                async move {
                    let mut error = None;
                    let _ = db::transaction(async |_| {
                        versions("7").await?;
                        read.notify_one();
                        appended.notified().await;
                        error = write_row("order", "7", 2, "order.placed", json!({ "total": 1 }))
                            .await
                            .err();
                        Ok(())
                    })
                    .await;
                    error.expect("version 2 is B's")
                }
            });
            signalled(&read, &mut caller).await;
            stream::<Order>("7").execute(|order| order.place(5)).await?;
            appended.notify_one();
            errors.push(caller.await?);

            // B holds version 3 in an open transaction when A, which read the stream, inserts it.
            let holder = hold_version(3).await;
            let waits = !snapshot_isolation().await?;
            let released =
                waits.then(|| laravel::task::spawn(release_when_waiting(holder.1.clone())));
            let mut error = None;
            let _ = db::transaction(async |_| {
                versions("7").await?;
                error = write_row("order", "7", 3, "order.placed", json!({ "total": 1 }))
                    .await
                    .err();
                Ok(())
            })
            .await;
            match released {
                Some(released) => released.await??,
                None => holder.1.notify_one(),
            }
            holder.0.await??;
            errors.push(error.expect("version 3 is B's"));

            let errors: Vec<_> = errors
                .iter()
                .map(|error| {
                    let error = server_error(error);
                    (error.kind, error.mysql_errno)
                })
                .collect();
            let unique = match driver() {
                Driver::Postgres => (ErrorKind::UniqueViolation, None),
                _ => (ErrorKind::UniqueViolation, Some(1062)),
            };
            if waits {
                assert_eq!(errors, [unique, unique]);
            } else {
                // MariaDB checks the row against A's snapshot, and fails at once, with no wait.
                assert_eq!(errors, [unique, (ErrorKind::Other, Some(1020))]);
            }
            Ok(())
        })
        .await;
}

/// A transaction of its own holds `version` of the stream `7`, until the `Notify` wakes it.
async fn hold_version(version: i64) -> (tokio::task::JoinHandle<laravel::Result<()>>, Arc<Notify>) {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut writer = laravel::task::spawn({
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        async move {
            db::transaction(async |_| {
                write_row("order", "7", version, "order.placed", json!({ "total": 5 })).await?;
                held.notify_one();
                release.notified().await;
                Ok(())
            })
            .await
        }
    });
    signalled(&held, &mut writer).await;

    (writer, release)
}

async fn release_when_waiting(release: Arc<Notify>) -> laravel::Result<()> {
    lock_waits(1).await?;
    release.notify_one();
    Ok(())
}

#[laravel::test]
async fn inside_a_transaction_a_writer_that_appended_first_is_a_conflict() {
    let deployment = Deployment::new("joined");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                // A transaction of SQLite takes the file's lock at its start, so no other writer
                // appends while it is open.
                return Ok(());
            }
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            let snapshot_isolation = snapshot_isolation().await?;
            let mut holder = Some(hold(true).await);
            // A's append waits for B's lock, and B commits. On MariaDB with snapshot isolation,
            // A's append fails at once instead.
            let released = (!snapshot_isolation).then(|| holder.take().unwrap().release_when(1));
            let runs = AtomicUsize::new(0);
            let (mut error, mut usable) = (None, None);
            let done = db::transaction(async |_| {
                error = stream::<Order>("7")
                    .execute(counted(&runs, |order| order.place(1)))
                    .await
                    .err();
                usable =
                    Some(write_row("order", "8", 1, "order.placed", json!({ "total": 3 })).await);
                Ok(())
            })
            .await;
            if let Some(holder) = holder {
                holder.release().await?;
            }
            if let Some(released) = released {
                released.await??;
            }

            let error = error.expect("B appended version 2 first");
            assert!(is_conflict(&error), "{error:?}");
            assert_eq!(runs.load(Ordering::Relaxed), 1);
            assert_eq!(versions("7").await?, [1, 2]);
            assert_eq!(stream::<Order>("7").state().await?.total, 105);
            if snapshot_isolation {
                // MariaDB rolled the whole transaction back.
                let usable = usable.unwrap().expect_err("the transaction is gone");
                assert!(usable.to_string().contains("roll it back"), "{usable}");
                assert!(done.is_err());
                assert_eq!(versions("8").await?, [0; 0]);
            } else {
                // The append ran in a savepoint, so A goes on, and commits.
                assert_eq!(usable.unwrap()?, 1);
                done?;
                assert_eq!(versions("8").await?, [1]);
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn inside_a_transaction_that_read_the_stream_execute_reads_what_the_transaction_sees() {
    let deployment = Deployment::new("snapshot");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            let (read, appended) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut caller = laravel::task::spawn({
                let (read, appended) = (Arc::clone(&read), Arc::clone(&appended));
                async move {
                    db::transaction(async |_| {
                        assert_eq!(stream::<Order>("7").state().await?.total, 100);
                        read.notify_one();
                        appended.notified().await;
                        let runs = AtomicUsize::new(0);
                        let done = stream::<Order>("7")
                            .execute(counted(&runs, |order| order.place(1)))
                            .await;
                        let seen = stream::<Order>("7").state().await?.total;
                        write_row("order", "8", 1, "order.placed", json!({ "total": 3 })).await?;
                        Ok((runs.into_inner(), done, seen))
                    })
                    .await
                }
            });
            signalled(&read, &mut caller).await;
            stream::<Order>("7").execute(|order| order.place(5)).await?;
            appended.notify_one();
            let (runs, done, seen) = caller.await??;

            assert_eq!(runs, 1);
            assert_eq!(versions("8").await?, [1]);
            if driver() == Driver::Postgres {
                // READ COMMITTED: each statement sees what committed before it.
                done?;
                assert_eq!(seen, 106);
                assert_eq!(versions("7").await?, [1, 2, 3]);
            } else {
                // REPEATABLE READ: the transaction sees its snapshot of the stream, without B's
                // event, for as long as it runs. Run again in it, the command would decide on the
                // same old events, and conflict each time.
                let error = done.expect_err("B appended version 2 first");
                assert!(is_conflict(&error), "{error:?}");
                assert_eq!(seen, 100);
                assert_eq!(versions("7").await?, [1, 2]);
            }
            Ok(())
        })
        .await;
}

/// Polls `future` once, as a command, which can't wait, does. It must be ready at once.
fn at_once<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("the future waits"),
    }
}

#[laravel::test]
async fn execute_never_runs_the_command_again_after_the_commit() {
    let deployment = Deployment::new("committed");
    deployment
        .run(deployment.configure().create(), async || {
            for (id, deadlock) in [("7", false), ("8", true)] {
                let runs = AtomicUsize::new(0);
                let error = stream::<Order>(id)
                    .execute(counted(&runs, |order| {
                        // After the commit, the callback writes version 1 again.
                        at_once(db::after_commit(move || async move {
                            let error =
                                write_row("order", id, 1, "order.placed", json!({ "total": 1 }))
                                    .await
                                    .expect_err("version 1 is there");
                            assert!(db::is_unique_violation(&error), "{error}");
                            if deadlock {
                                return Err(common::server_error(
                                    &error,
                                    ErrorKind::Deadlock,
                                    Some(1213),
                                ));
                            }
                            Err(error)
                        }))
                        .unwrap();
                        order.place(1)
                    }))
                    .await
                    .expect_err("the callback fails");

                assert!(error.is::<AfterCommitError>(), "{error:?}");
                assert_eq!(runs.load(Ordering::Relaxed), 1);
                assert_eq!(versions(id).await?, [1]);
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn execute_runs_the_command_again_after_a_deadlock_of_two_waiting_writers() {
    let deployment = Deployment::new("deadlock");
    deployment
        .run(deployment.configure().create(), async || {
            if driver() == Driver::Sqlite || snapshot_isolation().await? {
                // SQLite has one writer at a time. On MariaDB with snapshot isolation, a writer
                // that read the stream doesn't wait for another: its append fails at once.
                return Ok(());
            }
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            let before = deadlocks().await?;
            let first = hold(false).await;
            let runs = Arc::new(AtomicUsize::new(0));
            let waiting: Vec<_> = (0..2)
                .map(|_| {
                    let runs = Arc::clone(&runs);
                    laravel::task::spawn(async move {
                        stream::<Order>("7")
                            .execute(counted(&runs, |order| order.place(1)))
                            .await
                    })
                })
                .collect();
            // The first writer rolls back while the two others wait for its lock.
            first.release_when(2).await??;
            for writer in waiting {
                writer.await??;
            }

            assert_eq!(versions("7").await?, [1, 2, 3]);
            let runs = runs.load(Ordering::Relaxed);
            assert!((3..=4).contains(&runs), "{runs}");
            if driver() == Driver::Postgres {
                // PostgreSQL lets one of the two in, and the other waits for it.
                assert_eq!(deadlocks().await?, before);
            } else {
                assert!(deadlocks().await? > before, "InnoDB saw no deadlock");
            }
            Ok(())
        })
        .await;
}

/// How many deadlocks the server has seen.
async fn deadlocks() -> laravel::Result<i64> {
    let sql = match driver() {
        Driver::Postgres => {
            "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()"
        }
        Driver::MySql => {
            "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'lock_deadlocks'"
        }
        _ => {
            "SELECT CAST(VARIABLE_VALUE AS SIGNED) FROM information_schema.GLOBAL_STATUS \
              WHERE VARIABLE_NAME = 'INNODB_DEADLOCKS'"
        }
    };
    let deadlocks = db::default_connection()?.query(sql).scalar::<i64>().await?;

    Ok(deadlocks.unwrap())
}

#[laravel::test]
async fn another_connection_sees_events_once_they_commit_and_never_after_a_rollback() {
    let deployment = Deployment::new("visible");
    deployment
        .run(deployment.configure().create(), async || {
            for (id, commit) in [("7", true), ("8", false)] {
                let (appended, finish) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let mut writer = laravel::task::spawn({
                    let (appended, finish) = (Arc::clone(&appended), Arc::clone(&finish));
                    async move {
                        let done = db::transaction(async |_| {
                            stream::<Order>(id).execute(|order| order.place(1)).await?;
                            appended.notify_one();
                            finish.notified().await;
                            if commit {
                                Ok(())
                            } else {
                                Err(RolledBack.into())
                            }
                        })
                        .await;
                        match done {
                            Err(error) if error.is::<RolledBack>() => Ok(()),
                            done => done,
                        }
                    }
                });
                signalled(&appended, &mut writer).await;
                let before = stream::<Order>(id).state().await?;
                finish.notify_one();
                writer.await??;
                let after = stream::<Order>(id).state().await?;

                assert_eq!(before.events, 0, "{id}");
                assert_eq!(after.events, usize::from(commit), "{id}");
                assert_eq!(versions(id).await?.len(), usize::from(commit), "{id}");
            }
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn on_sqlite_a_writer_that_waits_too_long_for_the_file_gets_busy() {
    let deployment = Deployment::new("busy");
    if deployment.server.is_some() {
        return;
    }
    let impatient = ConnectionConfig::new(deployment.url(0));
    let other = deployment
        .configure()
        .with_config(move |config, _| {
            config.database.add_connection("app", impatient.clone());
        })
        .create();
    Box::pin(deployment.run(deployment.configure().create(), async || {
        stream::<Order>("7")
            .execute(|order| order.place(100))
            .await?;
        let holder = hold(true).await;
        let runs = AtomicUsize::new(0);
        let done = other
            .scope(async || {
                stream::<Order>("7")
                    .execute(counted(&runs, |order| order.place(1)))
                    .await
            })
            .await;
        holder.release().await?;

        let error = done.expect_err("B holds the file");
        let server = server_error(&error);
        assert_eq!(server.kind, ErrorKind::Busy, "{error:?}");
        assert_eq!(server.message, "database is locked");
        assert_eq!(runs.load(Ordering::Relaxed), 0);
        assert_eq!(versions("7").await?, [1, 2]);
        Ok(())
    }))
    .await;
}

#[laravel::test]
async fn on_mariadb_with_snapshot_isolation_execute_waits_for_the_other_writer() {
    let deployment = Deployment::new("pause");
    deployment
        .run(deployment.configure().create(), async || {
            if !snapshot_isolation().await? {
                // Elsewhere, the append itself waits for the other writer.
                return Ok(());
            }
            stream::<Order>("7")
                .execute(|order| order.place(100))
                .await?;
            let holder = hold(true).await;
            // B holds version 2 open through A's first attempt, which fails at once with 1020.
            // B commits when A reads the stream again, after A's wait.
            let reads = AtomicUsize::new(0);
            db::manager().before_executing({
                let release = Arc::clone(&holder.release);
                move |query| {
                    let read =
                        query.sql.starts_with("select") && query.sql.contains("sourcery_events");
                    if read && reads.fetch_add(1, Ordering::Relaxed) == 1 {
                        release.notify_one();
                    }
                    Ok(())
                }
            });
            let runs = AtomicUsize::new(0);
            let started = std::time::Instant::now();
            let done = stream::<Order>("7")
                .execute(counted(&runs, |order| order.place(1)))
                .await;
            let waited = started.elapsed();
            holder.writer.await??;

            done?;
            assert!(waited >= std::time::Duration::from_millis(4), "{waited:?}");
            assert!((2..=3).contains(&runs.load(Ordering::Relaxed)));
            assert_eq!(versions("7").await?, [1, 2, 3]);
            Ok(())
        })
        .await;
}
