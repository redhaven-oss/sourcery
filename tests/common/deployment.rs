//! The database of a test whose writers commit, on connections of their own. See
//! `tests/production.rs`.

use std::future::Future;
use std::sync::Arc;

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Driver};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use tokio::sync::{Barrier, Notify};

use super::migrations;
/// The database of one test: a database of its own on the server of `SOURCERY_TEST_DATABASE`, or
/// a SQLite file.
pub struct Deployment {
    pub name: &'static str,
    pub server: Option<String>,
}

impl Deployment {
    pub fn new(name: &'static str) -> Self {
        let server = std::env::var("SOURCERY_TEST_DATABASE").ok();

        Self { name, server }
    }

    pub fn database(&self) -> String {
        format!("sourcery_{}", self.name)
    }

    /// The URL of the test's database. A writer of a SQLite file waits up to `busy` milliseconds
    /// for the file's lock.
    pub fn url(&self, busy: u32) -> String {
        let database = self.database();
        let Some(url) = &self.server else {
            let directory = format!("{}/production", env!("CARGO_TARGET_TMPDIR"));
            return format!("sqlite://{directory}/{database}.sqlite?mode=rwc&busy_timeout={busy}");
        };

        format!("{}{database}", &url[..=url.rfind('/').unwrap()])
    }

    /// An application whose default connection, `app`, has room for each writer of a test.
    pub fn configure(&self) -> ApplicationBuilder {
        let mut app = ConnectionConfig::new(self.url(60_000));
        app.max_connections = 16;

        Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_env("APP_ENV", "production")
            .with_migrations(migrations())
            .with_config(move |config, _| {
                config.database.default = "app".into();
                config.database.add_connection("app", app.clone());
            })
    }

    /// Runs `test` in `app`, on a new database with Sourcery's table, and drops the database.
    pub async fn run<T>(
        &self,
        app: Application,
        test: impl AsyncFnOnce() -> laravel::Result<T>,
    ) -> T {
        app.scope(async || {
            self.reset().await.unwrap();
            db::migrate().await.unwrap();
            let done = test().await;
            self.drop().await.unwrap();
            done.unwrap()
        })
        .await
    }

    pub async fn reset(&self) -> laravel::Result<()> {
        let Some(server) = self.server() else {
            let directory = format!("{}/production", env!("CARGO_TARGET_TMPDIR"));
            std::fs::create_dir_all(&directory)?;
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let _ =
                    std::fs::remove_file(format!("{directory}/{}.sqlite{suffix}", self.database()));
            }
            return Ok(());
        };
        self.drop().await?;
        let create = format!("CREATE DATABASE {}", self.database());
        server
            .query(laravel::db::AssertSqlSafe(create))
            .statement()
            .await?;
        server.close().await;

        Ok(())
    }

    pub async fn drop(&self) -> laravel::Result<()> {
        let Some(server) = self.server() else {
            return Ok(());
        };
        let force = match server.driver() {
            Driver::Postgres => " WITH (FORCE)",
            _ => "",
        };
        let drop = format!("DROP DATABASE IF EXISTS {}{force}", self.database());
        server
            .query(laravel::db::AssertSqlSafe(drop))
            .statement()
            .await?;
        server.close().await;

        Ok(())
    }

    /// A connection to the server, on the database that always exists.
    pub fn server(&self) -> Option<laravel::db::Connection> {
        let mut server = ConnectionConfig::new(self.server.clone()?);
        server.max_connections = 1;

        Some(db::manager().connect(server).unwrap())
    }
}

/// Runs each piece of work at the same moment, each in a task of its own, with a connection of its
/// own.
pub async fn together<T, W>(work: impl IntoIterator<Item = W>) -> Vec<T>
where
    W: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let work: Vec<_> = work.into_iter().collect();
    let start = Arc::new(Barrier::new(work.len()));
    let tasks: Vec<_> = work
        .into_iter()
        .map(|work| {
            let start = Arc::clone(&start);
            laravel::task::spawn(async move {
                start.wait().await;
                work.await
            })
        })
        .collect();
    let mut done = Vec::new();
    for task in tasks {
        done.push(task.await.expect("the work doesn't panic"));
    }

    done
}

pub fn driver() -> Driver {
    db::default_connection().unwrap().driver()
}

/// Whether MariaDB checks each row that a transaction writes against its snapshot, as it does from
/// 11.6.2 unless `innodb_snapshot_isolation` is off.
pub async fn snapshot_isolation() -> laravel::Result<bool> {
    if driver() != Driver::MariaDb {
        return Ok(false);
    }
    let on = db::default_connection()?
        .query("SELECT @@innodb_snapshot_isolation")
        .scalar::<i64>()
        .await?;

    Ok(on == Some(1))
}

/// Waits until `waiting` transactions of the test's database wait for a lock that another holds.
/// The database's own report tells, so no step waits for a time. It runs outside a transaction:
/// PostgreSQL shows a transaction one view of `pg_stat_activity`. `InnoDB` refreshes `INNODB_TRX`
/// only after 100 milliseconds without a read, so the report is `SHOW ENGINE INNODB STATUS`.
pub async fn lock_waits(waiting: usize) -> laravel::Result<()> {
    assert!(!db::in_transaction()?);
    for _ in 0..100_000 {
        if waiting_transactions().await? >= waiting {
            return Ok(());
        }
    }
    panic!("{waiting} transactions never waited for a lock");
}

pub async fn waiting_transactions() -> laravel::Result<usize> {
    let connection = db::default_connection()?;
    if connection.driver() == Driver::Postgres {
        let sql = "SELECT count(*) FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
        let waiting = connection.query(sql).scalar::<i64>().await?.unwrap_or(0);
        return Ok(usize::try_from(waiting).unwrap());
    }
    let tables = tables_of_sourcery().await?;
    let status = innodb_status().await?;
    let transactions = status.split("---TRANSACTION").skip(1);

    Ok(transactions
        .filter(|transaction| transaction.contains("LOCK WAIT") && transaction.contains(&tables))
        .count())
}

/// The start of the name of each table of Sourcery in the test's database, as `InnoDB` names
/// them in its report.
pub async fn tables_of_sourcery() -> laravel::Result<String> {
    let database = db::default_connection()?
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?;

    Ok(format!("`{}`.`sourcery_", database.unwrap()))
}

/// The text of `SHOW ENGINE INNODB STATUS`.
pub async fn innodb_status() -> laravel::Result<String> {
    let rows = db::default_connection()?
        .query("SHOW ENGINE INNODB STATUS")
        .select_as::<(String, String, String)>()
        .await?;

    Ok(rows.into_iter().map(|(_, _, status)| status).collect())
}

/// Waits for `signal`. A task that ends before it signals failed, so the test stops with what the
/// task returned, and doesn't wait forever.
pub async fn signalled<T: std::fmt::Debug>(signal: &Notify, task: &mut tokio::task::JoinHandle<T>) {
    tokio::select! {
        () = signal.notified() => {}
        done = task => panic!("the task ended before its signal: {done:?}"),
    }
}
