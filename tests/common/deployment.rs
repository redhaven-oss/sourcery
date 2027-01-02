//! The database of a test whose writers commit, on connections of their own. See
//! `tests/production.rs`.

use std::future::Future;
use std::sync::Arc;

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, DatabaseError, Driver, ErrorKind};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use tokio::sync::{Barrier, Notify};

use redhaven_sourcery::Error;

use super::{bounded, migrations};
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

    /// The test's database. Its name holds the process's ID: two processes that run one test at
    /// once, such as two runs of cargo-mutants on one build folder, each have a database of their
    /// own.
    pub fn database(&self) -> String {
        format!("sourcery_{}_{}", self.name, std::process::id())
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
            .with_providers(|providers| {
                providers.add(redhaven_sourcery::SourceryServiceProvider);
            })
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
        server.query(super::sql(create)).statement().await?;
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
        server.query(super::sql(drop)).statement().await?;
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
            super::spawn(async move {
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

/// Whether a write that meets a row of another open transaction, after a read, fails at once with
/// MariaDB's error 1020. MariaDB 11.7 does so with snapshot isolation. MariaDB 11.8 waits for the
/// other transaction, as each other server does.
pub async fn fails_at_an_open_row() -> laravel::Result<bool> {
    if !snapshot_isolation().await? {
        return Ok(false);
    }
    let version = db::default_connection()?
        .query("SELECT CAST(VERSION() AS CHAR)")
        .scalar::<String>()
        .await?
        .expect("the server names its version");
    let version: Vec<u32> = version
        .split('.')
        .map_while(|part| part.parse().ok())
        .collect();

    Ok(version.as_slice() < [11, 8].as_slice())
}

/// Waits until `waiting` transactions of the test's database wait for a lock that another holds.
/// The database's own report tells, so no step waits for a time. It runs outside a transaction:
/// PostgreSQL shows a transaction one view of `pg_stat_activity`. `InnoDB` refreshes `INNODB_TRX`
/// only after 100 milliseconds without a read, so the report is `SHOW ENGINE INNODB STATUS`.
///
/// A statement with `SKIP LOCKED` never waits, and MariaDB shows it as waiting for the moment in
/// which it finds the lock. So it doesn't count. If it did wait, the caller's work would never end,
/// and this function would panic.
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
        .filter(|transaction| !transaction.to_lowercase().contains("skip locked"))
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

/// Waits until the server has ended each transaction that holds the head or a checkpoint of
/// `tenant`. The framework closes a connection without a rollback after an error that ends its
/// transaction, and the server ends the transaction of a killed connection on its own time. Either
/// transaction keeps its locks until the server has ended it: the server rolls back a real 1020
/// itself, but not the `SIGNAL` of a fake one, and not a transaction whose connection the test
/// killed.
pub async fn settled(tenant: &str) -> laravel::Result<()> {
    if driver() == Driver::Sqlite {
        return Ok(());
    }
    db::transaction(async |_| {
        for table in ["sourcery_heads", "sourcery_checkpoints"] {
            db::table(table)
                .select(["tenant_id"])
                .filter(db::col("tenant_id").eq(tenant))
                .lock_for_update()
                .get::<(String,)>()
                .await?;
        }
        Ok(())
    })
    .await
}

/// The ID of the connection of the current transaction, as the server's lock tables name it.
pub async fn connection_id() -> laravel::Result<i64> {
    let sql = match driver() {
        Driver::Postgres => "SELECT CAST(pg_backend_pid() AS BIGINT)",
        Driver::Sqlite => return Ok(0),
        _ => "SELECT CAST(CONNECTION_ID() AS SIGNED)",
    };
    let id = db::default_connection()?.query(sql).scalar::<i64>().await?;
    Ok(id.expect("the server names the connection"))
}

/// Each table of the test's database that the transaction of the connection `connection` holds a
/// lock of, with the mode of the lock, in the order of the tables. A plain read takes none, except
/// on PostgreSQL, where it takes `AccessShareLock` of the table and of the indexes it reads.
pub async fn tables_locked_by(connection: i64) -> laravel::Result<Vec<(String, String)>> {
    let sql = match driver() {
        Driver::Sqlite => return Ok(Vec::new()),
        Driver::Postgres => format!(
            "SELECT DISTINCT CAST(c.relname AS TEXT), CAST(l.mode AS TEXT) FROM pg_locks l \
             JOIN pg_class c ON c.oid = l.relation \
             WHERE l.pid = {connection} AND l.locktype = 'relation' AND c.relkind IN ('r', 'p')"
        ),
        Driver::MySql => format!(
            "SELECT DISTINCT CAST(l.OBJECT_NAME AS CHAR), CAST(l.LOCK_MODE AS CHAR) \
             FROM performance_schema.data_locks l WHERE l.ENGINE_TRANSACTION_ID = ( \
             SELECT MAX(o.ENGINE_TRANSACTION_ID) FROM performance_schema.data_locks o \
             JOIN performance_schema.threads t ON t.THREAD_ID = o.THREAD_ID \
             WHERE t.PROCESSLIST_ID = {connection}) AND l.OBJECT_SCHEMA = DATABASE()"
        ),
        Driver::MariaDb => return mariadb_tables_locked_by(connection).await,
    };
    let mut locked: Vec<(String, String)> = db::default_connection()?
        .query(super::sql(sql))
        .select_as()
        .await?;
    locked.sort();
    Ok(locked)
}

async fn mariadb_tables_locked_by(connection: i64) -> laravel::Result<Vec<(String, String)>> {
    db::default_connection()?
        .query("SET GLOBAL innodb_status_output_locks = ON")
        .statement()
        .await?;
    let database = db::default_connection()?
        .query("SELECT CAST(DATABASE() AS CHAR)")
        .scalar::<String>()
        .await?
        .unwrap();
    let thread = format!("MariaDB thread id {connection},");
    for _ in 0..500 {
        let status = innodb_status().await?;
        let Some(transaction) = status
            .split("---TRANSACTION")
            .find(|transaction| transaction.contains(&thread))
        else {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            continue;
        };
        let mut locked = Vec::new();
        for line in transaction.lines() {
            let mode = if line.starts_with("TABLE LOCK table ") {
                "TABLE"
            } else if line.starts_with("RECORD LOCKS ") {
                "RECORD"
            } else {
                continue;
            };
            let of = format!("`{database}`.`");
            if let Some((_, rest)) = line.split_once(&of) {
                let table = rest.split('`').next().unwrap_or_default();
                locked.push((table.to_owned(), mode.to_owned()));
            }
        }
        locked.sort();
        locked.dedup();
        return Ok(locked);
    }
    panic!("for 10 s, MariaDB's status left out the transaction of connection {connection}")
}

/// Each isolation level of the server of the tests, with the name of a database for `test`.
pub fn levels() -> Vec<(&'static str, &'static str)> {
    const MYSQL: [(&str, &str); 3] = [
        (
            "rc",
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ),
        ("sr", "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ];
    const MARIADB: [(&str, &str); 4] = [
        (
            "rc",
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;SET SESSION innodb_snapshot_isolation = OFF",
        ),
        (
            "si",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;SET SESSION innodb_snapshot_isolation = ON",
        ),
        ("sr", "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ];
    const POSTGRES: [(&str, &str); 3] = [
        (
            "rc",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ),
        (
            "sr",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ),
    ];
    match std::env::var("SOURCERY_TEST_DATABASE") {
        Ok(url) if url.starts_with("mariadb:") => MARIADB.to_vec(),
        Ok(url) if url.starts_with("mysql:") => MYSQL.to_vec(),
        Ok(_) => POSTGRES.to_vec(),
        // SQLite has one writer, so no close runs beside an append.
        Err(_) => Vec::new(),
    }
}

/// Whether `error` says that the work must run again from the start of its transaction.
pub fn runs_again(error: &laravel::Error) -> bool {
    let conflict = matches!(error.downcast_ref(), Some(Error::Conflict { .. }));
    let server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error);
    conflict
        || server.is_some_and(|server| {
            let kinds = [ErrorKind::SerializationFailure, ErrorKind::Deadlock];
            kinds.contains(&server.kind) || server.mysql_errno == Some(1020)
        })
}

/// Waits until a transaction waits for a lock, or until `ended`: MariaDB's snapshot isolation ends
/// a transaction with an error where the other levels wait. The report that `waiting_transactions`
/// reads leaves out, on MySQL, a transaction that wrote nothing yet, such as an append at the lock
/// of its person.
pub async fn until_a_lock_waits_or(ended: impl Fn() -> bool) -> laravel::Result<()> {
    let of_mysql = "SELECT COUNT(*) FROM performance_schema.data_locks \
                    WHERE object_schema = DATABASE() AND lock_status = 'WAITING'";
    for _ in 0..100_000 {
        let waiting = if driver() == Driver::MySql {
            let waiting = db::default_connection()?.query(of_mysql);
            waiting.scalar::<i64>().await? > Some(0)
        } else {
            waiting_transactions().await? > 0
        };
        if waiting || ended() {
            return Ok(());
        }
    }
    panic!("no transaction waited for a lock, and none ended");
}

/// Runs `work` in `app`, on a thread of its own with a runtime of its own, and waits for it. A
/// command calls it, which can't wait for a task. The wait blocks the caller's runtime, so the
/// thread has the bound.
pub fn on_another_thread(
    app: &Application,
    work: impl AsyncFnOnce() -> laravel::Result<()> + Send + 'static,
) -> laravel::Result<()> {
    let app = app.clone();
    super::thread(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(app.scope(async || {
                let cause = "it waits for a lock of the work that waits for this thread";
                bounded("the work of the thread", cause, work()).await
            }))
    })
    .join()
    .expect("the thread ends")
}
