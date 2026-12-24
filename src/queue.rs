use laravel::db::{self, Driver, Raw, Values, col, values};

use crate::order;
use crate::projector::{clock, ended_the_transaction, wait};
use crate::tenant;

pub(crate) const SIGNALS: &str = "sourcery_signals";
pub(crate) const PAGE: usize = 500;
pub(crate) const PAGE_ROWS: u64 = 500;
const CONTINUATION_MILLISECONDS: i64 = 30_000;
const CLAMP_MILLISECONDS: i64 = 300_000;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Settings {
    pub(crate) visits: usize,
}

pub(crate) fn provided() -> bool {
    !tenant::in_application() || laravel::config().get::<Settings>().is_some()
}

pub(crate) fn other_connection() -> laravel::Result<Option<(String, String)>> {
    let connection = db::default_connection()?;
    let expected = laravel::config().database.default.clone();
    if polled(connection.name(), &expected) {
        return Ok(None);
    }
    Ok(Some((connection.name().to_owned(), expected)))
}

pub(crate) async fn signal(tenant: &str) -> laravel::Result<()> {
    db::table(SIGNALS)
        .insert(values! { tenant_id: tenant })
        .await?;
    Ok(())
}

fn polled(connection: &str, default: &str) -> bool {
    connection == default || connection.starts_with(order::SLOT)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Due {
    pub(crate) key: i64,
    pub(crate) tenant: String,
    pub(crate) not_before: i64,
}

pub(crate) async fn due_now(after: i64, skip: &[String]) -> laravel::Result<Vec<Due>> {
    let rows: Vec<(i64, String)> = db::table(SIGNALS)
        .select(["id", "tenant_id"])
        .filter(col("not_before").eq(0_i64) & col("id").gt(after))
        .when(!skip.is_empty(), |query| {
            query.filter(col("tenant_id").is_not_in(skip.iter().map(String::as_str)))
        })
        .order_by("id")
        .limit(PAGE_ROWS)
        .use_write_connection()
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(|(key, tenant)| Due {
            key,
            tenant,
            not_before: 0,
        })
        .collect())
}

pub(crate) async fn greatest() -> laravel::Result<Option<i64>> {
    db::table(SIGNALS).use_write_connection().max("id").await
}

pub(crate) async fn due_later(
    after: i64,
    reset: bool,
    skip: &[String],
) -> laravel::Result<Vec<Due>> {
    let driver = db::default_connection()?.driver();
    let due = if reset {
        (col("not_before").gt(0_i64) & col("not_before").le(bound(driver, 0)))
            | col("not_before").gt(bound(driver, CLAMP_MILLISECONDS))
    } else {
        col("not_before").gt(after) & col("not_before").le(bound(driver, 0))
    };
    let rows: Vec<(i64, String, i64)> = db::table(SIGNALS)
        .select(["id", "tenant_id", "not_before"])
        .filter(due)
        .when(!skip.is_empty(), |query| {
            query.filter(col("tenant_id").is_not_in(skip.iter().map(String::as_str)))
        })
        .order_by("not_before")
        .order_by("id")
        .limit(PAGE_ROWS)
        .use_write_connection()
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(|(key, tenant, not_before)| Due {
            key,
            tenant,
            not_before,
        })
        .collect())
}

pub(crate) fn bound(driver: Driver, milliseconds: i64) -> Raw {
    match driver {
        Driver::Postgres => db::raw!(
            "(SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) + {milliseconds})"
        ),
        Driver::MySql | Driver::MariaDb | Driver::Sqlite => clock_plus(driver, milliseconds),
    }
}

pub(crate) fn clock_plus(driver: Driver, milliseconds: i64) -> Raw {
    match driver {
        Driver::Postgres => db::raw!(
            "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) + {milliseconds}"
        ),
        Driver::MySql | Driver::MariaDb => db::raw!(
            "CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) DIV 1000 AS SIGNED) + {milliseconds}"
        ),
        Driver::Sqlite => {
            db::raw!("CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) + {milliseconds}")
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Signal {
    pub(crate) key: i64,
    pub(crate) attempts: u32,
    pub(crate) not_before: i64,
    pub(crate) later: bool,
}

/// The signals of a tenant that a claim read.
#[derive(Debug)]
pub struct Read {
    tenant: String,
    signals: Vec<Signal>,
}

/// What a claim of a tenant's signals did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claimed {
    /// The claim replaced the signals with its continuation, and the visit runs.
    Visit {
        /// The ID of the continuation.
        continuation: i64,
        /// The most attempts of the signals that it replaced.
        attempts: u32,
    },
    /// The tenant backs off, so one copy replaced the signals, and no visit runs.
    Absorbed,
    /// Another holder claimed the signals first, so the claim rolled back.
    Lost,
}

/// The signal that a visit leaves for its tenant's next visit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Next {
    /// How many milliseconds the next visit waits.
    pub delay: i64,
    /// The attempts of the signal.
    pub attempts: u32,
}

#[derive(Debug, thiserror::Error)]
#[error("another holder claimed the signals of the tenant first")]
struct Lost;

/// Reads the signals of `tenant` for a claim.
///
/// # Errors
///
/// The database's error.
pub async fn read(tenant: &str) -> laravel::Result<Read> {
    let driver = db::default_connection()?.driver();
    let mut signals = Vec::new();
    let mut after = 0;
    loop {
        let page: Vec<(i64, i32, i64, i64)> = db::table(SIGNALS)
            .select(("id", "attempts", "not_before", clock(driver).alias("clock")))
            .filter(col("tenant_id").eq(tenant) & col("id").gt(after))
            .order_by("id")
            .limit(PAGE_ROWS)
            .use_write_connection()
            .get()
            .await?;
        let full = page.len() == PAGE;
        for (key, attempts, not_before, clock) in page {
            after = key;
            signals.push(Signal {
                key,
                attempts: u32::try_from(attempts)?,
                not_before,
                later: later(not_before, clock),
            });
        }
        if !full {
            break;
        }
    }
    Ok(Read {
        tenant: tenant.to_owned(),
        signals,
    })
}

fn later(not_before: i64, clock: i64) -> bool {
    not_before > clock && not_before <= clock.saturating_add(CLAMP_MILLISECONDS)
}

fn backing_off(signals: &[Signal]) -> Option<(i64, u32)> {
    signals
        .iter()
        .filter(|signal| signal.attempts > 0 && signal.later)
        .fold(None, |kept, signal| match kept {
            None => Some((signal.not_before, signal.attempts)),
            Some((not_before, attempts)) => Some((
                not_before.min(signal.not_before),
                attempts.max(signal.attempts),
            )),
        })
}

fn continuation(signals: &[Signal]) -> (u32, i64) {
    let attempts = signals
        .iter()
        .map(|signal| signal.attempts)
        .max()
        .unwrap_or(0);
    let next = attempts.saturating_add(1);
    (attempts, CONTINUATION_MILLISECONDS.max(wait(next)))
}

/// Claims the signals that `read` read: P2.
///
/// # Errors
///
/// The database's error.
pub async fn claim(read: Read) -> laravel::Result<Claimed> {
    if read.signals.is_empty() {
        return Ok(Claimed::Lost);
    }
    let driver = db::default_connection()?.driver();
    let tenant = read.tenant.as_str();
    let keys: Vec<i64> = read.signals.iter().map(|signal| signal.key).collect();
    let done = db::transaction(async |_| {
        order::first_on_slot().await?;
        if let Some((not_before, attempts)) = backing_off(&read.signals) {
            if delete(&keys).await? < keys.len() {
                return Err(Lost.into());
            }
            db::table(SIGNALS)
                .insert(values! {
                    tenant_id: tenant,
                    not_before: not_before,
                    attempts: i32::try_from(attempts)?,
                })
                .await?;
            return Ok(Claimed::Absorbed);
        }
        let (attempts, delay) = continuation(&read.signals);
        let row = Values::new()
            .set("tenant_id", tenant)
            .set("not_before", clock_plus(driver, delay))
            .set("attempts", i32::try_from(attempts.saturating_add(1))?);
        let continuation = db::table(SIGNALS).insert_get_id(row, "id").await?;
        if delete(&keys).await? < keys.len() {
            return Err(Lost.into());
        }
        Ok(Claimed::Visit {
            continuation,
            attempts,
        })
    })
    .await;
    match done {
        Err(error) if error.downcast_ref::<Lost>().is_some() || ended_the_transaction(&error) => {
            Ok(Claimed::Lost)
        }
        done => done,
    }
}

async fn delete(keys: &[i64]) -> laravel::Result<usize> {
    let connection = db::default_connection()?;
    let mut deleted = 0;
    for page in keys.chunks(PAGE) {
        deleted += match connection.driver() {
            Driver::MySql => {
                db::query!(
                    connection,
                    "DELETE /*+ INDEX(sourcery_signals PRIMARY) */ FROM sourcery_signals WHERE id IN ({...page})"
                )
                .delete()
                .await?
            }
            Driver::MariaDb => {
                db::query!(
                    connection,
                    "DELETE s FROM sourcery_signals AS s FORCE INDEX (PRIMARY) WHERE s.id IN ({...page})"
                )
                .delete()
                .await?
            }
            Driver::Postgres | Driver::Sqlite => {
                db::table(SIGNALS)
                    .filter(col("id").is_in(page.iter().copied()))
                    .delete()
                    .await?
            }
        };
    }
    Ok(usize::try_from(deleted)?)
}

/// Finishes a visit: P3. It deletes the continuation, and inserts `next`.
///
/// # Errors
///
/// The database's error.
pub async fn finish(tenant: &str, continuation: i64, next: Option<Next>) -> laravel::Result<()> {
    let driver = db::default_connection()?.driver();
    db::transaction(async |_| {
        order::first_on_slot().await?;
        db::table(SIGNALS)
            .filter(col("id").eq(continuation))
            .delete()
            .await?;
        let Some(next) = next else {
            return Ok(());
        };
        let row = Values::new()
            .set("tenant_id", tenant)
            .set("attempts", i32::try_from(next.attempts)?);
        let row = if next.delay > 0 {
            row.set("not_before", clock_plus(driver, next.delay))
        } else {
            row.set("not_before", 0_i64)
        };
        db::table(SIGNALS).insert(row).await?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal(attempts: u32, not_before: i64, later: bool) -> Signal {
        Signal {
            key: 1,
            attempts,
            not_before,
            later,
        }
    }

    #[test]
    fn only_the_application_s_default_connection_or_a_slot_s_takes_appends() {
        assert!(polled("app", "app"));
        assert!(polled("sourcery_visit_0_0", "app"));
        assert!(!polled("tenant", "app"));
        assert!(!polled("sourcery_visit", "app"));
        assert!(!polled("app", "other"));
    }

    #[test]
    fn a_signal_is_later_up_to_five_minutes_ahead_of_the_clock_and_due_otherwise() {
        assert!(!later(0, 1_000));
        assert!(!later(1_000, 1_000));
        assert!(later(1_001, 1_000));
        assert!(later(301_000, 1_000));
        assert!(!later(301_001, 1_000));
        assert!(later(i64::MAX, i64::MAX - 1));
    }

    #[test]
    fn a_tenant_backs_off_while_a_signal_of_a_failed_visit_waits_with_the_earliest_wait_and_the_most_attempts()
     {
        assert_eq!(backing_off(&[]), None);
        assert_eq!(
            backing_off(&[signal(0, 9, true), signal(3, 0, false)]),
            None
        );
        assert_eq!(
            backing_off(&[signal(2, 9, true), signal(0, 5, true)]),
            Some((9, 2))
        );
        assert_eq!(
            backing_off(&[signal(2, 9, true), signal(4, 12, true), signal(1, 7, true)]),
            Some((7, 4))
        );
    }

    #[test]
    fn the_continuation_waits_30_seconds_or_the_wait_of_its_attempts_if_longer() {
        assert_eq!(continuation(&[]), (0, 30_000));
        assert_eq!(continuation(&[signal(0, 0, false)]), (0, 30_000));
        assert_eq!(
            continuation(&[signal(5, 0, false), signal(1, 0, false)]),
            (5, 32_000)
        );
        assert_eq!(continuation(&[signal(9, 0, false)]), (9, 300_000));
        assert_eq!(
            continuation(&[signal(u32::MAX, 0, false)]),
            (u32::MAX, 300_000)
        );
    }
}
