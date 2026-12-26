use std::time::Duration;

use laravel::db::{self, Condition, Values, col, values};
use laravel::queue::{Attempt, Queueable, job};
use laravel::str::Uuid;
use laravel::time::Timestamp;

use crate::error::Error;
use crate::metadata;
use crate::order;
use crate::projector::{self, Handling, Projector, REACTORS, clock, wait_left};
use crate::queue::{PAGE_ROWS, bound, clock_plus};
use crate::tenant::{COLUMN, REACTIONS, Reached, in_central, in_tenant};

const TRIES: u32 = 10;
const LONGEST: Duration = Duration::from_secs(60);
const CLAIM_MILLISECONDS: i64 = 90_000;
const QUEUED_MILLISECONDS: i64 = 3_600_000;
const LATER_MILLISECONDS: i64 = 60_000;
const FIRST_DELETE_WAIT: Duration = Duration::from_millis(250);
const LAST_DELETE_WAIT: Duration = Duration::from_secs(4);

/// The job of a reaction: one reactor's work for one event. It holds the event's ID, and none of
/// its data.
#[derive(Clone, Debug, Queueable)]
pub struct React {
    /// The stored name of the reactor.
    pub reactor: String,
    /// The ID of the event's tenant. It is empty for no tenant.
    pub tenant: String,
    /// The event's ID.
    pub event: Uuid,
    /// The event's position: its place in its tenant's order.
    pub position: i64,
}

enum Claim {
    Mine(i64),
    Held(i64),
    Done,
}

enum Worked {
    Done,
    Later(String),
}

#[job(
    name = "sourcery:react",
    tries = 10,
    timeout = 75.seconds(),
    backoff = [
        1.seconds(),
        2.seconds(),
        4.seconds(),
        8.seconds(),
        16.seconds(),
        32.seconds(),
        64.seconds(),
        128.seconds(),
        256.seconds(),
    ],
)]
impl React {
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let until = match in_central(self.clone().claim()).await? {
            Claim::Mine(until) => until,
            Claim::Done => return Ok(()),
            Claim::Held(milliseconds) => {
                attempt.release(whole_seconds(milliseconds));
                return Ok(());
            }
        };
        let worked = match in_tenant(&self.tenant, self.clone().work()).await {
            (_, Some(worked)) => worked,
            (Ok(Reached::Gone), None) => return Ok(()),
            (Ok(reached), None) => Ok(Worked::Later(format!(
                "the tenancy package gave `{reached:?}` for the tenant, and ran no work in it"
            ))),
            (Err(error), None) => Err(error),
        };
        in_central(self.settle(until, worked)).await
    }

    async fn failed(self, attempt: &Attempt, _error: &laravel::Error) -> laravel::Result<()> {
        let last = attempt.number() >= TRIES;
        in_central(self.gave_up(last)).await
    }
}

impl React {
    fn row(&self) -> db::Builder {
        db::table(REACTIONS).filter(
            col(COLUMN).eq(self.tenant.as_str())
                & col("reactor").eq(self.reactor.as_str())
                & col("event_id").eq(self.event),
        )
    }

    async fn read(&self) -> laravel::Result<Option<(Option<i64>, i64)>> {
        let clock = clock(db::default_connection()?.driver());
        self.row()
            .select(("claimed_until", clock.alias("clock")))
            .use_write_connection()
            .first()
            .await
    }

    async fn change(&self, claimed_until: Option<i64>, to: Values) -> laravel::Result<bool> {
        let as_read = match claimed_until {
            Some(until) => col("claimed_until").eq(until),
            None => col("claimed_until").is_null(),
        };
        Ok(self.row().filter(as_read).update(to).await? > 0)
    }

    async fn claim(self) -> laravel::Result<Claim> {
        let Some((claimed_until, clock)) = self.read().await? else {
            return Ok(Claim::Done);
        };
        let left = wait_left(claimed_until, clock);
        if left > 0 {
            return Ok(Claim::Held(left));
        }
        let until = clock + CLAIM_MILLISECONDS;
        let mine = values! {
            queue_at: clock + QUEUED_MILLISECONDS,
            claimed_until: until,
        };
        Ok(if self.change(claimed_until, mine).await? {
            Claim::Mine(until)
        } else {
            Claim::Held(CLAIM_MILLISECONDS)
        })
    }

    async fn work(self) -> laravel::Result<Worked> {
        let known = projector::find(&self.reactor).ok();
        let Some(reactor) = known.filter(|found| found.is_a_reactor()) else {
            return Ok(Worked::Later("the program has no such reactor".to_owned()));
        };
        let read = order::read_in(&self.tenant, self.position - 1, 1).await?;
        let Some(ordered) = read.into_iter().find(|ordered| ordered.id == self.event) else {
            return Err(Error::Gap {
                tenant: self.tenant,
                position: self.position,
            }
            .into());
        };
        let event = ordered.event.clone();
        let (recorded, stored) = projector::apart(reactor, &self.tenant, ordered);
        let handling = match projector::started(reactor, &recorded, stored) {
            Ok(Some(handling)) => handling,
            Ok(None) => {
                return Ok(Worked::Later(format!(
                    "the program's reactor doesn't name the event `{event}`"
                )));
            }
            Err(error @ Error::NewerShape { .. }) => return Ok(Worked::Later(error.to_string())),
            Err(error) => return Err(error.into()),
        };
        let handling = in_time(LONGEST, reactor, &event, self.position, handling);
        let correlation = recorded.metadata(metadata::CORRELATION_ID);
        metadata::caused_by(recorded.id, correlation, handling).await?;
        Ok(Worked::Done)
    }

    async fn settle(self, until: i64, worked: laravel::Result<Worked>) -> laravel::Result<()> {
        match worked {
            Ok(Worked::Done) => self.delete().await,
            Ok(Worked::Later(why)) => {
                tracing::warn!(
                    "the reaction of `{}` to the event {} of the tenant `{}` waits a minute: {why}",
                    self.reactor,
                    self.event,
                    self.tenant
                );
                self.wait_a_minute(Some(until)).await
            }
            Err(error) => {
                let free = values! { claimed_until: None::<i64> };
                if let Err(held) = self.change(Some(until), free).await {
                    laravel::report(held);
                }
                Err(error)
            }
        }
    }

    async fn delete(self) -> laravel::Result<()> {
        let mut wait = FIRST_DELETE_WAIT;
        loop {
            match self.row().delete().await {
                Err(_) if wait <= LAST_DELETE_WAIT => {
                    laravel::task::sleep(wait).await;
                    wait *= 2;
                }
                Err(error) => {
                    return Err(error.context(format!(
                        "the reactor `{}` handled the event {}, and the database didn't record \
                         it, so the reactor handles the event again",
                        self.reactor, self.event
                    )));
                }
                Ok(_) => return Ok(()),
            }
        }
    }

    async fn wait_a_minute(&self, claimed_until: Option<i64>) -> laravel::Result<()> {
        let driver = db::default_connection()?.driver();
        let later = Values::new()
            .set("queue_at", clock_plus(driver, LATER_MILLISECONDS))
            .set("claimed_until", clock_plus(driver, LATER_MILLISECONDS));
        self.change(claimed_until, later).await?;
        Ok(())
    }

    async fn gave_up(self, last: bool) -> laravel::Result<()> {
        let Some((claimed_until, clock)) = self.read().await? else {
            return Ok(());
        };
        if wait_left(claimed_until, clock) > 0 {
            return Ok(());
        }
        if !last {
            return self.wait_a_minute(claimed_until).await;
        }
        let stopped = values! { queue_at: None::<i64>, claimed_until: None::<i64> };
        self.change(claimed_until, stopped).await?;
        Ok(())
    }

    pub(crate) async fn at_once(self) -> laravel::Result<()> {
        let until = match self.clone().claim().await? {
            Claim::Mine(until) => until,
            Claim::Done => return Ok(()),
            Claim::Held(_) => {
                return Err(laravel::Error::msg(format!(
                    "a job has the reaction of `{}` to the event {}",
                    self.reactor, self.event
                )));
            }
        };
        let worked = match self.clone().work().await {
            Ok(Worked::Later(why)) => Err(laravel::Error::msg(format!(
                "the reactor `{}` can't handle the event {}: {why}",
                self.reactor, self.event
            ))),
            worked => worked,
        };
        self.settle(until, worked).await
    }
}

fn whole_seconds(milliseconds: i64) -> Duration {
    let milliseconds = u64::try_from(milliseconds).unwrap_or(0);
    Duration::from_secs(milliseconds.div_ceil(1_000))
}

async fn in_time(
    limit: Duration,
    reactor: &Projector,
    event: &str,
    position: i64,
    handling: Handling<'_>,
) -> laravel::Result<()> {
    let name = reactor.name();
    let handling = projector::unwound(handling, |message| {
        laravel::Error::msg(format!(
            "the handler of the reactor `{name}` panicked at the event `{event}` at position \
             {position}: {message}; fix the handler, and return an error from it where it can fail"
        ))
    });
    laravel::task::timeout(limit, handling)
        .await
        .unwrap_or_else(|_| {
            Err(laravel::Error::msg(format!(
                "the reactor `{name}` ran {} s at the event `{event}` at position {position}, and \
                 Sourcery ended its handler; dispatch a job of the application for work that takes \
                 longer",
                limit.as_secs()
            )))
        })
}

pub(crate) fn reactors() -> Vec<&'static str> {
    let projectors = projector::projectors().unwrap_or_default();
    let reactors = projectors.into_iter().filter(|found| found.is_a_reactor());
    reactors.map(Projector::name).collect()
}

pub(crate) async fn register(
    reactors: Vec<&'static str>,
    started_at: Timestamp,
) -> laravel::Result<()> {
    let known = db::table(REACTORS)
        .use_write_connection()
        .pluck("reactor")
        .await;
    let known: Vec<String> = order::migrated(known)?;
    for reactor in reactors {
        if known.iter().any(|known| known == reactor) {
            continue;
        }
        let row = values! { reactor: reactor, started_at: started_at };
        match db::table(REACTORS).insert(row).await {
            Err(error) if !db::is_unique_violation(&error) => return Err(error),
            _ => {}
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub(crate) struct Due {
    pub(crate) react: React,
    queue_at: i64,
    waited: bool,
}

pub(crate) async fn due() -> laravel::Result<Vec<Due>> {
    let driver = db::default_connection()?.driver();
    let rows: Vec<(String, String, Uuid, i64, i64, Option<i64>)> = db::table(REACTIONS)
        .select([
            COLUMN,
            "reactor",
            "event_id",
            "position",
            "queue_at",
            "claimed_until",
        ])
        .filter(col("queue_at").le(bound(driver, 0)))
        .order_by("queue_at")
        .order_by(COLUMN)
        .order_by("reactor")
        .order_by("event_id")
        .limit(PAGE_ROWS)
        .skip_locked()
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(tenant, reactor, event, position, queue_at, claimed_until)| Due {
                react: React {
                    reactor,
                    tenant,
                    event,
                    position,
                },
                queue_at,
                waited: queue_at > 0 && claimed_until.is_none(),
            },
        )
        .collect())
}

pub(crate) fn waited(due: &[Due]) -> bool {
    due.iter().any(|due| due.waited)
}

pub(crate) async fn how_many_waited() -> laravel::Result<u64> {
    let driver = db::default_connection()?.driver();
    db::table(REACTIONS)
        .filter(
            col("queue_at").gt(0_i64)
                & col("queue_at").le(bound(driver, 0))
                & col("claimed_until").is_null(),
        )
        .count()
        .await
}

pub(crate) async fn queued(due: Vec<Due>) -> laravel::Result<()> {
    let driver = db::default_connection()?.driver();
    for Due {
        react, queue_at, ..
    } in due
    {
        let as_read = Condition::from(db::raw!("queue_at + 0 = {queue_at}"));
        let in_an_hour = Values::new().set("queue_at", clock_plus(driver, QUEUED_MILLISECONDS));
        react.row().filter(as_read).update(in_an_hour).await?;
    }
    Ok(())
}

pub(crate) async fn left(tenant: &str) -> laravel::Result<Vec<React>> {
    let rows: Vec<(String, Uuid, i64)> = db::table(REACTIONS)
        .select(["reactor", "event_id", "position"])
        .filter(col(COLUMN).eq(tenant) & col("queue_at").is_not_null())
        .order_by("position")
        .order_by("reactor")
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(|(reactor, event, position)| React {
            reactor,
            tenant: tenant.to_owned(),
            event,
            position,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use laravel::testing::prelude::*;

    use super::*;

    static REACTOR: Projector = Projector::new("mail", |_, _, _, _| None, "here").reacts(&[]);

    fn create() -> Application {
        Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .create()
    }

    #[laravel::test(app = create)]
    async fn a_handler_that_runs_too_long_ends_with_an_error_that_names_the_fix() {
        let forever: Handling<'_> = Box::pin(std::future::pending());
        let ended = in_time(Duration::ZERO, &REACTOR, "order.placed", 7, forever).await;
        assert_eq!(
            ended.expect_err("the handler never returns").to_string(),
            "the reactor `mail` ran 0 s at the event `order.placed` at position 7, and Sourcery \
             ended its handler; dispatch a job of the application for work that takes longer"
        );
        let returns: Handling<'_> = Box::pin(async { Ok(()) });
        let ended = in_time(LONGEST, &REACTOR, "order.placed", 7, returns).await;
        assert!(ended.is_ok(), "{ended:?}");
    }

    #[test]
    fn a_job_waits_whole_seconds_and_never_less_than_the_claim_has_left() {
        assert_eq!(whole_seconds(1), Duration::from_secs(1));
        assert_eq!(whole_seconds(1_000), Duration::from_secs(1));
        assert_eq!(whole_seconds(89_001), Duration::from_secs(90));
        assert_eq!(whole_seconds(-1), Duration::ZERO);
    }
}
