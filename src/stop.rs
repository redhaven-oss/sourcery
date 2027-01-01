use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use laravel::db::{self, DatabaseError};
use tokio::sync::Notify;

use crate::error::{Cause, Error};

pub(crate) const CONTROL: &str = "sourcery_control";
pub(crate) const STOPPED: &str = "the round ran 20 s, and Sourcery stopped it: the handler, or \
    `clear`, runs too long for one round; make it faster, or split its work";
const EXAMPLES: usize = 3;
const NO_SUCH_THREAD: u16 = 1094;

/// The times of the hard stop of a part, of the reports, and of the builder.
#[derive(Clone, Copy, Debug)]
pub struct Times {
    /// When the visit cancels the part, from its start.
    pub cancel: Duration,
    /// How long the cancelled part has to return, before the visit drops it.
    pub answer: Duration,
    /// How long a cancel or a kill has to reach the database.
    pub reply: Duration,
    /// When the watchdog kills the session of the part, from its start.
    pub kill: Duration,
    /// When a part that didn't return counts as hung, from its kill.
    pub hung: Duration,
    /// When a round of the part takes no more events, from the part's start.
    pub batch: Duration,
    /// When a round that projectors share takes no more events, from its first one. A projector
    /// whose handler takes that long on one event runs alone for a minute.
    pub shared: Duration,
    /// The least time between two reports of one projector and cause, and the least time that a
    /// signal waits before the visits lag.
    pub minute: Duration,
    /// The time between two reports of a hung part or of visits that lag, and between two sums of
    /// the building checkpoints.
    pub hour: Duration,
    /// How long the builder waits after a cycle that changed nothing, after a failed read, and
    /// before it scans again.
    pub pause: Duration,
}

pub(crate) const TIMES: Times = Times {
    cancel: Duration::from_secs(20),
    answer: Duration::from_secs(1),
    reply: Duration::from_secs(5),
    kill: Duration::from_secs(25),
    hung: Duration::from_secs(5),
    batch: Duration::from_secs(10),
    shared: Duration::from_millis(250),
    minute: Duration::from_mins(1),
    hour: Duration::from_hours(1),
    pause: Duration::from_secs(10),
};

tokio::task_local! {
    static SLOT: Slot;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Session {
    id: i64,
    began: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sent {
    Not,
    Waiting,
    Reached,
    Failed,
}

impl Sent {
    const fn of(reached: bool) -> Self {
        if reached { Self::Reached } else { Self::Failed }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Watched {
    pub(crate) projector: Option<&'static str>,
    pub(crate) tenant: String,
    pub(crate) attempts: u32,
    pub(crate) position: Option<i64>,
    pub(crate) event: Option<i64>,
    pub(crate) started: Instant,
    times: Times,
    session: Option<Session>,
    cancel: Sent,
    kill: Sent,
    killed: Option<Instant>,
    reported: Option<Instant>,
    ended: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Ran,
    Counts,
    Outage,
}

#[derive(Debug)]
pub(crate) enum Act {
    Nothing,
    Kill(Kill),
    Hung(Watched),
    StillHung(Watched),
}

#[derive(Debug)]
pub(crate) struct Kill {
    part: Instant,
    session: Option<Session>,
    reply: Duration,
}

impl Watched {
    pub(crate) fn of(
        projector: Option<&'static str>,
        tenant: &str,
        attempts: u32,
        times: Times,
    ) -> Self {
        Self {
            projector,
            tenant: tenant.to_owned(),
            attempts,
            position: None,
            event: None,
            started: Instant::now(),
            times,
            session: None,
            cancel: Sent::Not,
            kill: Sent::Not,
            killed: None,
            reported: None,
            ended: false,
        }
    }

    pub(crate) fn fenced(&self) -> bool {
        self.kill != Sent::Not
    }

    pub(crate) const fn hung(&self) -> bool {
        self.reported.is_some()
    }

    pub(crate) fn needs_a_fresh_connection(&self) -> bool {
        self.fenced() || self.cancel == Sent::Failed
    }

    pub(crate) fn verdict(&self, returned: bool) -> Verdict {
        if returned || !self.stopped() {
            return Verdict::Ran;
        }
        if self.cancel == Sent::Failed || self.kill == Sent::Failed {
            return Verdict::Outage;
        }
        Verdict::Counts
    }

    fn stopped(&self) -> bool {
        self.cancel != Sent::Not || self.fenced()
    }

    fn act(&mut self, now: Instant) -> Act {
        if self.ended {
            return Act::Nothing;
        }
        let since = |at: Instant| now.saturating_duration_since(at);
        if self.reported.is_none() && self.killed.is_some_and(|at| since(at) >= self.times.hung) {
            self.reported = Some(now);
            return Act::Hung(self.clone());
        }
        if matches!(self.kill, Sent::Not | Sent::Failed) && since(self.started) >= self.times.kill {
            self.kill = Sent::Waiting;
            self.killed.get_or_insert(now);
            return Act::Kill(Kill {
                part: self.started,
                session: self.session,
                reply: self.times.reply,
            });
        }
        if self.reported.is_some_and(|at| since(at) >= self.times.hour) {
            self.reported = Some(now);
            return Act::StillHung(self.clone());
        }
        Act::Nothing
    }
}

#[derive(Clone)]
pub(crate) struct Slot(Arc<Shared>);

struct Shared {
    number: usize,
    state: Mutex<State>,
    kill_ended: Notify,
}

struct State {
    connection: u32,
    part: Option<Watched>,
}

impl Slot {
    pub(crate) fn of(number: usize) -> Self {
        Self(Arc::new(Shared {
            number,
            state: Mutex::new(State {
                connection: 0,
                part: None,
            }),
            kill_ended: Notify::new(),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn part<T>(&self, act: impl FnOnce(&mut Watched) -> T) -> Option<T> {
        self.state().part.as_mut().map(act)
    }

    pub(crate) fn number_and_connection(&self) -> (usize, u32) {
        (self.0.number, self.state().connection)
    }

    pub(crate) fn take_a_fresh_connection(&self) {
        self.state().connection += 1;
    }

    pub(crate) fn clear(&self) {
        self.state().part = None;
    }

    pub(crate) fn hung(&self) -> Option<Watched> {
        self.state().part.clone().filter(Watched::hung)
    }

    pub(crate) fn act(&self, now: Instant) -> Act {
        self.part(|part| part.act(now)).unwrap_or(Act::Nothing)
    }

    pub(crate) async fn scope<T>(self, visit: impl Future<Output = T>) -> T {
        SLOT.scope(self, visit).await
    }

    pub(crate) async fn run<T>(
        &self,
        watched: Watched,
        part: impl Future<Output = T>,
    ) -> (Option<T>, Watched) {
        let times = watched.times;
        self.state().part = Some(watched.clone());
        let mut part = pin!(part);
        let mut done = laravel::task::timeout(times.cancel, part.as_mut())
            .await
            .ok();
        if done.is_none() {
            let session = self.part(|part| {
                part.cancel = Sent::Waiting;
                part.session
            });
            let reached = send("cancel", session.flatten(), times.reply).await;
            self.part(|part| part.cancel = Sent::of(reached));
            done = laravel::task::timeout(times.answer, part.as_mut())
                .await
                .ok();
        }
        self.part(|part| part.ended = true);
        while self.part(|part| part.kill) == Some(Sent::Waiting) {
            let ended = laravel::task::timeout(times.reply, self.0.kill_ended.notified()).await;
            if ended.is_err() {
                self.part(|part| part.kill = Sent::Failed);
            }
        }
        let ended = self.state().part.take();
        (done, ended.unwrap_or(watched))
    }

    pub(crate) async fn kill(&self, kill: Kill) {
        let reached = send("terminate", kill.session, kill.reply).await;
        self.part(|part| {
            if part.started == kill.part {
                part.kill = Sent::of(reached);
            }
        });
        self.0.kill_ended.notify_one();
    }
}

fn at_work<T>(act: impl FnOnce(&mut Watched) -> T) -> Option<T> {
    SLOT.try_with(|slot| slot.part(act)).ok().flatten()
}

pub(crate) fn in_session(id: i64, began: Option<i64>) {
    at_work(|part| part.session = Some(Session { id, began }));
}

pub(crate) fn at_checkpoint(position: i64, failed: u32) {
    at_work(|part| {
        part.position = Some(position);
        part.attempts = failed.saturating_add(1);
    });
}

pub(crate) fn at_event(position: i64) {
    at_work(|part| part.event = Some(position));
}

pub(crate) fn at_handler(projector: &'static str, position: i64) -> laravel::Result<()> {
    at_work(|part| {
        if !part.stopped() {
            part.projector = Some(projector);
            part.event = Some(position);
            part.started = Instant::now();
        }
    });
    unless_stopped()
}

pub(crate) fn after_the_handlers() {
    at_work(|part| part.projector = None);
}

pub(crate) fn takes_no_more_events() -> bool {
    at_work(|part| part.started.elapsed() >= part.times.batch).unwrap_or(false)
}

pub(crate) fn unless_stopped() -> laravel::Result<()> {
    if at_work(|part| part.stopped()).unwrap_or(false) {
        return Err(laravel::Error::msg(STOPPED));
    }
    Ok(())
}

async fn send(what: &str, session: Option<Session>, reply: Duration) -> bool {
    let Some(Session { id, began }) = session else {
        return true;
    };
    let sent = async {
        let control = db::connection(CONTROL)?;
        if let Some(began) = began {
            let sql = db::AssertSqlSafe(format!(
                "SELECT pg_{what}_backend(pid) FROM pg_stat_activity WHERE pid = {id} AND \
                 CAST(EXTRACT(EPOCH FROM xact_start) * 1000000 AS BIGINT) = {began}"
            ));
            return control.query(sql).select().await.map(drop);
        }
        let query = if what == "cancel" { "QUERY " } else { "" };
        let sql = db::AssertSqlSafe(format!("KILL {query}{id}"));
        control.query(sql).unprepared().await.map(drop)
    };
    laravel::task::timeout(reply, sent)
        .await
        .is_ok_and(|sent| sent.map_or_else(|error| already_ended(&error), |()| true))
}

fn already_ended(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| server.mysql_errno == Some(NO_SUCH_THREAD))
}

#[derive(Debug, Default)]
pub(crate) struct Tally {
    rounds: BTreeMap<(&'static str, Cause), Rounds>,
    reported: BTreeMap<(&'static str, Cause), Instant>,
}

#[derive(Debug, Default)]
struct Rounds {
    count: u64,
    tenants: BTreeSet<String>,
    examples: Vec<(String, i64)>,
}

impl Tally {
    pub(crate) fn add(
        &mut self,
        projector: &'static str,
        tenant: &str,
        (cause, position): (Cause, i64),
    ) {
        let rounds = self.rounds.entry((projector, cause)).or_default();
        rounds.count += 1;
        if rounds.tenants.insert(tenant.to_owned()) && rounds.examples.len() < EXAMPLES {
            rounds.examples.push((tenant.to_owned(), position));
        }
    }

    pub(crate) fn due(&mut self, now: Instant, minute: Duration) -> Vec<Error> {
        let reported = &self.reported;
        let due = self.rounds.extract_if(.., |key, _| {
            reported
                .get(key)
                .is_none_or(|at| now.saturating_duration_since(*at) >= minute)
        });
        let due: Vec<_> = due.collect();
        due.into_iter()
            .map(|((projector, cause), rounds)| {
                self.reported.insert((projector, cause), now);
                Error::RoundStopped {
                    projector,
                    tenant: rounds
                        .examples
                        .first()
                        .map_or_else(String::new, |(tenant, _)| tenant.clone()),
                    cause,
                    rounds: rounds.count,
                    tenants: rounds.tenants.len(),
                    examples: rounds.examples,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use super::*;

    const S: fn(u64) -> Duration = Duration::from_secs;

    fn watched() -> Watched {
        Watched::of(Some("p"), "acme", 1, TIMES)
    }

    fn short() -> Watched {
        let mut part = watched();
        part.times.cancel = Duration::from_millis(20);
        part.times.answer = Duration::from_millis(20);
        part.times.reply = Duration::from_millis(500);
        part
    }

    async fn bounded<T>(run: impl Future<Output = T>) -> T {
        laravel::task::timeout(S(10), run)
            .await
            .expect("a part that ended waits for its kill alone")
    }

    #[test]
    fn production_cancels_at_20_s_kills_at_25_and_calls_a_part_hung_at_30() {
        assert_eq!((TIMES.cancel, TIMES.answer), (S(20), S(1)));
        assert_eq!((TIMES.kill, TIMES.kill + TIMES.hung), (S(25), S(30)));
        assert_eq!((TIMES.batch, TIMES.reply), (S(10), S(5)));
        assert_eq!(TIMES.shared, Duration::from_millis(250));
        assert_eq!((TIMES.minute, TIMES.hour), (S(60), S(3_600)));
        assert_eq!(TIMES.pause, S(10));
    }

    #[test]
    fn a_part_is_killed_at_its_time_and_hung_5_s_after_its_kill_then_reported_each_hour() {
        let mut part = watched();
        part.session = Some(Session { id: 7, began: None });
        let start = part.started;
        assert!(matches!(part.act(start + S(24)), Act::Nothing));
        assert!(!part.fenced());
        let Act::Kill(kill) = part.act(start + S(25)) else {
            panic!("the part is killed at 25 s");
        };
        assert_eq!((kill.part, kill.session), (start, part.session));
        assert!(part.fenced(), "the fence is set before the kill is sent");
        assert!(matches!(part.act(start + S(26)), Act::Nothing), "it waits");

        part.kill = Sent::Failed;
        assert!(matches!(part.act(start + S(27)), Act::Kill(_)), "again");
        assert!(matches!(part.act(start + S(29)), Act::Nothing));
        assert!(!part.hung());
        assert!(
            matches!(part.act(start + S(30)), Act::Hung(_)),
            "5 s after the first kill"
        );
        assert!(part.hung());
        part.kill = Sent::Failed;
        assert!(
            matches!(part.act(start + S(31)), Act::Kill(_)),
            "a hung session too"
        );
        part.kill = Sent::Reached;
        assert!(matches!(part.act(start + S(30 + 3_599)), Act::Nothing));
        assert!(matches!(part.act(start + S(30 + 3_600)), Act::StillHung(_)));
        assert!(matches!(part.act(start + S(30 + 3_601)), Act::Nothing));
    }

    #[test]
    fn a_part_that_ended_is_not_killed_nor_hung_nor_reported_again() {
        let ended = |kill: u64, reported: Option<u64>| {
            let mut part = watched();
            let start = part.started;
            if kill > 0 {
                assert!(matches!(part.act(start + S(kill)), Act::Kill(_)));
            }
            part.reported = reported.map(|at| start + S(at));
            part.ended = true;
            (part, start)
        };
        for (kill, reported, now) in [(0, None, 25), (25, None, 30), (25, Some(30), 3_630)] {
            let (mut part, start) = ended(kill, reported);
            assert!(matches!(part.act(start + S(now)), Act::Nothing), "{now}");
            assert_eq!(part.hung(), reported.is_some());
            assert_eq!(part.fenced(), kill > 0);
        }
    }

    #[test]
    fn a_stopped_part_counts_unless_it_returned_or_its_cancel_or_kill_failed() {
        use Sent::{Failed, Not, Reached};
        for (cancel, kill, returned, verdict, fresh) in [
            (Not, Not, false, Verdict::Ran, false),
            (Reached, Not, true, Verdict::Ran, false),
            (Reached, Not, false, Verdict::Counts, false),
            (Not, Reached, false, Verdict::Counts, true),
            (Failed, Not, false, Verdict::Outage, true),
            (Not, Failed, false, Verdict::Outage, true),
            (Failed, Reached, false, Verdict::Outage, true),
        ] {
            let mut part = watched();
            (part.cancel, part.kill) = (cancel, kill);
            assert_eq!(part.verdict(returned), verdict, "{cancel:?} {kill:?}");
            assert_eq!(part.needs_a_fresh_connection(), fresh);
        }
    }

    #[laravel::test]
    async fn a_part_that_never_answers_its_cancel_is_dropped() {
        let slot = Slot::of(0);
        let (done, part) = bounded(slot.run(short(), pending::<()>())).await;
        assert_eq!((done, part.verdict(false)), (None, Verdict::Counts));
        assert!(matches!(slot.act(part.started + S(60)), Act::Nothing));
    }

    #[laravel::test]
    async fn a_part_waits_for_the_reply_of_its_kill_and_no_reply_is_an_outage() {
        let slot = Slot::of(0);
        let kill = |slot: &Slot| {
            let Act::Kill(kill) = slot.act(Instant::now() + S(25)) else {
                panic!("the part is killed");
            };
            kill
        };
        let (done, part) = bounded(slot.run(short(), async { kill(&slot) })).await;
        assert!(done.is_some());
        assert_eq!(part.verdict(false), Verdict::Outage, "no reply came");

        let killer = slot.clone();
        let (_, part) = bounded(slot.run(short(), async {
            let kill = kill(&slot);
            #[expect(
                clippy::disallowed_methods,
                reason = "the kill of a session has no tenant"
            )]
            tokio::spawn(async move {
                laravel::task::sleep(Duration::from_millis(50)).await;
                killer.kill(kill).await;
            });
        }))
        .await;
        assert_eq!(part.verdict(false), Verdict::Counts);
    }

    #[laravel::test]
    async fn the_kill_of_an_earlier_part_leaves_the_part_at_work_alone() {
        let slot = Slot::of(0);
        let kill = |part| Kill {
            part,
            session: None,
            reply: S(1),
        };
        let part = watched();
        let start = part.started;
        slot.state().part = Some(part);
        let earlier = start.checked_sub(S(1)).expect("an earlier instant");
        slot.kill(kill(earlier)).await;
        assert_eq!(slot.part(|part| part.fenced()), Some(false));
        slot.kill(kill(start)).await;
        assert_eq!(slot.part(|part| part.kill), Some(Sent::Reached));
    }

    #[laravel::test]
    async fn only_a_part_of_a_visit_has_a_stop_and_a_time_for_its_batch() {
        assert!(!takes_no_more_events() && unless_stopped().is_ok());
        let slot = Slot::of(0);
        let mut part = short();
        part.times.batch = Duration::from_millis(1);
        let work = async {
            assert!(unless_stopped().is_ok());
            while unless_stopped().is_ok() {
                laravel::task::sleep(Duration::from_millis(1)).await;
            }
            assert!(takes_no_more_events());
            unless_stopped().map_err(|error| error.to_string())
        };
        let (done, _) = bounded(slot.clone().scope(slot.run(part, work))).await;
        assert_eq!(done, Some(Err(STOPPED.to_owned())));
    }

    #[test]
    fn one_report_a_minute_for_each_projector_and_cause_counts_the_rounds_and_the_tenants() {
        let now = Instant::now();
        let mut tally = Tally::default();
        for (tenant, position) in [("a", 1), ("a", 2), ("b", 3), ("c", 4), ("d", 5)] {
            tally.add("p", tenant, (Cause::Long, position));
        }
        tally.add("p", "a", (Cause::Idle, 1));
        let reports = tally.due(now, S(60));
        assert_eq!(reports.len(), 2, "one for each cause: {reports:?}");
        let long = reports.iter().find(|report| {
            matches!(
                report,
                Error::RoundStopped {
                    cause: Cause::Long,
                    ..
                }
            )
        });
        let Some(Error::RoundStopped {
            tenant,
            rounds: 5,
            tenants: 4,
            examples,
            ..
        }) = long
        else {
            panic!("5 rounds of 4 tenants: {reports:?}");
        };
        assert_eq!(tenant, "a");
        let expected = [("a", 1), ("b", 3), ("c", 4)];
        assert_eq!(
            examples,
            &expected.map(|(tenant, at)| (tenant.to_owned(), at))
        );

        tally.add("p", "a", (Cause::Long, 6));
        assert!(tally.due(now + S(59), S(60)).is_empty());
        assert_eq!(tally.due(now + S(60), S(60)).len(), 1);
        assert!(tally.due(now + S(200), S(60)).is_empty(), "nothing is left");
    }
}
