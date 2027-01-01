use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use laravel::db::{self, Values, col};

use crate::error::Error;

pub(crate) const POLLER: &str = "sourcery_poller";
const SHARES_THE_VISITS: &str = "0.7-";
const SILENCE: Duration = Duration::from_secs(60);
const VALIDITY: Duration = Duration::from_secs(5);
const TAKEOVER: Duration = Duration::from_secs(20);
const STUCK: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct Lease {
    me: String,
    valid_until: Option<Instant>,
    seen: Option<Seen>,
}

#[derive(Debug, PartialEq, Eq)]
struct Seen {
    holder: String,
    beat: i64,
    since: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Plan {
    Renew,
    Look { lapsed: bool },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Take { holder: String, beat: i64 },
    Wait,
}

pub(crate) fn name() -> String {
    format!("{SHARES_THE_VISITS}{}", laravel::str::uuid().simple())
}

impl Lease {
    pub(crate) const fn of(me: String) -> Self {
        Self {
            me,
            valid_until: None,
            seen: None,
        }
    }

    pub(crate) fn me(&self) -> &str {
        &self.me
    }

    pub(crate) const fn holds(&self) -> bool {
        self.valid_until.is_some()
    }

    pub(crate) fn valid(&self, now: Instant) -> bool {
        self.valid_until.is_some_and(|until| now < until)
    }

    pub(crate) fn leaves_visits_to_workers(&self) -> bool {
        self.seen.as_ref().is_some_and(|seen| {
            seen.holder.is_empty() || seen.holder.starts_with(SHARES_THE_VISITS)
        })
    }

    pub(crate) fn plan(&mut self, now: Instant, stamp: Option<Instant>) -> Plan {
        if !self.holds() {
            return Plan::Look { lapsed: false };
        }
        let stuck = stamp.is_none_or(|stamp| now.saturating_duration_since(stamp) >= STUCK);
        if stuck {
            self.lose();
            return Plan::Look { lapsed: true };
        }
        Plan::Renew
    }

    pub(crate) fn renewed(&mut self, sent: Instant, rows: u64) -> bool {
        if rows == 0 {
            self.lose();
            return false;
        }
        self.valid_until = Some(sent + VALIDITY);
        true
    }

    pub(crate) fn standby(
        &mut self,
        now: Instant,
        wait: Duration,
        holder: String,
        beat: i64,
    ) -> Step {
        let since = match &self.seen {
            Some(seen) if seen.holder == holder && seen.beat == beat => seen.since,
            _ => {
                self.seen = Some(Seen {
                    holder: holder.clone(),
                    beat,
                    since: now,
                });
                now
            }
        };
        let after = if holder.is_empty() {
            wait
        } else {
            TAKEOVER + wait
        };
        if now.saturating_duration_since(since) < after {
            return Step::Wait;
        }
        Step::Take { holder, beat }
    }

    pub(crate) fn taken(&mut self, sent: Instant, rows: u64) -> bool {
        self.seen = None;
        if rows == 0 {
            return false;
        }
        self.valid_until = Some(sent + VALIDITY);
        true
    }

    pub(crate) fn lose(&mut self) {
        self.valid_until = None;
        self.seen = None;
    }
}

#[derive(Debug, Default)]
pub(crate) struct Watch(Mutex<Watched>);

#[derive(Debug, Default)]
struct Watched {
    checked: Option<Instant>,
    kept: Option<(i64, Instant)>,
}

impl Watched {
    fn due(&mut self, now: Instant) -> bool {
        if self
            .checked
            .is_some_and(|checked| now.saturating_duration_since(checked) < SILENCE)
        {
            return false;
        }
        self.checked = Some(now);
        true
    }

    fn silent(&mut self, now: Instant, beat: i64) -> bool {
        match self.kept {
            Some((kept, since)) if kept == beat => now.saturating_duration_since(since) >= SILENCE,
            _ => {
                self.kept = Some((beat, now));
                false
            }
        }
    }
}

impl Watch {
    fn watched(&self) -> std::sync::MutexGuard<'_, Watched> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) async fn watch() {
    let Ok(watch) = laravel::container::resolve::<Watch>().await else {
        return;
    };
    let now = Instant::now();
    if !watch.watched().due(now) {
        return;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the check of the lease has no tenant"
    )]
    drop(laravel::task::background(
        async move { seen(&watch, now).await },
    ));
}

/// Checks the lease at `now`, as an append does in the background: it reports
/// [`Error::NoPoller`] when the lease's beat stood still since a check at least 60 seconds older.
///
/// # Errors
///
/// The database's error.
pub async fn watch_at(now: Instant) -> laravel::Result<()> {
    let watch = laravel::container::resolve::<Watch>().await?;
    if !watch.watched().due(now) {
        return Ok(());
    }
    seen(&watch, now).await
}

async fn seen(watch: &Watch, now: Instant) -> laravel::Result<()> {
    let (_, beat) = read().await?;
    if watch.watched().silent(now, beat) {
        laravel::report(Error::NoPoller);
    }
    Ok(())
}

pub(crate) async fn read() -> laravel::Result<(String, i64)> {
    let row: Option<(String, i64)> = db::table(POLLER)
        .select(["holder", "beat"])
        .filter(col("id").eq(1_i16))
        .use_write_connection()
        .first()
        .await?;
    row.ok_or_else(|| {
        laravel::Error::msg(
            "the table `sourcery_poller` has no row; run `laravel migrate` with \
             `SourceryServiceProvider` in the providers",
        )
    })
}

pub(crate) async fn renew(me: &str) -> laravel::Result<u64> {
    db::table(POLLER)
        .filter(col("id").eq(1_i16) & col("holder").eq(me))
        .update(Values::new().set("beat", db::raw!("beat + 1")))
        .await
}

pub(crate) async fn take(me: &str, holder: &str, beat: i64) -> laravel::Result<u64> {
    db::table(POLLER)
        .filter(col("id").eq(1_i16) & col("holder").eq(holder) & col("beat").eq(beat))
        .update(
            Values::new()
                .set("holder", me)
                .set("beat", db::raw!("beat + 1")),
        )
        .await
}

pub(crate) async fn release(me: &str) -> laravel::Result<u64> {
    db::table(POLLER)
        .filter(col("id").eq(1_i16) & col("holder").eq(me))
        .update(
            Values::new()
                .set("holder", "")
                .set("beat", db::raw!("beat + 1")),
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: fn(u64) -> Duration = Duration::from_secs;

    fn lease() -> Lease {
        Lease::of("me".to_owned())
    }

    fn take(holder: &str, beat: i64) -> Step {
        Step::Take {
            holder: holder.to_owned(),
            beat,
        }
    }

    #[test]
    fn a_check_runs_at_most_once_a_minute() {
        let start = Instant::now();
        let mut watched = Watched::default();
        assert!(watched.due(start));
        assert!(!watched.due(start + S(59)));
        assert!(watched.due(start + S(60)));
        assert!(!watched.due(start + S(60)));
        assert!(
            !watched.due(start),
            "a check never runs for an earlier instant"
        );
        assert!(watched.due(start + S(121)));
    }

    #[test]
    fn a_beat_that_stood_still_for_60_seconds_is_silent_and_a_new_beat_starts_again() {
        let start = Instant::now();
        let mut watched = Watched::default();
        assert!(!watched.silent(start, 7), "the first check keeps the beat");
        assert!(!watched.silent(start + S(59), 7));
        assert!(watched.silent(start + S(60), 7));
        assert!(
            watched.silent(start + S(120), 7),
            "it stays silent while the beat stands"
        );
        assert!(
            !watched.silent(start + S(121), 8),
            "a renewal or a handover moves the beat"
        );
        assert!(!watched.silent(start + S(180), 8));
        assert!(watched.silent(start + S(181), 8));
        assert!(
            !watched.silent(start + S(240), 7),
            "a beat seen before counts from now"
        );
        assert!(!watched.silent(start + S(299), 7));
        assert!(watched.silent(start + S(300), 7));
    }

    #[test]
    fn a_free_lease_is_taken_once_it_stayed_free_for_the_preference_wait() {
        let start = Instant::now();
        let mut lease = lease();

        assert_eq!(lease.standby(start, S(3), String::new(), 7), Step::Wait);
        assert_eq!(
            lease.standby(start + S(2), S(3), String::new(), 7),
            Step::Wait
        );
        assert_eq!(
            lease.standby(start + S(3), S(3), String::new(), 7),
            take("", 7)
        );
        let mut eager = self::lease();
        assert_eq!(
            eager.standby(start, Duration::ZERO, String::new(), 7),
            take("", 7)
        );
    }

    #[test]
    fn a_held_lease_is_taken_only_after_its_beat_stood_still_for_20_seconds_and_the_wait() {
        let start = Instant::now();
        let mut lease = lease();

        assert_eq!(lease.standby(start, S(6), "other".into(), 3), Step::Wait);
        assert_eq!(
            lease.standby(start + S(25), S(6), "other".into(), 3),
            Step::Wait
        );
        assert_eq!(
            lease.standby(start + S(26), S(6), "other".into(), 3),
            take("other", 3)
        );
        assert_eq!(
            lease.standby(start + S(27), S(6), "other".into(), 4),
            Step::Wait
        );
        assert_eq!(
            lease.standby(start + S(52), S(6), "other".into(), 4),
            Step::Wait
        );
        assert_eq!(
            lease.standby(start + S(53), S(6), "other".into(), 4),
            take("other", 4)
        );
        assert_eq!(
            lease.standby(start + S(54), S(6), "third".into(), 4),
            Step::Wait
        );
    }

    #[test]
    fn a_lease_is_valid_for_5_seconds_from_the_send_of_its_last_renew_and_lost_when_none_renews() {
        let start = Instant::now();
        let mut lease = lease();
        assert!(!lease.holds());
        assert!(!lease.valid(start));

        assert!(!lease.taken(start, 0));
        assert!(!lease.holds());
        assert!(lease.taken(start, 1));
        assert!(lease.holds());
        assert!(lease.valid(start + Duration::from_millis(4_999)));
        assert!(!lease.valid(start + S(5)));
        assert!(lease.holds());

        assert!(lease.renewed(start + S(4), 1));
        assert!(lease.valid(start + S(8)));
        assert!(!lease.valid(start + S(9)));
        assert!(!lease.renewed(start + S(5), 0));
        assert!(!lease.holds());
        assert!(!lease.valid(start + S(5)));
    }

    #[test]
    fn the_holder_renews_while_the_poll_loop_stamped_in_the_last_30_seconds_and_else_lets_go() {
        let start = Instant::now();
        let mut lease = lease();
        assert_eq!(lease.plan(start, Some(start)), Plan::Look { lapsed: false });
        assert!(lease.taken(start, 1));

        assert_eq!(lease.plan(start + S(29), Some(start)), Plan::Renew);
        assert_eq!(
            lease.plan(start + S(30), Some(start)),
            Plan::Look { lapsed: true }
        );
        assert!(!lease.holds());
        assert!(lease.taken(start, 1));
        assert_eq!(lease.plan(start, None), Plan::Look { lapsed: true });
        assert!(!lease.holds());
    }

    #[test]
    fn a_worker_visits_beside_a_free_lease_or_a_holder_that_shares_and_not_beside_an_older_one() {
        let now = Instant::now();
        let mut lease = lease();
        assert!(!lease.leaves_visits_to_workers(), "before the first look");
        let mut beside = |holder: String| {
            lease.standby(now, S(0), holder, 1);
            lease.leaves_visits_to_workers()
        };
        assert!(beside(String::new()));
        assert!(!beside(laravel::str::uuid().to_string()));
        assert!(beside(name()));
        assert_eq!(name().len(), 36, "the column `holder` has 36 characters");
        lease.lose();
        assert!(!lease.leaves_visits_to_workers(), "until the next look");
    }

    #[test]
    fn a_take_and_a_loss_forget_what_the_standby_saw() {
        let start = Instant::now();
        let mut lease = lease();
        assert_eq!(lease.standby(start, S(0), String::new(), 1), take("", 1));
        assert!(!lease.taken(start, 0));
        assert_eq!(
            lease.standby(start + S(5), S(3), String::new(), 1),
            Step::Wait
        );
        lease.lose();
        assert_eq!(
            lease.standby(start + S(10), S(3), String::new(), 1),
            Step::Wait
        );
        assert_eq!(
            lease.standby(start + S(13), S(3), String::new(), 1),
            take("", 1)
        );
        assert_eq!(lease.me(), "me");
    }
}
