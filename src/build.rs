use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use laravel::db::{self, Condition, Driver, Raw, col};

use crate::error::Error;
use crate::lease::POLLER;
use crate::order;
use crate::projector::{self, clock};
use crate::queue::{PAGE, PAGE_ROWS};
use crate::tenant::{CHECKPOINTS, COLUMN, HEADS};

const HOUR_MILLISECONDS: i64 = 3_600_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Job {
    pub(crate) tenant: String,
    pub(crate) projector: &'static str,
    pub(crate) attempts: u32,
    scanned: bool,
}

type Key = (String, &'static str);
type Row = (i64, String, String);

impl Job {
    fn key(&self) -> Key {
        (self.tenant.clone(), self.projector)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Request {
    Missing {
        projector: &'static str,
        after: Option<String>,
    },
    Building {
        after: Row,
    },
    Sum {
        of: Vec<&'static str>,
        since: i64,
    },
}

#[derive(Debug)]
pub(crate) enum Answer {
    Missing(Vec<String>),
    Building(Vec<Row>),
    Sum(Sum),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sum {
    clock: i64,
    checkpoints: i64,
    oldest: i64,
    behind: i64,
    behind_since: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Turn {
    Take(Job),
    Read(Request),
    Wait,
}

#[derive(Debug, Default)]
pub(crate) struct Builder {
    in_flight: HashSet<Key>,
    build: Option<Build>,
}

#[derive(Debug)]
struct Build {
    projectors: Vec<&'static str>,
    jobs: VecDeque<Job>,
    failed: HashMap<Key, u32>,
    asked: Option<Request>,
    resumes: Instant,
    scan: Option<Scan>,
    cycle: Cycle,
    drain: Drain,
}

#[derive(Debug)]
struct Scan {
    starts: Instant,
    projector: usize,
    after: Option<String>,
    missed: bool,
}

impl Scan {
    const fn at(starts: Instant) -> Self {
        Self {
            starts,
            projector: 0,
            after: None,
            missed: false,
        }
    }
}

#[derive(Debug, Default)]
struct Cycle {
    after: Row,
    ended: bool,
    moved: bool,
}

#[derive(Debug, Default)]
struct Drain {
    building: bool,
    mark: Option<Mark>,
}

#[derive(Debug)]
struct Mark {
    at: Instant,
    clock: i64,
    behind: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Progress {
    checkpoints: i64,
    oldest_hours: i64,
    behind: i64,
    drained: i64,
    lags: bool,
}

impl Builder {
    pub(crate) fn start(&mut self, now: Instant, projectors: Vec<&'static str>) {
        self.build = Some(Build {
            projectors,
            jobs: VecDeque::new(),
            failed: HashMap::new(),
            asked: None,
            resumes: now,
            scan: Some(Scan::at(now)),
            cycle: Cycle::default(),
            drain: Drain::default(),
        });
    }

    pub(crate) fn turn(&mut self, now: Instant, pause: Duration, hour: Duration) -> Turn {
        let Some(build) = &mut self.build else {
            return Turn::Wait;
        };
        let reads = build.asked.is_none() && now >= build.resumes;
        if reads && build.drain.is_due(now, hour) {
            return build.ask(Request::Sum {
                of: build.projectors.clone(),
                since: build.drain.mark.as_ref().map_or(0, |mark| mark.clock),
            });
        }
        if let Some(job) = build.jobs.pop_front() {
            self.in_flight.insert(job.key());
            return Turn::Take(job);
        }
        if !reads {
            return Turn::Wait;
        }
        build.next_page(now, pause, self.in_flight.is_empty())
    }

    pub(crate) fn answered(
        &mut self,
        now: Instant,
        pause: Duration,
        request: &Request,
        answer: Option<Answer>,
    ) -> Option<Progress> {
        let build = self.build.as_mut()?;
        if build.asked.as_ref() != Some(request) {
            return None;
        }
        build.asked = None;
        let Some(answer) = answer else {
            build.resumes = now + pause;
            return None;
        };
        match answer {
            Answer::Missing(tenants) => build.missing(tenants, &self.in_flight),
            Answer::Building(rows) => build.building(rows, &self.in_flight),
            Answer::Sum(sum) => return build.drain.add(now, sum),
        }
        None
    }

    pub(crate) fn ended(&mut self, job: &Job, moved: bool, missed: bool, attempts: u32) {
        let key = job.key();
        self.in_flight.remove(&key);
        let Some(build) = &mut self.build else {
            return;
        };
        build.cycle.moved |= moved || (job.scanned && !missed);
        if job.scanned
            && missed
            && let Some(scan) = &mut build.scan
        {
            scan.missed = true;
        }
        if attempts == 0 {
            build.failed.remove(&key);
        } else {
            build.failed.insert(key, attempts);
        }
    }
}

impl Build {
    fn ask(&mut self, request: Request) -> Turn {
        self.asked = Some(request.clone());
        Turn::Read(request)
    }

    fn next_page(&mut self, now: Instant, pause: Duration, idle: bool) -> Turn {
        if let Some(scan) = &self.scan
            && now >= scan.starts
        {
            if let Some(projector) = self.projectors.get(scan.projector) {
                let after = scan.after.clone();
                return self.ask(Request::Missing { projector, after });
            }
            if !idle {
                return Turn::Wait;
            }
            self.scan = scan.missed.then(|| Scan::at(now + pause));
        }
        if self.cycle.ended {
            if !idle {
                return Turn::Wait;
            }
            if !std::mem::take(&mut self.cycle).moved {
                self.resumes = now + pause;
                return Turn::Wait;
            }
        }
        self.ask(Request::Building {
            after: self.cycle.after.clone(),
        })
    }

    fn missing(&mut self, tenants: Vec<String>, in_flight: &HashSet<Key>) {
        let full = tenants.len() == PAGE;
        let last = tenants.last().cloned();
        let Some(scan) = &mut self.scan else {
            return;
        };
        let Some(projector) = self.projectors.get(scan.projector).copied() else {
            return;
        };
        if full {
            scan.after = last;
        } else {
            scan.projector += 1;
            scan.after = None;
        }
        for tenant in tenants {
            if !self.queue(tenant, projector, true, in_flight)
                && let Some(scan) = &mut self.scan
            {
                scan.missed = true;
            }
        }
    }

    fn building(&mut self, rows: Vec<Row>, in_flight: &HashSet<Key>) {
        self.cycle.ended = rows.len() < PAGE;
        if let Some(last) = rows.last() {
            self.cycle.after.clone_from(last);
        }
        for (_, tenant, name) in rows {
            let known = self.projectors.iter().copied().find(|known| *known == name);
            if let Some(projector) = known {
                self.drain.building = true;
                self.queue(tenant, projector, false, in_flight);
            }
        }
    }

    fn queue(
        &mut self,
        tenant: String,
        projector: &'static str,
        scanned: bool,
        in_flight: &HashSet<Key>,
    ) -> bool {
        let key = (tenant, projector);
        if in_flight.contains(&key) {
            return false;
        }
        self.jobs.push_back(Job {
            attempts: self.failed.get(&key).copied().unwrap_or(0),
            tenant: key.0,
            projector,
            scanned,
        });
        true
    }
}

impl Drain {
    fn is_due(&self, now: Instant, hour: Duration) -> bool {
        self.mark.as_ref().map_or(self.building, |mark| {
            now.saturating_duration_since(mark.at) >= hour
        })
    }

    fn add(&mut self, now: Instant, sum: Sum) -> Option<Progress> {
        if sum.checkpoints == 0 {
            *self = Self::default();
            return None;
        }
        let mark = self.mark.replace(Mark {
            at: now,
            clock: sum.clock,
            behind: sum.behind,
        })?;
        let drained = mark.behind.saturating_sub(sum.behind_since);
        Some(Progress {
            checkpoints: sum.checkpoints,
            oldest_hours: sum.clock.saturating_sub(sum.oldest) / HOUR_MILLISECONDS,
            behind: sum.behind,
            drained,
            lags: sum.behind_since > 0 && drained <= 0,
        })
    }
}

impl Progress {
    pub(crate) fn lagging(&self) -> Option<Error> {
        self.lags.then_some(Error::Lagging {
            checkpoints: self.checkpoints,
            behind: self.behind,
            drained: self.drained,
        })
    }
}

impl std::fmt::Display for Progress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            checkpoints,
            oldest_hours,
            behind,
            drained,
            ..
        } = self;
        write!(
            formatter,
            "{checkpoints} checkpoints are building, the oldest for {oldest_hours} h; they are \
             {behind} events behind, and the last hour drained {drained}; "
        )?;
        if *drained <= 0 {
            return formatter.write_str("at this rate the build doesn't end");
        }
        let hours = behind.saturating_add(drained - 1) / drained;
        write!(formatter, "at this rate the build ends in about {hours} h")
    }
}

pub(crate) async fn read(request: Request) -> laravel::Result<Answer> {
    match request {
        Request::Missing { projector, after } => {
            Ok(Answer::Missing(missing(projector, after).await?))
        }
        Request::Building { after } => Ok(Answer::Building(building(after).await?)),
        Request::Sum { of, since } => Ok(Answer::Sum(sum(&of, since).await?)),
    }
}

fn of_the_checkpoint(column: &str) -> String {
    format!("{CHECKPOINTS}.{column}")
}

fn of_the_head(column: &str) -> String {
    format!("{HEADS}.{column}")
}

async fn missing(projector: &str, after: Option<String>) -> laravel::Result<Vec<String>> {
    let revision = projector::find(projector)?.revision();
    let checkpoint = db::table(CHECKPOINTS).filter(
        col(of_the_checkpoint(COLUMN)).eq(col(of_the_head(COLUMN)))
            & col(of_the_checkpoint("projector")).eq(projector)
            & Condition::from(db::raw!(
                "COALESCE(sourcery_checkpoints.revision, 1) % 1000000000 >= {revision}"
            )),
    );
    let tenants = db::table(HEADS)
        .filter(!db::exists(checkpoint))
        .when_some(after, |heads, after| {
            heads.filter(col(of_the_head(COLUMN)).gt(after))
        })
        .order_by(of_the_head(COLUMN))
        .limit(PAGE_ROWS)
        .use_write_connection()
        .pluck(of_the_head(COLUMN))
        .await;
    order::migrated(tenants)
}

pub(crate) async fn with_a_checkpoint(
    projector: &str,
    after: Option<String>,
) -> laravel::Result<Vec<String>> {
    db::table(CHECKPOINTS)
        .filter(col("projector").eq(projector))
        .when_some(after, |checkpoints, after| {
            checkpoints.filter(col(COLUMN).gt(after))
        })
        .order_by(COLUMN)
        .limit(PAGE_ROWS)
        .use_write_connection()
        .pluck(COLUMN)
        .await
}

fn building_now() -> Condition {
    col(of_the_checkpoint("building_since")).is_not_null()
        & col(of_the_checkpoint("stopped")).eq(false)
}

async fn building(after: Row) -> laravel::Result<Vec<Row>> {
    let driver = db::default_connection()?.driver();
    let order = ["building_since", COLUMN, "projector"].map(of_the_checkpoint);
    let [since, tenant, projector] = order.clone();
    db::table(CHECKPOINTS)
        .join(
            HEADS,
            col(of_the_head(COLUMN)).eq(col(of_the_checkpoint(COLUMN))),
        )
        .select(order)
        .filter(building_now() & past(driver, after))
        .order_by(since)
        .order_by(tenant)
        .order_by(projector)
        .limit(PAGE_ROWS)
        .use_write_connection()
        .get()
        .await
}

fn past(driver: Driver, (since, tenant, projector): Row) -> Condition {
    match driver {
        Driver::Postgres | Driver::Sqlite => db::raw!(
            "(sourcery_checkpoints.building_since, sourcery_checkpoints.tenant_id, sourcery_checkpoints.projector) > ({since}, {tenant}, {projector})"
        )
        .into(),
        Driver::MySql | Driver::MariaDb => {
            let [at, of, by] = ["building_since", COLUMN, "projector"].map(of_the_checkpoint);
            col(&at).gt(since)
                | (col(&at).eq(since)
                    & (col(&of).gt(tenant.clone())
                        | (col(&of).eq(tenant) & col(by).gt(projector))))
        }
    }
}

async fn sum(projectors: &[&str], since: i64) -> laravel::Result<Sum> {
    let driver = db::default_connection()?.driver();
    let clock: Option<i64> = db::table(POLLER)
        .select((clock(driver).alias("clock"),))
        .use_write_connection()
        .first()
        .await?;
    let (all, compared) = behind(driver, since);
    let row: Option<(i64, i64, i64, i64)> = db::table(CHECKPOINTS)
        .join(
            HEADS,
            col(of_the_head(COLUMN)).eq(col(of_the_checkpoint(COLUMN))),
        )
        .select((
            db::raw!("COUNT(*)").alias("checkpoints"),
            db::raw!("COALESCE(MIN(sourcery_checkpoints.building_since), 0)").alias("oldest"),
            all.alias("behind"),
            compared.alias("behind_since"),
        ))
        .filter(
            building_now() & col(of_the_checkpoint("projector")).is_in(projectors.iter().copied()),
        )
        .use_write_connection()
        .first()
        .await?;
    let (checkpoints, oldest, behind, behind_since) = row.unwrap_or_default();
    Ok(Sum {
        clock: clock.unwrap_or_default(),
        checkpoints,
        oldest,
        behind,
        behind_since,
    })
}

fn behind(driver: Driver, since: i64) -> (Raw, Raw) {
    match driver {
        Driver::Postgres | Driver::Sqlite => (
            db::raw!(
                "CAST(COALESCE(SUM(sourcery_heads.position - sourcery_checkpoints.position), 0) AS BIGINT)"
            ),
            db::raw!(
                "CAST(COALESCE(SUM(CASE WHEN sourcery_checkpoints.building_since <= {since} THEN sourcery_heads.position - sourcery_checkpoints.position ELSE 0 END), 0) AS BIGINT)"
            ),
        ),
        Driver::MySql | Driver::MariaDb => (
            db::raw!(
                "CAST(COALESCE(SUM(sourcery_heads.position - sourcery_checkpoints.position), 0) AS SIGNED)"
            ),
            db::raw!(
                "CAST(COALESCE(SUM(CASE WHEN sourcery_checkpoints.building_since <= {since} THEN sourcery_heads.position - sourcery_checkpoints.position ELSE 0 END), 0) AS SIGNED)"
            ),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAUSE: Duration = Duration::from_secs(10);
    const HOUR: Duration = Duration::from_hours(1);
    const MOMENT: Duration = Duration::from_millis(1);

    struct Machine {
        now: Instant,
        builder: Builder,
    }

    impl Builder {
        fn drain_is_marked(&mut self, at: Instant) {
            let build = self.build.as_mut().expect("the builder has the lease");
            build.drain.mark = Some(Mark {
                at,
                clock: 0,
                behind: 0,
            });
        }
    }

    impl Machine {
        fn of(projectors: &[&'static str]) -> Self {
            let now = Instant::now();
            let mut builder = Builder::default();
            builder.start(now, projectors.to_vec());
            Self { now, builder }
        }

        fn turn(&mut self) -> Turn {
            self.builder.turn(self.now, PAUSE, HOUR)
        }

        fn answer(&mut self, request: &Request, answer: Option<Answer>) -> Option<Progress> {
            self.builder.answered(self.now, PAUSE, request, answer)
        }

        fn page(&mut self, request: &Request, answer: Answer) {
            assert_eq!(self.turn(), Turn::Read(request.clone()));
            assert_eq!(self.answer(request, Some(answer)), None);
        }

        fn takes(&mut self, tenant: &str, projector: &str) -> Job {
            match self.turn() {
                Turn::Take(job) => {
                    assert_eq!((job.tenant.as_str(), job.projector), (tenant, projector));
                    job
                }
                other => panic!("a visit of `{tenant}`, not {other:?}"),
            }
        }

        fn scanned(projectors: &[&'static str]) -> Self {
            let mut machine = Self::of(projectors);
            for projector in projectors {
                machine.page(&missing(projector, None), Answer::Missing(Vec::new()));
            }
            machine
        }
    }

    fn missing(projector: &'static str, after: Option<&str>) -> Request {
        Request::Missing {
            projector,
            after: after.map(str::to_owned),
        }
    }

    fn row(since: i64, tenant: &str, projector: &str) -> Row {
        (since, tenant.to_owned(), projector.to_owned())
    }

    fn from_the_start() -> Request {
        Request::Building {
            after: Row::default(),
        }
    }

    fn building(rows: &[Row]) -> Answer {
        Answer::Building(rows.to_vec())
    }

    fn tenants(tenants: &[&str]) -> Answer {
        Answer::Missing(tenants.iter().map(|&tenant| tenant.to_owned()).collect())
    }

    const fn sum(clock: i64, checkpoints: i64, behind: i64, behind_since: i64) -> Sum {
        Sum {
            clock,
            checkpoints,
            oldest: 0,
            behind,
            behind_since,
        }
    }

    #[test]
    fn a_builder_does_nothing_before_the_first_lease() {
        let now = Instant::now();
        let mut builder = Builder::default();
        assert_eq!(builder.turn(now, PAUSE, HOUR), Turn::Wait);
        builder.start(now, vec!["a"]);
        assert_ne!(builder.turn(now, PAUSE, HOUR), Turn::Wait);
    }

    #[test]
    fn the_scan_reads_the_missing_checkpoints_of_each_projector_from_no_tenant_page_by_page() {
        let mut machine = Machine::of(&["a", "b"]);
        let full: Vec<String> = (0..PAGE).map(|n| format!("t{n:03}")).collect();
        machine.page(&missing("a", None), Answer::Missing(full.clone()));
        for tenant in &full {
            let job = machine.takes(tenant, "a");
            machine.builder.ended(&job, false, false, 0);
        }
        machine.page(&missing("a", Some("t499")), tenants(&["u"]));
        let last = machine.takes("u", "a");
        machine.page(&missing("b", None), tenants(&[""]));
        let central = machine.takes("", "b");
        assert_eq!(machine.turn(), Turn::Wait, "the scan ends with its visits");
        machine.builder.ended(&last, false, false, 0);
        machine.builder.ended(&central, false, false, 0);
        machine.page(&from_the_start(), building(&[]));
    }

    #[test]
    fn a_scan_that_missed_a_checkpoint_runs_again_after_the_pause_until_it_misses_none() {
        let mut machine = Machine::of(&["a"]);
        for missed in [true, false] {
            machine.page(&missing("a", None), tenants(&["later", "x"]));
            let later = machine.takes("later", "a");
            machine.builder.ended(&later, false, missed, 0);
            let other = machine.takes("x", "a");
            machine.builder.ended(&other, false, false, 0);
            machine.page(&from_the_start(), building(&[]));
            machine.page(&from_the_start(), building(&[]));
            assert_eq!(machine.turn(), Turn::Wait);
            machine.now += PAUSE.saturating_sub(MOMENT);
            assert_eq!(machine.turn(), Turn::Wait);
            machine.now += MOMENT;
        }
        machine.page(&from_the_start(), building(&[]));
    }

    #[test]
    fn a_visit_of_the_building_list_that_fails_starts_no_scan() {
        let mut machine = Machine::scanned(&["a"]);
        machine.builder.drain_is_marked(machine.now);
        machine.page(&from_the_start(), building(&[row(1, "x", "a")]));
        let job = machine.takes("x", "a");
        machine.builder.ended(&job, false, true, 0);
        assert_eq!(machine.turn(), Turn::Wait);
        machine.now += PAUSE;
        machine.page(&from_the_start(), building(&[]));
    }

    #[test]
    fn a_key_in_flight_goes_to_no_second_slot_and_makes_the_scan_run_again() {
        let mut machine = Machine::of(&["a"]);
        machine.page(&missing("a", None), tenants(&["x"]));
        let old = machine.takes("x", "a");
        machine.builder.start(machine.now, vec!["a"]);
        machine.page(&missing("a", None), tenants(&["x", "y"]));
        let other = machine.takes("y", "a");
        machine.builder.ended(&other, false, false, 0);
        assert_eq!(machine.turn(), Turn::Wait, "`x` is in flight");
        machine.builder.ended(&old, false, false, 0);
        machine.page(&from_the_start(), building(&[]));
        machine.now += PAUSE;
        machine.page(&missing("a", None), tenants(&[]));
    }

    #[test]
    fn a_page_of_building_checkpoints_starts_after_the_last_and_leaves_out_unknown_projectors() {
        let mut machine = Machine::scanned(&["a"]);
        machine.builder.drain_is_marked(machine.now);
        let mut full: Vec<Row> = (0..PAGE).map(|_| row(1, "x", "removed")).collect();
        full[0] = row(1, "x", "a");
        machine.page(&from_the_start(), building(&full));
        let first = machine.takes("x", "a");
        let after = row(1, "x", "removed");
        machine.page(
            &Request::Building { after },
            building(&[row(2, "x", "a"), row(2, "y", "a")]),
        );
        let second = machine.takes("y", "a");
        assert_eq!(machine.turn(), Turn::Wait, "the cycle ends with its visits");
        machine.builder.ended(&first, true, false, 0);
        machine.builder.ended(&second, false, false, 0);
        machine.page(&from_the_start(), building(&[]));
    }

    #[test]
    fn a_cycle_that_changed_nothing_is_followed_by_the_pause_and_another_by_the_next_cycle() {
        let mut machine = Machine::scanned(&["a"]);
        machine.builder.drain_is_marked(machine.now);
        for (moved, pauses) in [(true, false), (false, true)] {
            machine.page(&from_the_start(), building(&[row(1, "x", "a")]));
            let job = machine.takes("x", "a");
            machine.builder.ended(&job, moved, false, 0);
            if pauses {
                assert_eq!(machine.turn(), Turn::Wait);
                machine.now += PAUSE.saturating_sub(MOMENT);
                assert_eq!(machine.turn(), Turn::Wait);
                machine.now += MOMENT;
            }
        }
        machine.page(&from_the_start(), building(&[]));
    }

    #[test]
    fn a_page_that_fails_is_read_again_after_the_pause_from_the_same_place() {
        let mut machine = Machine::of(&["a"]);
        let request = missing("a", None);
        assert_eq!(machine.turn(), Turn::Read(request.clone()));
        assert_eq!(machine.turn(), Turn::Wait, "one slot reads at a time");
        assert_eq!(machine.answer(&request, None), None);
        assert_eq!(machine.turn(), Turn::Wait);
        machine.now += PAUSE;
        machine.page(&request, tenants(&[]));
    }

    #[test]
    fn an_answer_that_the_builder_did_not_ask_for_changes_nothing() {
        let mut machine = Machine::of(&["a"]);
        let request = missing("a", None);
        assert_eq!(machine.turn(), Turn::Read(request.clone()));
        let other = building(&[row(1, "x", "a")]);
        assert_eq!(machine.answer(&from_the_start(), Some(other)), None);
        assert_eq!(machine.turn(), Turn::Wait);
        assert_eq!(machine.answer(&request, Some(tenants(&["y"]))), None);
        machine.takes("y", "a");
    }

    #[test]
    fn the_attempts_of_a_failing_visit_come_back_with_its_key_until_it_succeeds() {
        let mut machine = Machine::scanned(&["a"]);
        machine.builder.drain_is_marked(machine.now);
        for (before, after) in [(0, 1), (1, 2), (2, 0), (0, 0)] {
            machine.page(
                &from_the_start(),
                building(&[row(1, "x", "a"), row(1, "y", "a")]),
            );
            let job = machine.takes("x", "a");
            assert_eq!(job.attempts, before);
            machine.builder.ended(&job, true, false, after);
            let other = machine.takes("y", "a");
            assert_eq!(other.attempts, 0);
            machine.builder.ended(&other, true, false, 0);
        }
    }

    #[test]
    fn the_first_mark_comes_after_the_scan_and_the_next_an_hour_later_until_no_build_is_left() {
        let mut machine = Machine::of(&["a"]);
        machine.page(&missing("a", None), tenants(&["x"]));
        let job = machine.takes("x", "a");
        machine.builder.ended(&job, false, false, 0);
        let ask = |since| Request::Sum {
            of: vec!["a"],
            since,
        };
        machine.page(&from_the_start(), building(&[row(1, "x", "a")]));
        machine.page(&ask(0), Answer::Sum(sum(1_000, 1, 30, 0)));
        machine.takes("x", "a");
        assert_eq!(machine.turn(), Turn::Wait);
        machine.now += HOUR.saturating_sub(MOMENT);
        assert_eq!(machine.turn(), Turn::Wait);
        machine.now += MOMENT;
        assert_eq!(machine.turn(), Turn::Read(ask(1_000)));
        let progress = machine.answer(&ask(1_000), Some(Answer::Sum(sum(2_000, 1, 25, 25))));
        assert_eq!(progress.map(|progress| progress.drained), Some(5));
        machine.now += HOUR;
        machine.page(&ask(2_000), Answer::Sum(Sum::default()));
        machine.now += HOUR;
        assert_eq!(machine.turn(), Turn::Wait, "no build is left to sum");
    }

    #[test]
    fn the_drain_compares_the_checkpoints_of_the_mark_and_lags_when_they_moved_no_closer() {
        let now = Instant::now();
        let drained = |behind, behind_since| {
            let mut drain = Drain::default();
            assert_eq!(drain.add(now, sum(HOUR_MILLISECONDS, 3, 100, 0)), None);
            let next = sum(2 * HOUR_MILLISECONDS + 1, 4, behind, behind_since);
            drain.add(now, next).expect("the progress of an hour")
        };
        assert_eq!(
            drained(900, 40),
            Progress {
                checkpoints: 4,
                oldest_hours: 2,
                behind: 900,
                drained: 60,
                lags: false,
            }
        );
        assert!(drained(900, 40).lagging().is_none());
        assert!(!drained(900, 99).lags);
        assert!(drained(900, 100).lags);
        assert!(matches!(
            drained(900, 130).lagging(),
            Some(Error::Lagging {
                checkpoints: 4,
                behind: 900,
                drained: -30,
            })
        ));

        let mut drain = Drain::default();
        assert_eq!(drain.add(now, sum(1, 1, 0, 0)), None);
        let caught_up = drain.add(now, sum(2, 1, 0, 0));
        assert_eq!(caught_up.map(|progress| progress.lags), Some(false));
    }

    #[test]
    fn the_line_of_the_log_says_how_far_the_build_is_and_when_it_ends() {
        let progress = |behind, drained| {
            Progress {
                checkpoints: 12,
                oldest_hours: 3,
                behind,
                drained,
                lags: false,
            }
            .to_string()
        };
        assert_eq!(
            progress(900, 300),
            "12 checkpoints are building, the oldest for 3 h; they are 900 events behind, and the \
             last hour drained 300; at this rate the build ends in about 3 h"
        );
        assert!(progress(901, 300).ends_with("ends in about 4 h"));
        assert!(progress(900, 1).ends_with("ends in about 900 h"));
        for drained in [0, -5] {
            assert!(progress(900, drained).ends_with("at this rate the build doesn't end"));
        }
    }
}
