//! Tests of the commands of an aggregate: given events, when a command runs, then expect events or
//! an error. And [`project`], which projects a test's appends, and [`react`], which runs the
//! reactors on them.
//!
//! The [crate docs](crate) show a test of a whole aggregate.
//!
//! A failed expectation fails the test. Its message says what the test expected, and what the
//! command returned.

use std::fmt::Debug;

use crate::aggregate::{Aggregate, Named, fold};
use crate::error::Work;
use crate::order::{self, End, LIMITS};
use crate::projector::{self, Ended, Lane};
use crate::reactor;
use crate::tenant::Tenant;

const BUSY: u32 = 3;
const PASSES: u32 = 100;

/// Runs the step and then each projector to the end, for the tenant of the scope, on the test's
/// connection, through the rounds a visit runs.
///
/// A test calls it after its appends, and then reads the projections:
/// `redhaven_sourcery::testing::project().await?`. No poller runs in a test, so nothing else
/// projects the events. A [synchronous projector](crate#synchronous-projectors) projected them in
/// the append.
///
/// A projector whose revision is higher than its checkpoint's replays: it runs `clear`, then handles
/// each event from the first.
///
/// It ignores the wait of a failed projector. So a test that fixes the cause and calls `project`
/// again retries at once. A round that ends busy runs again, 3 times at most.
///
/// # Errors
///
/// The first failure of a handler, or [`Error::ProjectorStopped`](crate::Error::ProjectorStopped)
/// for a stopped projector. Else an error of the scope, or the database's error.
pub async fn project() -> laravel::Result<()> {
    run_each(false).await
}

/// Runs the step and then each reactor on each event that it didn't handle yet, for the tenant of
/// the scope, on the test's connection. It needs no queue and no worker.
///
/// A test calls it after its appends, and then checks the effects of the reactors:
/// `redhaven_sourcery::testing::react().await?`. It runs no projector.
///
/// It runs the reactors on the events that they append too, until none is left. After 100 times
/// it returns an error that says so.
///
/// Each event counts as new, unless the test wrote a row of `sourcery_reactors`. A reactor that
/// fails handles the event again at the next call.
///
/// # Errors
///
/// The first failure of a handler. Else an error of the scope, or the database's error.
pub async fn react() -> laravel::Result<()> {
    let tenant = Tenant::current(Work::Order)?;
    for _ in 0..PASSES {
        run_each(true).await?;
        let reactions = reactor::left(tenant.as_str()).await?;
        if reactions.is_empty() {
            return Ok(());
        }
        for reaction in reactions {
            reaction.at_once().await?;
        }
    }
    Err(laravel::Error::msg(format!(
        "the reactors still have events to handle after {PASSES} passes; a reactor appends an \
         event that a reactor handles each time, so let its command return no events at the end"
    )))
}

async fn run_each(reactors: bool) -> laravel::Result<()> {
    let mut busy = 0;
    loop {
        match order::position(LIMITS).await?.end {
            End::Done | End::NoHead => break,
            End::Limits => {}
            End::Held | End::Busy => busy = retried(busy, "the step")?,
        }
    }
    let all = projector::projectors()?;
    for projector in all
        .into_iter()
        .filter(|found| found.is_a_reactor() == reactors)
    {
        let name = projector.name();
        let mut busy = 0;
        loop {
            let part = projector::run_in(name, LIMITS, Lane::Test).await?;
            if let Some(failure) = part.failure {
                return Err(failure);
            }
            match part.ran.end {
                Ended::Done | Ended::NoHead | Ended::Building => break,
                Ended::Limits => {}
                Ended::Held | Ended::Busy | Ended::Waits => busy = retried(busy, name)?,
                Ended::Stopped => return Err(projector::stopped_at(name).await?.into()),
                Ended::NewerRevision => {
                    return Err(laravel::Error::msg(format!(
                        "the checkpoint of the projector `{name}` has a higher revision than the \
                         projector, or waits for a replay and the projector has no `clear`; give \
                         the projector the checkpoint's revision and a `clear`"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn retried(busy: u32, part: &str) -> laravel::Result<u32> {
    if busy >= BUSY {
        return Err(laravel::Error::msg(format!(
            "{part} stayed busy for {BUSY} rounds in a row; another transaction of the test holds \
             its rows"
        )));
    }
    Ok(busy + 1)
}

/// Starts a test of the aggregate `A`, whose stream holds `events`. It builds the state with
/// [`fold`].
pub fn given<A: Aggregate>(events: impl IntoIterator<Item = A::Event>) -> Given<A> {
    let () = Named::<A>::CHECKED;
    let events: Vec<_> = events.into_iter().collect();
    Given {
        state: fold(&events),
    }
}

/// The state of an aggregate, built from the events of [`given`].
#[must_use = "run a command with `when`"]
pub struct Given<A> {
    state: A,
}

impl<A: Aggregate> Given<A> {
    /// Runs a command on the state, as in `.when(|order| order.ship())`.
    pub fn when<E>(self, command: impl FnOnce(&A) -> Result<Vec<A::Event>, E>) -> When<A, E> {
        When {
            result: command(&self.state),
        }
    }
}

/// What a command of [`Given::when`] returned: its events, or its error.
#[must_use = "expect the events with `then`, or the error with `then_error`"]
pub struct When<A: Aggregate, E> {
    result: Result<Vec<A::Event>, E>,
}

impl<A: Aggregate, E: Debug> When<A, E>
where
    A::Event: Debug + PartialEq,
{
    /// Expects the command to return `events`, in order. `.then([])` expects no events.
    ///
    /// The error of the command needs `Debug` alone, for the message of a failure.
    ///
    /// # Panics
    ///
    /// When the command returned other events, or an error.
    #[track_caller]
    pub fn then(self, events: impl IntoIterator<Item = A::Event>) {
        let expected: Vec<_> = events.into_iter().collect();
        let passed = self
            .result
            .as_ref()
            .is_ok_and(|returned| *returned == expected);
        assert!(passed, "{}", failure(&Ok(expected), &self.result));
    }
}

impl<A: Aggregate, E: Debug + PartialEq> When<A, E>
where
    A::Event: Debug,
{
    /// Expects the command to fail with `error`.
    ///
    /// The events of the aggregate need `Debug` alone, for the message of a failure.
    ///
    /// # Panics
    ///
    /// When the command returned events, or another error.
    #[track_caller]
    pub fn then_error(self, error: E) {
        let passed = self
            .result
            .as_ref()
            .err()
            .is_some_and(|returned| *returned == error);
        assert!(passed, "{}", failure(&Err(error), &self.result));
    }
}

fn failure<T: Debug, E: Debug>(
    expected: &Result<Vec<T>, E>,
    returned: &Result<Vec<T>, E>,
) -> String {
    match (expected, returned) {
        (Ok(expected), Ok(events)) => format!(
            "the command returned other events than the test expected\n  \
             expected events: {expected:?}\n  returned events: {events:?}"
        ),
        (Ok(expected), Err(error)) => format!(
            "the command failed, and the test expected events\n  \
             expected events: {expected:?}\n  failed with:     {error:?}"
        ),
        (Err(expected), Ok(events)) => format!(
            "the command returned events, and the test expected an error\n  \
             expected error:  {expected:?}\n  returned events: {events:?}"
        ),
        (Err(expected), Err(error)) => format!(
            "the command failed with another error than the test expected\n  \
             expected error:  {expected:?}\n  failed with:     {error:?}"
        ),
    }
}
