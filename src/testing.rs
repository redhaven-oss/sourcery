//! Tests of the commands of an aggregate: given events, when a command runs, then expect events or
//! an error.
//!
//! The [crate docs](crate) show a test of a whole aggregate.
//!
//! A failed expectation fails the test. Its message says what the test expected, and what the
//! command returned.

use std::fmt::Debug;

use crate::aggregate::{Aggregate, Named, fold};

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
