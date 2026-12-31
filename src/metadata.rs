//! What the application says about the events that it appends, such as who acts.
//!
//! The application says it once, with [`add`], as in a middleware. Each event that the same work
//! appends after that carries it. A projector or a reactor reads it with
//! [`Recorded::metadata`](crate::Recorded::metadata), and the history of a stream gives it with
//! [`PastEvent::metadata`](crate::PastEvent::metadata).
//!
//! The values live in the framework's context, `laravel::context`, among the hidden values. So:
//!
//! - One request, one command, one job, and one `Application::scope` each have values of their own.
//!   The tasks that a request starts with `laravel::task::spawn` share its values.
//! - Log lines never carry them.
//! - A queued job starts with the values of the code that dispatched it, as they were at the
//!   dispatch. What the job adds stays in the job, and in the jobs that it dispatches.
//!
//! # The correlation ID
//!
//! The value `correlation_id` links the events of one piece of work, across its streams and its
//! jobs. Sourcery makes it, a UUID of version 7, at the first [`add`] or the first append that
//! finds none. The later events of the work carry the same one, and so do those of the jobs that
//! it dispatches after that.
//!
//! A job that is dispatched before the first [`add`] and the first append has no correlation ID to
//! start with, so it makes its own. Call [`add`] in a middleware, and each job of the request
//! shares the request's.
//!
//! An application that has an ID of its own, as from a header, adds it as `correlation_id` before
//! the first append. A value of `None` counts as no ID, and Sourcery makes one. A command that works through many pieces of work adds a new one at the start
//! of each.
//!
//! # The causation ID
//!
//! The value `causation_id` is the ID of the event that a reactor handled when it appended this
//! one. Sourcery adds it to each event that the reactor's handler appends, and gives the event the
//! `correlation_id` of the event that it handled. The jobs that the handler dispatches carry both.
//! The other values of the handled event don't pass on.

use std::fmt::{self, Debug};
use std::future::Future;
use std::sync::{Mutex, PoisonError};

use laravel::context;
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::Error;
use crate::marker;

const VALUES: &str = "sourcery.metadata";
pub(crate) const CORRELATION_ID: &str = "correlation_id";
const CAUSATION_ID: &str = "causation_id";
pub(crate) const IMPORTED_AT: &str = "sourcery_imported_at";

static CHANGES: Mutex<()> = Mutex::new(());

#[derive(Clone, PartialEq)]
pub(crate) struct Metadata(pub(crate) Option<Value>);

impl Metadata {
    pub(crate) fn get<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        T::deserialize(self.0.as_ref()?.get(key)?).ok()
    }

    pub(crate) fn imported_at(&self) -> Option<Timestamp> {
        self.get(IMPORTED_AT)
    }
}

impl Debug for Metadata {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let metadata = self.0.as_ref().map(marker::without_values);
        metadata.fmt(formatter)
    }
}

/// Adds a value to the metadata of each event that the current work appends from now on.
///
/// Adding a key again replaces its value. An event that is appended already keeps the values that
/// it has.
///
/// ```no_run
/// use laravel::http::{Middleware, Next, Request, Response};
///
/// # fn user_of(request: &Request) -> i64 { 7 }
/// struct Actor;
///
/// impl Middleware for Actor {
///     async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
///         redhaven_sourcery::metadata::add("user_id", user_of(&request));
///
///         Ok(next.run(request).await)
///     }
/// }
/// ```
///
/// # Personal data
///
/// Sourcery never deletes an event or changes its metadata, so what you add stays for as long as
/// the events do. Add the ID of a user. Add a name, an email address, or an IP address as a
/// [`Personal`](crate::Personal) alone, which says whose it is:
///
/// ```no_run
/// # fn example(user_id: i64, ip: String) {
/// use redhaven_sourcery::{Personal, metadata};
///
/// metadata::add("user_id", user_id);
/// metadata::add("ip", Personal::new(user_id, ip));
/// # }
/// ```
///
/// The value then lies outside the event, as the [crate docs](crate#personal-data) say. When the
/// person is erased, an append drops the value, and keeps the person's ID. A queued job holds a copy
/// of the metadata, with the value, until the queue deletes the job.
///
/// # A value that doesn't serialize
///
/// If the value can't be serialized as JSON, or a [`Personal`](crate::Personal) in it is one that
/// an event can't hold, `add` reports
/// [`Error::InvalidMetadata`] through `laravel::report`, and leaves
/// the metadata unchanged.
///
/// # Panics
///
/// Panics outside the application.
#[track_caller]
pub fn add(key: &str, value: impl Serialize) {
    match marker::json(|| serde_json::to_value(value)) {
        Ok(value) => {
            changed(|values| {
                values.insert(key.to_owned(), value);
            });
        }
        Err(source) => laravel::report(Error::InvalidMetadata {
            key: key.to_owned(),
            source,
        }),
    }
}

pub(crate) fn of_an_append() -> Value {
    changed(|_| ())
}

pub(crate) fn of_an_import() -> Value {
    let mut metadata = of_an_append();
    if let Some(values) = metadata.as_object_mut() {
        let now = laravel::now().timestamp().to_string();
        values.insert(IMPORTED_AT.to_owned(), now.into());
    }
    metadata
}

pub(crate) async fn caused_by<T>(
    event: Uuid,
    correlation: Option<Value>,
    work: impl Future<Output = T>,
) -> T {
    let before: Option<Map<String, Value>> = context::get_hidden(VALUES);
    let mut values = Map::new();
    values.insert(CAUSATION_ID.to_owned(), event.to_string().into());
    if let Some(correlation) = correlation {
        values.insert(CORRELATION_ID.to_owned(), correlation);
    }
    context::add_hidden(VALUES, &values);
    let done = work.await;
    match before {
        Some(before) => context::add_hidden(VALUES, before),
        None => context::forget_hidden(VALUES),
    }
    done
}

#[track_caller]
fn changed(change: impl FnOnce(&mut Map<String, Value>)) -> Value {
    let _one_at_a_time = CHANGES.lock().unwrap_or_else(PoisonError::into_inner);
    let mut values: Map<String, Value> = context::get_hidden(VALUES).unwrap_or_default();
    change(&mut values);
    if values.get(CORRELATION_ID).is_none_or(Value::is_null) {
        let made = laravel::str::uuid7().to_string();
        values.insert(CORRELATION_ID.to_owned(), made.into());
    }
    context::add_hidden(VALUES, &values);
    Value::Object(values)
}
