use std::collections::BTreeSet;
use std::fmt::Display;
use std::time::Duration;

use laravel::db::{self, Builder, Condition, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde_json::Value;

use crate::error::{Error, Work};
use crate::marker;
use crate::order::{self, Hold};
use crate::projector::{self, Projector, Redaction, ended_the_transaction, projectors, redactions};
use crate::queue;
use crate::snapshot;
use crate::tenant::{self, COLUMN, EVENTS, PEOPLE, PERSONAL_VALUES, SNAPSHOTS, Tenant};

const PAGE: u64 = 200;
const ATTEMPTS: u32 = 10;
const PAUSE: Duration = Duration::from_millis(50);
const NO_VALUES: &str = "[]";

/// Erases the data of a person: the values of each [`Personal`](crate::Personal) with the ID
/// `person`, and what each [`redact`](crate::Event#older-events-with-personal-data) finds in the
/// older events.
///
/// It works for the tenant of the scope that it runs in: the tenant's ID in a tenant's scope, and
/// no tenant in central. The command `sourcery:erase <person> --tenant=<id>` runs it.
///
/// When it returns without an error, no table of Sourcery and no table of a projector of the
/// program holds the data. The [crate docs](crate#erase-a-person) say what it can't reach. The
/// person stays closed for ever: an append of a new value returns
/// [`Error::PersonErased`](crate::Error::PersonErased).
///
/// It works in these steps, and each commits before the next:
///
/// 1. It checks each projector that handles an event type with data of the person. One without
///    `erase` and `clear` is [`Error::NoErase`](crate::Error::NoErase), and then nothing changed.
/// 2. It sets `erased_at` in the person's row. It waits for the open appends of the person. From
///    then on, a read of an event gives `None` for each [`Personal`](crate::Personal) of the
///    person.
/// 3. It runs each `redact` on the stored events of its shape, and writes the changed ones. Until
///    then, a read of such an event gives its plain value.
/// 4. It cleans each projector of step 1, once the running round has ended. It runs the projector's
///    `erase`. Without one, it runs `clear`, and the projector replays from the first event.
///    Until then, the projector's tables hold what they held.
/// 5. It deletes the values, and the state in the snapshot of each of their streams. Until then, a
///    state that loads from its snapshot can hold a value of the person.
///
/// An erasure that ended in the middle is finished by a new one. The rows of the values name the
/// events until step 5, so a new erasure cleans the same projectors again.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// redhaven_sourcery::personal::erase("42").await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// [`Error::ErasureInTransaction`](crate::Error::ErasureInTransaction) inside a transaction,
/// [`Error::InvalidPerson`](crate::Error::InvalidPerson),
/// [`Error::NoErase`](crate::Error::NoErase),
/// [`Error::InvalidRedaction`](crate::Error::InvalidRedaction),
/// [`Error::NewerProjector`](crate::Error::NewerProjector), an error of the tenant, such as
/// [`Error::Outside`](crate::Error::Outside),
/// [`Error::TenantUnreachable`](crate::Error::TenantUnreachable) when the tenancy package's hold
/// doesn't let a step commit, [`Error::NotMigrated`](crate::Error::NotMigrated), the error of an
/// `erase` or a `clear`, or the database's error.
pub async fn erase(person: impl Display) -> laravel::Result<()> {
    erase_and_tell(person).await.map(drop)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Known {
    Yes,
    No,
}

pub(crate) async fn erase_and_tell(person: impl Display) -> laravel::Result<Known> {
    if db::in_transaction()? {
        return Err(Error::ErasureInTransaction.into());
    }
    let person = person.to_string();
    let person = person.as_str();
    if let Some(length) = marker::invalid_length(person) {
        return Err(Error::InvalidPerson { length }.into());
    }
    let tenant = Tenant::current(Work::Erasure)?;
    let tenant = tenant.as_str();
    tenant::one_database(tenant, tenant::own_database())?;
    if let Some((found, expected)) = queue::other_connection()? {
        return Err(Error::OtherConnection {
            tenant: tenant.to_owned(),
            found,
            expected,
            own_database: false,
        }
        .into());
    }
    let mut events = with_a_value(tenant, person).await?;
    for redaction in redactions() {
        if redacts(redaction, tenant, person, false).await? {
            events.insert(redaction.event().to_owned());
        }
    }
    projectors_of(&events)?;
    let known = if events.is_empty() && !has_a_row(tenant, person).await? {
        Known::No
    } else {
        Known::Yes
    };
    committed(tenant, person, Step::Close).await?;
    for redaction in redactions() {
        redacts(redaction, tenant, person, true).await?;
    }
    for projector in projectors_of(&with_a_value(tenant, person).await?)? {
        committed(tenant, person, Step::Clean(projector)).await?;
    }
    while has_a_value(tenant, person).await? {
        committed(tenant, person, Step::Delete).await?;
    }
    Ok(known)
}

#[derive(Clone, Copy)]
enum Step<'a> {
    Close,
    Redact(&'a Redaction, &'a [Uuid]),
    Clean(&'static Projector),
    Delete,
}

impl Step<'_> {
    async fn run(self, tenant: &str, person: &str) -> laravel::Result<()> {
        match self {
            Self::Close => close(tenant, person).await,
            Self::Redact(redaction, events) => redact(redaction, tenant, person, events).await,
            Self::Clean(projector) => Box::pin(projector::clean(projector, tenant, person)).await,
            Self::Delete => delete(tenant, person).await,
        }
    }
}

async fn committed(tenant: &str, person: &str, step: Step<'_>) -> laravel::Result<()> {
    let mut attempt = 1;
    loop {
        let mut hold = Hold::default();
        let done = db::transaction(async |_| {
            step.run(tenant, person).await?;
            hold.last(tenant, Work::Erasure, false).await
        })
        .await;
        let done = hold.after(order::migrated(done));
        if !runs_again(&done, &mut attempt).await {
            return done;
        }
    }
}

async fn read<T: db::FromRow>(query: Builder) -> laravel::Result<Vec<T>> {
    let query = query.use_write_connection();
    let mut attempt = 1;
    loop {
        let rows = order::migrated(query.get().await);
        if !runs_again(&rows, &mut attempt).await {
            return rows;
        }
    }
}

async fn runs_again<T>(done: &laravel::Result<T>, attempt: &mut u32) -> bool {
    let met_another_writer = done
        .as_ref()
        .is_err_and(|error| db::is_unique_violation(error) || ended_the_transaction(error));
    if !met_another_writer || *attempt == ATTEMPTS {
        return false;
    }
    laravel::task::sleep(PAUSE).await;
    *attempt += 1;
    true
}

fn projectors_of(events: &BTreeSet<String>) -> Result<Vec<&'static Projector>, Error> {
    let mut found = Vec::new();
    for projector in projectors()? {
        let Some(event) = events.iter().find(|event| projector.names(event)) else {
            continue;
        };
        if !projector.can_be_cleaned() {
            return Err(Error::NoErase {
                projector: projector.name(),
                event: event.clone(),
            });
        }
        found.push(projector);
    }
    Ok(found)
}

fn of_the_person(tenant: &str, person: &str) -> Condition {
    let of = |column: &str| col(format!("{PERSONAL_VALUES}.{column}"));
    of(COLUMN).eq(tenant) & of("person").eq(person)
}

fn of_the_value() -> Condition {
    let of = |table: &str, column: &str| col(format!("{table}.{column}"));
    of(EVENTS, "id").eq(of(PERSONAL_VALUES, "event_id"))
        & of(EVENTS, COLUMN).eq(of(PERSONAL_VALUES, COLUMN))
}

async fn with_a_value(tenant: &str, person: &str) -> laravel::Result<BTreeSet<String>> {
    let events = db::table(PERSONAL_VALUES)
        .join(EVENTS, of_the_value())
        .select([format!("{EVENTS}.event")])
        .distinct()
        .filter(of_the_person(tenant, person));
    Ok(read::<String>(events).await?.into_iter().collect())
}

async fn has_a_value(tenant: &str, person: &str) -> laravel::Result<bool> {
    let value = db::table(PERSONAL_VALUES)
        .select(["person"])
        .filter(of_the_person(tenant, person))
        .limit(1);
    Ok(!read::<String>(value).await?.is_empty())
}

async fn has_a_row(tenant: &str, person: &str) -> laravel::Result<bool> {
    let row = db::table(PEOPLE)
        .select(["person"])
        .filter(col(COLUMN).eq(tenant) & col("person").eq(person));
    Ok(!read::<String>(row).await?.is_empty())
}

async fn close(tenant: &str, person: &str) -> laravel::Result<()> {
    let of_the_person = || col(COLUMN).eq(tenant) & col("person").eq(person);
    let erased_at: Option<Timestamp> = Some(laravel::now().timestamp());
    if db::table(PEOPLE).filter(of_the_person()).exists().await? {
        db::table(PEOPLE)
            .filter(of_the_person() & col("erased_at").is_null())
            .update(values! { erased_at: erased_at })
            .await?;
    } else {
        db::table(PEOPLE)
            .insert(values! { tenant_id: tenant, person: person, erased_at: erased_at })
            .await?;
    }
    Ok(())
}

async fn redacts(
    redaction: &Redaction,
    tenant: &str,
    person: &str,
    writes: bool,
) -> laravel::Result<bool> {
    let mut found = false;
    let mut after = (String::new(), 0);
    loop {
        let page = page(redaction, tenant, &after).await?;
        let Some((stream, version, ..)) = page.last() else {
            return Ok(found);
        };
        after = (stream.clone(), *version);
        let mut changed = Vec::new();
        for (.., id, payload) in page {
            if redaction.changed(person, id, &payload)?.is_some() {
                changed.push(id);
            }
        }
        found |= !changed.is_empty();
        if writes && !changed.is_empty() {
            committed(tenant, person, Step::Redact(redaction, &changed)).await?;
        }
    }
}

type Page = Vec<(String, i64, Uuid, Value)>;

async fn page(
    redaction: &Redaction,
    tenant: &str,
    (stream, version): &(String, i64),
) -> laravel::Result<Page> {
    let event = redaction.event();
    let aggregate = event.split('.').next().unwrap_or(event);
    let shape = col("shape").eq(redaction.shape());
    let shape = if redaction.shape() == 1 {
        shape | col("shape").is_null()
    } else {
        shape
    };
    let stream = stream.as_str();
    let after = col("stream_id").ge(stream)
        & (col("stream_id").gt(stream)
            | (col("stream_id").eq(stream) & col("version").gt(*version)));
    let page = db::table(EVENTS)
        .select(["stream_id", "version", "id", "payload"])
        .filter(col(COLUMN).eq(tenant) & col("aggregate").eq(aggregate) & after)
        .filter(col("event").eq(event) & shape)
        .order_by("stream_id")
        .order_by("version")
        .limit(PAGE);
    read(page).await
}

async fn redact(
    redaction: &Redaction,
    tenant: &str,
    person: &str,
    events: &[Uuid],
) -> laravel::Result<()> {
    let mut changed = Vec::new();
    for id in events {
        let event = || db::table(EVENTS).filter(col("id").eq(*id) & col(COLUMN).eq(tenant));
        let stored: Option<Value> = event()
            .select(["payload"])
            .lock_for_update()
            .first()
            .await?;
        let Some(stored) = stored else {
            continue;
        };
        if let Some(payload) = redaction.changed(person, *id, &stored)? {
            event().update(values! { payload: payload }).await?;
            changed.push(*id);
        }
    }
    let named: Vec<Uuid> = db::table(PERSONAL_VALUES)
        .filter(of_the_person(tenant, person) & col("event_id").is_in(changed.iter().copied()))
        .pluck("event_id")
        .await?;
    let rows: Vec<_> = changed
        .into_iter()
        .filter(|id| !named.contains(id))
        .map(|id| values! { tenant_id: tenant, person: person, event_id: id, data: NO_VALUES })
        .collect();
    db::table(PERSONAL_VALUES).insert(rows).await?;
    Ok(())
}

type OfAStream = (Uuid, Option<String>, Option<String>, Option<String>);

async fn delete(tenant: &str, person: &str) -> laravel::Result<()> {
    let of = |table: &str, column: &str| format!("{table}.{column}");
    let same = |column: &str| col(of(SNAPSHOTS, column)).eq(col(of(EVENTS, column)));
    let rows: Vec<OfAStream> = db::table(PERSONAL_VALUES)
        .left_join(EVENTS, of_the_value())
        .left_join(
            SNAPSHOTS,
            same(COLUMN) & same("aggregate") & same("stream_id"),
        )
        .select([
            of(PERSONAL_VALUES, "event_id"),
            of(EVENTS, "aggregate"),
            of(EVENTS, "stream_id"),
            of(SNAPSHOTS, "build"),
        ])
        .filter(of_the_person(tenant, person))
        .order_by(of(PERSONAL_VALUES, "event_id"))
        .limit(PAGE)
        .get()
        .await?;
    let events: Vec<Uuid> = rows.iter().map(|(event, ..)| *event).collect();
    let streams: BTreeSet<_> = rows
        .into_iter()
        .filter_map(|(_, aggregate, stream, build)| Some((aggregate?, stream?, build.is_some())))
        .collect();
    for (aggregate, stream, has_a_snapshot) in streams {
        snapshot::write_without_a_state(tenant, &aggregate, &stream, has_a_snapshot).await?;
    }
    db::table(PERSONAL_VALUES)
        .filter(of_the_person(tenant, person) & col("event_id").is_in(events))
        .delete()
        .await?;
    Ok(())
}
