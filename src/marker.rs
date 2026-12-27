use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Debug, Display};

use laravel::db::{self, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde::ser::{Error as _, SerializeStruct};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::error::Error;
use crate::tenant::{COLUMN, PEOPLE, PERSONAL_VALUES};

const MARKER: &str = "$personal";
const PERSON: &str = "person";
const VALUE: &str = "value";
const AT: &str = "at";
const LONGEST_PERSON: usize = 128;

thread_local! {
    static SERIALIZED: Cell<usize> = const { Cell::new(0) };
}

/// A value that belongs to a person: a field of an event, or a value of
/// [`metadata::add`](crate::metadata::add).
///
/// Sourcery keeps the value outside the event, in the table `sourcery_personal_values`. The event
/// holds the person's ID. When the value is gone from the table, the event reads as before, and
/// [`get`](Self::get) gives `None`.
///
/// It can be anywhere in the event: in a struct, a `Vec`, a map, an enum, or a flattened field. It
/// can't be inside another `Personal`, or inside a text of JSON. Such an event isn't appended:
/// [`Error::InvalidEvent`].
///
/// Its `Debug` shows the person, and never the value. Its `Serialize` writes the value, as
/// `{"$personal":{"person":"42","value":"ann@example.com"}}`. So what you serialize yourself, such
/// as a response or a job, holds the value.
#[derive(Clone, PartialEq, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
pub struct Personal<T> {
    #[serde(rename = "$personal")]
    marker: Marker<T>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Marker<T> {
    person: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    value: Option<T>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    value: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(value).map(Some)
}

impl<T> Personal<T> {
    /// The value `value` of the person whose ID is `person`.
    ///
    /// The ID is the text of `person`'s `Display`, such as the key of the person's row in your
    /// table. It has 1 to 128 characters, and no `@`: it stays in the events for ever, so it is
    /// never an email address or a name. An append of another ID fails with
    /// [`Error::InvalidEvent`].
    #[must_use]
    pub fn new(person: impl Display, value: T) -> Self {
        Self {
            marker: Marker {
                person: person.to_string(),
                value: Some(value),
            },
        }
    }

    /// The place of a value of the person whose ID is `person`, without the value:
    /// [`get`](Self::get) gives `None`.
    ///
    /// The `From` of an older event gives it when the `redact` of that event blanked the value. A
    /// test gives it to an aggregate, to show what the aggregate does after an erasure. An event
    /// with it holds no value, so it is appended for an erased person too.
    ///
    /// The ID has the rules of [`new`](Self::new).
    ///
    /// ```
    /// use redhaven_sourcery::Personal;
    ///
    /// let email: Personal<String> = Personal::erased(42);
    /// assert_eq!((email.person(), email.get()), ("42", None));
    /// ```
    #[must_use]
    pub fn erased(person: impl Display) -> Self {
        Self {
            marker: Marker {
                person: person.to_string(),
                value: None,
            },
        }
    }

    /// The value. `None` when it was erased.
    #[must_use]
    pub const fn get(&self) -> Option<&T> {
        self.marker.value.as_ref()
    }

    /// The ID of the person. It is there after an erasure too.
    #[must_use]
    pub fn person(&self) -> &str {
        &self.marker.person
    }
}

impl<T> Debug for Personal<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Personal")
            .field(PERSON, &self.marker.person)
            .finish_non_exhaustive()
    }
}

impl<T: Serialize> Serialize for Personal<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(length) = invalid_length(&self.marker.person) {
            return Err(S::Error::custom(format!(
                "the ID of a person in a `Personal` has {length} characters, or an `@`, and it \
                 has 1 to 128 characters and no `@`, because it stays in the events for ever; \
                 name the person by an ID of your own, such as the key of the person's row"
            )));
        }
        if self.marker.value.is_some() {
            SERIALIZED.set(SERIALIZED.get() + 1);
        }
        let mut fields = serializer.serialize_struct("Personal", 1)?;
        fields.serialize_field(MARKER, &self.marker)?;
        fields.end()
    }
}

pub(crate) fn invalid_length(person: &str) -> Option<usize> {
    let length = person.chars().count();
    let valid = (1..=LONGEST_PERSON).contains(&length) && !person.contains('@');
    (!valid).then_some(length)
}

pub(crate) type Values = BTreeMap<String, Vec<Value>>;

fn each_marker(json: &mut Value, visit: &mut impl FnMut(&mut Map<String, Value>)) {
    match json {
        Value::Array(items) => {
            for item in items {
                each_marker(item, visit);
            }
        }
        Value::Object(fields) => {
            for (key, field) in fields {
                match field {
                    Value::Object(marker) if key == MARKER && person_of(marker).is_some() => {
                        visit(marker);
                    }
                    field => each_marker(field, visit),
                }
            }
        }
        _ => {}
    }
}

fn person_of(marker: &Map<String, Value>) -> Option<&str> {
    marker.get(PERSON)?.as_str()
}

pub(crate) fn json(
    write: impl FnOnce() -> Result<Value, serde_json::Error>,
) -> Result<Value, serde_json::Error> {
    let before = SERIALIZED.get();
    let mut json = write()?;
    let serialized = SERIALIZED.get() - before;
    let mut found = 0;
    let mut unreadable = None;
    each_marker(&mut json, &mut |marker| {
        if let Some(value) = marker.get(VALUE) {
            found += 1;
            let read = serde_json::from_str::<Value>(&format!("[{value}]"));
            unreadable = unreadable.take().or(read.err());
        }
    });
    if found != serialized {
        return Err(serde_json::Error::custom(format!(
            "it holds {serialized} values of a `Personal`, and its JSON has {found} in their \
             places, so a value could stay in the events for ever; keep each `Personal` out of a \
             text and out of another `Personal`, and keep an object with the key `{MARKER}` out of \
             the other values"
        )));
    }
    unreadable.map_or(Ok(json), Err)
}

pub(crate) fn take_out(json: &mut Value, values: &mut Values) {
    each_marker(json, &mut |marker| {
        marker.remove(AT);
        let value = marker.remove(VALUE);
        if let Some((person, value)) = person_of(marker).zip(value) {
            let list = values.entry(person.to_owned()).or_default();
            marker.insert(AT.to_owned(), list.len().into());
            list.push(value);
        }
    });
}

pub(crate) fn without_values(json: &Value) -> Value {
    let mut json = json.clone();
    each_marker(&mut json, &mut |marker| {
        marker.remove(VALUE);
    });
    json
}

pub(crate) async fn admit(
    tenant: &str,
    metadata: &mut Value,
    of_metadata: &Values,
    of_events: &mut [Values],
) -> laravel::Result<()> {
    let people: BTreeSet<String> = of_events.iter().flat_map(BTreeMap::keys).cloned().collect();
    if people.is_empty() {
        return Ok(());
    }
    for person in lock(tenant, &people).await? {
        let dropped = of_metadata.get(&person).map_or(0, Vec::len);
        for values in &mut *of_events {
            if values.remove(&person).map_or(0, |list| list.len()) > dropped {
                return Err(Error::PersonErased { person }.into());
            }
        }
        each_marker(metadata, &mut |marker| {
            if person_of(marker) == Some(&person) {
                marker.remove(AT);
            }
        });
    }
    Ok(())
}

async fn lock(tenant: &str, people: &BTreeSet<String>) -> laravel::Result<Vec<String>> {
    let known: Vec<String> = db::table(PEOPLE)
        .filter(col(COLUMN).eq(tenant) & col("person").is_in(people.iter().map(String::as_str)))
        .pluck("person")
        .await?;
    let mut erased = Vec::new();
    for person in people {
        let row: Option<(Option<Timestamp>,)> = if known.contains(person) {
            db::table(PEOPLE)
                .select(["erased_at"])
                .filter(col(COLUMN).eq(tenant) & col("person").eq(person.as_str()))
                .shared_lock()
                .first()
                .await?
        } else {
            None
        };
        match row {
            Some((Some(_),)) => erased.push(person.clone()),
            Some((None,)) => {}
            None => {
                let person = values! { tenant_id: tenant, person: person.as_str() };
                db::table(PEOPLE).insert(person).await?;
            }
        }
    }
    Ok(erased)
}

pub(crate) async fn add(
    tenant: &str,
    events: impl IntoIterator<Item = (Uuid, Values)>,
) -> laravel::Result<()> {
    let mut rows = Vec::new();
    for (event, values) in events {
        for (person, list) in values {
            rows.push(values! {
                tenant_id: tenant,
                person: person,
                event_id: event,
                data: Value::from(list).to_string(),
            });
        }
    }
    db::table(PERSONAL_VALUES).insert(rows).await?;
    Ok(())
}

pub(crate) async fn put_back(
    mut json: Vec<(i64, &mut Value)>,
    events: db::Builder,
    [table, place, id]: [&str; 3],
) -> laravel::Result<()> {
    let mut refers = false;
    for (_, json) in &mut json {
        each_marker(json, &mut |marker| refers |= marker.contains_key(AT));
    }
    if !refers {
        return Ok(());
    }
    let of = |column: &str| format!("{PERSONAL_VALUES}.{column}");
    let rows: Vec<(i64, String, String)> = events
        .join(
            PERSONAL_VALUES,
            col(of(COLUMN)).eq(col(format!("{table}.{COLUMN}")))
                & col(of("event_id")).eq(col(format!("{table}.{id}"))),
        )
        .left_join(
            PEOPLE,
            col(format!("{PEOPLE}.{COLUMN}")).eq(col(of(COLUMN)))
                & col(format!("{PEOPLE}.{PERSON}")).eq(col(of(PERSON))),
        )
        .filter(col(format!("{PEOPLE}.erased_at")).is_null())
        .select([format!("{table}.{place}"), of(PERSON), of("data")])
        .use_write_connection()
        .get()
        .await?;
    let mut values: HashMap<i64, Values> = HashMap::new();
    for (event, person, data) in rows {
        let list = serde_json::from_str(&data)?;
        values.entry(event).or_default().insert(person, list);
    }
    let none = Values::new();
    for (event, json) in json {
        put_in(json, values.get(&event).unwrap_or(&none));
    }
    Ok(())
}

pub(crate) fn put_in(json: &mut Value, values: &Values) {
    each_marker(json, &mut |marker| {
        let at = marker
            .remove(AT)
            .and_then(|at| at.as_u64()?.try_into().ok());
        let list = person_of(marker).and_then(|person| values.get(person));
        let value = list.zip(at).and_then(|(list, at): (_, usize)| list.get(at));
        if let Some(value) = value {
            marker.insert(VALUE.to_owned(), value.clone());
        }
    });
}
