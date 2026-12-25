//! Personal values: what an append takes out of an event, where it lies, what a read puts back, and
//! what an append does with a value of a person who is erased. The tests erase a person with plain
//! SQL: `erased_at`, a commit, and then the delete of the values.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::deployment::{Deployment, driver, signalled, together, waiting_transactions};
use common::{Order, bounded, sourcery, statements};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{LIMITS, position, read, snapshots_after};
use redhaven_sourcery::testing::{project, react};
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, Personal, Recorded, Snapshots, metadata, projector, reactor,
    stream,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.booked")]
struct Booked {
    seats: u64,
    email: Personal<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Contact {
    phone: Personal<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Address {
    street: String,
    number: Option<u16>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "kind")]
enum Guest {
    Known { name: Personal<String> },
    Alone(Personal<String>),
    Nobody,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(untagged)]
enum Either {
    Person { who: Personal<u64> },
    Count(u64),
}

/// A payload with a personal value in each place that `serde` can write one.
#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.detailed")]
struct Detailed {
    title: String,
    #[serde(flatten)]
    contact: Contact,
    #[serde(flatten)]
    whole: Personal<Address>,
    guests: Vec<Guest>,
    names: Vec<Personal<String>>,
    by_seat: BTreeMap<String, Personal<Address>>,
    either: Either,
    nickname: Personal<Option<String>>,
    absent: Option<Personal<String>>,
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "booking.paid")]
struct PaidV1 {
    card: Personal<String>,
    town: String,
}

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.paid", from = PaidV1)]
struct Paid {
    holder: Personal<String>,
    town: Personal<String>,
}

impl From<PaidV1> for Paid {
    fn from(old: PaidV1) -> Self {
        let town = Personal::new(old.card.person(), old.town);
        Self {
            holder: old.card,
            town,
        }
    }
}

/// An event with JSON that the application took from outside.
#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.noted")]
struct Noted {
    json: Value,
    email: Option<Personal<String>>,
}

/// An event whose serializer writes a personal value into a text.
#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.hidden")]
struct Hidden {
    #[serde(with = "as_text")]
    email: Personal<String>,
}

mod as_text {
    use redhaven_sourcery::Personal;
    use serde::de::Error as _;
    use serde::ser::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        email: &Personal<String>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let text = serde_json::to_string(email).map_err(S::Error::custom)?;
        serializer.serialize_str(&text)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Personal<String>, D::Error> {
        let text = String::deserialize(deserializer)?;
        serde_json::from_str(&text).map_err(D::Error::custom)
    }
}

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.nested")]
struct Nested {
    contact: Personal<Contact>,
}

#[derive(EventSet, Clone, Debug, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "a variant of an event set holds the event itself"
)]
enum BookingEvent {
    Booked(Booked),
    Detailed(Detailed),
    Paid(Paid),
    Noted(Noted),
    Hidden(Hidden),
    Nested(Nested),
}

#[derive(Default, Debug)]
struct Booking {
    events: Vec<BookingEvent>,
}

impl Aggregate for Booking {
    const NAME: &'static str = "booking";
    type Event = BookingEvent;

    fn apply(&mut self, event: &BookingEvent) {
        self.events.push(event.clone());
    }
}

const SECRET: &str = "ann@example.com";

fn booked(person: &str, email: &str) -> BookingEvent {
    let email = Personal::new(person, email.to_owned());
    Booked { seats: 2, email }.into()
}

async fn append(id: &str, events: Vec<BookingEvent>) -> laravel::Result<()> {
    let command = |_: &Booking| Ok::<_, laravel::Error>(events.clone());
    stream::<Booking>(id).execute(command).await.map(drop)
}

async fn events(id: &str) -> laravel::Result<Vec<BookingEvent>> {
    Ok(stream::<Booking>(id).state().await?.events)
}

/// The email of each `Booked` of the stream `id`.
async fn emails(id: &str) -> laravel::Result<Vec<Option<String>>> {
    let email = |event| match event {
        BookingEvent::Booked(booked) => booked.email.get().cloned(),
        other => panic!("{other:?}"),
    };
    Ok(events(id).await?.into_iter().map(email).collect())
}

/// The payload and the metadata of each stored event, as the database has them.
async fn stored() -> laravel::Result<Vec<(Value, Value)>> {
    db::table("sourcery_events")
        .select(["payload", "metadata"])
        .order_by("stream_id")
        .order_by("version")
        .get()
        .await
}

/// The person and the values of each row of `sourcery_personal_values`.
async fn kept() -> laravel::Result<Vec<(String, String)>> {
    let mut kept: Vec<(String, String)> = db::table("sourcery_personal_values")
        .select(["person", "data"])
        .get()
        .await?;
    kept.sort();
    Ok(kept)
}

/// Each person, and whether they are erased.
async fn people() -> laravel::Result<Vec<(String, bool)>> {
    let rows: Vec<(String, Option<laravel::time::Timestamp>)> = db::table("sourcery_people")
        .select(["person", "erased_at"])
        .order_by("person")
        .get()
        .await?;
    let people = rows.into_iter();
    Ok(people.map(|(person, at)| (person, at.is_some())).collect())
}

/// Closes the person: an append that locks the row after the commit stores no value of theirs.
async fn close(person: &str) -> laravel::Result<()> {
    let erased_at = laravel::now().timestamp();
    let closed = db::table("sourcery_people")
        .filter(col("tenant_id").eq("") & col("person").eq(person))
        .update(values! { erased_at: erased_at })
        .await?;
    if closed == 0 {
        db::table("sourcery_people")
            .insert(values! { tenant_id: "", person: person, erased_at: erased_at })
            .await?;
    }
    Ok(())
}

async fn delete_values(person: &str) -> laravel::Result<()> {
    db::table("sourcery_personal_values")
        .filter(col("tenant_id").eq("") & col("person").eq(person))
        .delete()
        .await
        .map(drop)
}

async fn erase(person: &str) -> laravel::Result<()> {
    close(person).await?;
    delete_values(person).await
}

fn is_erased(error: &laravel::Error, of: &str) -> bool {
    matches!(error.downcast_ref(), Some(Error::PersonErased { person }) if person == of)
}

fn address(street: &str) -> Address {
    Address {
        street: street.to_owned(),
        number: Some(7),
    }
}

fn detailed() -> Detailed {
    let text = |person: &str, value: &str| Personal::new(person, value.to_owned());
    Detailed {
        title: "a trip".to_owned(),
        contact: Contact {
            phone: text("ann", "secret-1"),
        },
        whole: Personal::new("bob", address("secret-2")),
        guests: vec![
            Guest::Known {
                name: text("ann", "secret-3"),
            },
            Guest::Nobody,
            Guest::Alone(text("cid", "secret-4")),
        ],
        names: vec![text("bob", "secret-5"), text("ann", "secret-6")],
        by_seat: BTreeMap::from([("1a".to_owned(), Personal::new("ann", address("secret-7")))]),
        either: Either::Person {
            who: Personal::new("dee", 424_242),
        },
        nickname: Personal::new("ann", None),
        absent: None,
    }
}

#[laravel::test(app = common::create)]
async fn each_personal_value_lies_outside_the_event_and_comes_back_in_its_place()
-> laravel::Result<()> {
    let sent: Vec<BookingEvent> = vec![detailed().into(), booked("ann", SECRET)];
    append("7", sent.clone()).await?;

    let stored = stored().await?;
    let text = format!("{stored:?}");
    assert!(
        !text.contains("secret") && !text.contains(SECRET) && !text.contains("424242"),
        "{text}"
    );
    assert_eq!(
        stored[1].0,
        json!({ "seats": 2, "email": { "$personal": { "person": "ann", "at": 0 } } })
    );
    assert_eq!(
        stored[0].0["guests"][2],
        json!({ "kind": "Alone", "$personal": { "person": "cid", "at": 0 } })
    );
    let kept = kept().await?;
    let of: Vec<_> = kept.iter().map(|(person, _)| person.as_str()).collect();
    assert_eq!(of, ["ann", "ann", "bob", "cid", "dee"]);
    assert_eq!(kept[4].1, "[424242]");
    assert_eq!(
        people().await?,
        ["ann", "bob", "cid", "dee"].map(|person| (person.to_owned(), false))
    );

    assert_eq!(events("7").await?, sent);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_its_value_an_event_still_reads_in_each_place() -> laravel::Result<()> {
    append("7", vec![detailed().into()]).await?;
    delete_values("ann").await?;

    let events = events("7").await?;
    let [BookingEvent::Detailed(read)] = &events[..] else {
        panic!("{events:?}");
    };
    let sent = detailed();
    assert_eq!(read.contact.phone.get(), None);
    assert_eq!(read.contact.phone.person(), "ann");
    assert_eq!(read.nickname.get(), None);
    assert_eq!(read.by_seat["1a"].get(), None);
    assert_eq!(read.names[1].get(), None);
    assert!(
        matches!(&read.guests[0], Guest::Known { name } if name.get().is_none()),
        "{read:?}"
    );
    assert_eq!(read.names[0], sent.names[0], "bob keeps his values");
    assert_eq!(read.whole, sent.whole);
    assert_eq!(read.guests[2], sent.guests[2]);
    assert_eq!(read.either, sent.either);
    assert_ne!(read.names[1], sent.names[1]);

    append("8", vec![read.clone().into()]).await?;
    let again = self::events("8").await?;
    assert_eq!(again, events, "an event without a value appends again");
    Ok(())
}

#[test]
fn debug_shows_the_person_and_never_the_value() {
    let email = Personal::new(42, SECRET);
    assert_eq!(format!("{email:?}"), r#"Personal { person: "42", .. }"#);
    assert_eq!((email.person(), email.get()), ("42", Some(&SECRET)));
    assert_eq!(
        serde_json::to_value(&email).unwrap(),
        json!({ "$personal": { "person": "42", "value": SECRET } })
    );
    let null = Personal::new(42, None::<String>);
    let json = serde_json::to_value(&null).unwrap();
    assert_eq!(serde_json::from_value::<Personal<_>>(json).unwrap(), null);
    let gone: Personal<Option<String>> =
        serde_json::from_value(json!({ "$personal": { "person": "42" } })).unwrap();
    assert_eq!(gone.get(), None);
    assert_eq!(
        serde_json::to_value(&gone).unwrap(),
        json!({ "$personal": { "person": "42" } })
    );
}

#[laravel::test(app = common::create)]
async fn an_event_of_an_older_shape_gets_its_values_back_before_its_conversion()
-> laravel::Result<()> {
    append("7", vec![booked("ann", SECRET)]).await?;
    db::table("sourcery_events")
        .update(values! {
            event: "booking.paid",
            payload: json!({ "card": { "$personal": { "person": "ann", "at": 0 } }, "town": "Rome" }),
        })
        .await?;

    let paid = Paid {
        holder: Personal::new("ann", SECRET.to_owned()),
        town: Personal::new("ann", "Rome".to_owned()),
    };
    assert_eq!(events("7").await?, [paid.into()]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_person_has_an_id_of_1_to_128_characters_without_an_at_sign() -> laravel::Result<()> {
    let longest = "é".repeat(128);
    for person in ["4", longest.as_str()] {
        append("7", vec![booked(person, SECRET)]).await?;
    }
    assert_eq!(emails("7").await?.len(), 2);

    for person in ["", "ann@example.com", &"é".repeat(129)] {
        let error = append("8", vec![booked(person, SECRET)])
            .await
            .expect_err("the ID is invalid");
        assert!(
            matches!(sourcery(&error), Error::InvalidEvent { event, .. } if *event == "booking.booked"),
            "{error}"
        );
        let text = error.to_string();
        let length = format!("has {} characters", person.chars().count());
        assert!(text.contains(&length), "{text}");
        assert!(text.contains("1 to 128 characters and no `@`"), "{text}");
        assert!(!text.contains("example.com"), "{text}");
    }
    assert_eq!(events("8").await?, []);
    assert_eq!(people().await?.len(), 2);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_value_that_would_stay_in_the_event_is_never_stored() -> laravel::Result<()> {
    let email = Personal::new("ann", SECRET.to_owned());
    let hidden = Hidden {
        email: email.clone(),
    };
    let nested = Nested {
        contact: Personal::new("ann", Contact { phone: email }),
    };
    let from_outside = Noted {
        json: json!([{ "$personal": { "person": "bob", "value": "mine" } }]),
        email: None,
    };
    let of_a_text = "it holds 1 values of a `Personal`, and its JSON has 0 in their places";
    let of_another = "it holds 2 values of a `Personal`, and its JSON has 1 in their places";
    let of_a_json = "it holds 0 values of a `Personal`, and its JSON has 1 in their places";
    for (event, why) in [
        (BookingEvent::from(hidden), of_a_text),
        (nested.into(), of_another),
        (from_outside.into(), of_a_json),
    ] {
        let error = append("7", vec![booked("ann", SECRET), event])
            .await
            .expect_err("the value would stay");
        assert!(
            matches!(sourcery(&error), Error::InvalidEvent { .. }),
            "{error}"
        );
        assert!(error.to_string().contains(why), "{error}");
        assert_eq!(stored().await?, []);
        assert_eq!(kept().await?, []);
        assert_eq!(people().await?, []);
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn json_from_outside_never_reads_a_personal_value() -> laravel::Result<()> {
    let refers = json!({ "$personal": { "person": "ann", "at": 0 } });
    let text = r#"{"$personal":{"person":"ann","at":0,"value":"x"}}"#;
    let person = json!({ "person": "ann", "at": 0, "value": 1 });
    let sent = json!([refers, { "x": refers }, text, { "$personal": 5 }, { "$personal": { "at": 0 } }, person, { "x": person }]);
    let noted = Noted {
        json: sent,
        email: Some(Personal::new("ann", SECRET.to_owned())),
    };
    append("7", vec![noted.clone().into()]).await?;

    let bare = json!({ "$personal": { "person": "ann" } });
    let expected = Noted {
        json: json!([bare, { "x": bare }, text, { "$personal": 5 }, { "$personal": { "at": 0 } }, person, { "x": person }]),
        ..noted
    };
    assert_eq!(events("7").await?, [expected.into()]);

    // A row that another writer wrote with an index that no value has.
    for at in [json!(1), json!(-1), json!("0"), json!(null)] {
        let email = json!({ "$personal": { "person": "ann", "at": at } });
        db::table("sourcery_events")
            .update(values! { payload: json!({ "json": email, "email": null }) })
            .await?;
        let expected = Noted {
            json: bare.clone(),
            email: None,
        };
        assert_eq!(events("7").await?, [expected.into()], "{at}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_value_comes_back_as_the_program_wrote_it() -> laravel::Result<()> {
    let mut deep = json!("deep");
    for _ in 0..126 {
        deep = json!([deep]);
    }
    let json = json!({
        "z": 1.0, "a": u64::MAX, "m": i64::MIN, "e": 1.5e300, "small": 0.1,
        "text": "😀 \u{0} \" \\ ' é e\u{301}", "": null, "deep": [true, {}, []],
    });
    let sent: Vec<Personal<Value>> = [json.clone(), deep.clone()]
        .into_iter()
        .map(|value| Personal::new("ann", value))
        .collect();
    let as_sent = |value: &Personal<Value>| serde_json::to_value(value).unwrap();
    metadata::add("values", &sent);
    append("7", vec![booked("ann", SECRET)]).await?;
    position(LIMITS).await?;

    let read = read(0, 1).await?.remove(0);
    let metadata = read.metadata.expect("metadata");
    let expected: Vec<Value> = sent.iter().map(as_sent).collect();
    assert_eq!(metadata["values"], Value::from(expected));
    assert_eq!(emails("7").await?, [Some(SECRET.to_owned())]);
    Ok(())
}

#[derive(Default)]
struct Deep;

impl Aggregate for Deep {
    const NAME: &'static str = "deep";
    type Event = DeepEvent;

    fn apply(&mut self, _: &DeepEvent) {}
}

#[derive(EventSet)]
enum DeepEvent {
    Dug(Dug),
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "deep.dug")]
struct Dug {
    json: Personal<Value>,
}

#[laravel::test(app = common::create)]
async fn a_value_that_no_read_could_read_is_never_stored() -> laravel::Result<()> {
    let mut deep = json!("deep");
    for _ in 0..127 {
        deep = json!([deep]);
    }
    let dig = |_: &Deep| {
        let json = Personal::new("ann", deep.clone());
        Ok::<_, laravel::Error>(vec![Dug { json }.into()])
    };
    let error = stream::<Deep>("7")
        .execute(dig)
        .await
        .expect_err("too deep");
    assert!(error.to_string().contains("recursion limit"), "{error}");
    assert_eq!(stored().await?, []);
    Ok(())
}

#[derive(EventSet)]
enum Bookings {
    Booked(Booked),
}

type Seen = Vec<(String, Option<String>, Option<String>)>;

static PROJECTED: Mutex<Seen> = Mutex::new(Vec::new());
static REACTED: Mutex<Seen> = Mutex::new(Vec::new());

/// What a handler gets: the stream, the email, and the name in the metadata.
fn seen(
    Bookings::Booked(booked): &Bookings,
    recorded: &Recorded,
) -> (String, Option<String>, Option<String>) {
    let name: Option<Personal<String>> = recorded.metadata("name");
    (
        recorded.stream_id.clone(),
        booked.email.get().cloned(),
        name.and_then(|name| name.get().cloned()),
    )
}

#[projector(name = "bookings")]
async fn bookings(event: Bookings, recorded: &Recorded) -> laravel::Result<()> {
    PROJECTED.lock().unwrap().push(seen(&event, recorded));
    std::future::ready(Ok(())).await
}

#[reactor(name = "booking-mail")]
async fn booking_mail(event: Bookings, recorded: &Recorded) -> laravel::Result<()> {
    REACTED.lock().unwrap().push(seen(&event, recorded));
    std::future::ready(Ok(())).await
}

#[laravel::test(app = common::create)]
async fn a_projector_and_a_reactor_get_the_values_of_the_event_and_of_its_metadata()
-> laravel::Result<()> {
    metadata::add("name", Personal::new("ann", "Ann"));
    append("handled-1", vec![booked("ann", SECRET)]).await?;
    metadata::add("name", Personal::new("bob", "Bob"));
    append("handled-2", vec![booked("ann", "a2"), booked("ann", "a3")]).await?;
    let stored = stored().await?;
    assert_eq!(
        stored[0].1["name"],
        json!({ "$personal": { "person": "ann", "at": 0 } })
    );
    assert_eq!(
        stored[0].0["email"],
        json!({ "$personal": { "person": "ann", "at": 1 } })
    );
    delete_values("bob").await?;

    project().await?;
    react().await?;

    let some = |text: &str| Some(text.to_owned());
    let expected = [
        ("handled-1".to_owned(), some(SECRET), some("Ann")),
        ("handled-2".to_owned(), some("a2"), None),
        ("handled-2".to_owned(), some("a3"), None),
    ];
    for seen in [&PROJECTED, &REACTED] {
        let mut seen = seen.lock().unwrap().clone();
        seen.retain(|(stream, ..)| stream.starts_with("handled"));
        assert_eq!(seen, expected);
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_after_a_position_gives_each_event_the_values_of_its_own() -> laravel::Result<()> {
    for id in ["1", "2", "3"] {
        append(id, vec![booked("ann", id)]).await?;
    }
    position(LIMITS).await?;
    let sent = statements();
    for (after, limit, expected) in [
        (0, 3, vec!["1", "2", "3"]),
        (1, 1, vec!["2"]),
        (3, 9, vec![]),
    ] {
        let read = read(after, limit).await?;
        let values: Vec<_> = read
            .iter()
            .map(|event| {
                event.payload["email"]["$personal"]["value"]
                    .as_str()
                    .unwrap()
            })
            .collect();
        assert_eq!(values, expected);
    }
    let sent = sent.lock().unwrap().clone();
    let of_values = sent
        .iter()
        .filter(|sql| sql.contains("sourcery_personal_values"));
    assert_eq!((sent.len(), of_values.count()), (5, 2), "{sent:?}");
    Ok(())
}

/// What the application of a test reported.
type Reported = Arc<Mutex<Vec<String>>>;

fn reporting() -> (Application, Reported) {
    let reported = Reported::default();
    let kept = Arc::clone(&reported);
    let app = common::configure()
        .refresh_database()
        .with_errors(move |errors, _| {
            errors.report_all(move |error| kept.lock().unwrap().push(format!("{error:#}")));
        })
        .create();
    (app, reported)
}

#[laravel::test]
async fn metadata_takes_no_personal_value_that_an_event_could_not_hold() {
    let (app, reported) = reporting();
    app.scope(async || {
        let email = Personal::new("ann", SECRET.to_owned());
        metadata::add("kept", 1);
        metadata::add("kept", Hidden { email });
        metadata::add("kept", Personal::new(SECRET, 1));
        metadata::add(
            "kept",
            json!({ "$personal": { "person": "ann", "value": 1 } }),
        );
        append("7", vec![booked("ann", SECRET)]).await.unwrap();
        assert_eq!(stored().await.unwrap()[0].1["kept"], json!(1));
        let reported = reported.lock().unwrap().clone();
        assert_eq!(reported.len(), 3, "{reported:?}");
        for (report, why) in reported.iter().zip([
            "it holds 1 values of a `Personal`, and its JSON has 0",
            "1 to 128 characters and no `@`",
            "it holds 0 values of a `Personal`, and its JSON has 1",
        ]) {
            assert!(
                report.starts_with("the metadata `kept` doesn't") && report.contains(why),
                "{report}"
            );
        }
    })
    .await;
}

#[laravel::test(app = common::create)]
async fn an_append_of_a_value_of_an_erased_person_runs_3_times_and_names_the_person()
-> laravel::Result<()> {
    close("ann").await?;
    let runs = AtomicUsize::new(0);
    let command = |_: &Booking| {
        runs.fetch_add(1, Ordering::Relaxed);
        Ok::<_, laravel::Error>(vec![booked("bob", "b"), booked("ann", SECRET)])
    };
    metadata::add("name", Personal::new("ann", "Ann"));
    let error = stream::<Booking>("7")
        .execute(command)
        .await
        .expect_err("ann is erased");
    assert!(is_erased(&error, "ann"), "{error}");
    assert!(error.to_string().starts_with("the person `ann` is erased"));
    assert_eq!(error.status().as_u16(), 409);
    // A test runs in a transaction of its own, so `execute` joins it only with one more.
    let owned = runs.swap(0, Ordering::Relaxed);

    let joined = db::transaction(async |_| {
        let error = stream::<Booking>("7")
            .execute(command)
            .await
            .expect_err("ann is erased");
        assert!(is_erased(&error, "ann"), "{error}");
        append("8", vec![booked("bob", "b")]).await
    })
    .await;
    joined.expect("the transaction is usable after the error");
    assert_eq!((owned, runs.into_inner()), (3, 1));
    assert_eq!(events("7").await?, []);
    assert_eq!(emails("8").await?, [Some("b".to_owned())]);
    let kept = kept().await?;
    assert_eq!(kept, [("bob".to_owned(), r#"["b"]"#.to_owned())]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_event_without_the_value_of_an_erased_person_is_appended_and_its_metadata_loses_theirs()
-> laravel::Result<()> {
    append("7", vec![booked("ann", SECRET)]).await?;
    metadata::add(
        "name",
        vec![Personal::new("ann", "Ann"), Personal::new("bob", "Bob")],
    );
    erase("ann").await?;

    let copy = |booking: &Booking| Ok::<_, laravel::Error>(booking.events.clone());
    stream::<Booking>("7").execute(copy).await?;
    append("8", vec![booked("bob", "b")]).await?;

    assert_eq!(emails("7").await?, [None, None]);
    let stored = stored().await?;
    for (n, at) in [(1, 0), (2, 0)] {
        assert_eq!(
            stored[n].1["name"],
            json!([
                { "$personal": { "person": "ann" } },
                { "$personal": { "person": "bob", "at": at } },
            ])
        );
    }
    let row = |data: &str| ("bob".to_owned(), data.to_owned());
    assert_eq!(kept().await?, [row(r#"["Bob","b"]"#), row(r#"["Bob"]"#)]);
    Ok(())
}

/// The statements that `work` sends, in lower case, without quotes and values.
async fn sent(work: impl AsyncFnOnce() -> laravel::Result<()>) -> laravel::Result<Vec<String>> {
    let sent = statements();
    let start = sent.lock().unwrap().len();
    work().await?;
    let sent = sent.lock().unwrap()[start..].to_vec();
    Ok(sent
        .iter()
        .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
        .collect())
}

/// The tables that `sent` reads and writes, in order, without the signals.
fn tables(sent: &[String]) -> Vec<String> {
    sent.iter()
        .filter(|sql| sql.contains("sourcery_") && !sql.contains("sourcery_signals"))
        .map(|sql| {
            let verb = sql.split(' ').next().unwrap();
            let of = ["personal_values", "people", "events", "unpositioned"];
            let of = of
                .iter()
                .find(|table| sql.contains(&format!("sourcery_{table}")))
                .unwrap_or(&"other");
            let lock = [" for share", " lock in share mode"];
            let lock = lock.iter().any(|lock| sql.ends_with(lock));
            let lock = if lock { " locked" } else { "" };
            format!("{verb} {of}{lock}")
        })
        .collect()
}

#[laravel::test(app = common::create)]
async fn a_program_without_a_personal_value_sends_no_statement_for_them() -> laravel::Result<()> {
    let sent = sent(async || {
        stream::<Order>("7").execute(|order| order.place(1)).await?;
        stream::<Order>("7").state().await?;
        position(LIMITS).await?;
        read(0, 9).await.map(drop)
    })
    .await?;
    assert_eq!(
        tables(&sent)[..4],
        [
            "select events",
            "insert events",
            "insert unpositioned",
            "select events"
        ]
    );
    assert!(
        !sent.iter().any(|sql| sql.contains("sourcery_pe")),
        "{sent:?}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_append_locks_each_person_that_it_knows_and_inserts_the_others_in_order()
-> laravel::Result<()> {
    let append = async |people: &[&str]| {
        let events = people.iter().map(|person| booked(person, "x")).collect();
        sent(async || self::append("7", events).await).await
    };
    assert_eq!(
        tables(&append(&["bob"]).await?),
        [
            "select events",
            "select people",
            "insert people",
            "insert events",
            "insert personal_values",
            "insert unpositioned"
        ]
    );
    let lock = match driver() {
        Driver::Sqlite => "select people",
        _ => "select people locked",
    };
    assert_eq!(
        tables(&append(&["bob", "ann", "bob"]).await?),
        [
            "select events",
            "select personal_values",
            "select people",
            "insert people",
            lock,
            "insert events",
            "insert personal_values",
            "insert unpositioned"
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn each_statement_for_the_personal_values_names_the_tenant_and_reads_no_more_than_it_needs()
-> laravel::Result<()> {
    append("7", vec![booked("ann", SECRET)]).await?;
    position(LIMITS).await?;
    let sent = sent(async || {
        append("7", vec![booked("ann", "a"), booked("bob", "b")]).await?;
        read(0, 1).await.map(drop)
    })
    .await?;

    let mut sent: Vec<String> = sent
        .into_iter()
        .filter(|sql| sql.contains("sourcery_pe") && sql.starts_with("select"))
        .map(|sql| {
            sql.replace(" for share", "")
                .replace(" lock in share mode", "")
        })
        .collect();
    if driver() == Driver::Postgres {
        for sql in &mut sent {
            for n in 1..9 {
                *sql = sql.replace(&format!("${n}"), "?");
            }
        }
    }
    let joined = |table: &str, place: &str, id: &str| {
        format!(
            "select {table}.{place}, sourcery_personal_values.person, sourcery_personal_values.data \
             from {table} inner join sourcery_personal_values \
             on sourcery_personal_values.tenant_id = {table}.tenant_id \
             and sourcery_personal_values.event_id = {table}.{id} where {table}.tenant_id = ?"
        )
    };
    let of_the_stream = joined("sourcery_events", "version", "id");
    let of_the_order = joined("sourcery_positions", "position", "event_id");
    assert_eq!(
        sent,
        [
            format!(
                "{of_the_stream} and sourcery_events.aggregate = ? and \
                 sourcery_events.stream_id = ? and sourcery_events.version > ?"
            ),
            "select person from sourcery_people where tenant_id = ? and person in (?, ?)"
                .to_owned(),
            "select erased_at from sourcery_people where tenant_id = ? and person = ? limit 1"
                .to_owned(),
            format!(
                "{of_the_order} and sourcery_positions.position > ? and \
                 sourcery_positions.position <= ?"
            ),
        ]
    );
    Ok(())
}

/// The last email of a `Booking`, with a snapshot after each event.
#[derive(Default, Serialize, Deserialize, PartialEq)]
struct LastEmail(Option<Personal<String>>);

impl Aggregate for LastEmail {
    const NAME: &'static str = "booking";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = BookingEvent;

    fn apply(&mut self, event: &BookingEvent) {
        if let BookingEvent::Booked(booked) = event {
            self.0 = Some(booked.email.clone());
        }
    }
}

#[laravel::test(app = common::create)]
async fn a_load_reads_the_snapshot_then_the_events_after_it_then_their_values()
-> laravel::Result<()> {
    let last = async || stream::<LastEmail>("7").state().await;
    let append = async |email: &str| {
        let command = |_: &LastEmail| Ok::<_, laravel::Error>(vec![booked("ann", email)]);
        stream::<LastEmail>("7").execute(command).await.map(drop)
    };
    append("first").await?;
    last().await?;
    append("second").await?;

    let mut state = None;
    let mut sent = sent(async || {
        state = last().await?.0;
        Ok(())
    })
    .await?;
    sent.retain(|sql| sql.starts_with("select"));
    let from = |table: &str| format!(" from {table} ");
    let first = ["sourcery_snapshots", "sourcery_events", "sourcery_events"];
    for (sql, table) in sent.iter().zip(first) {
        assert!(sql.contains(&from(table)), "{table}: {sent:?}");
    }
    assert!(!sent[1].contains("sourcery_personal_values"), "{sent:?}");
    assert!(sent[2].contains("sourcery_personal_values"), "{sent:?}");
    assert_eq!(state, Some(Personal::new("ann", "second".to_owned())));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_rollback_leaves_no_value_and_no_person() -> laravel::Result<()> {
    let rolled_back: laravel::Result<()> = db::transaction(async |_| {
        append("7", vec![booked("ann", SECRET)]).await?;
        assert_eq!(kept().await?.len(), 1);
        assert_eq!(emails("7").await?, [Some(SECRET.to_owned())]);
        Err(laravel::Error::msg("roll back"))
    })
    .await;
    assert!(rolled_back.is_err());
    assert_eq!(kept().await?, []);
    assert_eq!(people().await?, []);
    Ok(())
}

/// Runs `test` on a database of its own, whose sessions start with `level`.
async fn deployed(
    name: &'static str,
    level: Option<&'static str>,
    test: impl AsyncFnOnce(Application) -> laravel::Result<()>,
) {
    let deployment = Deployment::new(name);
    let create = || {
        let app = deployment.configure().with_config(move |config, _| {
            let app = config.database.connections.get_mut("app").unwrap();
            for statement in level.into_iter().flat_map(|level| level.split(';')) {
                *app = app.clone().initialize(statement);
            }
        });
        app.create()
    };
    let other = create();
    deployment
        .run(create(), async || {
            bounded("the test", "an append or a read never ends", test(other)).await
        })
        .await;
}

#[laravel::test]
async fn without_the_tables_only_an_event_with_a_personal_value_names_the_migration() {
    deployed("personal_missing", None, async |_| {
        append("7", vec![booked("ann", SECRET)]).await?;
        position(LIMITS).await?;
        let connection = db::default_connection()?;
        let schema = || connection.schema();
        schema().drop("sourcery_personal_values").await?;
        let not_migrated = |error: laravel::Error| {
            assert!(matches!(sourcery(&error), Error::NotMigrated), "{error}");
            let migration = "`redhaven_sourcery::add_personal_values!();`";
            assert!(error.to_string().contains(migration), "{error}");
        };
        not_migrated(events("7").await.expect_err("a stream's read"));
        not_migrated(read(0, 1).await.expect_err("an ordered read"));
        let insert = append("8", vec![booked("ann", SECRET)]).await;
        not_migrated(insert.expect_err("the insert of the values"));
        schema().drop("sourcery_people").await?;
        let lock = append("8", vec![booked("ann", SECRET)]).await;
        not_migrated(lock.expect_err("the lock of the people"));

        stream::<Order>("7").execute(|order| order.place(1)).await?;
        assert_eq!(stream::<Order>("7").state().await?.total, 1);
        position(LIMITS).await?;
        assert_eq!(read(1, 9).await?.len(), 1);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_second_new_person_waits_for_no_open_append() {
    deployed("personal_gap", None, async |_| {
        if driver() == Driver::Sqlite {
            // One transaction writes at a time.
            return Ok(());
        }
        let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut first = laravel::task::spawn({
            let (open, release) = (Arc::clone(&open), Arc::clone(&release));
            async move {
                db::transaction(async |_| {
                    append("1", vec![booked("ann", "a")]).await?;
                    open.notify_one();
                    release.notified().await;
                    append("2", vec![booked("bob", "b")]).await
                })
                .await
            }
        });
        signalled(&open, &mut first).await;
        append("3", vec![booked("cid", "c")]).await?;
        append("4", vec![booked("cid", "d")]).await?;
        release.notify_one();
        first.await??;
        assert_eq!(people().await?.len(), 3);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_append_of_a_known_person_waits_for_no_open_append_of_theirs() {
    deployed("personal_shared", None, async |other| {
        if driver() == Driver::Sqlite {
            return Ok(());
        }
        append("0", vec![booked("ann", "0"), booked("bob", "0")]).await?;
        db::transaction(async |_| {
            append("1", vec![booked("ann", "a"), booked("bob", "b")]).await?;
            on_another_thread(&other, async || {
                append("2", vec![booked("bob", "b"), booked("ann", "a")]).await
            })
        })
        .await?;
        assert_eq!(kept().await?.len(), 6);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn appends_of_new_people_at_the_same_moment_store_each_value_once() {
    deployed("personal_together", None, async |_| {
        let mut appended = 0;
        for round in 0..8 {
            let work = (0..6).map(|n| async move {
                let (a, b) = (format!("{round}-a"), format!("{round}-b"));
                let mut events = vec![booked(&a, "x"), booked(&b, "y")];
                if n % 2 == 0 {
                    events.reverse();
                }
                append(&format!("{round}-{n}"), events).await
            });
            for done in together(work).await {
                match done {
                    Ok(()) => appended += 1,
                    Err(error) => {
                        let conflict = matches!(sourcery(&error), Error::Conflict { .. });
                        assert!(conflict, "{error}");
                    }
                }
            }
        }
        assert!(appended >= 8, "{appended}");
        assert_eq!(people().await?.len(), 16);
        assert_eq!(kept().await?.len(), appended * 2);
        assert_eq!(stored().await?.len(), appended * 2);
        Ok(())
    })
    .await;
}

/// Each isolation level of the server of the tests, with the name of a database for `test`.
fn levels() -> Vec<(&'static str, &'static str)> {
    const MYSQL: [(&str, &str); 3] = [
        (
            "rc",
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ),
        ("sr", "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ];
    const MARIADB: [(&str, &str); 4] = [
        (
            "rc",
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;SET SESSION innodb_snapshot_isolation = OFF",
        ),
        (
            "si",
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;SET SESSION innodb_snapshot_isolation = ON",
        ),
        ("sr", "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ];
    const POSTGRES: [(&str, &str); 3] = [
        (
            "rc",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
        ),
        (
            "rr",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ),
        (
            "sr",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ),
    ];
    match std::env::var("SOURCERY_TEST_DATABASE") {
        Ok(url) if url.starts_with("mariadb:") => MARIADB.to_vec(),
        Ok(url) if url.starts_with("mysql:") => MYSQL.to_vec(),
        Ok(_) => POSTGRES.to_vec(),
        // SQLite has one writer, so no close runs beside an append.
        Err(_) => Vec::new(),
    }
}

/// Whether `error` says that the work must run again from the start of its transaction.
fn runs_again(error: &laravel::Error) -> bool {
    let conflict = matches!(error.downcast_ref(), Some(Error::Conflict { .. }));
    let server = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error);
    conflict
        || server.is_some_and(|server| {
            let kinds = [ErrorKind::SerializationFailure, ErrorKind::Deadlock];
            kinds.contains(&server.kind) || server.to_string().contains("1020")
        })
}

/// Waits until a transaction waits for a lock, or until `ended`: MariaDB's snapshot isolation ends
/// a transaction with an error where the other levels wait. The report that `waiting_transactions`
/// reads leaves out, on MySQL, a transaction that wrote nothing yet, such as an append at the lock
/// of its person.
async fn until_a_lock_waits_or(ended: impl Fn() -> bool) -> laravel::Result<()> {
    let of_mysql = "SELECT COUNT(*) FROM performance_schema.data_locks \
                    WHERE object_schema = DATABASE() AND lock_status = 'WAITING'";
    for _ in 0..100_000 {
        let waiting = if driver() == Driver::MySql {
            let waiting = db::default_connection()?.query(of_mysql);
            waiting.scalar::<i64>().await? > Some(0)
        } else {
            waiting_transactions().await? > 0
        };
        if waiting || ended() {
            return Ok(());
        }
    }
    panic!("no transaction waited for a lock, and none ended");
}

#[laravel::test]
async fn a_close_waits_for_an_open_append_and_the_delete_after_it_leaves_no_value() {
    for (name, level) in levels() {
        deployed("personal_close_after", Some(level), async |_| {
            append("0", vec![booked("ann", "0")]).await?;
            for (stream, person) in [("1", "ann"), ("2", "new")] {
                let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let mut writer = laravel::task::spawn({
                    let (open, release) = (Arc::clone(&open), Arc::clone(&release));
                    async move {
                        db::transaction(async |_| {
                            append(stream, vec![booked(person, SECRET)]).await?;
                            open.notify_one();
                            release.notified().await;
                            Ok(())
                        })
                        .await
                    }
                });
                signalled(&open, &mut writer).await;
                let failed = Arc::new(AtomicUsize::new(0));
                let closer = laravel::task::spawn({
                    let failed = Arc::clone(&failed);
                    async move {
                        while let Err(error) = close(person).await {
                            let expected = db::is_unique_violation(&error) || runs_again(&error);
                            assert!(expected, "{error}");
                            failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
                until_a_lock_waits_or(|| failed.load(Ordering::Relaxed) > 0).await?;
                assert!(!closer.is_finished(), "{name}: the append is open");
                release.notify_one();
                writer.await??;
                closer.await?;
                assert_eq!(
                    emails(stream).await?.len(),
                    1,
                    "{name}: the append is there"
                );
                delete_values(person).await?;
                assert_eq!(emails(stream).await?, [None], "{name}");
                let error = append(stream, vec![booked(person, SECRET)])
                    .await
                    .expect_err("the person is erased");
                assert!(is_erased(&error, person), "{name}: {error}");
            }
            assert_eq!(kept().await?, []);
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn an_append_that_meets_the_open_close_of_its_person_stores_no_value() {
    for (name, level) in levels() {
        deployed("personal_close_before", Some(level), async |_| {
            append("0", vec![booked("ann", "0")]).await?;
            for person in ["ann", "new"] {
                let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let mut closer = laravel::task::spawn({
                    let (open, release) = (Arc::clone(&open), Arc::clone(&release));
                    async move {
                        db::transaction(async |_| {
                            close(person).await?;
                            open.notify_one();
                            release.notified().await;
                            Ok(())
                        })
                        .await
                    }
                });
                signalled(&open, &mut closer).await;
                let writer = laravel::task::spawn(append("1", vec![booked(person, SECRET)]));
                until_a_lock_waits_or(|| writer.is_finished()).await?;
                let gave_up = writer.is_finished();
                release.notify_one();
                let error = writer.await?.expect_err("the person is closed");
                closer.await??;
                assert!(
                    is_erased(&error, person) || (gave_up && runs_again(&error)),
                    "{name}: {error}"
                );
                assert_eq!(events("1").await?, [], "{name}");
            }
            delete_values("ann").await?;
            assert_eq!(kept().await?, [], "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn an_append_in_a_transaction_that_began_before_the_erasure_stores_no_value() {
    let people = ["ann", "new"];
    let each = levels().into_iter();
    for ((name, level), person) in each.flat_map(|level| people.map(|person| (level, person))) {
        deployed("personal_close_between", Some(level), async |other| {
            append("0", vec![booked("ann", "0")]).await?;
            // A read at SERIALIZABLE locks its rows on MySQL and MariaDB, so read another stream.
            let locks = name == "sr" && driver() != Driver::Postgres;
            let read = if locks { "9" } else { "0" };
            let done = db::transaction(async |_| {
                events(read).await?;
                on_another_thread(&other, async move || erase(person).await)?;
                append("1", vec![booked(person, SECRET)]).await
            })
            .await;
            let error = done.expect_err("the person is erased");
            assert!(
                is_erased(&error, person) || (name != "rc" && runs_again(&error)),
                "{name}: {error:?}"
            );
            assert_eq!(events("1").await?, [], "{name}");
            delete_values("ann").await?;
            assert_eq!(kept().await?, [], "{name}");
            Ok(())
        })
        .await;
    }
}

/// Runs `work` in `app`, on a thread of its own with a runtime of its own, and waits for it. A
/// command calls it, which can't wait for a task. The wait blocks the caller's runtime, so the
/// thread has the bound.
fn on_another_thread(
    app: &Application,
    work: impl AsyncFnOnce() -> laravel::Result<()> + Send + 'static,
) -> laravel::Result<()> {
    let app = app.clone();
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(app.scope(async || {
                let cause = "it waits for a lock of the work that waits for this thread";
                bounded("the work of the thread", cause, work()).await
            }))
    })
    .join()
    .expect("the thread ends")
}

#[laravel::test]
async fn a_command_that_copied_a_value_before_its_erasure_runs_again_without_it() {
    for (name, level) in levels() {
        if name == "sr" {
            // The read of the append locks the rows that the erasure deletes.
            continue;
        }
        deployed("personal_copied", Some(level), async |other| {
            append("7", vec![booked("ann", SECRET)]).await?;
            let runs = AtomicUsize::new(0);
            let copy = |booking: &Booking| {
                if runs.fetch_add(1, Ordering::Relaxed) == 0 {
                    on_another_thread(&other, async || erase("ann").await)?;
                }
                Ok::<_, laravel::Error>(booking.events.clone())
            };
            stream::<Booking>("7").execute(copy).await?;
            assert_eq!(runs.into_inner(), 2, "{name}");
            assert_eq!(emails("7").await?, [None, None], "{name}");
            assert_eq!(kept().await?, [], "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn no_value_of_an_erased_person_is_left_after_appends_at_the_same_moment() {
    let levels = levels();
    let levels = if levels.is_empty() {
        vec![("sqlite", "SELECT 1")]
    } else {
        levels
    };
    for (name, level) in levels {
        deployed("personal_race", Some(level), async |_| {
            for round in 0..6 {
                let person = format!("p{round}");
                if round % 2 == 0 {
                    append(&format!("{round}-first"), vec![booked(&person, "x")]).await?;
                }
                let work = (0..8).map(|n| {
                    let person = person.clone();
                    async move {
                        if n != 4 {
                            let events = vec![booked(&person, "x")];
                            return append(&format!("{round}-{n}"), events).await.err();
                        }
                        for _ in 0..1_000 {
                            if close(&person).await.is_ok() {
                                return delete_values(&person).await.err();
                            }
                        }
                        panic!("the close never commits");
                    }
                });
                for error in together(work).await.into_iter().flatten() {
                    assert!(
                        is_erased(&error, &person) || runs_again(&error),
                        "{name}: {error}"
                    );
                }
                assert_eq!(kept().await?, [], "{name}");
                assert_eq!(people().await?.len(), round + 1);
            }
            Ok(())
        })
        .await;
    }
}

#[laravel::test(app = common::create)]
async fn each_tenant_has_people_and_values_of_its_own() -> laravel::Result<()> {
    use redhaven_tenant_contract::{Current, Id, enter};
    let of = |tenant: &'static str| Current::Tenant(Id::from(tenant));
    enter(of("acme"), append("7", vec![booked("ann", "a")])).await?;
    enter(of("globex"), append("7", vec![booked("ann", "g")])).await?;
    db::table("sourcery_people")
        .filter(col("tenant_id").eq("acme"))
        .update(values! { erased_at: laravel::now().timestamp() })
        .await?;
    enter(of("globex"), append("7", vec![booked("ann", "g2")])).await?;
    let error = enter(of("acme"), append("7", vec![booked("ann", "a2")])).await;
    assert!(is_erased(&error.expect_err("erased in acme"), "ann"));
    // Rows of another tenant that name an event of globex, as a writer other than Sourcery leaves.
    db::table("sourcery_personal_values")
        .filter(col("tenant_id").eq("globex") & col("data").eq(r#"["g2"]"#))
        .update(values! { tenant_id: "acme" })
        .await?;
    assert_eq!(
        enter(of("acme"), emails("7")).await?,
        [Some("a".to_owned())]
    );
    let found = enter(of("globex"), emails("7")).await?;
    assert_eq!(found, [Some("g".to_owned()), None]);
    Ok(())
}
