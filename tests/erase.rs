//! The erasure of a person: what it takes from each table, how it ends after a stop at any
//! statement, and what runs beside it. Each value of a person has the text `secret-<person>-`, and
//! `found` looks for it in each column of each table. Each test has a database of its own. The
//! tests of the delete of a tenant are in `with-tenantry/tests/writers.rs`.

mod common;

mod queue_tables {
    laravel::queue::tables!();
}

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use common::deployment::{
    Deployment, driver, levels, on_another_thread, signalled, together, until_a_lock_waits_or,
};
use common::scoped::{position, replay, restart, run, scope};
use common::{bounded, sourcery};
use laravel::db::{self, DatabaseError, Driver, Values, col, values};
use laravel::foundation::Application;
use laravel::testing::MakesConsoleRequests;
use laravel::time::Timestamp;
use redhaven_sourcery::__private::{Ended, LIMITS, React, snapshots_after};
use redhaven_sourcery::testing::given;
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, Personal, Recorded, Snapshots, metadata, personal,
    projector, reactor, stream,
};
use redhaven_tenant_contract::enter;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.booked")]
struct Booked {
    email: Personal<String>,
}

/// The first shape of `Noted`, whose name lies in the event.
#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.noted", redact = redact_noted)]
struct NotedV1 {
    person: String,
    name: String,
}

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "booking.noted", from = NotedV1)]
struct Noted {
    name: Personal<String>,
}

impl From<NotedV1> for Noted {
    fn from(old: NotedV1) -> Self {
        Self {
            name: if old.name.is_empty() {
                Personal::erased(old.person)
            } else {
                Personal::new(old.person, old.name)
            },
        }
    }
}

fn redact_noted(person: &str, payload: &mut Value) {
    if payload["person"] == person {
        payload["name"] = "".into();
    }
}

/// An event with a plain text, whose `redact` breaks a text with `broken`.
#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.remarked", redact = redact_text)]
struct Remarked {
    text: String,
}

/// An event with a plain text that the projector `kept` handles.
#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.grumbled", redact = redact_text)]
struct Grumbled {
    text: String,
}

fn redact_text(person: &str, payload: &mut Value) {
    let text = payload["text"].as_str().unwrap();
    if text.contains(&format!("secret-{person}-")) {
        let broken = text.contains("broken");
        let blank = text.replace(&secret(person), "");
        payload["text"] = if broken { json!(5) } else { json!(blank) };
    }
}

/// The first shape of `Named`. Each shape has a plain text and a `redact` of its own, which writes
/// the number of the shape.
#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.named", redact = redact_named_v1)]
struct NamedV1 {
    text: String,
}

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.named", from = NamedV1, redact = redact_named)]
struct Named {
    text: String,
}

impl From<NamedV1> for Named {
    fn from(old: NamedV1) -> Self {
        Self { text: old.text }
    }
}

fn redact_named_v1(person: &str, payload: &mut Value) {
    if payload["text"] == secret(person) {
        payload["text"] = "shape 1".into();
    }
}

fn redact_named(person: &str, payload: &mut Value) {
    if payload["text"] == secret(person) {
        payload["text"] = "shape 2".into();
    }
}

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.kept")]
struct Kept {
    name: Personal<String>,
}

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "booking.counted")]
struct Counted {
    seats: u64,
}

#[derive(EventSet, Clone, Debug)]
enum BookingEvent {
    Booked(Booked),
    Noted(Noted),
    Remarked(Remarked),
    Grumbled(Grumbled),
    Named(Named),
    Kept(Kept),
    Counted(Counted),
}

/// Each text of the stream, with a snapshot after each event.
#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Booking {
    texts: Vec<Option<String>>,
}

impl Aggregate for Booking {
    const NAME: &'static str = "booking";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = BookingEvent;

    fn apply(&mut self, event: &BookingEvent) {
        self.texts.push(match event {
            BookingEvent::Booked(booked) => booked.email.get().cloned(),
            BookingEvent::Noted(noted) => noted.name.get().cloned(),
            BookingEvent::Remarked(remarked) => Some(remarked.text.clone()),
            BookingEvent::Grumbled(grumbled) => Some(grumbled.text.clone()),
            BookingEvent::Named(named) => Some(named.text.clone()),
            BookingEvent::Kept(kept) => kept.name.get().cloned(),
            BookingEvent::Counted(counted) => Some(counted.seats.to_string()),
        });
    }
}

/// The streams of `Booking` as an older version of the program wrote them.
#[derive(Default)]
struct OldBooking;

#[derive(EventSet, Clone)]
enum OldEvent {
    Noted(NotedV1),
    Booked(Booked),
    Remarked(Remarked),
}

impl Aggregate for OldBooking {
    const NAME: &'static str = "booking";
    type Event = OldEvent;

    fn apply(&mut self, _: &OldEvent) {}
}

/// The streams of `Booking` with notes alone, whose command `copy` copies the last one.
#[derive(Default)]
struct Notes {
    last: Option<Personal<String>>,
}

#[derive(EventSet, Clone, Debug, PartialEq)]
enum NotesEvent {
    Noted(Noted),
}

impl Aggregate for Notes {
    const NAME: &'static str = "booking";
    type Event = NotesEvent;

    fn apply(&mut self, NotesEvent::Noted(noted): &NotesEvent) {
        self.last = Some(noted.name.clone());
    }
}

impl Notes {
    #[expect(clippy::unnecessary_wraps, reason = "a command returns a `Result`")]
    fn copy(&self) -> laravel::Result<Vec<NotesEvent>> {
        let last = self.last.clone();
        Ok(last.map(|name| Noted { name }.into()).into_iter().collect())
    }
}

fn secret(person: &str) -> String {
    format!("secret-{person}-x")
}

fn booked(person: &str) -> BookingEvent {
    let email = Personal::new(person, secret(person));
    Booked { email }.into()
}

fn noted(person: &str) -> BookingEvent {
    let name = Personal::new(person, secret(person));
    Noted { name }.into()
}

fn remarked(text: String) -> BookingEvent {
    Remarked { text }.into()
}

async fn append(tenant: &str, id: &str, events: Vec<BookingEvent>) -> laravel::Result<()> {
    let command = |_: &Booking| Ok::<_, laravel::Error>(events.clone());
    let append = async { stream::<Booking>(id).execute(command).await };
    enter(scope(tenant), append).await.map(drop)
}

/// Appends an event of the first shape of `Noted`.
async fn append_old(tenant: &str, id: &str, person: &str) -> laravel::Result<()> {
    let (person, name) = (person.to_owned(), secret(person));
    let old = OldEvent::from(NotedV1 { person, name });
    let command = |_: &OldBooking| Ok::<_, laravel::Error>(vec![old.clone()]);
    let append = async { stream::<OldBooking>(id).execute(command).await };
    enter(scope(tenant), append).await.map(drop)
}

async fn texts(tenant: &str, id: &str) -> laravel::Result<Vec<Option<String>>> {
    let state = async { stream::<Booking>(id).state().await };
    Ok(enter(scope(tenant), state).await?.texts)
}

async fn erase(tenant: &str, person: &str) -> laravel::Result<()> {
    bounded(
        format!("the erasure of `{person}` in `{tenant}`"),
        "a page or a batch of it comes again, or a lock never goes",
        enter(scope(tenant), personal::erase(person)),
    )
    .await
}

/// A handler that waits at the first event of `tenant`, and tells that it is there.
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

static GATES: Mutex<Vec<(String, Arc<Gate>)>> = Mutex::new(Vec::new());

fn gate_at(tenant: &str) -> Arc<Gate> {
    let gate = Arc::new(Gate::default());
    let at = (tenant.to_owned(), Arc::clone(&gate));
    GATES.lock().unwrap().push(at);
    gate
}

async fn gate(tenant: &str) {
    let gate = {
        let mut gates = GATES.lock().unwrap();
        let at = gates.iter().position(|(of, _)| of == tenant);
        at.map(|at| gates.remove(at).1)
    };
    if let Some(gate) = gate {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
}

/// The tenants whose `guests` fails at the 2nd event, with an error that quotes the value.
static QUOTING: Mutex<Vec<(String, i64)>> = Mutex::new(Vec::new());

/// The tenants whose `erase` of `guests` panics, once.
static PANICKING: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[derive(EventSet)]
enum Contacts {
    Booked(Booked),
    Noted(Noted),
}

impl Contacts {
    fn value(&self) -> &Personal<String> {
        match self {
            Self::Booked(booked) => &booked.email,
            Self::Noted(noted) => &noted.name,
        }
    }
}

async fn insert(table: &str, value: &Personal<String>, at: &Recorded) -> laravel::Result<()> {
    db::table(table)
        .insert(values! {
            tenant_id: at.tenant.as_str(),
            position: at.position,
            person: value.person(),
            text: value.get().cloned(),
        })
        .await
        .map(drop)
}

async fn clear(table: &str, tenant: &str) -> laravel::Result<()> {
    let rows = db::table(table).filter(col("tenant_id").eq(tenant));
    rows.delete().await.map(drop)
}

/// Has a `clear` too, which an erasure leaves alone.
#[projector(name = "guests", clear = clear_guests, erase = forget_guest)]
async fn guests(event: Contacts, recorded: &Recorded) -> laravel::Result<()> {
    insert("guests", event.value(), recorded).await?;
    gate(&recorded.tenant).await;
    let at = (recorded.tenant.clone(), recorded.position.unwrap());
    match event.value().get() {
        Some(value) if QUOTING.lock().unwrap().contains(&at) => {
            Err(laravel::Error::msg(format!("no guest has `{value}`")))
        }
        _ => Ok(()),
    }
}

async fn clear_guests(tenant: &str) -> laravel::Result<()> {
    clear("guests", tenant).await
}

async fn forget_guest(tenant: &str, person: &str) -> laravel::Result<()> {
    db::table("guests")
        .filter(col("tenant_id").eq(tenant) & col("person").eq(person))
        .delete()
        .await?;
    let panics = {
        let mut panicking = PANICKING.lock().unwrap();
        let at = panicking.iter().position(|of| of == tenant);
        at.map(|at| panicking.remove(at))
    };
    assert!(panics.is_none(), "the test panics");
    Ok(())
}

/// Has no `erase`, so an erasure clears it and it replays.
#[projector(name = "emails", revision = 2, clear = clear_emails)]
async fn emails(event: Contacts, recorded: &Recorded) -> laravel::Result<()> {
    insert("emails", event.value(), recorded).await
}

async fn clear_emails(tenant: &str) -> laravel::Result<()> {
    clear("emails", tenant).await
}

#[derive(EventSet)]
enum Seats {
    Counted(Counted),
}

/// Handles no event with data of a person.
#[projector(name = "seats", clear = clear_seats)]
async fn seats(event: Seats, recorded: &Recorded) -> laravel::Result<()> {
    let Seats::Counted(counted) = event;
    let seats = Personal::new("none", counted.seats.to_string());
    insert("seats", &seats, recorded).await
}

async fn clear_seats(tenant: &str) -> laravel::Result<()> {
    clear("seats", tenant).await
}

#[derive(EventSet)]
enum Neither {
    Kept(Kept),
    Grumbled(Grumbled),
}

/// Has no `erase` and no `clear`.
#[projector(name = "kept")]
async fn kept(_: Neither, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

/// What `mails` used: the tenant and the value.
static MAILED: Mutex<Vec<(String, Option<String>)>> = Mutex::new(Vec::new());

/// It waits at the gate `mails-<tenant>`. In the tenant `quotes`, it fails with the value.
#[reactor(name = "mails")]
async fn mails(event: Contacts, recorded: &Recorded) -> laravel::Result<()> {
    gate(&format!("mails-{}", recorded.tenant)).await;
    let value = event.value().get().cloned();
    let mailed = (recorded.tenant.clone(), value.clone());
    MAILED.lock().unwrap().push(mailed);
    match value {
        Some(value) if recorded.tenant == "quotes" => {
            Err(laravel::Error::msg(format!("no mail for `{value}`")))
        }
        _ => Ok(()),
    }
}

/// Runs `test` on a database of its own, whose sessions start with `level`, with the tables of the
/// projectors.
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
            let second = app.clone();
            config.database.add_connection("second", second);
            config.queue.default = "database".into();
        });
        app.create()
    };
    let other = create();
    deployment
        .run(create(), async || {
            for table in ["guests", "emails", "seats"] {
                let sql = format!(
                    "CREATE TABLE {table} (tenant_id VARCHAR(63) NOT NULL, position BIGINT NOT \
                     NULL, person VARCHAR(128) NOT NULL, text VARCHAR(255), PRIMARY KEY \
                     (tenant_id, position))"
                );
                let sql = db::AssertSqlSafe(sql);
                db::default_connection()?.query(sql).statement().await?;
            }
            Box::pin(test(other)).await
        })
        .await;
}

/// Each column of each table that holds `text`, as `guests.text`.
async fn found(text: &str) -> laravel::Result<Vec<String>> {
    let connection = db::default_connection()?;
    let (kind, quote) = match connection.driver() {
        Driver::MySql | Driver::MariaDb => ("CHAR", '`'),
        _ => ("TEXT", '"'),
    };
    let mut found = Vec::new();
    for table in connection.schema().tables().await? {
        let table = table.name;
        for column in connection.schema().columns(&table).await? {
            let column = column.name;
            let sql = format!(
                "SELECT COUNT(*) FROM {quote}{table}{quote} \
                 WHERE CAST({quote}{column}{quote} AS {kind}) LIKE '%{text}%'"
            );
            let rows = connection.query(db::AssertSqlSafe(sql)).scalar::<i64>();
            if rows.await? > Some(0) {
                found.push(format!("{table}.{column}"));
            }
        }
    }
    Ok(found)
}

async fn found_of(person: &str) -> laravel::Result<Vec<String>> {
    found(&format!("secret-{person}-")).await
}

/// Gives the events of `tenant` their positions, and runs each projector on them.
async fn rounds(tenant: &str) -> laravel::Result<()> {
    position(tenant, LIMITS).await?;
    for name in ["guests", "emails", "seats"] {
        let ran = run(name, tenant, LIMITS).await?;
        assert!(matches!(ran.end, Ended::Done | Ended::NoHead), "{ran:?}");
    }
    Ok(())
}

/// The position, the person and the text of each row of the projector's table `table`.
async fn rows(table: &str, tenant: &str) -> laravel::Result<Vec<(i64, String, Option<String>)>> {
    db::table(table)
        .select(["position", "person", "text"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("position")
        .get()
        .await
}

fn row(position: i64, person: &str, text: Option<String>) -> (i64, String, Option<String>) {
    (position, person.to_owned(), text)
}

#[derive(Debug, PartialEq, Clone)]
struct Checkpoint {
    position: i64,
    has_event: bool,
    attempts: i32,
    last_error: Option<String>,
    next_attempt_at: Option<i64>,
    stopped: bool,
    building: bool,
    revision: Option<i32>,
}

async fn checkpoint(projector: &str, tenant: &str) -> laravel::Result<Checkpoint> {
    type Row = (
        i64,
        Option<laravel::str::Uuid>,
        i32,
        Option<String>,
        Option<i64>,
        bool,
        Option<i64>,
        Option<i32>,
    );
    let row: Option<Row> = db::table("sourcery_checkpoints")
        .select([
            "position",
            "event_id",
            "attempts",
            "last_error",
            "next_attempt_at",
            "stopped",
            "building_since",
            "revision",
        ])
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .first()
        .await?;
    let row = row.expect("the checkpoint is there");
    Ok(Checkpoint {
        position: row.0,
        has_event: row.1.is_some(),
        attempts: row.2,
        last_error: row.3,
        next_attempt_at: row.4,
        stopped: row.5,
        building: row.6.is_some(),
        revision: row.7,
    })
}

async fn set(projector: &str, tenant: &str, change: Values) -> laravel::Result<()> {
    let changed = db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq(tenant) & col("projector").eq(projector))
        .update(change)
        .await?;
    assert_eq!(changed, 1, "{projector} of {tenant}");
    Ok(())
}

/// Whether each person of `tenant` is erased.
async fn people(tenant: &str) -> laravel::Result<Vec<(String, bool)>> {
    let rows: Vec<(String, Option<Timestamp>)> = db::table("sourcery_people")
        .select(["person", "erased_at"])
        .filter(col("tenant_id").eq(tenant))
        .order_by("person")
        .get()
        .await?;
    let people = rows.into_iter();
    Ok(people.map(|(person, at)| (person, at.is_some())).collect())
}

fn is_erased(error: &laravel::Error, of: &str) -> bool {
    matches!(error.downcast_ref(), Some(Error::PersonErased { person }) if person == of)
}

#[laravel::test]
async fn an_erasure_leaves_no_value_of_the_person_and_each_value_of_the_others() {
    deployed("erase_all", None, async |_| {
        for tenant in ["acme", "globex"] {
            append(tenant, "4", vec![Counted { seats: 3 }.into()]).await?;
            metadata::add("name", Personal::new("ann", secret("ann")));
            append(tenant, "1", vec![booked("ann"), booked("bob")]).await?;
            append_old(tenant, "2", "ann").await?;
            append(tenant, "3", vec![remarked(secret("ann")), noted("bob")]).await?;
            for id in ["1", "2", "3"] {
                texts(tenant, id).await?;
            }
            rounds(tenant).await?;
        }
        let quoting = format!("no mail for {}", secret("ann"));
        db::table("sourcery_checkpoints")
            .insert(values! {
                tenant_id: "acme", projector: "mails", position: 0_i64, attempts: 1_i32,
                last_error: quoting.as_str(), stopped: false,
            })
            .await?;
        set("guests", "acme", values! { last_error: quoting.as_str() }).await?;
        let of_all = [
            "emails.text",
            "guests.text",
            "sourcery_checkpoints.last_error",
            "sourcery_events.payload",
            "sourcery_personal_values.data",
            "sourcery_snapshots.state",
        ];
        assert_eq!(found_of("ann").await?, of_all, "the search finds each");
        let of_bob = found_of("bob").await?;
        let seats = checkpoint("seats", "acme").await?;

        erase("globex", "ann").await?;
        assert_eq!(found_of("ann").await?, of_all, "acme has an ann of its own");
        erase("acme", "ann").await?;

        assert_eq!(found_of("ann").await?, [""; 0]);
        let closed = [("ann".to_owned(), true), ("bob".to_owned(), false)];
        assert_eq!(people("acme").await?, closed);
        assert_eq!(texts("acme", "1").await?, [None, Some(secret("bob"))]);
        assert_eq!(texts("acme", "2").await?, [None]);
        let bob = |position| row(position, "bob", Some(secret("bob")));
        assert_eq!(rows("guests", "acme").await?, [bob(3), bob(6)]);
        assert_eq!(rows("emails", "acme").await?, []);
        assert_eq!(checkpoint("guests", "acme").await?.position, 6);
        assert_eq!(checkpoint("seats", "acme").await?, seats);
        assert_eq!(checkpoint("mails", "acme").await?.last_error, None);

        rounds("acme").await?;
        let replayed = [row(2, "ann", None), bob(3), row(4, "ann", None), bob(6)];
        assert_eq!(rows("emails", "acme").await?, replayed);
        assert_eq!(
            found_of("bob").await?,
            of_bob,
            "in the snapshots and `emails` again"
        );
        let error = append("acme", "1", vec![booked("ann")]).await;
        assert!(is_erased(&error.expect_err("ann is closed"), "ann"));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_again_keeps_the_first_time_and_one_of_an_unknown_person_closes_them() {
    deployed("erase_again", None, async |_| {
        append("acme", "1", vec![booked("ann")]).await?;
        erase("acme", "ann").await?;
        let first = laravel::now().timestamp() - std::time::Duration::from_hours(48);
        db::table("sourcery_people")
            .update(values! { erased_at: first })
            .await?;
        let checkpoints = db::table("sourcery_checkpoints");
        for person in ["ann", "new"] {
            erase("acme", person).await?;
            let error = append("acme", "1", vec![booked(person)]).await;
            assert!(is_erased(&error.expect_err("closed"), person));
        }
        let before_today = db::table("sourcery_people")
            .filter(
                col("erased_at")
                    .lt(laravel::now().timestamp() - std::time::Duration::from_hours(24)),
            )
            .pluck::<String>("person")
            .await?;
        assert_eq!(before_today, ["ann"], "the first time stays");
        assert_eq!(checkpoints.count().await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_is_refused_in_a_transaction_with_an_invalid_id_and_on_another_connection() {
    deployed("erase_refused", None, async |_| {
        append("acme", "1", vec![booked("ann")]).await?;
        let error = db::transaction(async |_| Ok(erase("acme", "ann").await)).await?;
        let error = error.expect_err("in a transaction");
        assert!(matches!(sourcery(&error), Error::ErasureInTransaction));

        for person in ["", "ann@example.com", &"é".repeat(129)] {
            let error = erase("acme", person).await.expect_err("an invalid ID");
            let length = person.chars().count();
            assert!(
                matches!(sourcery(&error), Error::InvalidPerson { length: of } if *of == length),
                "{error}"
            );
            assert_eq!(error.status().as_u16(), 422);
            assert!(!error.to_string().contains("example.com"), "{error}");
        }

        let error = db::using_connection("second", async { erase("acme", "ann").await });
        let error = Box::pin(error).await.expect_err("another connection");
        assert!(
            matches!(
                sourcery(&error),
                Error::OtherConnection {
                    own_database: false,
                    ..
                }
            ),
            "{error}"
        );
        assert_eq!(people("acme").await?, [("ann".to_owned(), false)]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_projector_that_cant_be_cleaned_stops_the_erasure_before_it_changes_anything() {
    deployed("erase_no_erase", None, async |_| {
        let name = Personal::new("ann", secret("ann"));
        append("acme", "1", vec![booked("ann"), Kept { name }.into()]).await?;
        // Two pages of the events change under their `redact`, and the page after them doesn't.
        let mut grumbles = vec![secret("bob"); 400];
        grumbles.push("fine".to_owned());
        let mut events: Vec<_> = grumbles
            .into_iter()
            .map(|text| Grumbled { text }.into())
            .collect();
        events.push(booked("bob"));
        append("acme", "2", events).await?;
        rounds("acme").await?;
        let before = (found_of("ann").await?, found_of("bob").await?);

        for (person, of) in [("ann", "booking.kept"), ("bob", "booking.grumbled")] {
            let error = erase("acme", person).await.expect_err("`kept` has neither");
            assert!(
                matches!(
                    sourcery(&error),
                    Error::NoErase { projector: "kept", event } if event == of
                ),
                "{error}"
            );
            let text = error.to_string();
            assert!(
                text.contains("#[projector(name = \"kept\", erase = forget)]"),
                "{text}"
            );
        }
        assert_eq!((found_of("ann").await?, found_of("bob").await?), before);
        let open = ["ann", "bob"].map(|person| (person.to_owned(), false));
        assert_eq!(people("acme").await?, open);
        erase("acme", "cid").await?;
        // The events of acme don't count in another tenant.
        erase("globex", "bob").await
    })
    .await;
}

/// Runs `then` before the transaction `at` that `app` starts from now on, once.
fn before_transaction(at: usize, then: impl Fn() -> laravel::Result<()> + Send + Sync + 'static) {
    let started = AtomicUsize::new(0);
    db::manager().before_starting_transaction(move |_, _| {
        if started.fetch_add(1, Ordering::Relaxed) + 1 == at {
            then()?;
        }
        Ok(())
    });
}

#[laravel::test]
async fn an_event_type_that_came_between_the_check_and_the_close_counts() {
    deployed("erase_between", None, async |other| {
        append("acme", "1", vec![booked("ann")]).await?;
        before_transaction(1, move || {
            on_another_thread(&other, async || {
                let name = Personal::new("ann", secret("ann"));
                append("acme", "2", vec![Kept { name }.into()]).await
            })
        });
        let error = erase("acme", "ann").await.expect_err("`kept` has neither");
        assert!(matches!(sourcery(&error), Error::NoErase { .. }), "{error}");
        assert_eq!(people("acme").await?, [("ann".to_owned(), true)]);
        let values = db::table("sourcery_personal_values").count().await?;
        assert_eq!(values, 2, "they name the events for the next erasure");
        Ok(())
    })
    .await;
}

type Stored = (
    laravel::str::Uuid,
    String,
    i64,
    Option<i32>,
    Option<Value>,
    Timestamp,
);

/// Each event as the database has it, without its payload, then each payload.
async fn stored() -> laravel::Result<(Vec<Stored>, Vec<Value>)> {
    let events = || {
        db::table("sourcery_events")
            .order_by("tenant_id")
            .order_by("stream_id")
            .order_by("version")
    };
    let columns = ["id", "event", "version", "shape", "metadata", "appended_at"];
    let payloads = events().select(["payload"]).get().await?;
    Ok((events().select(columns).get().await?, payloads))
}

#[laravel::test]
async fn a_redact_changes_the_payloads_of_its_own_shape_and_nothing_else() {
    deployed("erase_redact", None, async |_| {
        append_old("acme", "1", "ann").await?;
        append_old("acme", "1", "bob").await?;
        append("acme", "1", vec![remarked("fine".to_owned()), noted("ann")]).await?;
        append("acme", "2", vec![remarked(secret("ann"))]).await?;
        append_old("globex", "1", "ann").await?;
        // Sourcery 0.1 stored no shape, which counts as 1.
        db::table("sourcery_events")
            .filter(col("stream_id").eq("1") & col("version").eq(1_i64))
            .update(values! { shape: None::<i32> })
            .await?;
        // A payload of the second shape that `redact_noted` would change.
        let extra = json!({
            "name": { "$personal": { "person": "ann", "at": 0 } }, "person": "ann",
        });
        db::table("sourcery_events")
            .filter(col("tenant_id").eq("acme") & col("version").eq(4_i64))
            .update(values! { payload: extra.clone() })
            .await?;
        let (events, _) = stored().await?;

        erase("acme", "ann").await?;

        let (after, payloads) = stored().await?;
        assert_eq!(after, events);
        let old = |person: &str, name: String| json!({ "person": person, "name": name });
        assert_eq!(
            payloads,
            [
                old("ann", String::new()),
                old("bob", secret("bob")),
                json!({ "text": "fine" }),
                extra,
                json!({ "text": "" }),
                old("ann", secret("ann")),
            ]
        );
        assert_eq!(db::table("sourcery_personal_values").count().await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn each_shape_of_an_event_has_a_redact_of_its_own() {
    deployed("erase_shapes", None, async |_| {
        let named = || {
            Named {
                text: secret("ann"),
            }
            .into()
        };
        append("acme", "1", vec![named(), named()]).await?;
        let shapes = async || {
            db::table("sourcery_events")
                .order_by("version")
                .pluck::<i32>("shape")
                .await
        };
        assert_eq!(shapes().await?, [2, 2]);
        db::table("sourcery_events")
            .filter(col("version").eq(1_i64))
            .update(values! { shape: 1_i32 })
            .await?;

        erase("acme", "ann").await?;
        let blank = ["shape 1", "shape 2"].map(|text| Some(text.to_owned()));
        assert_eq!(texts("acme", "1").await?, blank);
        assert_eq!(shapes().await?, [1, 2]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_that_stopped_after_a_redact_cleans_the_projectors_beside_a_value_of_another() {
    deployed("erase_evidence", None, async |_| {
        // The older event holds the text of ann, and its metadata has a value of bob.
        metadata::add("name", Personal::new("bob", secret("bob")));
        append_old("acme", "1", "ann").await?;
        rounds("acme").await?;
        let of_guests = [row(1, "ann", Some(secret("ann")))];
        assert_eq!(rows("guests", "acme").await?, of_guests);

        // The close is the first transaction, the redact the second, and a projector the third.
        before_transaction(3, || Err(laravel::Error::msg("the test stops the erasure")));
        let error = erase("acme", "ann").await.expect_err("it stopped");
        assert_eq!(error.to_string(), "the test stops the erasure");
        assert_eq!(rows("guests", "acme").await?, of_guests);

        erase("acme", "ann").await?;
        assert_eq!(found_of("ann").await?, [""; 0]);
        assert_eq!(found_of("bob").await?, ["sourcery_personal_values.data"]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_stream_without_a_snapshot_sends_no_update_for_the_snapshots_of_others() {
    deployed("erase_others", None, async |_| {
        append("acme", "1", vec![booked("ann")]).await?;
        let others = [
            ("acme", "booking", "2"),
            ("acme", "other", "1"),
            ("globex", "booking", "1"),
        ];
        for (tenant, aggregate, stream) in others {
            db::table("sourcery_snapshots")
                .insert(values! {
                    tenant_id: tenant, aggregate: aggregate, stream_id: stream,
                    version: 1_i64, build: "a build", state: "{}",
                })
                .await?;
        }
        let updates = Arc::new(AtomicUsize::new(0));
        db::manager().before_executing({
            let updates = Arc::clone(&updates);
            move |query| {
                let sql = query.sql.to_ascii_lowercase();
                if sql.starts_with("update") && sql.contains("sourcery_snapshots") {
                    updates.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }
        });
        erase("acme", "ann").await?;
        assert_eq!(updates.load(Ordering::Relaxed), 0);
        let snapshots = db::table("sourcery_snapshots");
        let states: Vec<String> = snapshots.order_by("state").pluck("state").await?;
        assert_eq!(states, ["", "{}", "{}", "{}"]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_redact_reaches_each_page_of_each_stream() {
    deployed("erase_pages", None, async |_| {
        let many = |n: usize| (0..n).map(|_| remarked(secret("ann"))).collect::<Vec<_>>();
        append("acme", "1", many(199)).await?;
        append("acme", "2", many(203)).await?;
        append("acme", "3", vec![remarked("fine".to_owned())]).await?;
        let pages = Arc::new(Mutex::new(Vec::new()));
        db::manager().before_executing({
            let pages = Arc::clone(&pages);
            move |query| {
                let sql = query.sql.to_ascii_lowercase().replace(['`', '"'], "");
                if sql.starts_with("select stream_id, version, id, payload") {
                    pages.lock().unwrap().push(sql);
                }
                Ok(())
            }
        });
        erase("acme", "ann").await?;
        assert_eq!(found_of("ann").await?, [""; 0]);
        let pages = pages.lock().unwrap().clone();
        assert!(pages.len() > 6, "{}", pages.len());
        for page in &pages {
            // PostgreSQL finds the start of a page in the index only by a bound outside the `or`.
            let bound = page.split_once("(stream_id > ").expect("the `or`").0;
            assert!(bound.contains(" and stream_id >= "), "{page}");
        }
        assert_eq!(texts("acme", "3").await?, [Some("fine".to_owned())]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_whose_events_vanish_after_its_scan_ends_and_deletes_the_values() {
    deployed("erase_vanished", None, async |other| {
        append_old("acme", "1", "ann").await?;
        append("acme", "2", vec![booked("ann")]).await?;
        // The close is the first transaction, and the redact of the scanned event is the second.
        before_transaction(2, move || {
            on_another_thread(&other, async || {
                db::table("sourcery_events").delete().await.map(drop)
            })
        });
        erase("acme", "ann").await?;
        assert_eq!(db::table("sourcery_events").count().await?, 0);
        assert_eq!(db::table("sourcery_personal_values").count().await?, 0);
        assert_eq!(db::table("sourcery_snapshots").count().await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_redact_whose_payload_does_not_read_names_the_event_and_changes_nothing() {
    deployed("erase_broken", None, async |_| {
        append("acme", "1", vec![remarked(secret("ann")), booked("ann")]).await?;
        append(
            "acme",
            "2",
            vec![remarked(format!("broken {}", secret("ann")))],
        )
        .await?;
        let before = stored().await?;

        let error = erase("acme", "ann")
            .await
            .expect_err("the payload is broken");
        let broken = before.0[2].0;
        assert!(
            matches!(
                sourcery(&error),
                Error::InvalidRedaction { event: "booking.remarked", shape: 1, id }
                    if *id == broken
            ),
            "{error}"
        );
        assert!(error.to_string().contains(&broken.to_string()), "{error}");
        assert!(!error.to_string().contains("secret"), "{error}");
        assert_eq!(stored().await?, before);
        assert_eq!(people("acme").await?, [("ann".to_owned(), false)]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_command_copies_the_erased_value_of_an_older_event() {
    let erased = || Noted {
        name: Personal::erased("ann"),
    };
    given::<Notes>([erased().into()])
        .when(Notes::copy)
        .then([erased().into()]);

    deployed("erase_copied", None, async |_| {
        append_old("acme", "1", "ann").await?;
        erase("acme", "ann").await?;
        assert_eq!(texts("acme", "1").await?, [None]);
        let copy = async { stream::<Notes>("1").execute(Notes::copy).await };
        enter(scope("acme"), copy).await?;
        assert_eq!(texts("acme", "1").await?, [None, None]);
        assert_eq!(people("acme").await?, [("ann".to_owned(), true)]);
        assert_eq!(db::table("sourcery_personal_values").count().await?, 0);
        Ok(())
    })
    .await;
}

/// Counts down at each statement and each transaction of the program from now on, and fails the
/// one that finds 0. Below 0, none fails.
fn stops() -> Arc<AtomicI64> {
    let left = Arc::new(AtomicI64::new(-1));
    let of_the_test = || laravel::Error::msg("the test stops the erasure");
    fails(Arc::clone(&left), of_the_test);
    left
}

/// Fails each statement and each transaction from now on that finds 0 in `left`, with `error`. It
/// counts `left` down at each, until it is below 0.
fn fails(left: Arc<AtomicI64>, error: impl Fn() -> laravel::Error + Clone + Send + Sync + 'static) {
    let stop = move || {
        if left.load(Ordering::Relaxed) >= 0 && left.fetch_sub(1, Ordering::Relaxed) == 0 {
            return Err(error());
        }
        Ok(())
    };
    db::manager().before_starting_transaction({
        let stop = stop.clone();
        move |_, _| stop()
    });
    db::manager().before_executing(move |_| stop());
}

#[laravel::test]
async fn an_erasure_runs_a_statement_again_that_met_another_writer_and_gives_up_in_the_end() {
    deployed("erase_again_at", None, async |_| {
        let twice =
            || db::table("sourcery_people").insert(values! { tenant_id: "", person: "twice" });
        twice().await?;
        let error = twice().await.expect_err("the person is there");
        let met = error.downcast_ref::<DatabaseError>();
        let met = met.and_then(DatabaseError::as_server_error);
        let met = met.expect("the server's error").clone();
        let error = move || DatabaseError::Database(met.clone()).into();
        let left = Arc::new(AtomicI64::new(-1));
        fails(Arc::clone(&left), error.clone());
        for stop in 0..200 {
            let person = format!("p{stop}");
            let person = person.as_str();
            append("acme", person, vec![booked(person)]).await?;
            append_old("acme", person, person).await?;
            left.store(stop, Ordering::Relaxed);
            erase("acme", person).await?;
            let failed = left.swap(-1, Ordering::Relaxed) == -1;
            assert_eq!(found_of(person).await?, [""; 0], "failed at {stop}");
            if failed {
                continue;
            }
            assert!(stop > 30, "an erasure has {stop} statements");

            let tries = Arc::new(AtomicUsize::new(0));
            let failing = Arc::new(AtomicBool::new(true));
            db::manager().before_executing({
                let (tries, failing) = (Arc::clone(&tries), Arc::clone(&failing));
                move |_| {
                    if !failing.load(Ordering::Relaxed) {
                        return Ok(());
                    }
                    tries.fetch_add(1, Ordering::Relaxed);
                    Err(error())
                }
            });
            let done = erase("acme", person).await;
            // The end of the deployment sends statements too.
            failing.store(false, Ordering::Relaxed);
            let error = done.expect_err("each statement fails");
            assert!(db::is_unique_violation(&error), "{error}");
            assert_eq!(tries.load(Ordering::Relaxed), 10);
            return Ok(());
        }
        panic!("an erasure of two events has more than 200 statements");
    })
    .await;
}

#[laravel::test]
async fn an_erasure_that_stopped_at_any_statement_is_finished_by_the_next_one() {
    deployed("erase_stopped", None, async |_| {
        let left = stops();
        for stop in 0..200 {
            let person = format!("p{stop}");
            let person = person.as_str();
            let tenant = format!("t{stop}");
            let tenant = tenant.as_str();
            append(tenant, "1", vec![booked(person), booked("bob")]).await?;
            append_old(tenant, "2", person).await?;
            texts(tenant, "1").await?;
            texts(tenant, "2").await?;
            rounds(tenant).await?;

            left.store(stop, Ordering::Relaxed);
            let done = erase(tenant, person).await;
            let stopped = left.swap(-1, Ordering::Relaxed) == -1;
            if !stopped {
                done?;
                assert!(stop > 30, "an erasure has {stop} statements");
                assert_eq!(found_of(person).await?, [""; 0]);
                return Ok(());
            }
            let error = done.expect_err("it stopped");
            assert_eq!(error.to_string(), "the test stops the erasure");
            // What runs after the stop: a load saves its state, and a round goes on.
            texts(tenant, "1").await?;
            rounds(tenant).await?;

            erase(tenant, person).await?;
            assert_eq!(found_of(person).await?, [""; 0], "stopped at {stop}");
            let bob = vec![row(2, "bob", Some(secret("bob")))];
            assert_eq!(rows("guests", tenant).await?, bob, "stopped at {stop}");
            assert_eq!(texts(tenant, "1").await?, [None, Some(secret("bob"))]);
            let states: Vec<String> = db::table("sourcery_snapshots")
                .filter(col("tenant_id").eq(tenant) & col("stream_id").eq("2"))
                .pluck("state")
                .await?;
            assert_eq!(states, [""], "stopped at {stop}");
        }
        panic!("an erasure of two events has more than 200 statements");
    })
    .await;
}

#[laravel::test]
async fn after_random_work_and_an_erasure_stopped_at_random_no_table_holds_a_value() {
    deployed("erase_model", None, async |_| {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random = move |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let left = stops();
        let mut stopped = 0;
        for game in 0..12 {
            let tenant = format!("game{game}");
            let tenant = tenant.as_str();
            let (first, last) = (10 + random(20), 40);
            for step in 0..60 {
                if step == first {
                    left.store(i64::try_from(random(45)).unwrap(), Ordering::Relaxed);
                    let done = erase(tenant, "ann").await;
                    if left.swap(-1, Ordering::Relaxed) == -1 && done.is_err() {
                        stopped += 1;
                    } else {
                        done?;
                    }
                }
                if step == last {
                    erase(tenant, "ann").await?;
                    let found = found_of("ann").await?;
                    assert_eq!(found, [""; 0], "game {game}, before the rounds");
                }
                let person = ["ann", "bob", "cid"][usize::try_from(random(3)).unwrap()];
                let id = random(4).to_string();
                match random(9) {
                    // An event with a plain value isn't refused, so none comes after the erasure.
                    0 | 1 if step < last => append_old(tenant, &id, person).await?,
                    2 if step < last => {
                        append(tenant, &id, vec![remarked(secret(person))]).await?;
                    }
                    3 | 4 => {
                        let events = vec![booked("bob"), booked(person)];
                        let done = append(tenant, &id, events).await;
                        assert!(
                            done.as_ref().err().is_none_or(|error| {
                                step >= first && is_erased(error, "ann") && person == "ann"
                            }),
                            "{done:?}"
                        );
                    }
                    5 | 6 => rounds(tenant).await?,
                    7 => {
                        replay("emails", tenant).await?;
                    }
                    _ => {
                        texts(tenant, &id).await?;
                    }
                }
            }
            rounds(tenant).await?;
            assert_eq!(found_of("ann").await?, [""; 0], "game {game}");
            assert_eq!(people(tenant).await?[0], ("ann".to_owned(), true));
            let of_guests: Vec<_> = rows("guests", tenant).await?;
            let of_emails: Vec<_> = rows("emails", tenant).await?;
            let of_bob = |rows: &[(i64, String, Option<String>)]| {
                let of_bob = |row: &&(i64, String, Option<String>)| row.1 != "ann";
                rows.iter().filter(of_bob).cloned().collect::<Vec<_>>()
            };
            assert_eq!(of_bob(&of_guests), of_bob(&of_emails), "game {game}");
            assert!(!of_bob(&of_guests).is_empty(), "game {game}");
        }
        assert!(stopped > 6, "{stopped} erasures stopped in the middle");
        assert_ne!(found_of("bob").await?, [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_projector_is_cleaned_whatever_its_checkpoint_says() {
    deployed("erase_states", None, async |_| {
        let far = 9_000_000_000_000_i64;
        let quoting = secret("ann");
        let quoting = quoting.as_str();
        let states = [
            ("stopped", values! { attempts: 10_i32, stopped: true, last_error: quoting, next_attempt_at: 5_i64 }),
            ("waits", values! { attempts: 3_i32, last_error: quoting, next_attempt_at: far }),
            ("building", values! { building_since: 7_i64 }),
            ("behind", values! { attempts: 1_i32 }),
        ];
        for (tenant, state) in states {
            append(tenant, "1", vec![booked("ann"), booked("bob")]).await?;
            rounds(tenant).await?;
            append(tenant, "1", vec![booked("ann"), booked("bob")]).await?;
            position(tenant, LIMITS).await?;
            for projector in ["guests", "emails"] {
                set(projector, tenant, state.clone()).await?;
            }
            let before = checkpoint("guests", tenant).await?;

            erase(tenant, "ann").await?;

            let after = checkpoint("guests", tenant).await?;
            // Another value than the one that a round before the erasure read, and as due as that.
            let due = before.next_attempt_at.unwrap_or(0) + 1;
            assert_eq!(
                after,
                Checkpoint {
                    last_error: None,
                    next_attempt_at: Some(due),
                    ..before
                },
                "{tenant}"
            );
            let bob = |position| row(position, "bob", Some(secret("bob")));
            assert_eq!(rows("guests", tenant).await?, [bob(2)], "{tenant}");
            let emails = checkpoint("emails", tenant).await?;
            let start = Checkpoint {
                position: 0,
                has_event: false,
                attempts: 0,
                last_error: None,
                next_attempt_at: Some(due),
                stopped: false,
                building: true,
                revision: Some(2),
            };
            assert_eq!(emails, start, "{tenant}");
            assert_eq!(rows("emails", tenant).await?, [], "{tenant}");
            assert_eq!(found_of("ann").await?, [""; 0], "{tenant}");

            for projector in ["guests", "emails"] {
                restart(projector, tenant).await?;
            }
            rounds(tenant).await?;
            let all = [row(1, "ann", None), bob(2), row(3, "ann", None), bob(4)];
            assert_eq!(rows("emails", tenant).await?, all, "{tenant}");
            assert_eq!(rows("guests", tenant).await?, all[1..], "{tenant}");
            assert!(!checkpoint("emails", tenant).await?.building, "{tenant}");
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_checkpoint_of_a_newer_version_stops_the_erasure_until_the_deploy_ends() {
    deployed("erase_newer", None, async |_| {
        append("acme", "1", vec![booked("ann")]).await?;
        rounds("acme").await?;
        set("guests", "acme", values! { revision: 9_i32 }).await?;
        let error = erase("acme", "ann").await.expect_err("a newer version");
        assert!(
            matches!(
                sourcery(&error),
                Error::NewerProjector {
                    projector: "guests"
                }
            ),
            "{error}"
        );
        assert_eq!(rows("guests", "acme").await?.len(), 1);

        set("guests", "acme", values! { revision: 1_i32 }).await?;
        erase("acme", "ann").await?;
        assert_eq!(found_of("ann").await?, [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erase_that_panics_names_its_projector_and_the_next_erasure_runs_it_again() {
    deployed("erase_panics", None, async |_| {
        append("panics", "1", vec![booked("ann")]).await?;
        rounds("panics").await?;
        PANICKING.lock().unwrap().push("panics".to_owned());
        let error = erase("panics", "ann").await.expect_err("it panics");
        let text = "the `erase` of the projector `guests` panicked: the test panics";
        assert_eq!(error.to_string(), text);
        assert_eq!(rows("guests", "panics").await?.len(), 1, "it rolled back");
        erase("panics", "ann").await?;
        assert_eq!(found_of("ann").await?, [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_person_with_10000_events_is_erased() {
    deployed("erase_many", None, async |_| {
        for n in 0..20 {
            let events: Vec<_> = (0..500).map(|_| booked("ann")).collect();
            append("acme", &(n % 7).to_string(), events).await?;
        }
        texts("acme", "0").await?;
        let values = || db::table("sourcery_personal_values").count();
        assert_eq!(values().await?, 10_000);
        erase("acme", "ann").await?;
        assert_eq!(values().await?, 0);
        assert_eq!(found_of("ann").await?, [""; 0]);
        assert_eq!(db::table("sourcery_snapshots").count().await?, 7);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn sourcery_erase_erases_a_person_of_a_tenant_or_of_none() {
    deployed("erase_command", None, async |app| {
        for tenant in ["", "acme"] {
            append(tenant, "1", vec![booked("ann")]).await?;
        }
        let command = async |command: &str| {
            let run = async { app.command(command).await };
            bounded(command, "a batch of the erasure comes again", run).await
        };
        command("sourcery:erase ann")
            .await
            .assert_successful()
            .assert_output_contains("Erased the person `ann` of no tenant.");
        assert_eq!(people("").await?, [("ann".to_owned(), true)]);
        assert_eq!(people("acme").await?, [("ann".to_owned(), false)]);
        command("sourcery:erase ann --tenant=acme")
            .await
            .assert_successful()
            .assert_output_contains("Erased the person `ann` of the tenant `acme`.");
        assert_eq!(found_of("ann").await?, [""; 0]);
        command("sourcery:erase ann")
            .await
            .assert_successful()
            .assert_output_contains("Erased the person `ann` of no tenant.");
        command("sourcery:erase ann@example.com")
            .await
            .assert_failed();
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn sourcery_erase_warns_of_a_person_that_the_tenant_has_no_data_of() {
    deployed("erase_unknown", None, async |app| {
        append("acme", "1", vec![booked("ann")]).await?;
        for (tenant, of) in [("", "no tenant"), ("globex", "the tenant `globex`")] {
            let run = async {
                app.command(&format!("sourcery:erase ann --tenant={tenant}"))
                    .await
            };
            let result = bounded("the erasure", "a batch comes again", run).await;
            result.assert_successful();
            result.assert_error_output_contains(&format!(
                "Sourcery had no data of a person `ann` of {of}, so check the ID."
            ));
            assert_eq!(result.output(), "");
            assert_eq!(people(tenant).await?, [("ann".to_owned(), true)]);
        }
        assert_eq!(people("acme").await?, [("ann".to_owned(), false)]);

        let text = secret("bob");
        append("acme", "2", vec![Remarked { text }.into()]).await?;
        let run = async { app.command("sourcery:erase bob --tenant=acme").await };
        let result = bounded("the erasure", "a batch comes again", run).await;
        result.assert_output_contains("Erased the person `bob` of the tenant `acme`.");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_reaction_that_read_its_event_before_the_erasure_ends_after_it_and_a_later_one_gets_none()
{
    for (name, level) in each_level() {
        for (database, tenant) in [
            ("erase_reaction_1", "mails"),
            ("erase_reaction_2", "quotes"),
        ] {
            deployed(database, Some(level), async |app| {
                db::transaction(async |tx| queue_tables::migrate(tx).await).await?;
                let now = laravel::now().timestamp();
                db::table("sourcery_reactors")
                    .insert(values! { reactor: "mails", started_at: now })
                    .await?;
                append(tenant, "1", vec![booked("ann"), booked("ann")]).await?;
                position(tenant, LIMITS).await?;
                assert_eq!(run("mails", tenant, LIMITS).await?.end, Ended::Done);
                let reactions: Vec<(laravel::str::Uuid, i64)> = db::table("sourcery_reactions")
                    .select(["event_id", "position"])
                    .order_by("position")
                    .get()
                    .await?;
                let [first, second] = reactions[..] else {
                    panic!("two reactions, not {reactions:?}");
                };
                let react = |(event, position)| React {
                    reactor: "mails".to_owned(),
                    tenant: tenant.to_owned(),
                    event,
                    position,
                };

                // The last of its tries, so a failure ends in the failed jobs.
                react(first).dispatch().await?;
                db::table("jobs")
                    .update(values! { attempts: 9_i32 })
                    .await?;
                let gate = gate_at(&format!("mails-{tenant}"));
                let mut worker = laravel::task::spawn(work(app.clone()));
                signalled(&gate.entered, &mut worker).await;

                // The erasure stops after the close. The values are still in their table then.
                before_transaction(2, || Err(laravel::Error::msg("the test stops the erasure")));
                let error = erase(tenant, "ann").await.expect_err("it stopped");
                assert_eq!(error.to_string(), "the test stops the erasure");
                react(second).dispatch().await?;
                work(app).await;
                let left = found_of("ann").await?;
                assert_eq!(left, ["sourcery_personal_values.data"], "{name} {tenant}");

                erase(tenant, "ann").await?;
                assert_eq!(found_of("ann").await?, [""; 0], "{name} {tenant}");
                gate.release.notify_one();
                worker.await?;

                let of_tenant: Vec<_> = {
                    let mut mailed = MAILED.lock().unwrap();
                    mailed.extract_if(.., |(of, _)| of == tenant).collect()
                };
                let used = |value| (tenant.to_owned(), value);
                assert_eq!(of_tenant, [used(None), used(Some(secret("ann")))], "{name}");
                let left = found_of("ann").await?;
                if tenant == "quotes" {
                    // The queue of the framework stores the error, and no table of Sourcery does.
                    assert_eq!(left, ["failed_jobs.error"], "{name}");
                } else {
                    assert_eq!(left, [""; 0], "{name}");
                    assert_eq!(db::table("sourcery_reactions").count().await?, 0, "{name}");
                }
                Ok(())
            })
            .await;
        }
    }
}

/// Runs the queue's worker until the queue is empty.
async fn work(app: Application) {
    let worker = async { app.command("queue:work --stop-when-empty").await };
    bounded("the worker", "a job never ends", worker)
        .await
        .assert_successful();
}

/// The levels of the server, or the one of SQLite.
fn each_level() -> Vec<(&'static str, &'static str)> {
    let levels = levels();
    if levels.is_empty() {
        vec![("sqlite", "SELECT 1")]
    } else {
        levels
    }
}

#[laravel::test]
async fn an_erasure_waits_for_the_round_that_read_the_old_values() {
    for (name, level) in levels() {
        deployed("erase_round", Some(level), async |_| {
            let tenant = format!("round-{name}");
            append(&tenant, "1", vec![booked("ann"), booked("bob")]).await?;
            position(&tenant, LIMITS).await?;
            run("emails", &tenant, LIMITS).await?;
            let gate = gate_at(&tenant);
            let mut round = laravel::task::spawn({
                let tenant = tenant.clone();
                async move { run("guests", &tenant, LIMITS).await }
            });
            signalled(&gate.entered, &mut round).await;
            let erasure = laravel::task::spawn({
                let tenant = tenant.clone();
                async move { erase(&tenant, "ann").await }
            });
            until_a_lock_waits_or(|| erasure.is_finished()).await?;
            assert!(!erasure.is_finished(), "{name}: the round is open");
            gate.release.notify_one();
            let end = round.await??.end;
            // SERIALIZABLE can end the round instead of the erasure, and then it wrote nothing.
            assert!(
                end == Ended::Done || (name == "sr" && end == Ended::Busy),
                "{name}: {end:?}"
            );
            erasure.await??;
            run("guests", &tenant, LIMITS).await?;
            assert_eq!(found_of("ann").await?, [""; 0], "{name}");
            let mut of_guests = rows("guests", &tenant).await?;
            of_guests.retain(|(_, person, _)| person == "bob");
            let bob = [row(2, "bob", Some(secret("bob")))];
            assert_eq!(of_guests, bob, "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn a_round_that_failed_before_the_erasure_stores_no_error_after_it() {
    for (name, level) in each_level() {
        // The transactions of a run: the round that fails, the one with the events before the
        // failure, when there are some, and the one that stores the failure.
        for (database, events, at) in [
            ("erase_failed_1", 1, 2),
            ("erase_failed_2", 2, 2),
            ("erase_failed_3", 2, 3),
        ] {
            deployed(database, Some(level), async |other| {
                let tenant = format!("failed-{name}-{events}-{at}");
                append(&tenant, "1", vec![booked("bob")]).await?;
                rounds(&tenant).await?;
                let last = 1 + i64::from(events);
                append(
                    &tenant,
                    "1",
                    vec![booked("ann"); usize::try_from(events).unwrap()],
                )
                .await?;
                position(&tenant, LIMITS).await?;
                QUOTING.lock().unwrap().push((tenant.clone(), last));

                let (erased, of) = (Arc::new(AtomicUsize::new(0)), tenant.clone());
                before_transaction(at, {
                    let erased = Arc::clone(&erased);
                    move || {
                        erased.fetch_add(1, Ordering::Relaxed);
                        let tenant = of.clone();
                        on_another_thread(&other, async move || erase(&tenant, "ann").await)
                    }
                });
                let ran = run("guests", &tenant, LIMITS).await?;
                assert_eq!(erased.load(Ordering::Relaxed), 1);
                assert_eq!(ran.end, Ended::Held, "{name}, {events} events, at {at}");
                assert_eq!(found_of("ann").await?, [""; 0], "{name} {events} {at}");

                let ran = run("guests", &tenant, LIMITS).await?;
                assert_eq!(ran.end, Ended::Done, "{name}: the next run goes on");
                assert_eq!(checkpoint("guests", &tenant).await?.position, last);
                assert_eq!(found_of("ann").await?, [""; 0], "{name} {events} {at}");
                Ok(())
            })
            .await;
        }
    }
}

#[laravel::test]
async fn a_round_that_fails_stores_its_failure_as_before() {
    deployed("erase_none", None, async |_| {
        append("fails", "1", vec![booked("bob"), booked("bob")]).await?;
        QUOTING.lock().unwrap().push(("fails".to_owned(), 2));
        position("fails", LIMITS).await?;
        for attempts in 1..=2 {
            let ran = run("guests", "fails", LIMITS).await?;
            assert_eq!(ran.end, Ended::Waits);
            let after = checkpoint("guests", "fails").await?;
            assert_eq!((after.position, after.attempts), (1, attempts));
            assert!(after.last_error.unwrap().contains("secret-bob-"));
            set("guests", "fails", values! { next_attempt_at: 5_i64 }).await?;
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_load_that_read_the_old_values_saves_no_snapshot_after_the_erasure() {
    for (name, level) in levels() {
        if name == "sr" {
            // The read of the load locks the rows that the erasure changes.
            continue;
        }
        for has_a_snapshot in [false, true] {
            deployed("erase_save", Some(level), async |other| {
                append("acme", "1", vec![booked("ann")]).await?;
                if has_a_snapshot {
                    texts("acme", "1").await?;
                    append("acme", "1", vec![booked("ann")]).await?;
                }
                let seen = Mutex::new(Vec::new());
                let command = |booking: &Booking| {
                    seen.lock().unwrap().clone_from(&booking.texts);
                    on_another_thread(&other, async || erase("acme", "ann").await)?;
                    Ok::<_, laravel::Error>(Vec::new())
                };
                let load = async { stream::<Booking>("1").execute(command).await };
                enter(scope("acme"), load).await?;
                let seen = seen.into_inner().unwrap();
                assert_eq!(seen.last(), Some(&Some(secret("ann"))), "{name}");
                assert_eq!(found_of("ann").await?, [""; 0], "{name} {has_a_snapshot}");

                assert_eq!(texts("acme", "1").await?, vec![None; seen.len()]);
                let state: Vec<String> = db::table("sourcery_snapshots").pluck("state").await?;
                assert_eq!(state.len(), 1);
                assert!(
                    state[0].contains("null"),
                    "{name}: the next load saves: {state:?}"
                );
                Ok(())
            })
            .await;
        }
    }
}

#[laravel::test]
async fn a_snapshot_that_vanishes_before_the_erasure_updates_it_gets_a_row_without_a_state() {
    // At a stricter level, the delete waits for the erasure, or the erasure runs again.
    for (name, level) in levels().into_iter().filter(|(name, _)| *name == "rc") {
        deployed("erase_no_row", Some(level), async |other| {
            append("acme", "1", vec![booked("ann")]).await?;
            texts("acme", "1").await?;
            let deleted = Arc::new(AtomicUsize::new(0));
            db::manager().before_executing({
                let deleted = Arc::clone(&deleted);
                move |query| {
                    let sql = query.sql.to_ascii_lowercase();
                    let updates = sql.starts_with("update") && sql.contains("sourcery_snapshots");
                    if !updates || deleted.fetch_add(1, Ordering::Relaxed) > 0 {
                        return Ok(());
                    }
                    on_another_thread(&other, async || {
                        let rows = db::table("sourcery_snapshots").delete().await?;
                        assert_eq!(rows, 1, "the snapshot of the load");
                        Ok(())
                    })
                }
            });
            erase("acme", "ann").await?;
            assert_eq!(deleted.load(Ordering::Relaxed), 1, "{name}: it ran once");
            let rows: Vec<(i64, String)> = db::table("sourcery_snapshots")
                .select(["version", "state"])
                .get()
                .await?;
            assert_eq!(rows, [(0, String::new())], "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn an_erasure_waits_for_an_open_append_and_takes_its_value() {
    for (name, level) in levels() {
        deployed("erase_append", Some(level), async |_| {
            append("acme", "0", vec![booked("ann")]).await?;
            for person in ["ann", "new"] {
                let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let mut writer = laravel::task::spawn({
                    let (open, release) = (Arc::clone(&open), Arc::clone(&release));
                    async move {
                        db::transaction(async |_| {
                            append("acme", person, vec![booked(person)]).await?;
                            open.notify_one();
                            release.notified().await;
                            Ok(())
                        })
                        .await
                    }
                });
                signalled(&open, &mut writer).await;
                let erasure = laravel::task::spawn(async move { erase("acme", person).await });
                // MariaDB's snapshot isolation ends the insert of a new person's row at once.
                let gives_up = driver() == Driver::MariaDb && person == "new";
                if !gives_up {
                    until_a_lock_waits_or(|| erasure.is_finished()).await?;
                    assert!(!erasure.is_finished(), "{name}: the append is open");
                }
                release.notify_one();
                writer.await??;
                erasure.await??;
                let left = found_of(person).await?;
                assert_eq!(left, [""; 0], "{name} {person}");
            }
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn two_people_of_one_older_event_erased_at_once_both_lose_their_data() {
    for (name, level) in levels() {
        deployed("erase_two", Some(level), async |other| {
            let text = format!("{} and {}", secret("ann"), secret("bob"));
            append("acme", "1", vec![remarked(text)]).await?;
            let second = Arc::new(Mutex::new(None));
            db::manager().before_executing({
                let second = Arc::clone(&second);
                move |query| {
                    let sql = query.sql.to_ascii_lowercase();
                    let mut second = second.lock().unwrap();
                    let writes = sql.starts_with("update") && sql.contains("sourcery_events");
                    if !writes || second.is_some() {
                        return Ok(());
                    }
                    let (app, (waits, waiting)) = (other.clone(), mpsc::channel());
                    *second = Some(std::thread::spawn(move || {
                        on_another_thread(&app, async move || {
                            let bob = laravel::task::spawn(erase("acme", "bob"));
                            until_a_lock_waits_or(|| bob.is_finished()).await?;
                            waits.send(()).unwrap();
                            bob.await?
                        })
                    }));
                    // The erasure of bob waits for the event, or it ends before ann's writes it.
                    waiting.recv().expect("the erasure of bob waits or ends");
                    Ok(())
                }
            });
            erase("acme", "ann").await?;
            let bob = second.lock().unwrap().take().expect("ann's writes");
            bob.join().expect("the erasure of bob ends")?;
            assert_eq!(
                texts("acme", "1").await?,
                [Some(" and ".to_owned())],
                "{name}"
            );
            assert_eq!(found("secret-").await?, [""; 0], "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn work_at_the_same_moment_leaves_no_value_and_no_append_of_another_person_fails() {
    for (name, level) in each_level() {
        deployed("erase_storm", Some(level), async |_| {
            for storm in 0..4 {
                let tenant = format!("storm-{name}-{storm}");
                for n in 0..4 {
                    let id = n.to_string();
                    append(&tenant, &id, vec![booked("ann"), booked("bob")]).await?;
                    append_old(&tenant, &id, "ann").await?;
                }
                rounds(&tenant).await?;
                let work = (0..14).map(|n| {
                    let tenant = tenant.clone();
                    async move {
                        let tenant = tenant.as_str();
                        let new = format!("new-{n}");
                        let done = match n {
                            0 | 1 => erase(tenant, "ann").await,
                            2 => erase(tenant, "cid").await,
                            3..=5 => append(tenant, &new, vec![booked("ann")]).await,
                            6..=9 => append(tenant, &new, vec![booked("bob"), noted("dee")]).await,
                            10 | 11 => texts(tenant, &(n - 10).to_string()).await.map(drop),
                            12 => run("guests", tenant, LIMITS).await.map(drop),
                            _ => replay("emails", tenant).await.map(drop),
                        };
                        (n, done)
                    }
                });
                let mut appended = 4;
                for (n, done) in together(work).await {
                    // Appends alone conflict at SERIALIZABLE too, without an erasure beside them.
                    let conflict = matches!(
                        done.as_ref().map_err(|error| error.downcast_ref()),
                        Err(Some(Error::Conflict { .. }))
                    );
                    if name == "sr" && (3..=9).contains(&n) && conflict {
                        continue;
                    }
                    appended += usize::from((6..=9).contains(&n));
                    let refused = (3..=5).contains(&n)
                        && done.as_ref().is_err_and(|error| is_erased(error, "ann"));
                    assert!(done.is_ok() || refused, "{name}: work {n}: {done:?}");
                }
                assert_eq!(found_of("ann").await?, [""; 0], "{name}");
                rounds(&tenant).await?;
                assert_eq!(found_of("ann").await?, [""; 0], "{name}: after the rounds");
                let of_bob = |rows: Vec<(i64, String, Option<String>)>| {
                    let bob = rows.iter().filter(|(_, person, _)| person == "bob");
                    bob.count()
                };
                assert_eq!(of_bob(rows("guests", &tenant).await?), appended, "{name}");
                assert_eq!(of_bob(rows("emails", &tenant).await?), appended, "{name}");
            }
            Ok(())
        })
        .await;
    }
}
