//! The history of a stream: its pages, the events that a page can't read or lacks, and what a page
//! reads of the metadata and of the personal values.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};

use common::deployment::{Deployment, driver, levels, on_another_thread};
use common::{Order, OrderEvent, OrderPlaced, bounded, sourcery, statements, write_row};
use laravel::db::{self, Driver, col, values};
use laravel::foundation::Application;
use laravel::str::Uuid;
use redhaven_sourcery::__private::snapshots_after;
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, PastEvent, Personal, Snapshots, Stream, metadata, stream,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "visit.booked")]
struct Booked {
    email: Personal<String>,
    phone: Personal<String>,
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "visit.moved")]
struct MovedV1(u64);

#[derive(Event, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[event(name = "visit.moved", from = MovedV1)]
struct Moved {
    day: u64,
}

impl From<MovedV1> for Moved {
    fn from(old: MovedV1) -> Self {
        Self { day: old.0 }
    }
}

#[derive(EventSet, Clone, Debug, PartialEq)]
enum VisitEvent {
    Booked(Booked),
    Moved(Moved),
}

/// An aggregate that saves a snapshot after each event, so that a test sees a snapshot that the
/// history reads or saves.
#[derive(Default, Serialize, Deserialize, PartialEq)]
struct Visit(u64);

impl Aggregate for Visit {
    const NAME: &'static str = "visit";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = VisitEvent;

    fn apply(&mut self, _: &VisitEvent) {
        self.0 += 1;
    }
}

fn booked(person: &str, email: &str) -> VisitEvent {
    let email = Personal::new(person, email.to_owned());
    let phone = Personal::new(person, "555".to_owned());
    Booked { email, phone }.into()
}

async fn append<A: Aggregate>(id: &str, events: Vec<A::Event>) -> laravel::Result<()>
where
    A::Event: Clone,
{
    let command = |_: &A| Ok::<_, laravel::Error>(events.clone());
    stream::<A>(id).execute(command).await.map(drop)
}

/// Appends an `OrderPlaced` with each of `totals` to the stream `id` of `Order`.
async fn place(id: &str, totals: impl IntoIterator<Item = u64>) -> laravel::Result<()> {
    let totals: Vec<u64> = totals.into_iter().collect();
    let placed = |total: &u64| OrderPlaced { total: *total }.into();
    let command = |_: &Order| Ok::<_, laravel::Error>(totals.iter().map(placed).collect());
    stream::<Order>(id).execute(command).await.map(drop)
}

/// The version and the total of each event of a page.
fn totals(page: &[PastEvent<OrderEvent>]) -> Vec<(i64, u64)> {
    let total = |past: &PastEvent<OrderEvent>| match &past.event {
        Ok(OrderEvent::Placed(placed)) => (past.version, placed.total),
        other => panic!("{other:?}"),
    };
    page.iter().map(total).collect()
}

/// The versions of an empty page.
const NONE: [i64; 0] = [];

fn versions<E>(page: &[PastEvent<E>]) -> Vec<i64> {
    page.iter().map(|past| past.version).collect()
}

/// The version, the email and the phone of each `Booked` of a page.
fn values_of(page: &[PastEvent<VisitEvent>]) -> Vec<(i64, Option<&str>, Option<&str>)> {
    page.iter()
        .map(|past| match &past.event {
            Ok(VisitEvent::Booked(booked)) => (
                past.version,
                booked.email.get().map(String::as_str),
                booked.phone.get().map(String::as_str),
            ),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// The missing version that a broken page of `Order` names.
fn missing<T>(page: laravel::Result<T>) -> i64 {
    let Err(error) = page else {
        panic!("the page lacks an event");
    };
    match sourcery(&error) {
        Error::BrokenStream {
            aggregate: "order",
            id,
            version,
        } if id == "7" => *version,
        other => panic!("{other:?}"),
    }
}

/// Erases `person` as `personal::erase` does: closed, and then without values.
async fn erase(person: &str) -> laravel::Result<()> {
    redhaven_sourcery::personal::erase(person).await
}

#[laravel::test(app = common::create)]
async fn a_page_holds_the_newest_events_first_and_the_next_page_those_before_it()
-> laravel::Result<()> {
    place("7", 1..=5).await?;
    let order = stream::<Order>("7");

    let page = order.history(2).await?;
    assert_eq!(totals(&page), [(5, 5), (4, 4)]);
    let stored: Vec<(Uuid, laravel::time::Timestamp)> = db::table("sourcery_events")
        .select(["id", "appended_at"])
        .order_by(col("version").desc())
        .get()
        .await?;
    let found: Vec<_> = page
        .iter()
        .map(|past| (past.id, past.appended_at))
        .collect();
    assert_eq!(found, stored[..2]);
    let positions = db::table("sourcery_positions").count().await?;
    assert_eq!(positions, 0, "no event of the page has a position yet");

    assert_eq!(totals(&order.history_before(4, 2).await?), [(3, 3), (2, 2)]);
    assert_eq!(totals(&order.history_before(2, 2).await?), [(1, 1)]);
    assert_eq!(versions(&order.history_before(9, 2).await?), [5, 4]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_limit_past_the_stream_gives_the_whole_stream_and_a_limit_of_0_nothing()
-> laravel::Result<()> {
    place("7", 1..=3).await?;
    let order = stream::<Order>("7");
    for limit in [3, 4, u64::MAX] {
        assert_eq!(versions(&order.history(limit).await?), [3, 2, 1]);
        for above in [4, 9, i64::MAX] {
            let page = order.history_before(above, limit).await?;
            assert_eq!(versions(&page), [3, 2, 1], "before {above}");
        }
        assert_eq!(versions(&order.history_before(3, limit).await?), [2, 1]);
    }
    assert_eq!(versions(&order.history(0).await?), NONE);
    assert_eq!(versions(&order.history_before(3, 0).await?), NONE);
    for before in [1, 0, -1, i64::MIN] {
        assert_eq!(versions(&order.history_before(before, 9).await?), NONE);
    }
    let empty = stream::<Order>("8");
    for limit in [0, 1, u64::MAX] {
        assert_eq!(versions(&empty.history(limit).await?), NONE);
        assert_eq!(versions(&empty.history_before(5, limit).await?), NONE);
    }
    let error = stream::<Order>("").history(1).await.unwrap_err();
    assert!(
        matches!(sourcery(&error), Error::InvalidId { length: 0, .. }),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_writer_between_two_pages_makes_no_event_come_twice_or_never() -> laravel::Result<()> {
    place("7", 1..=7).await?;
    let order = stream::<Order>("7");
    let mut seen = Vec::new();
    let mut page = order.history(3).await?;
    for round in 0..5 {
        let Some(last) = page.last() else { break };
        let last = last.version;
        seen.extend(versions(&page));
        place("7", [100 + round, 200 + round]).await?;
        page = order.history_before(last, 3).await?;
    }
    assert_eq!(seen, [7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(versions(&page), NONE);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_has_the_events_of_its_own_tenant_and_aggregate_alone() -> laravel::Result<()> {
    use redhaven_tenant_contract::{Current, Id, enter};
    let of = |tenant: &'static str| Current::Tenant(Id::from(tenant));
    let booked = |email: &str| vec![booked("ann", email)];
    append::<Visit>("6", booked("before")).await?;
    append::<Visit>("7", booked("none")).await?;
    enter(of("acme"), append::<Visit>("7", booked("acme"))).await?;
    enter(of("globex"), append::<Visit>("7", booked("globex"))).await?;
    append::<Visit>("8", booked("after")).await?;
    place("7", [1]).await?;

    let visit = stream::<Visit>("7");
    let page = visit.history(9).await?;
    assert_eq!(values_of(&page), [(1, Some("none"), Some("555"))]);
    let page = enter(of("acme"), visit.history(9)).await?;
    assert_eq!(values_of(&page), [(1, Some("acme"), Some("555"))]);
    let page = enter(of("globex"), visit.history_before(2, 9)).await?;
    assert_eq!(values_of(&page), [(1, Some("globex"), Some("555"))]);
    assert_eq!(totals(&stream::<Order>("7").history(9).await?), [(1, 1)]);

    // Values of another tenant that name an event of acme, as a writer other than Sourcery leaves.
    db::table("sourcery_personal_values")
        .filter(col("tenant_id").eq("acme"))
        .update(values! { tenant_id: "initech" })
        .await?;
    let page = enter(of("acme"), visit.history(9)).await?;
    assert_eq!(values_of(&page), [(1, None, None)]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_event_that_the_program_cannot_read_is_an_error_beside_the_others() -> laravel::Result<()>
{
    metadata::add("user_id", 7);
    append::<Visit>("7", vec![Moved { day: 1 }.into(), Moved { day: 2 }.into()]).await?;
    for (version, event, payload) in [
        (3, "visit.moved", json!(3)),
        (4, "visit.gone", json!({})),
        (5, "visit.moved", json!({ "day": "x" })),
        (6, "visit.moved", json!({ "day": 6 })),
    ] {
        write_row("visit", "7", version, event, payload).await?;
    }
    for (version, shape) in [(2, 3), (5, 2), (6, 2)] {
        db::table("sourcery_events")
            .filter(col("version").eq(version))
            .update(values! { shape: shape })
            .await?;
    }

    let page = stream::<Visit>("7").history(9).await?;
    assert_eq!(versions(&page), [6, 5, 4, 3, 2, 1]);
    let read: Vec<_> = page.iter().map(|past| past.event.as_ref().ok()).collect();
    let moved = |day| VisitEvent::Moved(Moved { day });
    assert_eq!(
        read,
        [
            Some(&moved(6)),
            None,
            None,
            Some(&moved(3)),
            None,
            Some(&moved(1))
        ]
    );
    let error = |n: usize| page[n].event.as_ref().unwrap_err();
    assert!(
        matches!(
            error(1),
            Error::InvalidPayload { aggregate: "visit", event, shape: 2, .. }
                if event == "visit.moved"
        ),
        "{:?}",
        error(1)
    );
    assert!(
        matches!(
            error(2),
            Error::UnknownEvent { aggregate: "visit", event } if event == "visit.gone"
        ),
        "{:?}",
        error(2)
    );
    assert!(
        matches!(
            error(4),
            Error::NewerShape { aggregate, event, shape: 3 }
                if aggregate == "visit" && event == "visit.moved"
        ),
        "{:?}",
        error(4)
    );
    assert_eq!(page[4].metadata("user_id"), Some(7));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_that_lacks_an_event_fails_and_names_its_version() -> laravel::Result<()> {
    place("7", 1..=6).await?;
    let delete = async |version: i64| {
        db::table("sourcery_events")
            .filter(col("version").eq(version))
            .delete()
            .await
    };
    let order = stream::<Order>("7");

    delete(4).await?;
    assert_eq!(missing(order.history(9).await), 4);
    assert_eq!(missing(order.history(3).await), 4);
    assert_eq!(missing(order.history_before(6, 2).await), 4);
    assert_eq!(versions(&order.history(2).await?), [6, 5]);
    for limit in [1, 9, u64::MAX] {
        assert_eq!(missing(order.history_before(5, limit).await), 4);
    }
    assert_eq!(versions(&order.history_before(5, 0).await?), NONE);
    assert_eq!(versions(&order.history_before(4, 9).await?), [3, 2, 1]);

    delete(1).await?;
    assert_eq!(missing(order.history_before(4, 3).await), 1);
    assert_eq!(missing(order.history_before(4, u64::MAX).await), 1);
    assert_eq!(versions(&order.history_before(4, 2).await?), [3, 2]);

    delete(2).await?;
    assert_eq!(missing(order.history_before(4, 9).await), 2);

    delete(3).await?;
    assert_eq!(versions(&order.history(2).await?), [6, 5]);
    assert_eq!(missing(order.history_before(5, 2).await), 4);
    assert_eq!(versions(&order.history_before(4, 2).await?), NONE);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_gives_the_metadata_with_its_personal_values_and_debug_hides_them()
-> laravel::Result<()> {
    metadata::add("user_id", 7);
    metadata::add("ip", Personal::new("ann", "10.0.0.1"));
    let moved = VisitEvent::from(Moved { day: 1 });
    append::<Visit>("7", vec![booked("ann", "a1"), moved]).await?;

    let page = stream::<Visit>("7").history(9).await?;
    for past in &page {
        assert_eq!(past.metadata("user_id"), Some(7));
        assert_eq!(past.metadata::<String>("user_id"), None);
        assert_eq!(past.metadata::<i64>("none"), None);
        assert!(past.metadata::<String>("correlation_id").is_some());
        let ip: Personal<String> = past.metadata("ip").unwrap();
        assert_eq!(ip.get().map(String::as_str), Some("10.0.0.1"));
        let debug = format!("{past:?}");
        assert!(debug.starts_with("PastEvent { id: "), "{debug}");
        assert!(debug.contains("\"person\": String(\"ann\")"), "{debug}");
        assert!(!debug.contains("10.0.0.1"), "{debug}");
    }
    assert_eq!(values_of(&page[1..]), [(1, Some("a1"), Some("555"))]);

    erase("ann").await?;
    let page = stream::<Visit>("7").history(9).await?;
    let ip: Personal<String> = page[0].metadata("ip").unwrap();
    assert_eq!((ip.person(), ip.get()), ("ann", None));
    assert_eq!(values_of(&page[1..]), [(1, None, None)]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_reads_its_events_and_then_the_values_of_500_events_at_a_time() -> laravel::Result<()>
{
    let of = |n: i64| (format!("p{}", n % 3), format!("e{n}"));
    let events = (1..=1_001).map(of);
    let events = events.map(|(person, email)| booked(&person, &email));
    append::<Visit>("7", events.collect()).await?;
    append::<Visit>("7", vec![Moved { day: 1 }.into()]).await?;
    let sent = statements();
    let read = async |visit: Stream<Visit>, before: i64, limit: u64| {
        let start = sent.lock().unwrap().len();
        let page = visit.history_before(before, limit).await?;
        let sent = sent.lock().unwrap()[start..].to_vec();
        assert!(sent[0].contains("sourcery_events"), "{sent:?}");
        for sql in &sent[1..] {
            assert!(sql.contains("sourcery_personal_values"), "{sql}");
            let (_, filter) = sql.split_once(" where ").unwrap();
            assert!(filter.contains("tenant_id"), "{sql}");
        }
        Ok::<_, laravel::Error>((page, sent.len()))
    };

    let visit = || stream::<Visit>("7");
    for (before, limit, statements) in [
        (1_003, 1, 1),
        (1_003, 0, 1),
        (1, 9, 1),
        (1_003, 2, 2),
        (1_001, 500, 2),
        (1_002, 500, 2),
        (1_002, 501, 3),
        (1_002, u64::MAX, 4),
    ] {
        let (page, sent) = read(visit(), before, limit).await?;
        assert_eq!(sent, statements, "{limit} events before {before}");
        if before != 1_002 {
            continue;
        }
        for (past, version) in page.iter().zip((1..=1_001).rev()) {
            assert_eq!(past.version, version);
            let Ok(VisitEvent::Booked(booked)) = &past.event else {
                panic!("{past:?}");
            };
            let (person, email) = of(version);
            assert_eq!(booked.email.person(), person);
            assert_eq!(booked.email.get(), Some(&email));
        }
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn inside_a_transaction_a_page_has_its_uncommitted_events() -> laravel::Result<()> {
    append::<Visit>("7", vec![booked("ann", "a1")]).await?;
    let rolled_back: laravel::Result<()> = db::transaction(async |_| {
        append::<Visit>("7", vec![booked("bob", "b2")]).await?;
        let page = stream::<Visit>("7").history(9).await?;
        assert_eq!(
            values_of(&page),
            [(2, Some("b2"), Some("555")), (1, Some("a1"), Some("555"))]
        );
        Err(laravel::Error::msg("roll back"))
    })
    .await;
    assert_eq!(rolled_back.unwrap_err().to_string(), "roll back");
    let page = stream::<Visit>("7").history(9).await?;
    assert_eq!(values_of(&page), [(1, Some("a1"), Some("555"))]);
    Ok(())
}

/// Runs `test` on a database of its own, whose sessions start with `level`, with a second
/// application of the same database.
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
            bounded("the test", "a read never ends", test(other)).await
        })
        .await;
}

#[laravel::test]
async fn an_erasure_between_the_two_reads_of_a_page_leaves_its_events_without_the_values() {
    deployed("history_erased", None, async |other| {
        append::<Visit>("7", vec![booked("ann", "a1"), booked("bob", "b2")]).await?;
        let erased = AtomicBool::new(false);
        db::manager().before_executing(move |query| {
            if query.sql.contains("sourcery_personal_values")
                && !erased.swap(true, Ordering::Relaxed)
            {
                on_another_thread(&other, async || erase("ann").await)?;
            }
            Ok(())
        });
        let page = stream::<Visit>("7").history(9).await?;
        assert_eq!(
            values_of(&page),
            [(2, Some("b2"), Some("555")), (1, None, None)]
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn two_pages_of_one_transaction_see_what_its_isolation_shows() {
    for (name, level) in levels() {
        deployed("history_isolation", Some(level), async |other| {
            // A read at SERIALIZABLE locks its rows on MySQL and MariaDB, so nothing changes them.
            if name == "sr" && driver() != Driver::Postgres {
                return Ok(());
            }
            append::<Visit>("7", vec![booked("ann", "a1")]).await?;
            let visit = stream::<Visit>("7");
            let first = [(1, Some("a1"), Some("555"))];
            let erased = [(2, Some("b2"), Some("555")), (1, None, None)];
            db::transaction(async |_| {
                assert_eq!(values_of(&visit.history(9).await?), first, "{name}");
                on_another_thread(&other, async || {
                    append::<Visit>("7", vec![booked("bob", "b2")]).await?;
                    erase("ann").await
                })?;
                let page = visit.history(9).await?;
                match name {
                    "rc" => assert_eq!(values_of(&page), erased, "{name}"),
                    _ => assert_eq!(values_of(&page), first, "{name}"),
                }
                Ok(())
            })
            .await?;
            assert_eq!(values_of(&visit.history(9).await?), erased, "{name}");
            Ok(())
        })
        .await;
    }
}
