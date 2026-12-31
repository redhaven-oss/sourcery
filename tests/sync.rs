//! The synchronous projectors: what an append projects itself, what it leaves to the background,
//! and what the background skips. The program has five of them, and one projector in the
//! background. `tests/sync_model.rs` runs them in random orders.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::deployment::{
    Deployment, driver, levels, on_another_thread, runs_again, signalled, together,
    until_a_lock_waits_or,
};
use common::{NONE, bounded, server_error, slot, sourcery, statements, unique_violation};
use laravel::db::{self, DatabaseError, Driver, ErrorKind, col, values};
use laravel::foundation::Application;
use redhaven_sourcery::__private::{Ended, LIMITS, Limits, Poller, position, replay, run};
use redhaven_sourcery::testing::project;
use redhaven_sourcery::{
    Aggregate, Error, Event, EventSet, Personal, Recorded, metadata, personal, projector, stream,
};
use redhaven_tenant_contract::{Current, Id};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

/// What Sourcery adds to the stored revision of a checkpoint that is ready.
const READY: i32 = 1_000_000_000;

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "note.written")]
struct Written {
    what: String,
    by: Personal<String>,
}

#[derive(Event, Serialize, Deserialize, Clone, Debug)]
#[event(name = "note.closed")]
struct Closed;

#[derive(EventSet, Clone, Debug)]
enum NoteEvent {
    Written(Written),
    Closed(Closed),
}

#[derive(Default)]
struct Note;

impl Aggregate for Note {
    const NAME: &'static str = "note";
    type Event = NoteEvent;

    fn apply(&mut self, _: &NoteEvent) {}
}

/// The set of the projectors: none names `note.closed`.
#[derive(EventSet)]
enum Writes {
    Written(Written),
}

#[derive(Debug, thiserror::Error)]
#[error("the handler refuses it")]
struct Refused;

/// How many more times the handler of `notes` fails at the event `unique` or `deadlock`.
static FAILS: AtomicU32 = AtomicU32::new(0);
/// How many times the handler of `notes` ran on the event `unique` or `deadlock`.
static RUNS: AtomicU32 = AtomicU32::new(0);
/// The tests that use `FAILS`, one at a time.
static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn fails() -> bool {
    RUNS.fetch_add(1, Ordering::Relaxed);
    let less = |left: u32| left.checked_sub(1);
    FAILS
        .try_update(Ordering::Relaxed, Ordering::Relaxed, less)
        .is_ok()
}

/// Writes one row for each event. The key of `notes` fails a second handling of an event, and the
/// handler fails on an event whose stream lacks the row before it.
#[projector(name = "notes", sync, revision = 2, clear = clear_notes)]
async fn notes(Writes::Written(written): Writes, recorded: &Recorded) -> laravel::Result<()> {
    match written.what.as_str() {
        "refuse" => return Err(Refused.into()),
        "panic" => panic!("the handler panics"),
        "nest" => return write("nested", &["x"]).await,
        "unique" if fails() => {
            let row = || db::table("shared").insert(values! { id: 1_i64 });
            row().await?;
            row().await?;
        }
        "deadlock" if fails() => {
            return Err(server_error(&violation(), ErrorKind::Deadlock, Some(1213)));
        }
        _ => {}
    }
    let name: Option<Personal<String>> = recorded.metadata("name");
    db::table("notes")
        .insert(values! {
            event_id: recorded.id,
            tenant_id: recorded.tenant.as_str(),
            stream_id: recorded.stream_id.as_str(),
            version: recorded.version,
            what: written.what,
            written_by: written.by.get().cloned(),
            name: name.and_then(|name| name.get().cloned()),
            appended_at: recorded.appended_at.to_string(),
            position: recorded.position,
        })
        .await?;
    Ok(())
}

/// The unique violation that `violation` gives as a base for the other errors.
static VIOLATION: Mutex<Option<laravel::Error>> = Mutex::new(None);

fn violation() -> laravel::Error {
    VIOLATION.lock().unwrap().clone().unwrap()
}

/// Where `clear_notes` waits for the tenant `held`.
static CLEARING: Mutex<Option<(Arc<Notify>, Arc<Notify>)>> = Mutex::new(None);

async fn clear_notes(tenant: &str) -> laravel::Result<()> {
    db::table("notes")
        .filter(col("tenant_id").eq(tenant))
        .delete()
        .await?;
    let waits = if tenant == "held" {
        CLEARING.lock().unwrap().take()
    } else {
        None
    };
    if let Some((entered, release)) = waits {
        entered.notify_one();
        release.notified().await;
    }
    Ok(())
}

/// The stream, the version, and the projector of each call of `also` and `names`.
static CALLS: Mutex<Vec<(String, i64, &str)>> = Mutex::new(Vec::new());

fn called(recorded: &Recorded, projector: &'static str) {
    let call = (recorded.stream_id.clone(), recorded.version, projector);
    CALLS.lock().unwrap().push(call);
}

#[projector(name = "also", sync, clear = clear_nothing)]
async fn also(_: Writes, recorded: &Recorded) -> laravel::Result<()> {
    called(recorded, "also");
    std::future::ready(Ok(())).await
}

/// Keeps the names of the people, with an `erase` of its own.
#[projector(name = "names", sync, erase = forget_names)]
async fn names(Writes::Written(written): Writes, recorded: &Recorded) -> laravel::Result<()> {
    called(recorded, "names");
    db::table("names")
        .insert(values! { event_id: recorded.id, person: written.by.person() })
        .await?;
    Ok(())
}

async fn forget_names(_: &str, person: &str) -> laravel::Result<()> {
    db::table("names")
        .filter(col("person").eq(person))
        .delete()
        .await?;
    Ok(())
}

#[projector(name = "third", sync, clear = clear_nothing)]
async fn third(_: Writes, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

#[projector(name = "fourth", sync, clear = clear_nothing)]
async fn fourth(_: Writes, _: &Recorded) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

async fn clear_nothing(_: &str) -> laravel::Result<()> {
    std::future::ready(Ok(())).await
}

/// The projector in the background. It writes the position of each event.
#[projector(name = "later", clear = clear_later)]
async fn later(_: Writes, recorded: &Recorded) -> laravel::Result<()> {
    db::table("later")
        .insert(values! { tenant_id: recorded.tenant.as_str(), position: recorded.position })
        .await?;
    Ok(())
}

async fn clear_later(tenant: &str) -> laravel::Result<()> {
    let rows = db::table("later").filter(col("tenant_id").eq(tenant));
    rows.delete().await?;
    Ok(())
}

async fn write(id: &str, whats: &[&str]) -> laravel::Result<()> {
    let events = |_: &Note| {
        let written = whats.iter().map(|what| match *what {
            "closed" => Closed.into(),
            what => Written {
                what: what.to_owned(),
                by: Personal::new("ann", "Ann".to_owned()),
            }
            .into(),
        });
        Ok::<_, laravel::Error>(written.collect())
    };
    Box::pin(stream::<Note>(id).execute(events)).await.map(drop)
}

/// An append of a program that has no synchronous projector, such as Sourcery 0.4.
async fn write_by_an_older_program(id: &str, version: i64, what: &str) -> laravel::Result<()> {
    let event = laravel::str::uuid7();
    db::table("sourcery_events")
        .insert(values! {
            id: event,
            tenant_id: "",
            aggregate: "note",
            stream_id: id,
            version: version,
            event: "note.written",
            payload: serde_json::json!({ "what": what, "by": { "$personal": { "person": "ann" } } }),
            appended_at: laravel::now().timestamp(),
        })
        .await?;
    db::table("sourcery_unpositioned")
        .insert(values! { tenant_id: "", event_id: event })
        .await?;
    Ok(())
}

/// The stream, the version, and the text of each row of `notes`.
async fn rows() -> laravel::Result<Vec<(String, i64, String)>> {
    db::table("notes")
        .select(["stream_id", "version", "what"])
        .order_by("stream_id")
        .order_by("version")
        .get()
        .await
}

fn row(stream: &str, version: i64, what: &str) -> (String, i64, String) {
    (stream.to_owned(), version, what.to_owned())
}

type Whole = (
    laravel::str::Uuid,
    Option<String>,
    Option<String>,
    String,
    Option<i64>,
);

/// All that the handler of `notes` got with each event.
async fn whole_rows() -> laravel::Result<Vec<Whole>> {
    db::table("notes")
        .select(["event_id", "written_by", "name", "appended_at", "position"])
        .order_by("stream_id")
        .order_by("version")
        .get()
        .await
}

/// The number of the marks of `projector`.
async fn marks(projector: &str) -> laravel::Result<u64> {
    db::table("sourcery_projected")
        .filter(col("projector").eq(projector))
        .count()
        .await
}

/// The counter of the gate of no tenant.
async fn cleared() -> laravel::Result<Option<i64>> {
    db::table("sourcery_gates")
        .select(["cleared"])
        .filter(col("tenant_id").eq(""))
        .first()
        .await
}

/// The position, the stored revision, and whether it builds, of the checkpoint of `projector`.
async fn checkpoint(projector: &str) -> laravel::Result<Option<(i64, i32, bool)>> {
    let row: Option<(i64, i32, Option<i64>)> = db::table("sourcery_checkpoints")
        .select(["position", "revision", "building_since"])
        .filter(col("tenant_id").eq("") & col("projector").eq(projector))
        .first()
        .await?;
    Ok(row.map(|(position, revision, building)| (position, revision, building.is_some())))
}

async fn set_revision(projector: &str, revision: i32) -> laravel::Result<()> {
    db::table("sourcery_checkpoints")
        .filter(col("tenant_id").eq("") & col("projector").eq(projector))
        .update(values! { revision: revision })
        .await?;
    Ok(())
}

/// One round of `projector`.
async fn one_round(projector: &str) -> laravel::Result<Ended> {
    let once = Limits::of(200, 1, Duration::from_secs(60)).unwrap();
    Ok(run(projector, once).await?.end)
}

/// The levels where a plain read locks no row. At SERIALIZABLE on MySQL and MariaDB it locks each,
/// so an append waits for each transaction that changes a checkpoint, and holds it.
fn levels_of_plain_reads() -> impl Iterator<Item = (&'static str, &'static str)> {
    let postgres = |url: String| url.starts_with("postgres");
    let postgres = std::env::var("SOURCERY_TEST_DATABASE").is_ok_and(postgres);
    let levels = levels().into_iter();
    levels.filter(move |(name, _)| postgres || *name != "sr")
}

/// Runs `test` on a database of its own, whose sessions start with `level`. It gets a second
/// application on the database.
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
    deployed_with(&deployment, create(), async || test(other).await).await;
}

/// Runs `test` in `app`, with the tables of the projectors.
async fn deployed_with(
    deployment: &Deployment,
    app: Application,
    test: impl AsyncFnOnce() -> laravel::Result<()>,
) {
    deployment
        .run(app, async || {
            let id = match driver() {
                Driver::Postgres | Driver::MariaDb => "UUID",
                Driver::Sqlite => "BLOB",
                Driver::MySql => "CHAR(36)",
            };
            for table in [
                format!(
                    "notes (event_id {id} PRIMARY KEY, tenant_id VARCHAR(63) NOT NULL, \
                     stream_id VARCHAR(60) NOT NULL, version BIGINT NOT NULL, \
                     what VARCHAR(60) NOT NULL, written_by VARCHAR(60), name VARCHAR(60), \
                     appended_at VARCHAR(60) NOT NULL, position BIGINT, \
                     UNIQUE (tenant_id, stream_id, version))"
                ),
                format!("names (event_id {id} PRIMARY KEY, person VARCHAR(60) NOT NULL)"),
                "later (tenant_id VARCHAR(63), position BIGINT, PRIMARY KEY (tenant_id, position))"
                    .to_owned(),
                "shared (id BIGINT PRIMARY KEY)".to_owned(),
            ] {
                db::default_connection()?
                    .query(db::AssertSqlSafe(format!("CREATE TABLE {table}")))
                    .statement()
                    .await?;
            }
            bounded("the test", "an append or a round never ends", test()).await
        })
        .await;
}

#[laravel::test]
async fn an_append_projects_a_new_tenant_from_its_first_event() {
    deployed("sync_first", None, async |_| {
        write("a", &["1", "closed", "2"]).await?;
        let mut expected = vec![row("a", 1, "1"), row("a", 3, "2")];
        assert_eq!(rows().await?, expected);
        assert_eq!(marks("notes").await?, 3, "a mark also for `note.closed`");
        assert_eq!(cleared().await?, Some(0));
        assert_eq!(checkpoint("notes").await?, Some((0, READY + 2, false)));
        assert_eq!(checkpoint("also").await?, Some((0, READY + 1, false)));
        assert_eq!(checkpoint("later").await?, None);

        write("a", &["3"]).await?;
        expected.push(row("a", 4, "3"));
        assert_eq!(rows().await?, expected, "the event before it is marked");

        project().await?;
        assert_eq!(rows().await?, expected, "the background skips each mark");
        assert_eq!(db::table("sourcery_projected").count().await?, 0);
        assert_eq!(checkpoint("notes").await?, Some((4, READY + 2, false)));
        assert_eq!(checkpoint("later").await?, Some((4, 1, false)));
        let positions: Vec<i64> = db::table("later")
            .order_by("position")
            .pluck("position")
            .await?;
        assert_eq!(
            positions,
            [1, 3, 4],
            "in the background, there is a position"
        );

        write("a", &["4"]).await?;
        write("b", &["1"]).await?;
        expected.extend([row("a", 5, "4"), row("b", 1, "1")]);
        assert_eq!(
            rows().await?,
            expected,
            "the checkpoint passed the last one"
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_append_runs_the_projectors_in_the_order_of_the_events_then_of_their_names() {
    deployed("sync_order", None, async |_| {
        write("in-order", &["1", "2"]).await?;
        let mut calls = CALLS.lock().unwrap().clone();
        calls.retain(|(stream, ..)| stream == "in-order");
        let call = |version, projector| ("in-order".to_owned(), version, projector);
        let each = [(1, "also"), (1, "names"), (2, "also"), (2, "names")];
        assert_eq!(calls, each.map(|(version, name)| call(version, name)));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_append_leaves_an_event_unmarked_after_one_that_no_projector_handled() {
    deployed("sync_unmarked", None, async |_| {
        write("a", &["1"]).await?;
        project().await?;
        write_by_an_older_program("a", 2, "2").await?;
        write("a", &["3"]).await?;
        write("new", &["1"]).await?;
        let ready = [row("a", 1, "1"), row("new", 1, "1")];
        assert_eq!(rows().await?, ready);
        assert_eq!(marks("notes").await?, 1);

        position(LIMITS).await?;
        write("a", &["4"]).await?;
        assert_eq!(rows().await?, ready, "a position isn't yet past");
        project().await?;
        let mut all = vec![row("a", 1, "1"), row("a", 2, "2"), row("a", 3, "3")];
        all.extend([row("a", 4, "4"), row("new", 1, "1")]);
        assert_eq!(rows().await?, all);
        assert_eq!(marks("notes").await?, 0);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_checkpoint_of_an_older_program_gets_ready_in_the_background() {
    deployed("sync_ready", None, async |_| {
        write("a", &["1"]).await?;
        project().await?;
        set_revision("notes", 2).await?;
        write("a", &["2"]).await?;
        assert_eq!(rows().await?, [row("a", 1, "1")]);
        // A mark from before the older program ran means nothing.
        let events: Vec<laravel::str::Uuid> = db::table("sourcery_events").pluck("id").await?;
        let marked = db::table("sourcery_projected").filter(col("projector").eq("notes"));
        marked.delete().await?;
        for event in events {
            db::table("sourcery_projected")
                .insert(values! { tenant_id: "", projector: "notes", event_id: event })
                .await?;
        }
        position(LIMITS).await?;
        assert_eq!(one_round("notes").await?, Ended::Limits);
        assert_eq!(checkpoint("notes").await?, Some((1, READY + 2, false)));
        assert_eq!(marks("notes").await?, 0);
        assert_eq!(cleared().await?, Some(1));

        project().await?;
        write("a", &["3"]).await?;
        let all = [row("a", 1, "1"), row("a", 2, "2"), row("a", 3, "3")];
        assert_eq!(rows().await?, all);
        assert_eq!(cleared().await?, Some(1), "it is ready once");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_tenant_with_a_history_gets_a_new_projector_in_the_background() {
    deployed("sync_history", None, async |_| {
        write_by_an_older_program("a", 1, "1").await?;
        position(LIMITS).await?;
        write("b", &["1"]).await?;
        assert_eq!(rows().await?, []);
        assert_eq!(checkpoint("notes").await?, None);
        project().await?;
        assert_eq!(checkpoint("notes").await?, Some((2, READY + 2, false)));
        assert_eq!(rows().await?, [row("a", 1, "1"), row("b", 1, "1")]);
        write("b", &["2"]).await?;
        assert_eq!(rows().await?.len(), 3);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_replay_clears_in_a_transaction_of_its_own_and_then_projects_new_streams_at_once() {
    deployed("sync_replay", None, async |_| {
        write("a", &["1", "2"]).await?;
        project().await?;
        write("b", &["1"]).await?;
        assert!(replay("notes").await?);
        assert_eq!(checkpoint("notes").await?, Some((2, READY, true)));
        write("c", &["1"]).await?;
        assert_eq!(rows().await?.len(), 3, "a replay is due, so `c` waits");

        assert_eq!(one_round("notes").await?, Ended::Limits);
        assert_eq!(rows().await?, []);
        assert_eq!(checkpoint("notes").await?, Some((0, READY + 2, true)));
        assert_eq!(marks("notes").await?, 0);
        assert_eq!(marks("also").await?, 2, "the marks of the others stay");
        assert_eq!(cleared().await?, Some(1));

        write("d", &["1"]).await?;
        write("a", &["3"]).await?;
        assert_eq!(rows().await?, [row("d", 1, "1")], "`a` waits for the build");
        project().await?;
        let mut all = vec![row("a", 1, "1"), row("a", 2, "2"), row("a", 3, "3")];
        all.extend([row("b", 1, "1"), row("c", 1, "1"), row("d", 1, "1")]);
        assert_eq!(rows().await?, all);
        assert_eq!(checkpoint("notes").await?, Some((6, READY + 2, false)));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_lower_revision_replays_and_a_higher_one_is_left_alone() {
    deployed("sync_revision", None, async |_| {
        write("a", &["1"]).await?;
        project().await?;
        for older in [1, READY + 1] {
            set_revision("notes", older).await?;
            let stale = laravel::str::uuid7().to_string();
            db::table("notes").update(values! { what: "old" }).await?;
            write(&stale, &["1"]).await?;
            assert_eq!(marks("notes").await?, 0, "{older}");
            project().await?;
            let old = db::table("notes").filter(col("what").eq("old"));
            assert_eq!(old.count().await?, 0, "{older}");
            assert_eq!(checkpoint("notes").await?.unwrap().1, READY + 2);
        }
        let before = rows().await?;
        set_revision("notes", READY + 3).await?;
        write("b", &["1"]).await?;
        assert_eq!(one_round("notes").await?, Ended::NewerRevision);
        assert_eq!(rows().await?, before);
        Ok(())
    })
    .await;
}

/// Sourcery 0.4 leaves a checkpoint alone whose stored revision is higher than its projector's.
#[laravel::test]
async fn an_older_sourcery_reads_a_ready_checkpoint_as_a_newer_revision() {
    deployed("sync_older", None, async |_| {
        write("a", &["1"]).await?;
        let highest_of_a_macro = 999_999_999;
        for projector in ["also", "names", "notes", "third", "fourth"] {
            let (_, stored, _) = checkpoint(projector).await?.unwrap();
            assert!(stored > highest_of_a_macro, "{projector}: {stored}");
        }
        assert!(replay("notes").await?);
        assert!(checkpoint("notes").await?.unwrap().1 > highest_of_a_macro);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_projector_that_went_to_the_background_skips_the_marks_and_stays_ready() {
    deployed("sync_background", None, async |_| {
        write("a", &["1", "2"]).await?;
        project().await?;
        assert!(replay("later").await?);
        assert_eq!(checkpoint("later").await?, Some((2, 0, true)));
        project().await?;
        assert_eq!(checkpoint("later").await?, Some((2, 1, false)));
        assert_eq!(
            cleared().await?,
            Some(0),
            "it has nothing to do with a gate"
        );

        set_revision("later", READY + 1).await?;
        write("a", &["3", "4"]).await?;
        position(LIMITS).await?;
        let third: laravel::str::Uuid = db::table("sourcery_positions")
            .select(["event_id"])
            .filter(col("position").eq(3_i64))
            .first()
            .await?
            .unwrap();
        db::table("sourcery_projected")
            .insert(values! { tenant_id: "", projector: "later", event_id: third })
            .await?;
        project().await?;
        let positions = || db::table("later").order_by("position").pluck("position");
        let found: Vec<i64> = positions().await?;
        assert_eq!(found, [1, 2, 4]);
        assert_eq!(marks("later").await?, 0);

        assert!(replay("later").await?);
        assert_eq!(checkpoint("later").await?, Some((4, READY, true)));
        project().await?;
        let found: Vec<i64> = positions().await?;
        assert_eq!(found, [1, 2, 3, 4]);
        assert_eq!(checkpoint("later").await?, Some((4, READY + 1, false)));
        assert_eq!(cleared().await?, Some(1));
        Ok(())
    })
    .await;
}

/// How many projectors each update of a checkpoint moved in one visit, in order.
async fn moves(app: &Application) -> laravel::Result<Vec<usize>> {
    let poller = Poller::clone(&*app.resolve::<Poller>().await);
    poller.lease_at(Instant::now(), Duration::ZERO).await?;
    let sent = statements();
    slot(app, 0).await;
    let sent = std::mem::take(&mut *sent.lock().unwrap());
    let sent = sent
        .iter()
        .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""));
    Ok(sent
        .filter(|sql| sql.starts_with("update sourcery_checkpoints set position"))
        .map(|sql| match sql.split_once("projector in (") {
            Some((_, names)) => names.split(')').next().unwrap().split(',').count(),
            None => 1,
        })
        .collect())
}

/// Its handler writes what an append writes too, so a shared round could deadlock with a save.
#[laravel::test]
async fn a_synchronous_projector_shares_a_round_only_when_each_event_has_its_mark() {
    let deployment = Deployment::new("sync_shared");
    let app = deployment.configure().create();
    let ticks = app.clone();
    deployed_with(&deployment, app, async || {
        write("a", &["1"]).await?;
        assert_eq!(
            moves(&ticks).await?,
            [5, 1],
            "`later` has no checkpoint yet"
        );
        assert_eq!(marks("notes").await?, 0);

        write("a", &["2", "3"]).await?;
        assert_eq!(marks("notes").await?, 2);
        assert_eq!(moves(&ticks).await?, [6]);
        assert_eq!(marks("notes").await?, 0);

        write("a", &["4"]).await?;
        write_by_an_older_program("b", 1, "5").await?;
        assert_eq!(
            moves(&ticks).await?,
            [1; 6],
            "only `later` is left to share"
        );
        for projector in ["also", "fourth", "later", "names", "notes", "third"] {
            let position = checkpoint(projector).await?.map(|(position, ..)| position);
            assert_eq!(position, Some(5), "{projector}");
        }
        let each = [
            row("a", 1, "1"),
            row("a", 2, "2"),
            row("a", 3, "3"),
            row("a", 4, "4"),
            row("b", 1, "5"),
        ];
        assert_eq!(rows().await?, each);
        let later: Vec<i64> = db::table("later")
            .order_by("position")
            .pluck("position")
            .await?;
        assert_eq!(later, [1, 2, 3, 4, 5]);
        Ok(())
    })
    .await;
}

/// The error of an append that fails, which must leave nothing.
async fn refused(what: &str) -> laravel::Result<laravel::Error> {
    let before = common::stored_of("note").await?;
    let error = write("fails", &[what])
        .await
        .expect_err("the handler fails");
    assert_eq!(common::stored_of("note").await?, before);
    let row = db::table("notes").filter(col("stream_id").eq("fails"));
    assert_eq!(row.count().await?, 0);
    assert_eq!(db::table("sourcery_projected").count().await?, 0);
    Ok(error)
}

#[laravel::test]
async fn a_handler_that_fails_stops_the_append_and_the_caller_gets_its_error() {
    deployed("sync_fails", None, async |_| {
        let error = refused("refuse").await?;
        assert!(error.is::<Refused>(), "{error:?}");
        let text = error.to_string();
        let named = "the synchronous projector `notes` failed at the event `note.written` (";
        assert!(text.starts_with(named), "{text}");
        let place = ") of the stream `fails`, version 1, so nothing was appended";
        assert!(text.contains(place), "{text}");
        assert!(text.ends_with("the handler refuses it"), "{text}");

        let error = refused("panic").await?;
        assert_eq!(
            sourcery(&error).to_string(),
            "the handler of the projector `notes` panicked at the event `note.written` in its \
             append: the handler panics; fix the handler, and return an error from it where it \
             can fail"
        );
        assert_eq!(cleared().await?, None);
        assert_eq!(checkpoint("notes").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn the_error_of_a_handler_in_the_background_names_the_position() {
    deployed("sync_position", None, async |_| {
        write("a", &["1"]).await?;
        project().await?;
        write_by_an_older_program("a", 2, "panic").await?;
        let error = project().await.expect_err("the handler panics");
        let at = "panicked at the event `note.written` at position 2: the handler panics";
        assert!(error.to_string().contains(at), "{error}");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_handler_that_calls_execute_gets_an_error_in_an_append_and_in_the_background() {
    deployed("sync_nested", None, async |_| {
        let nested = |error: &laravel::Error| {
            let expected = Error::ExecuteInSyncProjector { projector: "notes" };
            assert_eq!(sourcery(error).to_string(), expected.to_string());
        };
        nested(&refused("nest").await?);
        write_by_an_older_program("a", 1, "nest").await?;
        nested(&project().await.expect_err("the handler appends"));
        assert_eq!(common::stored("nested").await?, NONE);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_append_runs_again_after_a_conflict_of_a_handler_and_then_returns_its_error() {
    let _one = ONE.lock().await;
    deployed("sync_again", None, async |_| {
        *VIOLATION.lock().unwrap() = Some(unique_violation().await);
        let fail = |times| {
            FAILS.store(times, Ordering::Relaxed);
            RUNS.store(0, Ordering::Relaxed);
        };
        for (stream, what) in [("a", "unique"), ("b", "deadlock")] {
            fail(2);
            write(stream, &[what]).await?;
            assert_eq!(RUNS.load(Ordering::Relaxed), 3, "{what}");
        }
        fail(3);
        let error = write("c", &["unique"]).await.expect_err("each run fails");
        assert_eq!(RUNS.load(Ordering::Relaxed), 3);
        assert!(error.is::<DatabaseError>(), "{error:?}");
        assert!(error.to_string().contains("`notes`"), "{error}");
        fail(3);
        let error = write("c", &["deadlock"]).await.expect_err("each run fails");
        assert!(matches!(sourcery(&error), Error::Conflict { .. }));

        fail(1);
        let joined = db::transaction(async |_| {
            let error = write("c", &["unique"]).await.expect_err("one run");
            assert!(error.is::<DatabaseError>(), "{error:?}");
            Ok(())
        });
        joined.await?;
        assert_eq!(RUNS.load(Ordering::Relaxed), 1);
        let streams = [row("a", 1, "unique"), row("b", 1, "deadlock")];
        assert_eq!(rows().await?, streams);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_handler_gets_in_an_append_what_it_gets_in_the_background() {
    deployed("sync_values", None, async |_| {
        metadata::add("name", Personal::new("bob", "Bob"));
        write("a", &["1", "2"]).await?;
        // Bob is erased from here on, so an append leaves his value out of its metadata.
        db::table("sourcery_people")
            .filter(col("person").eq("bob"))
            .update(values! { erased_at: laravel::now().timestamp() })
            .await?;
        write("b", &["1"]).await?;
        let appended = whole_rows().await?;
        let values = |row: &Whole| (row.1.clone(), row.2.clone(), row.4);
        let some = |text: &str| Some(text.to_owned());
        let expected = [
            (some("Ann"), some("Bob"), None),
            (some("Ann"), some("Bob"), None),
            (some("Ann"), None, None),
        ];
        assert_eq!(appended.iter().map(values).collect::<Vec<_>>(), expected);

        db::table("sourcery_people")
            .filter(col("person").eq("bob"))
            .update(values! { erased_at: None::<laravel::time::Timestamp> })
            .await?;
        replay("notes").await?;
        project().await?;
        assert_eq!(whole_rows().await?, appended);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_handler_gets_the_time_of_each_imported_event_in_the_import_and_in_a_replay() {
    deployed("sync_import", None, async |_| {
        write("a", &["1"]).await?;
        // More digits than each database keeps.
        let times = [
            "2015-03-01T10:00:00.123456789Z",
            "2016-04-02T11:30:00.987654321Z",
        ];
        let events = times.map(|at| {
            let written = Written {
                what: "old".to_owned(),
                by: Personal::new("ann", "Ann".to_owned()),
            };
            (at.parse().unwrap(), written.into())
        });
        let done = stream::<Note>("b").import(events).await?;
        assert_eq!(done, redhaven_sourcery::Imported::Done);

        let imported = whole_rows().await?;
        assert_eq!(imported.len(), 3);
        assert!(
            imported[1].3.starts_with("2015-03-01T10:00:00"),
            "{imported:?}"
        );
        assert!(
            imported[2].3.starts_with("2016-04-02T11:30:0"),
            "{imported:?}"
        );
        replay("notes").await?;
        project().await?;
        assert_eq!(whole_rows().await?, imported);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_append_in_a_transaction_projects_in_it_and_a_rollback_takes_all_back() {
    deployed("sync_joined", None, async |_| {
        let done: laravel::Result<()> = db::transaction(async |_| {
            write("a", &["1"]).await?;
            write("a", &["2"]).await?;
            write("b", &["1"]).await?;
            assert_eq!(rows().await?.len(), 3);
            Err(laravel::Error::msg("the caller fails"))
        })
        .await;
        assert!(done.is_err());
        assert_eq!(rows().await?, []);
        assert_eq!(cleared().await?, None);
        assert_eq!(checkpoint("notes").await?, None);
        db::transaction(async |_| {
            write("a", &["1"]).await?;
            write("a", &["2"]).await
        })
        .await?;
        assert_eq!(rows().await?, [row("a", 1, "1"), row("a", 2, "2")]);
        Ok(())
    })
    .await;
}

/// The statements of an append for five synchronous projectors, without those of the handlers.
#[laravel::test]
async fn an_append_sends_at_most_4_requests_more_whatever_the_number_of_projectors() {
    deployed("sync_requests", None, async |_| {
        let sent = statements();
        let of_the_projectors = async |id: &str, whats: &[&str]| {
            sent.lock().unwrap().clear();
            write(id, whats).await?;
            let tables = ["_gates", "_projected", "_checkpoints"];
            let sent = sent.lock().unwrap();
            let own = sent
                .iter()
                .filter(|sql| tables.iter().any(|table| sql.contains(table)));
            Ok::<_, laravel::Error>(own.count())
        };
        assert_eq!(
            of_the_projectors("a", &["1", "2"]).await?,
            4,
            "a new tenant"
        );
        assert_eq!(of_the_projectors("b", &["1"]).await?, 3, "a new stream");
        assert_eq!(of_the_projectors("a", &["3", "4"]).await?, 3, "an old one");
        write_by_an_older_program("a", 5, "5").await?;
        assert_eq!(of_the_projectors("a", &["6"]).await?, 1, "it isn't sure");
        assert_eq!(of_the_projectors("a", &[]).await?, 0, "no event");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_clears_the_projector_or_runs_its_erase_and_leaves_its_marks() {
    deployed("sync_erase", None, async |_| {
        write("a", &["1", "2"]).await?;
        assert_eq!(db::table("names").count().await?, 2);
        personal::erase("ann").await?;
        assert_eq!(db::table("names").count().await?, 0);
        assert_eq!(checkpoint("names").await?, Some((0, READY + 1, false)));
        assert_eq!(marks("names").await?, 2);
        assert_eq!(rows().await?, []);
        assert_eq!(checkpoint("notes").await?, Some((0, READY + 2, true)));
        assert_eq!(marks("notes").await?, 0);
        assert_eq!(
            cleared().await?,
            Some(4),
            "each with a `clear` and no `erase`"
        );
        assert_eq!(checkpoint("later").await?, None);
        project().await?;
        assert_eq!(rows().await?, [row("a", 1, "1"), row("a", 2, "2")]);
        assert!(whole_rows().await?.iter().all(|row| row.1.is_none()));
        assert_eq!(db::table("names").count().await?, 0, "the marks held");
        assert_eq!(checkpoint("later").await?, Some((2, 1, false)));
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_keeps_the_kind_of_the_checkpoint_of_a_projector_in_the_background() {
    deployed("sync_erase_background", None, async |_| {
        for (stored, person) in [(1, "ann"), (READY + 1, "bob")] {
            let command = |_: &Note| {
                let by = Personal::new(person, "x".to_owned());
                let what = "1".to_owned();
                Ok::<_, laravel::Error>(vec![Written { what, by }.into()])
            };
            stream::<Note>(person).execute(command).await?;
            project().await?;
            set_revision("later", stored).await?;
            personal::erase(person).await?;
            assert_eq!(checkpoint("later").await?, Some((0, stored, true)));
        }
        assert_eq!(cleared().await?, Some(9), "4 each time, and `later` once");
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_erasure_closes_the_gate_of_a_projector_without_a_checkpoint() {
    deployed("sync_erase_none", None, async |_| {
        write("a", &["1"]).await?;
        db::table("sourcery_checkpoints").delete().await?;
        db::table("sourcery_gates").delete().await?;
        personal::erase("ann").await?;
        assert_eq!(rows().await?, []);
        assert_eq!(marks("notes").await?, 0);
        assert_eq!(cleared().await?, Some(4));
        assert_eq!(checkpoint("notes").await?, None);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn without_the_tables_an_append_and_a_round_name_the_migration() {
    deployed("sync_missing", None, async |_| {
        write("a", &["1"]).await?;
        project().await?;
        let schema = db::default_connection()?;
        schema.schema().drop("sourcery_projected").await?;
        let not_migrated = |error: laravel::Error| {
            assert!(matches!(sourcery(&error), Error::NotMigrated), "{error}");
        };
        not_migrated(write("a", &["2"]).await.expect_err("an append"));
        write_by_an_older_program("a", 2, "2").await?;
        position(LIMITS).await?;
        not_migrated(
            run("notes", LIMITS)
                .await
                .expect_err("the marks of a round"),
        );
        schema.schema().drop("sourcery_gates").await?;
        set_revision("notes", 2).await?;
        not_migrated(run("notes", LIMITS).await.expect_err("the gate of a round"));
        assert_eq!(run("later", LIMITS).await?.end, Ended::Done);
        Ok(())
    })
    .await;
}

/// Work in the tenant `held`, whose `clear_notes` waits.
async fn held<T>(work: impl Future<Output = T>) -> T {
    redhaven_tenant_contract::enter(Current::Tenant(Id::from("held")), work).await
}

#[laravel::test]
async fn a_clearing_waits_for_an_open_append() {
    for (name, level) in levels_of_plain_reads() {
        deployed("sync_clearing_waits", Some(level), async |_| {
            write("a", &["1"]).await?;
            project().await?;
            let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut writer = laravel::task::spawn({
                let (open, release) = (Arc::clone(&open), Arc::clone(&release));
                async move {
                    db::transaction(async |_| {
                        write("b", &["1"]).await?;
                        assert_eq!(rows().await?.len(), 2, "it projected");
                        open.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                }
            });
            signalled(&open, &mut writer).await;
            assert!(replay("notes").await?);
            let clearing = laravel::task::spawn(async { one_round("notes").await });
            until_a_lock_waits_or(|| clearing.is_finished()).await?;
            assert!(!clearing.is_finished(), "{name}: the append is open");
            release.notify_one();
            writer.await??;
            clearing.await??;
            for _ in 0..3 {
                if cleared().await? == Some(1) {
                    break;
                }
                one_round("notes").await?;
            }
            assert_eq!(cleared().await?, Some(1), "{name}");
            assert_eq!(rows().await?, [], "{name}");
            project().await?;
            let all = [row("a", 1, "1"), row("b", 1, "1")];
            assert_eq!(rows().await?, all, "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn a_clearing_goes_on_when_another_writer_creates_the_gate_at_the_same_moment() {
    for (name, level) in levels_of_plain_reads() {
        deployed("sync_gate_race", Some(level), async |_| {
            if driver() == Driver::Sqlite {
                return Ok(());
            }
            write("a", &["1"]).await?;
            project().await?;
            db::table("sourcery_gates").delete().await?;
            set_revision("notes", 2).await?;
            let (open, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let mut writer = laravel::task::spawn({
                let (open, release) = (Arc::clone(&open), Arc::clone(&release));
                async move {
                    db::transaction(async |_| {
                        let first = values! { tenant_id: "", cleared: 0_i64 };
                        db::table("sourcery_gates").insert(first).await?;
                        open.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                    .await
                }
            });
            signalled(&open, &mut writer).await;
            let clearing = laravel::task::spawn(async { one_round("notes").await });
            until_a_lock_waits_or(|| clearing.is_finished()).await?;
            assert!(!clearing.is_finished(), "{name}: the gate isn't committed");
            release.notify_one();
            writer.await??;
            clearing.await??;
            for _ in 0..3 {
                if cleared().await? == Some(1) {
                    break;
                }
                one_round("notes").await?;
            }
            assert_eq!(cleared().await?, Some(1), "{name}: no round failed");
            let ready = checkpoint("notes").await?.map(|(_, revision, _)| revision);
            assert_eq!(ready, Some(READY + 2), "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn an_append_beside_an_open_clearing_waits_for_nothing_and_leaves_its_event_unmarked() {
    let _one = ONE.lock().await;
    for (name, level) in levels_of_plain_reads() {
        deployed("sync_open_clearing", Some(level), async |_| {
            held(async {
                write("a", &["1"]).await?;
                project().await
            })
            .await?;
            let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            *CLEARING.lock().unwrap() = Some((Arc::clone(&entered), Arc::clone(&release)));
            let mut clearing = laravel::task::spawn(held(async { personal::erase("ann").await }));
            signalled(&entered, &mut clearing).await;
            let command = |_: &Note| {
                let (what, by) = ("1".to_owned(), Personal::erased("ann"));
                Ok::<_, laravel::Error>(vec![Written { what, by }.into()])
            };
            let appended = held(async { stream::<Note>("b").execute(command).await }).await;
            let before = rows().await;
            release.notify_one();
            clearing.await??;
            appended.map_err(|error| error.context(name))?;
            assert_eq!(before?, [row("a", 1, "1")], "{name}");
            assert_eq!(rows().await?, [], "{name}");
            held(async { project().await }).await?;
            let all = [row("a", 1, "1"), row("b", 1, "1")];
            assert_eq!(rows().await?, all, "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn an_append_with_a_snapshot_from_before_a_clearing_projects_nothing() {
    for (name, level) in levels() {
        deployed("sync_stale", Some(level), async |other| {
            write("a", &["1"]).await?;
            write("b", &["1"]).await?;
            project().await?;
            let done = db::transaction(async |_| {
                // A read at SERIALIZABLE locks its rows on MySQL and MariaDB, so read no row.
                stream::<Note>("none").state().await?;
                on_another_thread(&other, async || {
                    replay("notes").await?;
                    one_round("notes").await.map(drop)
                })?;
                write("a", &["2"]).await?;
                write("new", &["1"]).await
            })
            .await;
            if let Err(error) = &done {
                assert!(name != "rc" && runs_again(error), "{name}: {error}");
                write("a", &["2"]).await?;
                write("new", &["1"]).await?;
            }
            if driver() == Driver::MySql && name == "rr" {
                done?;
                assert_eq!(
                    rows().await?,
                    [],
                    "the snapshot is from before the clearing"
                );
            }
            project().await?;
            let mut all = vec![row("a", 1, "1"), row("a", 2, "2")];
            all.extend([row("b", 1, "1"), row("new", 1, "1")]);
            assert_eq!(rows().await?, all, "{name}");
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn the_first_appends_of_a_tenant_at_the_same_moment_project_each_event_once() {
    deployed("sync_together", None, async |_| {
        for round in 0..8 {
            let tenant = format!("t{round}");
            let work = (0..3).map(|n| {
                let scope = Current::Tenant(Id::from(tenant.as_str()));
                redhaven_tenant_contract::enter(scope, async move {
                    write(&format!("{round}-{n}"), &["1"]).await
                })
            });
            let mut appended = BTreeSet::new();
            for (n, done) in together(work).await.into_iter().enumerate() {
                match done {
                    Ok(()) => drop(appended.insert(format!("{round}-{n}"))),
                    Err(error) => assert!(runs_again(&error), "{error}"),
                }
            }
            assert!(!appended.is_empty());
            let found: Vec<String> = db::table("notes")
                .filter(col("tenant_id").eq(tenant.as_str()))
                .pluck("stream_id")
                .await?;
            assert_eq!(found.iter().cloned().collect::<BTreeSet<_>>(), appended);
            let scope = Current::Tenant(Id::from(tenant.as_str()));
            redhaven_tenant_contract::enter(scope, project()).await?;
            let again = db::table("notes").filter(col("tenant_id").eq(tenant.as_str()));
            assert_eq!(again.count().await?, u64::try_from(appended.len())?);
        }
        Ok(())
    })
    .await;
}
