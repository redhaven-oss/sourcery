//! The snapshots of streams: what a load reads, what it saves, and what it never takes. `Account`
//! saves its state each 3 events, and `Whole` reads the same streams without snapshots.

mod common;

use std::sync::{Arc, Mutex};

use common::deployment::{Deployment, snapshot_isolation, together};
use common::{bounded, sourcery, statements, unique_violation};
use laravel::db::{self, Driver, ErrorKind, col, values};
use redhaven_sourcery::__private::snapshots_after;
use redhaven_sourcery::{Aggregate, Error, Event, EventSet, Snapshots, stream};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

#[derive(Event, Serialize, Deserialize, Debug)]
#[event(name = "account.credited")]
struct Credited {
    cents: i64,
}

#[derive(EventSet, Debug)]
enum AccountEvent {
    Credited(Credited),
}

#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Account {
    cents: i64,
    credits: Vec<i64>,
}

impl Aggregate for Account {
    const NAME: &'static str = "account";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(3);
    type Event = AccountEvent;

    fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
        // The order of the events counts, so a skipped or a repeated event shows.
        self.cents = self.cents * 3 % 1_000_003 + credited.cents;
        self.credits.push(credited.cents);
    }
}

/// The streams of `Account`, read in full each time.
#[derive(Default, Debug)]
struct Whole(Account);

impl Aggregate for Whole {
    const NAME: &'static str = "account";
    type Event = AccountEvent;

    fn apply(&mut self, event: &AccountEvent) {
        self.0.apply(event);
    }
}

/// Another state of the streams of `Account`, whose JSON `Account` can read.
#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Doubled {
    cents: i64,
    credits: Vec<i64>,
}

impl Aggregate for Doubled {
    const NAME: &'static str = "account";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(3);
    type Event = AccountEvent;

    fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
        self.credits.push(credited.cents * 2);
    }
}

/// `Account` as an application writes it, whose state counts its events.
#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Long {
    events: usize,
}

impl Aggregate for Long {
    const NAME: &'static str = "account";
    const SNAPSHOTS: Option<Snapshots<Self>> = Snapshots::ON;
    type Event = AccountEvent;

    fn apply(&mut self, _: &AccountEvent) {
        self.events += 1;
    }
}

/// A state with a field that its JSON leaves out.
#[derive(Default, Debug, PartialEq, Serialize, Deserialize)]
struct Skipping {
    #[serde(skip)]
    cents: i64,
}

impl Aggregate for Skipping {
    const NAME: &'static str = "account";
    const SNAPSHOTS: Option<Snapshots<Self>> = snapshots_after(1);
    type Event = AccountEvent;

    fn apply(&mut self, AccountEvent::Credited(credited): &AccountEvent) {
        self.cents += credited.cents;
    }
}

/// What the application of a test reported, with the causes.
type Reported = Arc<Mutex<Vec<String>>>;

/// Runs `test` on a database of its own, with what the application reports.
async fn deployed(name: &'static str, test: impl AsyncFnOnce(Reported) -> laravel::Result<()>) {
    let deployment = Deployment::new(name);
    let reported = Reported::default();
    let kept = Arc::clone(&reported);
    let app = deployment
        .configure()
        .with_errors(move |errors, _| {
            errors.report_all(move |error| kept.lock().unwrap().push(format!("{error:#}")));
        })
        .create();
    deployment
        .run(app, async || {
            bounded("the test", "a load or a save never ends", test(reported)).await
        })
        .await;
}

/// Appends one event for each of `cents` to the stream `7`, and saves no snapshot.
async fn credit(cents: impl IntoIterator<Item = i64>) -> laravel::Result<()> {
    let cents: Vec<i64> = cents.into_iter().collect();
    let events = |_: &Whole| Ok::<_, laravel::Error>(credits(&cents));
    stream::<Whole>("7").execute(events).await.map(drop)
}

fn credits(cents: &[i64]) -> Vec<AccountEvent> {
    let credited = |cents: &i64| Credited { cents: *cents }.into();
    cents.iter().map(credited).collect()
}

async fn load() -> laravel::Result<Account> {
    stream::<Account>("7").state().await
}

async fn whole() -> laravel::Result<Account> {
    Ok(stream::<Whole>("7").state().await?.0)
}

/// The version, the build, and the state of each snapshot.
async fn snapshots() -> laravel::Result<Vec<(i64, String, String)>> {
    db::table("sourcery_snapshots")
        .select(["version", "build", "state"])
        .order_by("version")
        .get()
        .await
}

/// The version of each snapshot.
async fn versions() -> laravel::Result<Vec<i64>> {
    let snapshots = snapshots().await?;
    Ok(snapshots.into_iter().map(|(version, ..)| version).collect())
}

/// Changes the one snapshot by hand.
async fn change(values: db::Values) -> laravel::Result<()> {
    assert_eq!(db::table("sourcery_snapshots").update(values).await?, 1);
    Ok(())
}

/// The JSON of a state of `Account` that no events give.
const ALTERED: &str = r#"{"cents":999,"credits":[]}"#;

fn altered(events: &[i64]) -> Account {
    let mut account: Account = serde_json::from_str(ALTERED).unwrap();
    for event in credits(events) {
        account.apply(&event);
    }
    account
}

#[laravel::test(app = common::create)]
async fn each_load_gives_the_state_of_a_full_load_over_random_appends_and_saves()
-> laravel::Result<()> {
    let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = |below: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % below
    };
    let mut saved = Vec::new();
    for _ in 0..80 {
        let cents: Vec<i64> = (0..random(5))
            .map(|_| i64::try_from(random(1_000)).unwrap())
            .collect();
        let before = whole().await?;
        if random(3) == 0 {
            credit(cents).await?;
        } else {
            let found = Mutex::new(None);
            stream::<Account>("7")
                .execute(|account| {
                    *found.lock().unwrap() = Some((account.cents, account.credits.clone()));
                    Ok::<_, laravel::Error>(credits(&cents))
                })
                .await?;
            let found = found.into_inner().unwrap();
            assert_eq!(found, Some((before.cents, before.credits)));
        }
        if random(3) == 0 {
            assert_eq!(load().await?, whole().await?);
        }
        if random(12) == 0 {
            db::table("sourcery_snapshots").delete().await?;
        }
        saved.extend(versions().await?);
    }
    assert_eq!(load().await?, whole().await?);
    saved.dedup();
    assert!(saved.len() > 10, "the loads save snapshots: {saved:?}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_load_that_read_as_many_events_as_the_limit_after_the_snapshot_saves_what_it_loaded()
-> laravel::Result<()> {
    credit([1, 2]).await?;
    load().await?;
    assert_eq!(versions().await?, [0; 0], "2 events are too few");

    credit([3]).await?;
    stream::<Account>("7")
        .execute(|_| Ok::<_, laravel::Error>(credits(&[4, 5])))
        .await?;
    let saved = snapshots().await?;
    let state: Account = serde_json::from_str(&saved[0].2)?;
    assert_eq!(
        (saved.len(), saved[0].0, state.credits),
        (1, 3, vec![1, 2, 3]),
        "the state that the command got, without the new events"
    );

    load().await?;
    assert_eq!(versions().await?, [3], "2 events after the snapshot");
    credit([6]).await?;
    load().await?;
    assert_eq!(versions().await?, [6]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn snapshots_that_are_on_save_a_state_of_1000_events() -> laravel::Result<()> {
    credit(0..999).await?;
    assert_eq!(stream::<Long>("7").state().await?.events, 999);
    assert_eq!(versions().await?, [0; 0]);

    credit([1]).await?;
    assert_eq!(stream::<Long>("7").state().await?.events, 1_000);
    assert_eq!(versions().await?, [1_000]);
    assert_eq!(stream::<Long>("7").state().await?.events, 1_000);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_load_reads_the_snapshot_and_only_the_events_after_it() -> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    load().await?;
    credit([4]).await?;
    change(values! { state: ALTERED }).await?;

    let sent = statements();
    let account = load().await?;

    assert_eq!(account, altered(&[4]));
    let sent = sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(sent[0].contains("sourcery_snapshots"), "{sent:?}");
    assert!(sent[1].contains("sourcery_events"), "{sent:?}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_snapshot_of_another_build_is_never_read_and_the_next_save_replaces_it()
-> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    load().await?;
    let build = snapshots().await?.remove(0).1;
    if cfg!(target_os = "linux") {
        assert_eq!(
            build.len(),
            33,
            "the same in each process of the program: {build}"
        );
    }
    change(values! { state: ALTERED, build: "another", version: 99_i64 }).await?;

    assert_eq!(load().await?, whole().await?);

    let saved = snapshots().await?;
    assert_eq!((saved.len(), saved[0].0), (1, 3), "a lower version too");
    assert_eq!(saved[0].1, build);
    assert_ne!(saved[0].2, ALTERED);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn two_aggregates_of_one_name_never_read_the_snapshot_of_each_other() -> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    for _ in 0..2 {
        assert_eq!(load().await?, whole().await?);
        let doubled = stream::<Doubled>("7").state().await?;
        assert_eq!((doubled.cents, doubled.credits), (0, vec![2, 4, 6]));
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_snapshot_that_does_not_read_loads_the_whole_stream() -> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    load().await?;
    for corrupt in ["", "{", r#"{"cents":"1","credits":[]}"#] {
        change(values! { state: corrupt }).await?;
        assert_eq!(load().await?, whole().await?, "{corrupt:?}");
    }
    credit([4]).await?;
    load().await?;
    let saved = snapshots().await?.remove(0);
    assert_eq!(saved.0, 4);
    assert_eq!(serde_json::from_str::<Account>(&saved.2)?, whole().await?);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_gap_after_the_snapshot_is_a_broken_stream() -> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    load().await?;
    credit([4, 5, 6]).await?;
    for gap in [5_i64, 4] {
        db::table("sourcery_events")
            .filter(col("version").eq(gap))
            .delete()
            .await?;
        let error = load().await.expect_err("the stream has a gap");
        assert!(
            matches!(sourcery(&error), Error::BrokenStream { version, .. } if *version == gap),
            "{error}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_aggregate_without_snapshots_sends_the_statements_that_it_always_sent()
-> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    load().await?;
    let sent = statements();
    whole().await?;
    credit([4]).await?;
    let sent: Vec<String> = sent
        .lock()
        .unwrap()
        .iter()
        .map(|sql| sql.to_ascii_lowercase().replace(['`', '"'], ""))
        .collect();

    let mark = |n: usize| match db::default_connection().unwrap().driver() {
        Driver::Postgres => format!("${n}"),
        _ => "?".to_owned(),
    };
    let read = format!(
        "select version, event, payload, shape from sourcery_events where tenant_id = {} and \
         aggregate = {} and stream_id = {} order by version asc",
        mark(1),
        mark(2),
        mark(3),
    );
    let reads: Vec<_> = sent
        .iter()
        .filter(|sql| sql.starts_with("select") && sql.contains("sourcery_events"))
        .collect();
    assert_eq!(reads, [&read, &read], "{sent:?}");
    assert!(
        !sent.iter().any(|sql| sql.contains("sourcery_snapshots")),
        "{sent:?}"
    );
    Ok(())
}

#[laravel::test]
async fn a_load_on_another_connection_uses_no_snapshot() {
    let deployment = Deployment::new("snapshot_connection");
    let url = deployment.url(60_000);
    let app = deployment
        .configure()
        .with_config(move |config, _| {
            let other = laravel::config::database::ConnectionConfig::new(url.clone());
            config.database.add_connection("other", other);
        })
        .create();
    deployment
        .run(app, async || {
            credit([1, 2, 3]).await?;
            let there = db::using_connection("other", async { load().await }).await?;
            assert_eq!(there, whole().await?);
            assert_eq!(versions().await?, [0; 0]);
            load().await?;
            change(values! { state: ALTERED }).await?;
            assert_eq!(load().await?, altered(&[]));
            let there = db::using_connection("other", async { load().await }).await?;
            assert_eq!(there, whole().await?);
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_state_that_its_json_does_not_give_back_is_never_saved_and_is_reported_once() {
    deployed("snapshot_skipping", async |reported| {
        credit([1, 2]).await?;
        for _ in 0..3 {
            assert_eq!(stream::<Skipping>("7").state().await?.cents, 3);
        }
        assert_eq!(versions().await?, [0; 0]);
        assert_eq!(
            *reported.lock().unwrap(),
            [
                "the state of `account` isn't the same after it is written as JSON and read back, \
                 so Sourcery saves no snapshot of it, and each load reads the whole stream; derive \
                 `Serialize`, `Deserialize` and `PartialEq` for it, take `#[serde(skip)]` from \
                 each field that `apply` changes, and keep NaN and maps without text keys out of \
                 it, or remove `const SNAPSHOTS`"
            ]
        );
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn in_a_transaction_of_the_caller_the_save_waits_for_its_commit() {
    deployed("snapshot_joined", async |reported| {
        credit([1, 2]).await?;
        let rolled_back: laravel::Result<()> = db::transaction(async |_| {
            credit([3]).await?;
            load().await?;
            stream::<Account>("7")
                .execute(|_| Ok::<_, laravel::Error>(credits(&[4])))
                .await?;
            Err(laravel::Error::msg("roll back"))
        })
        .await;
        assert!(rolled_back.is_err());
        assert_eq!(versions().await?, [0; 0], "a rollback saves nothing");

        db::transaction(async |_| {
            let inner: laravel::Result<()> = Box::pin(db::transaction(async |_| {
                credit([3]).await?;
                load().await?;
                Err(laravel::Error::msg("roll back to the savepoint"))
            }))
            .await;
            assert!(inner.is_err());
            Ok(())
        })
        .await?;
        assert_eq!(versions().await?, [0; 0], "nor does one to a savepoint");

        db::transaction(async |_| {
            credit([3]).await?;
            stream::<Account>("7")
                .execute(|_| Ok::<_, laravel::Error>(credits(&[4])))
                .await?;
            assert_eq!(versions().await?, [0; 0], "the transaction is open");
            Ok(())
        })
        .await?;
        assert_eq!(versions().await?, [3]);
        assert_eq!(load().await?, whole().await?);
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn an_execute_that_fails_saves_nothing() {
    deployed("snapshot_refused", async |_| {
        credit([1, 2, 3]).await?;
        let refused = stream::<Account>("7")
            .execute(|_| Err(laravel::Error::msg("refused")))
            .await;
        assert!(refused.is_err());
        assert_eq!(versions().await?, [0; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_load_whose_transaction_rolled_back_in_another_task_gives_its_state() {
    deployed("snapshot_spawned", async |reported| {
        credit([1, 2, 3]).await?;
        let release = Arc::new(Notify::new());
        let mut task = None;
        let rolled_back: laravel::Result<()> = db::transaction(async |_| {
            let release = Arc::clone(&release);
            task = Some(laravel::task::spawn(async move {
                release.notified().await;
                load().await
            }));
            Err(laravel::Error::msg("roll back"))
        })
        .await;
        assert!(rolled_back.is_err());
        release.notify_one();

        let state = task.expect("the transaction started the task").await??;

        assert_eq!(state, whole().await?);
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_lower_version_never_replaces_a_higher_one() {
    deployed("snapshot_lower", async |reported| {
        credit([1, 2, 3]).await?;
        let row = |build: &str, state: &str| {
            values! {
                tenant_id: "", aggregate: "account", stream_id: "7", version: 50_i64,
                build: build, state: state,
            }
        };
        load().await?;
        let build = snapshots().await?.remove(0).1;
        db::table("sourcery_snapshots").delete().await?;

        db::transaction(async |_| {
            load().await?;
            db::table("sourcery_snapshots")
                .insert(row(&build, "first"))
                .await
        })
        .await?;
        let higher = [(50, build.clone(), "first".to_owned())];
        assert_eq!(snapshots().await?, higher, "another writer saved first");

        change(values! { version: 3_i64, state: "corrupt" }).await?;
        credit([4]).await?;
        db::transaction(async |_| {
            load().await?;
            change(values! { version: 50_i64, state: "second" }).await
        })
        .await?;
        let higher = [(50, build.clone(), "second".to_owned())];
        assert_eq!(snapshots().await?, higher, "another writer replaced it");
        change(values! { version: 4_i64 }).await?;
        load().await?;
        let same = [(4, build.clone(), "second".to_owned())];
        assert_eq!(snapshots().await?, same, "nor does the same version");
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_save_replaces_only_the_snapshot_that_its_load_found() {
    deployed("snapshot_found", async |reported| {
        credit([1, 2, 3]).await?;
        load().await?;
        credit([4, 5, 6]).await?;
        let (found, build, state) = snapshots().await?.remove(0);
        for (version, of) in [(3_i64, "another"), (4, build.as_str())] {
            db::transaction(async |_| {
                load().await?;
                change(values! { version: version, build: of, state: "later" }).await
            })
            .await?;
            let later = [(version, of.to_owned(), "later".to_owned())];
            assert_eq!(snapshots().await?, later, "written after the load");
            change(values! { version: found, build: build.as_str(), state: state.as_str() })
                .await?;
        }
        load().await?;
        assert_eq!(versions().await?, [6], "the next load finds it");
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_state_of_events_that_are_gone_at_the_save_is_never_saved() {
    deployed("snapshot_gone", async |reported| {
        credit([1, 2, 3]).await?;
        db::transaction(async |_| {
            load().await?;
            db::table("sourcery_events").delete().await?;
            credit([7, 8, 9]).await
        })
        .await?;
        assert_eq!(versions().await?, [0; 0], "the stream has other events");

        db::transaction(async |_| {
            load().await?;
            db::table("sourcery_events")
                .update(values! { tenant_id: "acme" })
                .await
        })
        .await?;
        assert_eq!(versions().await?, [0; 0], "the events moved to a tenant");
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn loads_at_the_same_moment_leave_one_snapshot_and_report_nothing() {
    deployed("snapshot_together", async |reported| {
        for round in 1..=5_i64 {
            credit([round, 2, 3]).await?;
            let expected = whole().await?;
            for loaded in together((0..8).map(|_| load())).await {
                assert_eq!(loaded?, expected);
            }
            assert_eq!(versions().await?, [round * 3]);
            assert_eq!(load().await?, expected);
        }
        assert_eq!(*reported.lock().unwrap(), [""; 0]);
        Ok(())
    })
    .await;
}

#[laravel::test(app = common::create)]
async fn a_read_of_the_snapshot_that_fails_returns_the_error_as_itself() -> laravel::Result<()> {
    credit([1, 2, 3]).await?;
    let error = common::server_error(&unique_violation().await, ErrorKind::Other, None);
    let expected = error.to_string();
    db::manager().before_executing(move |query| {
        if query.sql.contains("sourcery_snapshots") {
            return Err(error.clone());
        }
        Ok(())
    });
    let error = load().await.expect_err("the read fails");
    assert_eq!(error.to_string(), expected);
    assert!(error.downcast_ref::<db::DatabaseError>().is_some());
    Ok(())
}

/// Fails each write of a snapshot with `error`, until the application ends.
fn fail_saves(error: laravel::Error) {
    db::manager().before_executing(move |query| {
        let sql = query.sql.to_ascii_lowercase();
        if sql.contains("sourcery_snapshots") && !sql.starts_with("select") {
            return Err(error.clone());
        }
        Ok(())
    });
}

#[laravel::test]
async fn a_save_that_fails_is_reported_and_the_append_and_the_read_are_done() {
    deployed("snapshot_failing", async |reported| {
        credit([1, 2, 3]).await?;
        fail_saves(laravel::Error::msg("the disk is full"));

        load().await?;
        let execute = async || {
            stream::<Account>("7")
                .execute(|_| Ok::<_, laravel::Error>(credits(&[4])))
                .await
        };
        execute().await?;
        db::transaction(async |_| execute().await).await?;

        assert_eq!(whole().await?.credits, [1, 2, 3, 4, 4]);
        assert_eq!(versions().await?, [0; 0]);
        let reported = reported.lock().unwrap().clone();
        assert_eq!(reported.len(), 3, "{reported:?}");
        for report in reported {
            assert!(
                report.starts_with(
                    "Sourcery saved no snapshot of a stream of `account`; its events are safe, \
                     and the next load reads them again"
                ) && report.contains("the disk is full"),
                "{report}"
            );
        }
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn a_save_that_meets_a_deadlock_or_a_serialization_failure_gives_up_without_a_report() {
    for (name, kind, number) in [
        ("snapshot_deadlock", ErrorKind::Deadlock, Some(1213)),
        ("snapshot_40001", ErrorKind::SerializationFailure, None),
        ("snapshot_1020", ErrorKind::Other, Some(1020)),
    ] {
        deployed(name, async |reported| {
            let error = common::server_error(&unique_violation().await, kind, number);
            credit([1, 2, 3]).await?;
            fail_saves(error);
            assert_eq!(load().await?, whole().await?);
            assert_eq!(versions().await?, [0; 0]);
            assert_eq!(*reported.lock().unwrap(), [""; 0]);
            Ok(())
        })
        .await;
    }
}

#[laravel::test]
async fn a_save_waits_2_seconds_for_a_lock_and_no_longer() {
    deployed("snapshot_locked", async |reported| {
        credit([1, 2, 3]).await?;
        load().await?;
        credit([4, 5, 6]).await?;
        let (locked, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let holder = laravel::task::spawn({
            let (locked, release) = (Arc::clone(&locked), Arc::clone(&release));
            async move {
                db::transaction(async |_| {
                    change(values! { build: "another" }).await?;
                    locked.notify_one();
                    release.notified().await;
                    Ok(())
                })
                .await
            }
        });
        locked.notified().await;

        assert_eq!(load().await?.credits, [1, 2, 3, 4, 5, 6]);

        let texts = reported.lock().unwrap().clone();
        if snapshot_isolation().await? {
            assert_eq!(texts, [""; 0], "MariaDB gives up at once, with error 1020");
        } else {
            assert_eq!(texts.len(), 1, "{texts:?}");
            assert!(texts[0].contains("within 2s"), "{texts:?}");
        }
        release.notify_one();
        holder.await??;
        load().await?;
        assert_eq!(versions().await?, [6]);
        Ok(())
    })
    .await;
}

#[laravel::test]
async fn without_the_table_a_load_names_the_migration() {
    deployed("snapshot_missing", async |_| {
        credit([1, 2, 3]).await?;
        db::default_connection()?
            .schema()
            .drop("sourcery_snapshots")
            .await?;
        whole().await?;
        let error = load().await.expect_err("the table is missing");
        assert!(matches!(sourcery(&error), Error::NotMigrated), "{error}");
        let migration = "`redhaven_sourcery::add_reactions_and_snapshots!();`";
        assert!(error.to_string().contains(migration), "{error}");
        Ok(())
    })
    .await;
}
