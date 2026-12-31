//! The import of a stream of an older system: the times of its events, a stream that is there
//! already, a time in the future, and writers beside it. `tests/reactor.rs` and `tests/sync.rs` hold
//! what a reactor and a synchronous projector do with it.

mod common;

use common::deployment::{Deployment, together};
use common::{Order, OrderEvent, OrderPlaced, OrderShipped, bounded, sourcery, statements};
use laravel::db;
use laravel::foundation::Application;
use laravel::time::{Timestamp, ToSpan};
use redhaven_sourcery::{Error, Imported, metadata, stream};

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn placed(total: u64) -> OrderEvent {
    OrderPlaced { total }.into()
}

/// An order of 2015 that shipped before it was placed, as the clocks of an old system can say.
fn old() -> [(Timestamp, OrderEvent); 2] {
    [
        (at("2015-03-02T10:00:00Z"), placed(5)),
        (at("2015-03-01T09:30:00Z"), OrderShipped {}.into()),
    ]
}

async fn place(id: &str, total: u64) -> laravel::Result<()> {
    let command = |_: &Order| Ok::<_, laravel::Error>(vec![placed(total)]);
    stream::<Order>(id).execute(command).await.map(drop)
}

/// The version, the time, and whether it is imported, of each event of the stream `id`, the newest
/// first.
async fn times(id: &str) -> laravel::Result<Vec<(i64, Timestamp, Option<Timestamp>)>> {
    let page = stream::<Order>(id).history(9).await?;
    let of = |past: &redhaven_sourcery::PastEvent<OrderEvent>| {
        (past.version, past.appended_at, past.imported_at)
    };
    Ok(page.iter().map(of).collect())
}

#[laravel::test(app = common::create)]
async fn an_import_keeps_the_time_of_each_event_and_says_when_it_ran(
    app: Application,
) -> laravel::Result<()> {
    let now = at("2026-05-04T08:00:00Z");
    app.travel_to(now);
    metadata::add("user_id", 7);
    let order = stream::<Order>("7");

    assert_eq!(order.import(old()).await?, Imported::Done);

    let [(first, _), (second, _)] = old();
    assert_eq!(
        times("7").await?,
        [(2, second, Some(now)), (1, first, Some(now))]
    );
    let page = order.history(9).await?;
    assert_eq!(page[1].event.as_ref().unwrap(), &placed(5));
    assert_eq!(page[1].metadata("user_id"), Some(7));
    let correlation: Option<String> = page[0].metadata("correlation_id");
    assert!(correlation.is_some());

    place("7", 1).await?;
    place("8", 1).await?;
    assert_eq!(times("7").await?[0], (3, now, None));
    assert_eq!(times("8").await?, [(1, now, None)]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_stream_that_has_events_stays_as_it_is_and_no_other_stream_counts() -> laravel::Result<()>
{
    use redhaven_tenant_contract::{Current, Id, enter};
    let acme = || Current::Tenant(Id::from("acme"));
    place("live", 1).await?;
    enter(acme(), place("7", 1)).await?;

    assert_eq!(
        stream::<Order>("live").import(old()).await?,
        Imported::StreamExists
    );
    assert_eq!(times("live").await?.len(), 1);

    let none = stream::<Order>("7").import([]).await?;
    assert_eq!(none, Imported::Done);
    assert_eq!(times("7").await?, []);
    let order = stream::<Order>("7");
    assert_eq!(order.import(old()).await?, Imported::Done);
    let before = times("7").await?;
    let again = order.import([(at("2001-01-01T00:00:00Z"), placed(9))]);
    assert_eq!(again.await?, Imported::StreamExists);
    assert_eq!(times("7").await?, before);
    assert_eq!(enter(acme(), times("7")).await?.len(), 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_time_in_the_future_imports_nothing_and_the_time_of_now_is_none(
    app: Application,
) -> laravel::Result<()> {
    let now = at("2026-05-04T08:00:00Z");
    app.travel_to(now);
    let later = now.checked_add(1.second())?;
    let sent = statements();

    let order = stream::<Order>("7");
    let import = order.import([(now, placed(1)), (later, placed(2))]);
    let error = import.await.unwrap_err();

    assert!(
        matches!(
            sourcery(&error),
            Error::ImportFromTheFuture { aggregate: "order", id, version: 2, appended_at }
                if id == "7" && *appended_at == later
        ),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "the event 2 of the import into the stream `7` of the aggregate `order` has the time \
         2026-05-04T08:00:01Z, which is in the future; give the time at which it happened"
    );
    assert_eq!(sent.lock().unwrap().len(), 0);
    let import = order.import([(now, placed(1))]);
    assert_eq!(import.await?, Imported::Done);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_import_in_a_transaction_of_the_caller_goes_with_its_rollback() -> laravel::Result<()> {
    let done: laravel::Result<()> = db::transaction(async |_| {
        assert_eq!(stream::<Order>("7").import(old()).await?, Imported::Done);
        assert_eq!(times("7").await?.len(), 2);
        Err(laravel::Error::msg("the caller fails"))
    })
    .await;
    assert_eq!(done.unwrap_err().to_string(), "the caller fails");
    assert_eq!(times("7").await?, []);
    Ok(())
}

#[laravel::test]
async fn of_imports_at_the_same_moment_one_makes_the_stream() {
    let deployment = Deployment::new("import_together");
    let app = deployment.configure().create();
    let test = async || {
        for round in 0..10 {
            let id = round.to_string();
            let import = |id: String| async move { stream::<Order>(id).import(old()).await };
            let done = together([0; 3].map(|_| Box::pin(import(id.clone())))).await;
            let done = done.into_iter().collect::<laravel::Result<Vec<_>>>()?;
            let made = done.iter().filter(|done| **done == Imported::Done).count();
            assert_eq!((made, done.len()), (1, 3));
            assert_eq!(times(&id).await?.len(), 2);
        }
        Ok(())
    };
    deployment
        .run(app, async || {
            bounded("the test", "an import never ends", Box::pin(test())).await
        })
        .await;
}
