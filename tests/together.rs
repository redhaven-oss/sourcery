//! An event of 0.1.0, metadata, and a raised revision, all in one replay.

mod common;

use common::deployment::Deployment;
use laravel::db::{self, col, values};
use redhaven_sourcery::testing::project;
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, metadata, projector, stream};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize)]
#[event(name = "note.written")]
struct NoteWrittenV1(u64);

#[derive(Event, Serialize, Deserialize)]
#[event(name = "note.written", from = NoteWrittenV1)]
struct NoteWritten {
    words: u64,
}

impl From<NoteWrittenV1> for NoteWritten {
    fn from(old: NoteWrittenV1) -> Self {
        Self { words: old.0 }
    }
}

#[derive(EventSet)]
enum NoteEvent {
    Written(NoteWritten),
}

#[derive(Default)]
struct Note;

impl Aggregate for Note {
    const NAME: &'static str = "note";
    type Event = NoteEvent;

    fn apply(&mut self, _: &NoteEvent) {}
}

#[projector(name = "notes", revision = 2, clear = clear_notes)]
async fn notes(event: NoteEvent, recorded: &Recorded) -> laravel::Result<()> {
    let NoteEvent::Written(written) = event;
    db::table("notes")
        .insert(values! {
            version: recorded.version,
            words: i64::try_from(written.words)?,
            user_id: recorded.metadata::<i64>("user_id"),
        })
        .await?;
    Ok(())
}

async fn clear_notes(_: &str) -> laravel::Result<()> {
    db::table("notes").delete().await?;
    Ok(())
}

async fn write(words: u64) -> laravel::Result<()> {
    stream::<Note>("7")
        .execute(|_| Ok::<_, laravel::Error>(vec![NoteWritten { words }.into()]))
        .await?;
    Ok(())
}

#[laravel::test]
async fn a_replay_reads_the_old_shape_and_the_metadata_of_each_event() {
    let deployment = Deployment::new("together");
    let app = deployment.configure().create();
    deployment
        .run(app, async || {
            db::default_connection()?
                .query("CREATE TABLE notes (version BIGINT, words BIGINT, user_id BIGINT)")
                .statement()
                .await?;
            write(1).await?;
            metadata::add("user_id", 5);
            write(2).await?;
            project().await?;

            db::table("sourcery_events")
                .filter(col("version").eq(1_i64))
                .update(values! {
                    payload: serde_json::json!(1),
                    shape: None::<i32>,
                    metadata: None::<serde_json::Value>,
                })
                .await?;
            db::table("sourcery_checkpoints")
                .update(values! { revision: None::<i32> })
                .await?;
            db::table("notes").update(values! { words: 0_i64 }).await?;
            project().await?;

            let rows: Vec<(i64, i64, Option<i64>)> = db::table("notes")
                .select(["version", "words", "user_id"])
                .order_by("version")
                .get()
                .await?;
            assert_eq!(rows, [(1, 1, None), (2, 2, Some(5))]);
            Ok(())
        })
        .await;
}
