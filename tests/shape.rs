//! Events whose struct changed its shape: their numbers, the read of each older shape, and an old
//! and a new version of the program on one database.

mod common;

use common::deployment::Deployment;
use laravel::db::{self, values};
use redhaven_sourcery::testing::project;
use redhaven_sourcery::{Aggregate, Error, Event, EventSet, Recorded, projector, stream};
use serde::{Deserialize, Serialize};

/// The program before the last change of `note.written`. Its struct has the shape 2.
mod old {
    use super::*;

    #[derive(Event, Serialize, Deserialize)]
    #[event(name = "note.written")]
    pub struct NoteWrittenV1(pub u64);

    #[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
    #[event(name = "note.written", from = NoteWrittenV1)]
    pub struct NoteWritten {
        #[serde(deserialize_with = "words")]
        pub words: u64,
    }

    impl From<NoteWrittenV1> for NoteWritten {
        fn from(old: NoteWrittenV1) -> Self {
            Self { words: old.0 }
        }
    }

    /// Panics at a payload of the shape 3, so that a test sees whether Sourcery reads it.
    fn words<'de, D: serde::Deserializer<'de>>(words: D) -> Result<u64, D::Error> {
        let words = serde_json::Value::deserialize(words)?;
        Ok(words.as_u64().expect("the old program reads a newer shape"))
    }

    #[derive(EventSet)]
    pub enum NoteEvent {
        Written(NoteWritten),
    }

    #[derive(Default)]
    pub struct Note(pub u64);

    impl Aggregate for Note {
        const NAME: &'static str = "note";
        type Event = NoteEvent;

        fn apply(&mut self, event: &NoteEvent) {
            let NoteEvent::Written(written) = event;
            self.0 += written.words;
        }
    }

    pub fn write(words: u64) -> Vec<NoteEvent> {
        vec![NoteWritten { words }.into()]
    }
}

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "note.written", from = old::NoteWritten)]
struct NoteWritten {
    words: Vec<u64>,
}

impl From<old::NoteWritten> for NoteWritten {
    fn from(old: old::NoteWritten) -> Self {
        Self {
            words: vec![old.words],
        }
    }
}

#[derive(EventSet, Debug, PartialEq)]
enum NoteEvent {
    Written(NoteWritten),
}

#[derive(Default)]
struct Note(Vec<u64>);

impl Aggregate for Note {
    const NAME: &'static str = "note";
    type Event = NoteEvent;

    fn apply(&mut self, event: &NoteEvent) {
        let NoteEvent::Written(written) = event;
        self.0.extend(&written.words);
    }
}

fn write(words: &[u64]) -> Vec<NoteEvent> {
    let words = words.to_vec();
    vec![NoteWritten { words }.into()]
}

#[derive(Event, Serialize, Deserialize)]
#[event(name = "memo.written")]
struct MemoWritten;

#[derive(EventSet)]
enum MemoEvent {
    Written(MemoWritten),
}

/// The projectors run in the order of their names: the new program's, the one that names no
/// `note.written`, and the old program's.
#[projector(name = "1_new")]
async fn new_program(event: NoteEvent, recorded: &Recorded) -> laravel::Result<()> {
    let NoteEvent::Written(written) = event;
    seen("1_new", recorded, &written.words).await
}

#[projector(name = "2_memos")]
async fn memos(event: MemoEvent, recorded: &Recorded) -> laravel::Result<()> {
    let MemoEvent::Written(_) = event;
    seen("2_memos", recorded, &[]).await
}

#[projector(name = "3_old")]
async fn old_program(event: old::NoteEvent, recorded: &Recorded) -> laravel::Result<()> {
    let old::NoteEvent::Written(written) = event;
    seen("3_old", recorded, &[written.words]).await
}

async fn seen(projector: &str, recorded: &Recorded, words: &[u64]) -> laravel::Result<()> {
    let words = serde_json::json!(words).to_string();
    db::table("seen")
        .insert(values! { projector: projector, version: recorded.version, words: words.as_str() })
        .await?;
    Ok(())
}

async fn seen_by(projector: &str) -> laravel::Result<Vec<(i64, String)>> {
    let seen = db::table("seen")
        .select(["version", "words"])
        .filter(db::col("projector").eq(projector))
        .order_by("version")
        .get()
        .await?;
    Ok(seen)
}

async fn shapes() -> laravel::Result<Vec<Option<i32>>> {
    let events = db::table("sourcery_events").order_by("version");
    events.pluck("shape").await
}

fn newer(error: &laravel::Error) -> bool {
    matches!(
        common::sourcery(error),
        Error::NewerShape { aggregate, event, shape: 3 }
            if aggregate == "note" && event == "note.written"
    )
}

#[test]
fn each_shape_of_an_event_has_the_next_number() {
    assert_eq!(old::NoteWrittenV1::SHAPE, 1);
    assert_eq!(old::NoteWritten::SHAPE, 2);
    assert_eq!(NoteWritten::SHAPE, 3);
    let words = vec![7];
    assert_eq!(NoteEvent::from(NoteWritten { words }).shape(), 3);
}

#[test]
fn an_event_set_reads_each_shape_into_today_s_struct() -> Result<(), serde_json::Error> {
    let read = |shape, payload| NoteEvent::from_stored("note.written", shape, payload).transpose();
    let written = |words: &[u64]| {
        Some(NoteEvent::Written(NoteWritten {
            words: words.to_vec(),
        }))
    };

    assert_eq!(read(1, serde_json::json!(7))?, written(&[7]));
    assert_eq!(read(2, serde_json::json!({ "words": 7 }))?, written(&[7]));
    let today = serde_json::json!({ "words": [7, 8] });
    assert_eq!(read(3, today.clone())?, written(&[7, 8]));
    for unknown in [4, 0, -1] {
        assert_eq!(read(unknown, today.clone())?, None, "{unknown}");
    }
    assert!(
        read(1, today).is_err(),
        "the payload is one of another shape"
    );
    Ok(())
}

#[laravel::test]
async fn an_old_and_a_new_version_of_the_program_share_the_events() {
    let deployment = Deployment::new("shape");
    let app = deployment.configure().create();
    deployment.run(app, old_and_new).await;
}

async fn old_and_new() -> laravel::Result<()> {
    db::default_connection()?
        .query("CREATE TABLE seen (projector VARCHAR(20), version BIGINT, words VARCHAR(20))")
        .statement()
        .await?;
    let (old, new) = (stream::<old::Note>("7"), stream::<Note>("7"));

    old.execute(|_| Ok::<_, laravel::Error>(old::write(1)))
        .await?;
    db::table("sourcery_events")
        .update(values! { shape: None::<i32>, payload: serde_json::json!(1) })
        .await?;
    assert_eq!(shapes().await?, [None], "an event of 0.1.0");
    old.execute(|_| Ok::<_, laravel::Error>(old::write(2)))
        .await?;
    assert_eq!(old.state().await?.0, 3);
    assert_eq!(new.state().await?.0, [1, 2]);

    new.execute(|_| Ok::<_, laravel::Error>(write(&[3, 4])))
        .await?;
    assert_eq!(shapes().await?, [None, Some(2), Some(3)]);
    assert_eq!(new.state().await?.0, [1, 2, 3, 4]);
    let read = old.state().await.err().unwrap();
    let executed = old
        .execute(|_| Ok::<_, laravel::Error>(old::write(5)))
        .await
        .unwrap_err();
    assert!(newer(&read), "{read}");
    assert!(newer(&executed), "{executed}");
    assert_eq!(shapes().await?.len(), 3);

    for _ in 0..12 {
        let error = project().await.unwrap_err();
        assert!(newer(&error), "{error}");
    }
    let row = |version: i64, words: &str| (version, words.to_owned());
    assert_eq!(
        seen_by("1_new").await?,
        [row(1, "[1]"), row(2, "[2]"), row(3, "[3,4]")]
    );
    assert_eq!(seen_by("2_memos").await?, []);
    assert_eq!(seen_by("3_old").await?, [row(1, "[1]"), row(2, "[2]")]);
    Ok(())
}
