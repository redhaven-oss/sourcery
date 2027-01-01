use std::any::TypeId;
use std::collections::BTreeSet;
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::hint::black_box;
use std::io::{self, BufRead, BufReader};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use laravel::db::{self, DatabaseError, col, values};
use laravel::str::Uuid;
use tokio::sync::OnceCell;

use crate::aggregate::Aggregate;
use crate::error::{Error, Work};
use crate::order::Hold;
use crate::projector::ended_the_transaction;
use crate::queue;
use crate::tenant::{self, COLUMN, EVENTS, SNAPSHOTS};

const LONGEST_SAVE: Duration = Duration::from_secs(2);
const RUNNING_PROGRAM: &str = "/proc/self/exe";
const END_OF_MARK: u8 = b'\n';
const MYSQL_UNKNOWN_TABLE: u16 = 1146;
const POSTGRES_UNKNOWN_TABLE: &str = "42P01";
const SQLITE_UNKNOWN_TABLE: &str = "no such table";

static MARK: [u8; 52] = *b"redhaven-sourcery: the program that builds a state.\n";
static PROGRAM: OnceCell<String> = OnceCell::const_new();
static REPORTED: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());

pub(crate) async fn build<A: Aggregate>() -> laravel::Result<Option<String>> {
    if A::SNAPSHOTS.is_none() || queue::other_connection()?.is_some() {
        return Ok(None);
    }
    let program = PROGRAM
        .get_or_init(async || {
            if !cfg!(target_os = "linux") {
                return a_new_build();
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "the thread reads the file of the program, which is of no tenant"
            )]
            let read = tokio::task::spawn_blocking(|| {
                File::open(RUNNING_PROGRAM).and_then(|file| fingerprint(BufReader::new(file)))
            });
            fingerprint_or_process(read.await.map_err(io::Error::from).flatten())
        })
        .await;
    let mut aggregate = DefaultHasher::new();
    TypeId::of::<A>().hash(&mut aggregate);
    Ok(Some(format!("{program}-{:016x}", aggregate.finish())))
}

fn fingerprint(mut program: impl BufRead) -> io::Result<String> {
    let mut hasher = DefaultHasher::new();
    let mut marked = false;
    let mut part = Vec::new();
    while program.read_until(END_OF_MARK, &mut part)? != 0 {
        marked |= part.ends_with(black_box(&MARK));
        hasher.write(&part);
        part.clear();
    }
    if !marked {
        return Err(io::Error::other(
            "the file isn't the program that holds Sourcery, as when a loader or a compressor \
             started it",
        ));
    }
    Ok(format!("{:016x}", hasher.finish()))
}

fn fingerprint_or_process(read: io::Result<String>) -> String {
    read.unwrap_or_else(|error| {
        laravel::report(laravel::Error::msg(format!(
            "Sourcery can't tell this build of the program from another by `{RUNNING_PROGRAM}`: \
             {error}; so this process loads only the snapshots that it saved itself, and each new \
             process loads each long stream in full once; start the program's own file, and let \
             the process read `/proc`"
        )));
        a_new_build()
    })
}

fn a_new_build() -> String {
    laravel::str::uuid().to_string()
}

#[derive(Default)]
pub(crate) struct Found<A> {
    pub(crate) state: A,
    pub(crate) version: i64,
    pub(crate) saved: Option<(i64, String)>,
}

pub(crate) async fn find<A: Aggregate>(
    tenant: &str,
    stream_id: &str,
    build: &str,
) -> laravel::Result<Found<A>> {
    let row = db::table(SNAPSHOTS)
        .select(["version", "build", "state"])
        .filter(of_stream(tenant, A::NAME, stream_id))
        .use_write_connection()
        .first()
        .await;
    let row: Option<(i64, String, String)> = match row {
        Err(error) if lacks_the_table(&error) => return Err(Error::NotMigrated.into()),
        row => row?,
    };
    let saved = row.as_ref().map(|(version, of, _)| (*version, of.clone()));
    let read = row
        .filter(|(_, of, _)| of == build)
        .and_then(|(version, _, state)| Some((version, (A::SNAPSHOTS?.read)(&state)?)));
    let (version, state) = read.unwrap_or_default();
    Ok(Found {
        state,
        version,
        saved,
    })
}

pub(crate) fn json<A: Aggregate>(state: &A, events: usize) -> Option<String> {
    let snapshots = A::SNAPSHOTS.filter(|snapshots| events >= snapshots.after)?;
    let json = (snapshots.write)(state);
    if json.is_none() && first_report(A::NAME) {
        laravel::report(Error::UnsavedSnapshot { aggregate: A::NAME });
    }
    json
}

fn first_report(aggregate: &'static str) -> bool {
    REPORTED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(aggregate)
}

pub(crate) struct Unsaved {
    pub(crate) tenant: String,
    pub(crate) aggregate: &'static str,
    pub(crate) stream_id: String,
    pub(crate) version: i64,
    pub(crate) event: Uuid,
    pub(crate) build: String,
    pub(crate) state: String,
    pub(crate) replaces: Option<(i64, String)>,
}

impl Unsaved {
    pub(crate) async fn save(self) {
        let rolled_back = db::after_commit(move || async move {
            let (tenant, aggregate) = (self.tenant.clone(), self.aggregate);
            let written = async move {
                let done = laravel::task::timeout(LONGEST_SAVE, self.write()).await;
                report(aggregate, done.flatten());
            };
            report(aggregate, tenant::visit(&tenant, Box::pin(written)).await);
            Ok(())
        });
        drop(rolled_back.await);
    }

    async fn write(self) -> laravel::Result<()> {
        let mut hold = Hold::default();
        let done = db::transaction(async |_| {
            let has_its_event = db::table(EVENTS)
                .filter(col("id").eq(self.event) & col(COLUMN).eq(self.tenant.as_str()))
                .exists()
                .await?;
            if !has_its_event {
                return Ok(());
            }
            if let Some((version, build)) = &self.replaces {
                let as_found = col("version").eq(*version) & col("build").eq(build.as_str());
                let older = col("version").lt(self.version) | col("build").ne(self.build.as_str());
                db::table(SNAPSHOTS)
                    .filter(
                        of_stream(&self.tenant, self.aggregate, &self.stream_id) & as_found & older,
                    )
                    .update(values! {
                        version: self.version,
                        build: self.build.as_str(),
                        state: self.state.as_str(),
                    })
                    .await?;
            } else {
                db::table(SNAPSHOTS)
                    .insert(values! {
                        tenant_id: self.tenant.as_str(),
                        aggregate: self.aggregate,
                        stream_id: self.stream_id.as_str(),
                        version: self.version,
                        build: self.build.as_str(),
                        state: self.state.as_str(),
                    })
                    .await?;
            }
            hold.last(&self.tenant, Work::Stream(self.aggregate), false)
                .await
        })
        .await;
        match hold.after(done) {
            Err(error) if another_saves(&error) => Ok(()),
            done => done,
        }
    }
}

pub(crate) async fn write_without_a_state(
    tenant: &str,
    aggregate: &str,
    stream_id: &str,
    is_there: bool,
) -> laravel::Result<()> {
    let build = a_new_build();
    if is_there {
        let updated = db::table(SNAPSHOTS)
            .filter(of_stream(tenant, aggregate, stream_id))
            .update(values! { version: 0_i64, build: build.as_str(), state: "" })
            .await?;
        if updated > 0 {
            return Ok(());
        }
    }
    db::table(SNAPSHOTS)
        .insert(values! {
            tenant_id: tenant,
            aggregate: aggregate,
            stream_id: stream_id,
            version: 0_i64,
            build: build,
            state: "",
        })
        .await?;
    Ok(())
}

fn of_stream(tenant: &str, aggregate: &str, stream_id: &str) -> db::Condition {
    col(COLUMN).eq(tenant) & col("aggregate").eq(aggregate) & col("stream_id").eq(stream_id)
}

fn another_saves(error: &laravel::Error) -> bool {
    db::is_unique_violation(error) || ended_the_transaction(error)
}

fn report<T>(aggregate: &'static str, done: laravel::Result<T>) {
    if let Err(error) = done {
        laravel::report(error.context(format!(
            "Sourcery saved no snapshot of a stream of `{aggregate}`; its events are safe, and the \
             next load reads them again"
        )));
    }
}

fn lacks_the_table(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|server| {
            unknown_table(server.mysql_errno, server.code.as_deref(), &server.message)
        })
}

fn unknown_table(number: Option<u16>, code: Option<&str>, message: &str) -> bool {
    number == Some(MYSQL_UNKNOWN_TABLE)
        || code == Some(POSTGRES_UNKNOWN_TABLE)
        || message.contains(SQLITE_UNKNOWN_TABLE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn the_running_program_holds_the_mark_and_has_one_fingerprint() {
        let first = fingerprint(BufReader::new(File::open(RUNNING_PROGRAM).unwrap())).unwrap();
        let path = std::env::current_exe().unwrap();
        let second = fingerprint(BufReader::new(File::open(path).unwrap())).unwrap();

        assert_eq!(first, second);
        assert_eq!(first.len(), 16);
    }

    #[test]
    fn each_byte_of_a_program_counts_and_a_file_without_the_mark_has_no_fingerprint() {
        let of = |start: &[u8], end: &[u8]| fingerprint(&*[start, &MARK, end].concat());

        let program = of(b"a\nb", b"c").unwrap();
        assert_eq!(of(b"a\nb", b"c").unwrap(), program);
        assert!(of(b"a\nb", &MARK).is_ok(), "the mark twice");
        for (start, end) in [(&b"a\nB"[..], &b"c"[..]), (b"A\nb", b"c"), (b"a\nb", b"C")] {
            assert_ne!(of(start, end).unwrap(), program);
        }
        let error = fingerprint(&b"a loader\nof programs\n"[..]).unwrap_err();
        assert!(error.to_string().contains("isn't the program"), "{error}");
        assert!(fingerprint(&MARK[..MARK.len() - 1]).is_err());
    }

    #[test]
    fn a_program_without_a_fingerprint_has_a_build_for_each_process() {
        assert_eq!(fingerprint_or_process(Ok("ab".to_owned())), "ab");
        let unread = || fingerprint_or_process(Err(io::Error::other("no /proc")));
        let process = unread();
        assert_ne!(process, unread());
        assert_eq!(process.len(), 36);
    }

    #[test]
    fn a_missing_table_is_1146_42p01_or_a_message_of_sqlite() {
        for (number, code, message) in [
            (Some(1146), Some("42S02"), "Table 't' doesn't exist"),
            (None, Some("42P01"), "relation \"t\" does not exist"),
            (None, Some("1"), "no such table: t"),
        ] {
            assert!(unknown_table(number, code, message), "{message}");
        }
        for (number, code, message) in [
            (Some(1054), Some("42S22"), "Unknown column 'state'"),
            (None, Some("42703"), "column \"state\" does not exist"),
            (None, None, "no such column: state"),
        ] {
            assert!(!unknown_table(number, code, message), "{message}");
        }
    }
}
