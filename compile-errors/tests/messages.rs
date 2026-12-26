//! Builds each mistake of `examples/mistakes.rs`, and reads the message of the compiler. The
//! builds have a folder of their own, so they wait for no other build. They build, and don't only
//! check: the checks of stored names run when the compiler makes the code of `stream`, `fold`,
//! `testing::given`, a projector and a reactor, which `cargo check` never does.

use std::path::Path;
use std::process::Command;

/// The messages of the compiler when `examples/mistakes.rs` builds with the feature `mistake`.
/// Empty when it compiles. The build has no colors. CI sets `CARGO_TERM_COLOR=always`, and a
/// colored message holds codes between `: ` and `error`, so no line would read as an error.
fn messages(mistake: &str) -> String {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("compile-errors");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let built = Command::new(cargo)
        .args([
            "build",
            "--quiet",
            "--example",
            "mistakes",
            "--message-format",
            "short",
            "--color",
            "never",
        ])
        .arg("--manifest-path")
        .arg(&manifest)
        .arg("--target-dir")
        .arg(&target)
        .args(["--features", mistake])
        .env_remove("RUSTFLAGS")
        .output()
        .expect("cargo runs");
    let stderr = String::from_utf8_lossy(&built.stderr).into_owned();
    let errors = stderr.lines().filter(|line| line.contains(": error"));
    assert_eq!(
        built.status.success(),
        errors.clone().next().is_none(),
        "{stderr}"
    );
    errors.collect::<Vec<_>>().join("\n")
}

/// Fails unless the build of `mistake` gives one error, which holds `message`.
fn names_the_fix(mistake: &str, message: &str) {
    let errors = messages(mistake);
    let errors: Vec<&str> = errors
        .lines()
        .filter(|line| !line.starts_with("error: could not compile"))
        .collect();
    assert!(
        errors.len() == 1 && errors[0].contains(message),
        "\nThe mistake `{mistake}` gives these errors:\n{}\n\nIt gives one error, which holds \
         `{message}`. Give the check of the mistake a message that names the fix, as \
         `#[diagnostic::on_unimplemented]` of `Takes` and `Returned` in src/projector.rs does.\n",
        errors.join("\n"),
    );
}

#[test]
fn a_projector_that_takes_where_an_event_was_recorded_by_value_names_the_fix() {
    names_the_fix(
        "recorded_by_value",
        "a projector or a reactor takes where each event was recorded as `&Recorded`, and this one \
         takes `Recorded`",
    );
    names_the_fix(
        "recorded_str",
        "a projector or a reactor takes where each event was recorded as `&Recorded`, and this one \
         takes `&str`",
    );
}

#[test]
fn a_projector_that_returns_anything_but_a_result_of_nothing_names_the_fix() {
    for (mistake, returned) in [
        ("returns_string", "`Result<(), String>`"),
        ("returns_u32", "`Result<u32, laravel::Error>`"),
        ("returns_nothing", "`()`"),
    ] {
        names_the_fix(
            mistake,
            &format!(
                "a projector or a reactor returns `laravel::Result<()>`, and this one returns \
                 {returned}"
            ),
        );
    }
}

#[test]
fn a_projector_with_self_or_of_one_event_names_the_fix() {
    names_the_fix(
        "takes_self",
        "the projector `takes_self` takes `self`, and a projector is an `async fn` outside each \
         `impl`",
    );
    names_the_fix("one_event", "`OrderPlaced` isn't an event set");
}

#[test]
fn a_mistake_in_a_reactor_names_the_fix() {
    for mistake in ["reactor_revision", "reactor_clear"] {
        names_the_fix(
            mistake,
            "`#[reactor]` takes the stored name of the reactor and nothing else, as in \
             `#[reactor(name = \"order-mail\")]`",
        );
    }
    names_the_fix(
        "reactor_sync",
        "A reactor has no `sync`: it runs in a job after the append commits, and only a projector \
         runs inside the append",
    );
    names_the_fix(
        "reactor_recorded_by_value",
        "a projector or a reactor takes where each event was recorded as `&Recorded`, and this one \
         takes `Recorded`",
    );
    names_the_fix(
        "reactor_returns_nothing",
        "a projector or a reactor returns `laravel::Result<()>`, and this one returns `()`",
    );
    names_the_fix(
        "reactor_takes_self",
        "the reactor `reactor_takes_self` takes `self`, and a reactor is an `async fn` outside \
         each `impl`",
    );
    names_the_fix("reactor_not_async", "the reactor `reactor_not_async` isn't");
    names_the_fix(
        "reactor_event_of_no_aggregate",
        "a projector or a reactor names only events of aggregates",
    );
}

#[test]
fn an_event_whose_stored_name_isn_t_its_aggregate_s_names_the_fix() {
    names_the_fix(
        "event_of_no_aggregate",
        "a projector or a reactor names only events of aggregates",
    );
    for mistake in [
        "event_of_another_aggregate",
        "fold_of_another_aggregate",
        "given_of_another_aggregate",
    ] {
        names_the_fix(
            mistake,
            "the stored name of each event of an aggregate starts with the aggregate's stored name",
        );
    }
}

#[test]
fn an_event_that_can_t_read_its_older_shape_names_the_fix() {
    names_the_fix(
        "no_conversion",
        "`OrderPlacedV2` has no conversion from its older shape `OrderPlaced`: expected \
         `impl From<OrderPlaced> for OrderPlacedV2`",
    );
    names_the_fix(
        "another_name",
        "`OrderMade` and its older shape `OrderPlaced` have different stored names, and the \
         shapes of one event have one. Give both the same name in `#[event(name = \"...\")]`",
    );
    names_the_fix("from_no_event", "`Order` isn't an event");
    names_the_fix(
        "from_itself",
        "`OrderPlacedV2` names itself in `from`, and `from` names the struct of the older shape",
    );
    names_the_fix("from_each_other", "cycle detected");
}

#[test]
fn snapshots_of_a_state_that_lacks_a_derive_name_what_it_lacks() {
    for (mistake, message) in [
        (
            "snapshots_without_serialize",
            "`Account: serde::Serialize` is not satisfied",
        ),
        (
            "snapshots_without_deserialize",
            "`Account: serde::de::DeserializeOwned` is not satisfied",
        ),
        (
            "snapshots_without_partial_eq",
            "can't compare `Account` with `Account`",
        ),
    ] {
        names_the_fix(mistake, message);
    }
}

#[test]
fn a_projector_may_take_where_an_event_was_recorded_with_a_lifetime() {
    assert_eq!(messages("a_lifetime"), "");
}
