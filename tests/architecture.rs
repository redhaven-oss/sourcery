//! Rules for the shape of `src/`, read from its syntax. Each failure says how to fix it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use proc_macro2::{LineColumn, TokenStream, TokenTree};
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{Item, UseTree};

/// The modules of `src/`, from the bottom layer up. A module uses only the modules below it.
const LAYERS: [&str; 21] = [
    "event",
    "aggregate",
    "error",
    "tenant",
    "marker",
    "metadata",
    "stop",
    "order",
    "gate",
    "projector",
    "list",
    "make",
    "queue",
    "reactor",
    "lease",
    "build",
    "snapshot",
    "erase",
    "store",
    "poller",
    "testing",
];

/// The framework's surfaces and the crates of `crates/`, with the only modules that use each one,
/// and what the others do instead.
const SURFACES: [(&str, &[&str], &str); 11] = [
    (
        "redhaven_sourcery_macros",
        &["event"],
        "`src/event.rs` is the one way in to the derives of `redhaven-sourcery-macros`. Re-export \
         what you need there, and use it from `crate::event`.",
    ),
    (
        "laravel::db",
        &[
            "marker",
            "stop",
            "order",
            "gate",
            "projector",
            "queue",
            "reactor",
            "lease",
            "build",
            "snapshot",
            "erase",
            "store",
            "poller",
        ],
        "Only `src/store.rs`, with the streams, `src/order.rs`, with the order of each tenant's \
         events, `src/gate.rs`, with the gates and the marks of the synchronous projectors, \
         `src/projector.rs`, with the checkpoints, `src/queue.rs`, with the signals, \
         `src/reactor.rs`, with the reactions, \
         `src/lease.rs`, with the lease, `src/build.rs`, with the list of building checkpoints, \
         `src/snapshot.rs`, with the snapshots, `src/marker.rs`, with the personal values, \
         `src/erase.rs`, with the erasure of a person, \
         `src/stop.rs`, with the cancel and the kill of a round, \
         and `src/poller.rs`, with the slots' connections and the \
         migration, reach the database. Add what you need to one of them, and give the other \
         modules plain values, such as an aggregate's state.",
    ),
    (
        "laravel::queue",
        &["reactor", "poller"],
        "Only `src/reactor.rs` has a job, the job of a reaction, and only `src/poller.rs` puts it \
         on the queue. Add what you need there.",
    ),
    (
        "inventory",
        &["projector"],
        "Only `src/projector.rs` collects items at link time: the projectors that `#[projector]` \
         and `#[reactor]` submit, and the redactions that `#[event(redact = ...)]` submits. Read \
         them from there, and give the other modules plain values.",
    ),
    (
        "redhaven_tenant_contract",
        &["tenant"],
        "Only `src/tenant.rs` reads `redhaven-tenant-contract`: where the work is, and whether the \
         program has a tenancy package. Add what you need to it, and give the other modules its \
         `Tenant`.",
    ),
    (
        "laravel::config",
        &["make", "tenant", "queue", "poller"],
        "Only `src/make.rs`, `src/tenant.rs`, `src/queue.rs` and `src/poller.rs` read the \
         application's config. `src/make.rs` reads the folder of the application. \
         `src/tenant.rs` tells a Tenantry older than 0.12.1 by its config section. Sourcery's one \
         section is `queue::Settings`: `src/poller.rs` sets it in the provider's `config`, and \
         `src/queue.rs` reads it. Give the other modules what they need as plain values.",
    ),
    (
        "laravel::context",
        &["metadata", "tenant", "poller"],
        "Only `src/metadata.rs`, `src/tenant.rs` and `src/poller.rs` read the framework's context. \
         `src/metadata.rs` keeps the metadata of the events there. `src/tenant.rs` looks for an \
         older Tenantry only inside an application. `src/poller.rs` hands the context of a slot's \
         tick to the slot's thread. Other modules call helpers of the framework, which find the \
         context themselves.",
    ),
    (
        "laravel::foundation",
        &["poller"],
        "Only `src/poller.rs` meets the application itself: its provider, and the host that tells \
         how long a process waits for a free lease. Add what you need there.",
    ),
    (
        "laravel::container",
        &["lease", "poller"],
        "Only `src/poller.rs` registers with the application: the migration, the ticks, the \
         command, and the poller's state. `src/lease.rs` resolves the watch of the lease, which an \
         append runs. Add what you need there.",
    ),
    (
        "laravel::console",
        &["list", "make", "poller"],
        "Only `src/poller.rs`, with the commands of the background such as `sourcery:work`, \
         `src/list.rs`, with `sourcery:list`, and `src/make.rs`, with the commands that write code, \
         have commands. Add what you need there.",
    ),
    (
        "laravel_database",
        &[],
        "`laravel_database` is the framework's own crate, outside its public API, so a release can \
         change it. No module of src/ uses it. Build what you need from the public API of \
         `laravel`.",
    ),
];

/// The only files that send text as SQL with `AssertSqlSafe`, and what the text of each holds.
/// Clippy bans the type, but sees no call of it by its path, such as `db::AssertSqlSafe(text)`.
const SQL_TEXT: [(&str, &str); 4] = [
    (
        "src/order.rs",
        "constants and marks: the query builder has no `FORCE INDEX`",
    ),
    (
        "src/stop.rs",
        "the numbers of a session: `KILL` takes no bound value",
    ),
    ("tests/common/mod.rs", "the SQL of a test, in `sql`"),
    (
        "with-tenantry/tests/common/mod.rs",
        "the SQL of a test with Tenantry, in `sql`",
    ),
];

#[test]
fn each_module_uses_only_the_modules_below_it() {
    let source = Source::read();
    let mut broken = Vec::new();
    for module in source.modules.keys().filter(|module| *module != "lib") {
        if !LAYERS.contains(&module.as_str()) {
            broken.push(format!(
                "src/{module}.rs has no layer. Add `{module}` to `LAYERS` in \
                 tests/architecture.rs, above every module that it uses."
            ));
        }
    }
    for ((from, to), line) in source.uses() {
        if layer(&to) > layer(&from) {
            let below = LAYERS.get(..layer(&from)).unwrap_or_default();
            let fix = if below.is_empty() {
                format!(
                    "`{from}` is the bottom layer. Move what it needs from `{to}` into `{from}`."
                )
            } else {
                format!(
                    "`{from}` uses only the modules below it: `{}`. Move what it needs from \
                     `{to}` down into one of them, or into `{from}`.",
                    below.join("`, `")
                )
            };
            broken.push(format!(
                "src/{from}.rs:{line} uses `{to}`, which is above it. {fix}"
            ));
        }
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn only_its_owners_use_each_framework_surface() {
    let source = Source::read();
    let mut broken = Vec::new();
    for (module, paths) in &source.modules {
        for (path, line) in paths {
            let path = path.join("::");
            for (surface, owners, why) in SURFACES {
                let on_surface = path == surface || path.starts_with(&format!("{surface}::"));
                if on_surface && !owners.contains(&module.as_str()) {
                    broken.push(format!("src/{module}.rs:{line} uses `{surface}`. {why}"));
                }
            }
        }
    }
    broken.dedup();

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn only_the_files_of_sql_text_send_text_as_sql() {
    let mut found = BTreeMap::new();
    for folder in [
        "src",
        "crates",
        "tests",
        "readme",
        "with-tenantry",
        "examples",
    ] {
        for (file, text) in rust_files(folder) {
            let mut paths = Paths::default();
            paths.visit_file(&syn::parse_file(&text).expect("a file of the repository parses"));
            for (path, line) in paths.found {
                if path.last().is_some_and(|last| last == "AssertSqlSafe") {
                    found.entry(file.clone()).or_insert(line);
                }
            }
        }
    }
    let mut broken: Vec<_> = found
        .iter()
        .filter(|(file, _)| !SQL_TEXT.iter().any(|(listed, _)| listed == file))
        .map(|(file, line)| {
            format!(
                "{file}:{line} uses `AssertSqlSafe`, which sends text as SQL with no bound values. \
                 Build the statement with the query builder of `laravel::db`, or write it with \
                 `db::query!`: both bind each value. A test that writes its own SQL calls \
                 `common::sql`."
            )
        })
        .collect();
    broken.extend(
        SQL_TEXT
            .iter()
            .filter(|(file, _)| !found.contains_key(*file))
            .map(|(file, _)| {
                format!(
                    "{file} sends no text as SQL. Remove it from `SQL_TEXT` in \
                     tests/architecture.rs."
                )
            }),
    );

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn codeowners_lists_each_model() {
    let root = env!("CARGO_MANIFEST_DIR");
    let owners = fs::read_to_string(format!("{root}/.github/CODEOWNERS"))
        .expect(".github/CODEOWNERS is readable");
    let rules: Vec<&str> = owners
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let mut broken = Vec::new();
    if rules.first() != Some(&"*") {
        broken.push(
            "The first rule of .github/CODEOWNERS isn't `*`. The owner reviews each pull request, \
             and the last line that matches a file names its owner, so `*  @therecluse26` is \
             first."
                .to_owned(),
        );
    }
    for (file, _) in rust_files("tests") {
        if file.ends_with("_model.rs") && !rules.contains(&format!("/{file}").as_str()) {
            broken.push(format!(
                "/{file} isn't in .github/CODEOWNERS. A model holds rules of the crate, so the \
                 `rules` job of CI warns when a pull request changes it. Add the line \
                 `/{file}  @therecluse26` beside /tests/architecture.rs."
            ));
        }
    }
    for path in rules.iter().filter_map(|rule| rule.strip_prefix('/')) {
        if !fs::exists(format!("{root}/{path}")).expect("the repository is readable") {
            broken.push(format!(
                "/{path} of .github/CODEOWNERS doesn't exist, so the line guards nothing. Give it \
                 the new path of the file."
            ));
        }
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn src_uses_no_item_that_the_framework_hides() {
    let source = Source::read();
    let mut broken = Vec::new();
    for (module, paths) in &source.modules {
        for (path, line) in paths {
            let hidden =
                |segment: &String| segment.starts_with("__") || segment.ends_with("Internals");
            if path.iter().any(hidden) {
                broken.push(format!(
                    "src/{module}.rs:{line} uses `{}`. A name that starts with `__` or ends in \
                     `Internals` is outside the framework's public API, so a release can change \
                     it. Build what you need from the public API of `laravel`.",
                    path.join("::"),
                ));
            }
        }
    }
    broken.dedup();

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn the_library_has_no_comments() {
    let found = comments();

    assert!(
        found.is_empty(),
        "\nThe library crates have `//` comments:\n{}\nPut the fact of each comment in a name, a \
         type, an assert's message, or a test that fails without it. Then delete the comment.\n",
        found.join("\n"),
    );
}

#[test]
fn private_items_have_no_docs() {
    let mut found = Vec::new();
    for (file, text) in library_files() {
        let mut docs = PrivateDocs::default();
        docs.visit_file(&syn::parse_file(&text).expect("a file of the library parses"));
        found.extend(docs.0.into_iter().map(|line| format!("{file}:{line}")));
    }

    assert!(
        found.is_empty(),
        "\nItems that aren't `pub` have doc lines:\n{}\nRustdoc shows no private item, so its doc \
         is a comment. Put the fact of each line in a name, a type, an assert's message, or a test \
         that fails without it. Then delete the line. Text that a derive reads, such as clap's \
         help, goes in its attribute: `#[arg(help = \"...\")]`.\n",
        found.join("\n"),
    );
}

#[test]
fn each_switch_of_connection_runs_an_async_block() {
    let mut switches = Switches::default();
    for (file, text) in library_files() {
        switches.file = file;
        switches.visit_file(&syn::parse_file(&text).expect("a file of the library parses"));
    }

    assert!(
        switches.found > 0,
        "src/ has no call of `using_connection`, so this check checks nothing. A visit switches \
         to its slot with one. Delete this check if that changed."
    );
    assert!(
        switches.broken.is_empty(),
        "\nCalls of `using_connection` whose work isn't an `async` block:\n{}\nThe framework \
         resolves the connection of `db::transaction(f)` when the expression is evaluated, before \
         `using_connection` switches. So `using_connection(slot, db::transaction(f))` runs on the \
         default connection. An `async` block starts its work after the switch. Write \
         `using_connection(slot, async move {{ db::transaction(f).await }})`.\n",
        switches.broken.join("\n"),
    );
}

#[test]
fn a_function_that_cargo_mutants_skips_holds_no_logic() {
    let mut found = Vec::new();
    for (file, text) in library_files() {
        let mut unmutated = Unmutated::default();
        unmutated.visit_file(&syn::parse_file(&text).expect("a file of the library parses"));
        found.extend(unmutated.found.into_iter().map(|((line, function), code)| {
            format!("{file}:{line} `{function}` holds {}", code.join(", "))
        }));
    }

    assert!(
        found.is_empty(),
        "\ncargo-mutants makes no mutant in a function named `new`, or in an `impl Default`. So \
         `scripts/mutants-in-diff` asks for no test of these lines:\n{}\nMove the logic into a \
         function with another name, and call that from `new` or from `default`. \
         cargo-mutants mutates it there, and a missed mutant names each line that no test checks.\n",
        found.join("\n"),
    );
}

#[test]
fn each_crate_has_the_lints_of_the_library() {
    let lints = |text: &str| {
        let start = text.find("#![warn(").expect("the lints of the library");
        let end = start + text[start..].find(")]").expect("the end of the lints");
        text[start..end].to_owned()
    };
    let library = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/lib.rs"))
        .expect("src/lib.rs is readable");
    let differ: Vec<_> = crates()
        .into_iter()
        .filter(|krate| lints(&krate.lib) != lints(&library))
        .map(|krate| format!("crates/{}/src/lib.rs", krate.folder))
        .collect();

    assert!(
        differ.is_empty(),
        "\nThe lints at the top of {} differ from those of src/lib.rs. Give each library crate \
         the same list.\n",
        differ.join(", "),
    );
}

#[test]
fn the_crates_of_crates_keep_the_framework_out() {
    let mut broken = Vec::new();
    for krate in crates() {
        let surface = krate.name.replace('-', "_");
        if !SURFACES.iter().any(|(name, ..)| *name == surface) {
            broken.push(format!(
                "crates/{} has no owner. Add `{surface}` to `SURFACES` in tests/architecture.rs, \
                 with the one module of src/ that uses it.",
                krate.folder,
            ));
        }
        for dependency in krate
            .dependencies
            .iter()
            .filter(|name| name.starts_with("laravel") || name.starts_with("redhaven"))
        {
            broken.push(format!(
                "crates/{}/Cargo.toml depends on `{dependency}`. A crate of crates/ knows nothing \
                 of the framework or of the Redhaven crates. Pass it what it needs from src/, or move the \
                 code that needs `{dependency}` to src/.",
                krate.folder,
            ));
        }
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn each_crate_of_crates_says_that_it_is_internal() {
    const INTERNAL: &str = "Internal to redhaven-sourcery, and not for direct use";
    const DOCS: &str = "Internal to `redhaven-sourcery`, and not for direct use";
    const README: [&str; 2] = [
        "is internal to [`redhaven-sourcery`]",
        "Don't add it to your `Cargo.toml`",
    ];
    const WARNING: &str = "This crate is internal to \
        [`redhaven-sourcery`](https://crates.io/crates/redhaven-sourcery). Don't add it to your \
        `Cargo.toml`.";
    let mut broken = Vec::new();
    for krate in crates() {
        let folder = &krate.folder;
        match &krate.readme {
            None => broken.push(format!(
                "crates/{folder} has no README.md. Copy the README.md of another crate of \
                 crates/, with the name and the summary of `{}`.",
                krate.name,
            )),
            Some(readme) => {
                for sentence in README
                    .iter()
                    .filter(|sentence| !readme.contains(**sentence))
                {
                    broken.push(format!(
                        "crates/{folder}/README.md doesn't say \"{sentence}\". Start it, \
                         under its title, with: {WARNING}",
                    ));
                }
            }
        }
        if !krate.description.starts_with(INTERNAL) {
            broken.push(format!(
                "The description in crates/{folder}/Cargo.toml doesn't start with \"{INTERNAL}\". \
                 Start it with that, then a colon and what the crate holds.",
            ));
        }
        let first_paragraph: Vec<_> = krate
            .lib
            .lines()
            .map_while(|line| line.strip_prefix("//!"))
            .take_while(|line| !line.trim().is_empty())
            .map(str::trim)
            .collect();
        if !first_paragraph.join(" ").contains(DOCS) {
            broken.push(format!(
                "The first paragraph of the docs of crates/{folder}/src/lib.rs doesn't say \
                 \"{DOCS}\". Start the `//!` docs with it, and say that an application adds \
                 `redhaven-sourcery`.",
            ));
        }
    }

    assert!(
        broken.is_empty(),
        "\nAn application adds `redhaven-sourcery` alone, so each crate of crates/ says that it is \
         internal, on crates.io and on docs.rs:\n{}\n",
        broken.join("\n"),
    );
}

/// The text of a `Cargo.toml` of the workspace, by its folder: `.` for the root.
fn manifest(folder: &str) -> String {
    let path = format!("{}/{folder}/Cargo.toml", env!("CARGO_MANIFEST_DIR"));
    fs::read_to_string(&path).unwrap_or_else(|_| panic!("{path} is readable"))
}

#[test]
fn the_published_crate_never_depends_on_tenantry() {
    let mut table = String::new();
    let mut broken = Vec::new();
    for (index, line) in manifest(".").lines().enumerate() {
        let line = line.trim();
        if line.starts_with('[') {
            line.clone_into(&mut table);
        }
        let names_tenantry =
            line.contains("redhaven-tenantry") || line.contains("redhaven_tenantry");
        if names_tenantry && !line.starts_with('#') && !table.starts_with("[patch.") {
            broken.push(format!("Cargo.toml:{} in `{table}`", index + 1));
        }
    }

    assert!(
        broken.is_empty(),
        "\nThe manifest of `redhaven-sourcery` names Tenantry:\n{}\nSourcery depends on \
         `redhaven-tenant-contract` alone, in each section, `[dev-dependencies]` too, so an \
         application chooses its tenancy package. Put a test that needs Tenantry in \
         `with-tenantry/`, which is never published, and remove the line.\n",
        broken.join("\n"),
    );
}

#[test]
fn no_text_names_the_first_tenantry_that_works() {
    let readme = concat!(env!("CARGO_MANIFEST_DIR"), "/README.md");
    let readme = fs::read_to_string(readme).expect("README.md is readable");
    let mut texts = files();
    texts.push(("README.md".to_owned(), readme));
    let broken: Vec<_> = texts
        .iter()
        .flat_map(|(file, text)| {
            first_tenantries(text)
                .into_iter()
                .map(move |found| format!("{file}: {found}"))
        })
        .collect();

    assert!(
        broken.is_empty(),
        "\nA text names the first Tenantry that works with Sourcery:\n{}\nEach new `laravel-rust` \
         makes that version wrong, and nothing updates it. Say \"a Tenantry with the same \
         `laravel-rust` version\" instead.\n",
        broken.join("\n"),
    );
}

#[test]
fn the_first_tenantry_is_found_across_lines_and_other_versions_are_not() {
    let docs = "//! Sourcery needs Tenantry 0.15 or\n//! later. Tenantry 0.12.1 can't.";
    assert_eq!(first_tenantries(docs), ["Tenantry 0.15 or later"]);
    let error = "move to `redhaven-tenantry` \\\n    0.15 or later\"";
    assert_eq!(first_tenantries(error), ["redhaven-tenantry 0.15 or later"]);
    let other = "/// Each process runs Sourcery 0.2 or later. Tenantry does so or later.";
    assert_eq!(first_tenantries(other), [] as [&str; 0]);
}

/// Each place of `text` that names a version of Tenantry "or later".
fn first_tenantries(text: &str) -> Vec<String> {
    let words: Vec<_> = text
        .split_whitespace()
        .map(|word| word.trim_matches(|c: char| !c.is_alphanumeric()))
        .filter(|word| !word.is_empty())
        .collect();
    words
        .windows(4)
        .filter(|words| {
            words[0].to_lowercase().ends_with("tenantry")
                && words[1].starts_with(|c: char| c.is_ascii_digit())
                && words[2..] == ["or", "later"]
        })
        .map(|words| words.join(" "))
        .collect()
}

#[test]
fn each_member_outside_crates_is_never_published() {
    let root = manifest(".");
    let members = root
        .lines()
        .find_map(|line| line.strip_prefix("members = "))
        .expect("Cargo.toml lists the members of the workspace");
    let mut broken = Vec::new();
    for member in members
        .trim_matches(['[', ']'])
        .split(',')
        .map(|member| member.trim().trim_matches('"'))
        .filter(|member| !member.starts_with("crates/"))
    {
        if !manifest(member)
            .lines()
            .any(|line| line.trim() == "publish = false")
        {
            broken.push(format!("{member}/Cargo.toml"));
        }
    }

    assert!(
        broken.is_empty(),
        "\n{} can be published. A member of the workspace outside crates/ holds tests or tools, \
         and `cargo publish --workspace` would publish it beside `redhaven-sourcery`. Give its \
         `[package]` the line `publish = false`, or move a library crate to crates/.\n",
        broken.join(", "),
    );
}

#[test]
fn the_order_model_names_functions_that_src_has() {
    let functions = functions();
    let missing: Vec<_> = Model::read()
        .named
        .into_iter()
        .filter(|name| !functions.contains_key(name))
        .collect();

    assert!(
        missing.is_empty(),
        "\ntests/order_model.rs models {}, which src/ no longer has. Change the statements of the \
         model to match the code, then name the functions that they model now.\n",
        missing.join(", "),
    );
}

#[test]
fn the_order_model_has_the_awaits_of_src() {
    let functions = functions();
    let model = Model::read();
    let mut broken = Vec::new();
    for name in &model.named {
        let Some(Function { awaits: code, .. }) = functions.get(name) else {
            continue;
        };
        match model.awaits.get(name) {
            None => broken.push(format!(
                "tests/order_model.rs models `{name}`, and `AWAITS` doesn't have it. Check that \
                 the statements of the model match its `.await`s, then add it: \
                 (\"{name}\", &{code:?})."
            )),
            Some(modeled) if modeled != code => broken.push(format!(
                "`{name}` awaits {code:?} in src/. The model in tests/order_model.rs is of \
                 {modeled:?}. Another task can run at each `.await`, so the model has a statement \
                 for each. Change the statements of the model to match the code, then set its \
                 entry in `AWAITS`."
            )),
            Some(_) => {}
        }
    }
    for name in model
        .awaits
        .keys()
        .filter(|name| !model.named.contains(*name))
    {
        broken.push(format!(
            "`AWAITS` in tests/order_model.rs has `{name}`, and no doc of the model names it. \
             Name it in the doc of the statement that models it, or remove it from `AWAITS`."
        ));
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn each_async_call_of_the_order_model_is_in_it_or_outside_it() {
    let functions = functions();
    let model = Model::read();
    let mut broken = Vec::new();
    let mut called = BTreeSet::new();
    for name in &model.named {
        let Some(function) = functions.get(name) else {
            continue;
        };
        for call in &function.calls {
            called.insert(call);
            if !model.named.contains(call) && !model.outside.contains_key(call) {
                broken.push(format!(
                    "`{name}` calls `{call}`, an `async fn` of src/, and tests/order_model.rs \
                     neither models it nor has it in `OUTSIDE_THE_MODEL`. Another task can run at \
                     each `.await` inside it, such as one that takes a lock. If that task can \
                     change what the model checks, model it: name `{call}` in the doc of the \
                     statement that models it, and add its `.await`s to `AWAITS`. Else add it to \
                     `OUTSIDE_THE_MODEL`, with why."
                ));
            }
        }
    }
    for name in model.outside.keys() {
        if model.named.contains(name) {
            broken.push(format!(
                "`OUTSIDE_THE_MODEL` in tests/order_model.rs has `{name}`, and a doc of the model \
                 names it. A function is in the model or outside it. Remove it from \
                 `OUTSIDE_THE_MODEL`, or its name from the doc."
            ));
        } else if !called.contains(name) {
            broken.push(format!(
                "`OUTSIDE_THE_MODEL` in tests/order_model.rs has `{name}`, and no function of the \
                 model calls it. Remove it from `OUTSIDE_THE_MODEL`."
            ));
        }
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn each_statement_of_the_order_model_names_the_tests_that_prove_what_it_takes_of_it() {
    let root = env!("CARGO_MANIFEST_DIR");
    let text = fs::read_to_string(format!("{root}/tests/order_model.rs"))
        .expect("tests/order_model.rs is readable");
    let file = syn::parse_file(&text).expect("tests/order_model.rs parses");
    let statements: BTreeSet<String> = file
        .items
        .iter()
        .find_map(|item| match item {
            Item::Enum(item) if item.ident == "At" => Some(
                item.variants
                    .iter()
                    .map(|variant| variant.ident.to_string())
                    .filter(|name| name != "Done")
                    .collect(),
            ),
            _ => None,
        })
        .expect("tests/order_model.rs has `enum At`");
    let list = file
        .items
        .iter()
        .find_map(|item| match item {
            Item::Const(item) if item.ident == "LOCKS" => Some(&*item.expr),
            _ => None,
        })
        .expect("tests/order_model.rs has `const LOCKS`");
    let mut broken = Vec::new();
    let mut proved = BTreeSet::new();
    for entry in array(list, "`LOCKS`") {
        let syn::Expr::Tuple(tuple) = entry else {
            panic!("an entry of `LOCKS` is a triple");
        };
        let [statement, _, tests] = [&tuple.elems[0], &tuple.elems[1], &tuple.elems[2]];
        let statement = string(statement);
        if !statements.contains(&statement) {
            broken.push(format!(
                "`LOCKS` in tests/order_model.rs has `{statement}`, which `At` doesn't have. \
                 Remove its entry, or name the statement as `At` does."
            ));
        }
        let tests = array(tests, "the tests of an entry of `LOCKS`");
        if tests.is_empty() {
            broken.push(format!(
                "`LOCKS` names no test for `{statement}`. Name the test on a real server that \
                 proves what the model takes of it."
            ));
        }
        for proof in tests {
            let proof = string(proof);
            let (path, name) = proof.split_once("::").expect("a test is `path::name`");
            let found = fs::read_to_string(format!("{root}/{path}"))
                .is_ok_and(|text| text.contains(&format!("fn {name}(")));
            if !found {
                broken.push(format!(
                    "`LOCKS` names `{proof}` for `{statement}`, and {path} has no such test. Name \
                     a test that proves what the model takes of the statement, on each server."
                ));
            }
        }
        proved.insert(statement);
    }
    for statement in statements.difference(&proved) {
        broken.push(format!(
            "`At::{statement}` of tests/order_model.rs has no entry in `LOCKS`. The model takes \
             what the statement locks, waits for, and sees: write a test that proves it on \
             PostgreSQL, MySQL and MariaDB, and name it in `LOCKS`, with what it proves."
        ));
    }

    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

fn layer(module: &str) -> usize {
    LAYERS
        .iter()
        .position(|layer| *layer == module)
        .unwrap_or(usize::MAX)
}

/// The paths in each file of `src/`, by module, with the line of each path.
struct Source {
    modules: BTreeMap<String, Vec<(Vec<String>, usize)>>,
    /// The module that each name of the crate root comes from.
    root: BTreeMap<String, String>,
}

impl Source {
    fn read() -> Self {
        let mut modules = BTreeMap::new();
        let mut root = BTreeMap::new();
        for (module, text) in files() {
            let file = syn::parse_file(&text).expect("a file of src/ parses");
            if module == "lib" {
                root = root_names(&file);
            }
            let mut paths = Paths::default();
            paths.visit_file(&file);
            modules.insert(module, paths.found);
        }

        Self { modules, root }
    }

    /// Each use of one module by another, with the first line of it.
    fn uses(&self) -> BTreeMap<(String, String), usize> {
        let mut uses = BTreeMap::new();
        for (from, paths) in self.modules.iter().filter(|(module, _)| *module != "lib") {
            for (path, line) in paths {
                if let Some(to) = self.owner(path)
                    && to != *from
                {
                    let first = uses.entry((from.clone(), to)).or_insert(*line);
                    *first = (*first).min(*line);
                }
            }
        }
        uses
    }

    /// The module that a path through the crate root names. `None` for an item of the root.
    fn owner(&self, path: &[String]) -> Option<String> {
        let [first, name, ..] = path else {
            return None;
        };
        if first != "crate" {
            return None;
        }
        if LAYERS.contains(&name.as_str()) {
            return Some(name.clone());
        }
        self.root.get(name).cloned()
    }
}

/// Each file of `src/`, by its module, with its text.
fn files() -> Vec<(String, String)> {
    let src = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
    let mut files = Vec::new();
    for entry in fs::read_dir(src).expect("src/ is readable") {
        let path = entry.expect("src/ is readable").path();
        let module = path
            .file_stem()
            .expect("a file")
            .to_string_lossy()
            .into_owned();
        let text = fs::read_to_string(&path).expect("a file of src/ is readable");
        files.push((module, text));
    }
    files
}

/// Each Rust file of `folder` and of the folders in it, as `tests/common/mod.rs`, with its text.
fn rust_files(folder: &str) -> Vec<(String, String)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(format!("{}/{folder}", env!("CARGO_MANIFEST_DIR")))
        .expect("a folder of the repository is readable")
    {
        let entry = entry.expect("a folder of the repository is readable");
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = format!("{folder}/{name}");
        if entry.path().is_dir() {
            if name != "target" {
                files.extend(rust_files(&path));
            }
        } else if entry.path().extension().is_some_and(|end| end == "rs") {
            let text = fs::read_to_string(entry.path()).expect("a Rust file is readable");
            files.push((path, text));
        }
    }
    files
}

/// Each file of the library crates, as `src/lib.rs`, with its text.
fn library_files() -> Vec<(String, String)> {
    let crates = crates()
        .into_iter()
        .map(|krate| (format!("crates/{}/src/lib.rs", krate.folder), krate.lib));
    files()
        .into_iter()
        .map(|(module, text)| (format!("src/{module}.rs"), text))
        .chain(crates)
        .collect()
}

/// A crate of `crates/`.
struct Crate {
    folder: String,
    name: String,
    /// The names in the `[dependencies]` table of its `Cargo.toml`.
    dependencies: Vec<String>,
    /// The `description` of its `Cargo.toml`.
    description: String,
    /// Its `README.md`, if it has one.
    readme: Option<String>,
    lib: String,
}

/// Each crate of `crates/`, or none before the folder exists. Its code is in `src/lib.rs` alone.
fn crates() -> Vec<Crate> {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/crates");
    let mut crates = Vec::new();
    let Ok(entries) = fs::read_dir(root) else {
        return crates;
    };
    for entry in entries {
        let path = entry.expect("crates/ is readable").path();
        let folder = path
            .file_name()
            .expect("a folder")
            .to_string_lossy()
            .into_owned();
        let manifest = fs::read_to_string(path.join("Cargo.toml"))
            .unwrap_or_else(|_| panic!("crates/{folder}/Cargo.toml is readable"));
        let sources: Vec<_> = fs::read_dir(path.join("src"))
            .unwrap_or_else(|_| panic!("crates/{folder}/src is readable"))
            .map(|entry| entry.expect("a file").file_name())
            .collect();
        assert_eq!(
            sources,
            ["lib.rs"],
            "crates/{folder}/src has more files than lib.rs. The rules of tests/architecture.rs \
             read lib.rs alone. Keep the crate in one file, or teach `crates()` to read the others."
        );
        let lib = fs::read_to_string(path.join("src/lib.rs")).expect("lib.rs is readable");
        let name = manifest
            .lines()
            .find_map(|line| line.strip_prefix("name = \""))
            .and_then(|name| name.strip_suffix('"'))
            .unwrap_or_else(|| panic!("crates/{folder}/Cargo.toml has a name"))
            .to_owned();
        let dependencies = manifest
            .split("\n[")
            .find_map(|table| table.strip_prefix("dependencies]"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.split_once('=').map(|(name, _)| name.trim().to_owned()))
            .collect();
        let description = manifest
            .lines()
            .find_map(|line| line.strip_prefix("description = \""))
            .and_then(|description| description.strip_suffix('"'))
            .unwrap_or_default()
            .to_owned();
        let readme = fs::read_to_string(path.join("README.md")).ok();
        crates.push(Crate {
            folder,
            name,
            dependencies,
            description,
            readme,
            lib,
        });
    }
    crates
}

/// Each `//` comment of the library crates, as `src/lib.rs:12`. A doc comment doesn't count,
/// and neither does `//` in a string.
fn comments() -> Vec<String> {
    let mut found = Vec::new();
    for (file, text) in library_files() {
        let tokens: TokenStream = text.parse().expect("a file of src/ lexes");
        let mut literals = Vec::new();
        literal_spans(tokens, &mut literals);
        let in_a_literal = |at: LineColumn| {
            let at = (at.line, at.column);
            literals
                .iter()
                .any(|(start, end)| (start.line, start.column) <= at && at < (end.line, end.column))
        };
        for (index, line) in text.lines().enumerate() {
            let is_a_comment = |&(at, _): &(usize, &str)| {
                let doc = line[at + 2..].starts_with(['/', '!']) || line[..at].ends_with('/');
                let column = line[..at].chars().count();
                !doc && !in_a_literal(LineColumn {
                    line: index + 1,
                    column,
                })
            };
            if line.match_indices("//").any(|found| is_a_comment(&found)) {
                found.push(format!("{file}:{}", index + 1));
            }
        }
    }
    found
}

/// Adds the start and the end of each literal in `tokens` to `spans`.
fn literal_spans(tokens: TokenStream, spans: &mut Vec<(LineColumn, LineColumn)>) {
    for token in tokens {
        match token {
            TokenTree::Group(group) => literal_spans(group.stream(), spans),
            TokenTree::Literal(literal) => {
                spans.push((literal.span().start(), literal.span().end()));
            }
            TokenTree::Ident(_) | TokenTree::Punct(_) => {}
        }
    }
}

/// The names that `lib.rs` takes from its modules, such as `pub use self::module::name`.
fn root_names(lib: &syn::File) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    for item in &lib.items {
        match item {
            Item::Use(item) => {
                for path in expand(&item.tree) {
                    if let [first, module, .., name] = path.as_slice()
                        && first == "self"
                    {
                        names.insert(name.clone(), module.clone());
                    }
                }
            }
            Item::Mod(item) => {
                let uses = item.content.iter().flat_map(|(_, items)| items);
                for path in uses.filter_map(|item| match item {
                    Item::Use(item) => Some(expand(&item.tree)),
                    _ => None,
                }) {
                    if let Some([_, module, ..]) = path.first().map(Vec::as_slice) {
                        names.insert(item.ident.to_string(), module.clone());
                    }
                }
            }
            _ => {}
        }
    }
    names
}

/// Each path that a `use` item names, such as `crate::module::Name` in `use crate::module::{Name}`.
fn expand(tree: &UseTree) -> Vec<Vec<String>> {
    fn walk(tree: &UseTree, prefix: &mut Vec<String>, paths: &mut Vec<Vec<String>>) {
        let mut leaf = |name: String| {
            let mut path = prefix.clone();
            path.push(name);
            paths.push(path);
        };
        match tree {
            UseTree::Path(tree) => {
                prefix.push(tree.ident.to_string());
                walk(&tree.tree, prefix, paths);
                prefix.pop();
            }
            UseTree::Name(tree) => leaf(tree.ident.to_string()),
            UseTree::Rename(tree) => leaf(tree.ident.to_string()),
            UseTree::Glob(_) => leaf("*".to_owned()),
            UseTree::Group(group) => {
                for tree in &group.items {
                    walk(tree, prefix, paths);
                }
            }
        }
    }

    let mut paths = Vec::new();
    walk(tree, &mut Vec::new(), &mut paths);
    paths
}

/// Collects each path of a file: in `use` items, in code, and in the tokens of macro calls.
#[derive(Default)]
struct Paths {
    /// How many `mod` blocks deep the visit is.
    depth: usize,
    found: Vec<(Vec<String>, usize)>,
}

impl Paths {
    fn add(&mut self, mut path: Vec<String>, line: usize) {
        if path.first().is_some_and(|first| first == "super") {
            // Inside a `mod` block, `super` is the module itself. At the top, it is the root.
            if self.depth > 0 {
                return;
            }
            path[0] = "crate".to_owned();
        }
        self.found.push((path, line));
    }

    fn add_tokens(&mut self, tokens: TokenStream) {
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        let mut at = 0;
        while let Some(token) = tokens.get(at) {
            at += 1;
            match token {
                TokenTree::Group(group) => self.add_tokens(group.stream()),
                TokenTree::Ident(first) => {
                    let mut path = vec![first.to_string()];
                    while let (Some(TokenTree::Punct(a)), Some(TokenTree::Punct(b))) =
                        (tokens.get(at), tokens.get(at + 1))
                        && a.as_char() == ':'
                        && b.as_char() == ':'
                        && let Some(TokenTree::Ident(next)) = tokens.get(at + 2)
                    {
                        path.push(next.to_string());
                        at += 3;
                    }
                    if path.len() > 1 {
                        self.add(path, first.span().start().line);
                    }
                }
                TokenTree::Punct(_) | TokenTree::Literal(_) => {}
            }
        }
    }
}

impl<'ast> Visit<'ast> for Paths {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        self.depth += 1;
        visit::visit_item_mod(self, item);
        self.depth -= 1;
    }

    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        let line = item.span().start().line;
        for path in expand(&item.tree) {
            self.add(path, line);
        }
    }

    fn visit_path(&mut self, path: &'ast syn::Path) {
        let segments = path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string());
        self.add(segments.collect(), path.span().start().line);
        visit::visit_path(self, path);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        visit::visit_macro(self, mac);
        self.add_tokens(mac.tokens.clone());
    }
}

/// The last segment of `path`, such as `name` of `module::name`.
fn last(path: &syn::Path) -> String {
    path.segments
        .last()
        .map_or_default(|segment| segment.ident.to_string())
}

/// The line of each doc comment on an item that isn't `pub`. A variant, and an item of a trait or
/// of a trait's impl, is as public as its enum or its trait. A `#[macro_export]` macro is public.
#[derive(Default)]
struct PrivateDocs(Vec<usize>);

impl PrivateDocs {
    fn docs(&mut self, attributes: &[syn::Attribute], visibility: &syn::Visibility) {
        if matches!(visibility, syn::Visibility::Public(_)) {
            return;
        }
        let docs = attributes.iter().filter(|attribute| {
            attribute.path().is_ident("doc") && matches!(attribute.style, syn::AttrStyle::Outer)
        });
        self.0.extend(docs.map(|doc| doc.span().start().line));
    }

    fn fields(&mut self, fields: &syn::Fields, visibility: Option<&syn::Visibility>) {
        for field in fields {
            self.docs(&field.attrs, visibility.unwrap_or(&field.vis));
        }
    }
}

/// The calls of `using_connection` in the library, and those whose work isn't an `async` block.
#[derive(Default)]
struct Switches {
    file: String,
    found: usize,
    broken: Vec<String>,
}

impl Visit<'_> for Switches {
    fn visit_expr_call(&mut self, call: &syn::ExprCall) {
        if let syn::Expr::Path(path) = &*call.func
            && last(&path.path) == "using_connection"
        {
            self.found += 1;
            if !matches!(call.args.iter().nth(1), Some(syn::Expr::Async(_))) {
                let line = call.span().start().line;
                self.broken.push(format!("{}:{line}", self.file));
            }
        }
        visit::visit_expr_call(self, call);
    }
}

impl Visit<'_> for PrivateDocs {
    fn visit_item(&mut self, item: &Item) {
        let private = syn::Visibility::Inherited;
        match item {
            Item::Const(item) => self.docs(&item.attrs, &item.vis),
            Item::Fn(item) => self.docs(&item.attrs, &item.vis),
            Item::Mod(item) => self.docs(&item.attrs, &item.vis),
            Item::Static(item) => self.docs(&item.attrs, &item.vis),
            Item::Type(item) => self.docs(&item.attrs, &item.vis),
            Item::Use(item) => self.docs(&item.attrs, &item.vis),
            Item::Macro(item) => {
                let exported = item
                    .attrs
                    .iter()
                    .any(|attribute| attribute.path().is_ident("macro_export"));
                if !exported {
                    self.docs(&item.attrs, &private);
                }
            }
            Item::Struct(item) => {
                self.docs(&item.attrs, &item.vis);
                self.fields(&item.fields, None);
            }
            Item::Enum(item) => {
                self.docs(&item.attrs, &item.vis);
                for variant in &item.variants {
                    self.docs(&variant.attrs, &item.vis);
                    self.fields(&variant.fields, Some(&item.vis));
                }
            }
            Item::Trait(item) => {
                self.docs(&item.attrs, &item.vis);
                for inner in &item.items {
                    let attributes = match inner {
                        syn::TraitItem::Const(inner) => &inner.attrs,
                        syn::TraitItem::Fn(inner) => &inner.attrs,
                        syn::TraitItem::Type(inner) => &inner.attrs,
                        _ => continue,
                    };
                    self.docs(attributes, &item.vis);
                }
            }
            Item::Impl(item) if item.trait_.is_none() => {
                for inner in &item.items {
                    match inner {
                        syn::ImplItem::Const(inner) => self.docs(&inner.attrs, &inner.vis),
                        syn::ImplItem::Fn(inner) => self.docs(&inner.attrs, &inner.vis),
                        syn::ImplItem::Type(inner) => self.docs(&inner.attrs, &inner.vis),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        visit::visit_item(self, item);
    }
}

/// The code of the functions that cargo-mutants skips, which it mutates in other functions, by
/// line and function. cargo-mutants 27.1 skips each function named `new` of an `impl` or a trait,
/// and each `impl Default`: see `visit_impl_item_fn`, `visit_trait_item_fn`, and `visit_item_impl`
/// in its `src/visit.rs`. In other functions it mutates each binary operator, each `!` and `-`,
/// each arm of a `match` with a `_` arm, each match guard, and each field of a struct literal
/// with `..`. Like cargo-mutants, the visit skips tests.
#[derive(Default)]
struct Unmutated {
    /// The type of the `impl`, or the trait, that the visit is in.
    of_type: String,
    /// The visit is in an `impl Default`.
    in_default: bool,
    /// The function that cargo-mutants skips, and that the visit is in.
    within: Option<String>,
    found: BTreeMap<(usize, String), Vec<String>>,
}

impl Unmutated {
    fn function(
        &mut self,
        name: &syn::Ident,
        attributes: &[syn::Attribute],
        visit: impl FnOnce(&mut Self),
    ) {
        if is_a_test(attributes) {
            return;
        }
        let skipped = self.within.is_none() && (name == "new" || self.in_default);
        if skipped {
            self.within = Some(format!("{}::{name}", self.of_type));
        }
        visit(self);
        if skipped {
            self.within = None;
        }
    }

    fn add(&mut self, at: proc_macro2::Span, code: String) {
        if let Some(function) = &self.within {
            let line = (at.start().line, function.clone());
            self.found.entry(line).or_default().push(code);
        }
    }

    fn add_operator(&mut self, operator: &impl Spanned) {
        let span = operator.span();
        let text = span.source_text().unwrap_or_default();
        self.add(span, format!("`{text}`"));
    }
}

/// `#[cfg(test)]`, or an attribute whose path ends in `test`, such as `#[tokio::test]`.
fn is_a_test(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        let cfg_test = attribute.path().is_ident("cfg")
            && attribute
                .parse_args::<syn::Ident>()
                .is_ok_and(|ident| ident == "test");
        cfg_test || last(attribute.path()) == "test"
    })
}

impl Visit<'_> for Unmutated {
    fn visit_item_mod(&mut self, item: &syn::ItemMod) {
        if !is_a_test(&item.attrs) {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_item_impl(&mut self, item: &syn::ItemImpl) {
        if is_a_test(&item.attrs) {
            return;
        }
        let of_type = match &*item.self_ty {
            syn::Type::Path(path) => last(&path.path),
            _ => "_".to_owned(),
        };
        let default = item
            .trait_
            .as_ref()
            .is_some_and(|(path, _)| last(path) == "Default");
        let outer_type = std::mem::replace(&mut self.of_type, of_type);
        let outer_default = std::mem::replace(&mut self.in_default, default);
        visit::visit_item_impl(self, item);
        self.of_type = outer_type;
        self.in_default = outer_default;
    }

    fn visit_item_trait(&mut self, item: &syn::ItemTrait) {
        if is_a_test(&item.attrs) {
            return;
        }
        let outer = std::mem::replace(&mut self.of_type, item.ident.to_string());
        visit::visit_item_trait(self, item);
        self.of_type = outer;
    }

    fn visit_impl_item_fn(&mut self, item: &syn::ImplItemFn) {
        self.function(&item.sig.ident, &item.attrs, |this| {
            visit::visit_impl_item_fn(this, item);
        });
    }

    fn visit_trait_item_fn(&mut self, item: &syn::TraitItemFn) {
        self.function(&item.sig.ident, &item.attrs, |this| {
            visit::visit_trait_item_fn(this, item);
        });
    }

    fn visit_expr_binary(&mut self, expr: &syn::ExprBinary) {
        self.add_operator(&expr.op);
        visit::visit_expr_binary(self, expr);
    }

    fn visit_expr_unary(&mut self, expr: &syn::ExprUnary) {
        if matches!(expr.op, syn::UnOp::Not(_) | syn::UnOp::Neg(_)) {
            self.add_operator(&expr.op);
        }
        visit::visit_expr_unary(self, expr);
    }

    fn visit_expr_match(&mut self, expr: &syn::ExprMatch) {
        let wild = |arm: &syn::Arm| match &arm.pat {
            syn::Pat::Guard(guarded) => matches!(*guarded.pat, syn::Pat::Wild(_)),
            pat => matches!(pat, syn::Pat::Wild(_)),
        };
        let has_wild = expr.arms.iter().any(wild);
        for arm in &expr.arms {
            if let syn::Pat::Guard(guarded) = &arm.pat {
                self.add(guarded.if_token.span, "a match guard".to_owned());
            } else if has_wild && !wild(arm) {
                self.add(arm.pat.span(), "an arm of a `match` with `_`".to_owned());
            }
        }
        visit::visit_expr_match(self, expr);
    }

    fn visit_expr_struct(&mut self, expr: &syn::ExprStruct) {
        if expr.rest.is_some() {
            for field in &expr.fields {
                if let syn::Member::Named(name) = &field.member {
                    self.add(name.span(), format!("the field `{name}` beside `..`"));
                }
            }
        }
        visit::visit_expr_struct(self, expr);
    }
}

/// What `tests/order_model.rs` says of src/.
struct Model {
    /// Each `module::function` or `module::Type::method` of src/ in a doc of the model.
    named: BTreeSet<String>,
    /// Its `AWAITS`: each function, with the calls that it awaits, as `Functions` finds them.
    awaits: BTreeMap<String, Vec<String>>,
    /// Its `OUTSIDE_THE_MODEL`: each function, with why the model has no statement of it.
    outside: BTreeMap<String, String>,
}

impl Model {
    fn read() -> Self {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/order_model.rs");
        let text = fs::read_to_string(path).expect("tests/order_model.rs is readable");
        let docs: Vec<&str> = text
            .lines()
            .filter(|line| line.trim_start().starts_with("//"))
            .collect();
        let named: BTreeSet<String> = docs
            .join("\n")
            .split('`')
            .skip(1)
            .step_by(2)
            .filter(|path| {
                let mut segments = path.split("::");
                let module = segments.next().unwrap_or_default();
                let rest: Vec<_> = segments.collect();
                LAYERS.contains(&module)
                    && (1..=2).contains(&rest.len())
                    && rest.iter().all(|segment| {
                        !segment.is_empty()
                            && segment.chars().all(|c| c == '_' || c.is_alphanumeric())
                    })
            })
            .map(str::to_owned)
            .collect();
        assert!(
            !named.is_empty(),
            "tests/order_model.rs names no function of src/"
        );

        let file = syn::parse_file(&text).expect("tests/order_model.rs parses");
        let awaits = pairs(&file, "AWAITS")
            .into_iter()
            .map(|(name, awaits)| {
                let awaits = array(awaits, "an entry of `AWAITS`")
                    .into_iter()
                    .map(string);
                (name, awaits.collect())
            })
            .collect();
        let outside = pairs(&file, "OUTSIDE_THE_MODEL")
            .into_iter()
            .map(|(name, why)| (name, string(why)))
            .collect();

        Self {
            named,
            awaits,
            outside,
        }
    }
}

/// The entries of `const name: &[(&str, ..)]` in `file`, each with its string first.
fn pairs<'a>(file: &'a syn::File, name: &str) -> Vec<(String, &'a syn::Expr)> {
    let list = file
        .items
        .iter()
        .find_map(|item| match item {
            Item::Const(item) if item.ident == name => Some(&*item.expr),
            _ => None,
        })
        .unwrap_or_else(|| panic!("tests/order_model.rs has `const {name}`"));
    array(list, &format!("`{name}`"))
        .iter()
        .map(|entry| match entry {
            syn::Expr::Tuple(tuple) if tuple.elems.len() == 2 => {
                (string(&tuple.elems[0]), &tuple.elems[1])
            }
            _ => panic!("an entry of `{name}` is a pair"),
        })
        .collect()
}

/// The elements of `&[...]`. `what` names `expr` in the panic when it is something else.
fn array<'a>(expr: &'a syn::Expr, what: &str) -> Vec<&'a syn::Expr> {
    if let syn::Expr::Reference(reference) = expr
        && let syn::Expr::Array(array) = &*reference.expr
    {
        return array.elems.iter().collect();
    }
    panic!("{what} is `&[...]`");
}

/// The text of a string literal of `tests/order_model.rs`.
fn string(expr: &syn::Expr) -> String {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) => text.value(),
        _ => panic!(
            "tests/order_model.rs:{} has no string where tests/architecture.rs reads one",
            expr.span().start().line
        ),
    }
}

/// A function of src/.
struct Function {
    /// The calls that it awaits, as `Functions` finds them.
    awaits: Vec<String>,
    /// Each `async fn` of src/ that it calls by its path, as `module::function`. A method call
    /// isn't there: the syntax doesn't say its type.
    calls: BTreeSet<String>,
}

/// Each function of src/, as `module::function` or `module::Type::method`.
fn functions() -> BTreeMap<String, Function> {
    let mut found = Vec::new();
    let mut root = BTreeMap::new();
    let mut imported = BTreeMap::new();
    for (module, text) in files() {
        let file = syn::parse_file(&text).expect("a file of src/ parses");
        if module == "lib" {
            root = root_names(&file);
        }
        let mut functions = Functions::default();
        functions.visit_file(&file);
        imported.insert(module.clone(), file);
        found.extend(
            functions
                .found
                .into_iter()
                .map(|(name, function)| (module.clone(), name, function)),
        );
    }
    let imports: BTreeMap<String, BTreeMap<String, String>> = imported
        .iter()
        .map(|(module, file)| (module.clone(), imports(file, &root)))
        .collect();
    let asynchronous: BTreeSet<String> = found
        .iter()
        .filter(|(.., function)| function.is_async)
        .map(|(module, name, _)| format!("{module}::{name}"))
        .collect();

    found
        .into_iter()
        .map(|(module, name, function)| {
            let calls = function
                .paths
                .iter()
                .map(|path| resolve(path, &module, &imports[&module], &root))
                .filter(|call| asynchronous.contains(call))
                .collect();
            let function = Function {
                awaits: function.awaits,
                calls,
            };
            (format!("{module}::{name}"), function)
        })
        .collect()
}

/// The names that a file takes from the crate with `use crate::...`, each as
/// `module::function`, such as `order::add` for `add`.
fn imports(file: &syn::File, root: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let paths = file.items.iter().flat_map(|item| match item {
        Item::Use(item) => expand(&item.tree),
        _ => Vec::new(),
    });
    paths
        .filter_map(|path| match path.as_slice() {
            [first, ..] if first != "crate" => None,
            [_, name] => root
                .get(name)
                .map(|module| (name.clone(), format!("{module}::{name}"))),
            [_, rest @ .., name] => Some((name.clone(), format!("{}::{name}", rest.join("::")))),
            _ => None,
        })
        .collect()
}

/// The function of src/ that `path` names in `module`, as `module::function`.
fn resolve(
    path: &[String],
    module: &str,
    imports: &BTreeMap<String, String>,
    root: &BTreeMap<String, String>,
) -> String {
    match path {
        [first, name] if first == "crate" => root
            .get(name)
            .map_or_else(String::new, |module| format!("{module}::{name}")),
        [first, rest @ ..] if first == "crate" => rest.join("::"),
        [first, _, ..] if LAYERS.contains(&first.as_str()) => path.join("::"),
        [name] => imports
            .get(name)
            .cloned()
            .unwrap_or_else(|| format!("{module}::{name}")),
        _ => format!("{module}::{}", path.join("::")),
    }
}

/// The functions of a file, outside its tests, as `function` or `Type::method`. Each has the
/// calls that it awaits, in the order of the code: `has_work` for `has_work(tenant).await`,
/// `insert` for `db::table(..).insert(rows).await`, and `transaction(round)` for
/// `db::transaction(async |_| round(..).await).await`.
#[derive(Default)]
struct Functions {
    found: BTreeMap<String, Found>,
    /// The function that the visit is in, innermost last.
    within: Vec<String>,
    /// The type of the `impl` that the visit is in.
    of_type: Option<String>,
}

/// What `Functions` finds in one function.
#[derive(Default)]
struct Found {
    is_async: bool,
    awaits: Vec<String>,
    /// The path of each call, such as `["order", "add"]`. `Self` is the type of the `impl`.
    paths: Vec<Vec<String>>,
}

impl Functions {
    fn enter(&mut self, name: String, is_async: bool) {
        self.found.entry(name.clone()).or_default().is_async = is_async;
        self.within.push(name);
    }
}

/// The name of the call that `expr` awaits.
fn awaited(expr: &syn::Expr) -> String {
    match expr {
        syn::Expr::MethodCall(call) => call.method.to_string(),
        syn::Expr::Call(call) => {
            let name = match &*call.func {
                syn::Expr::Path(path) => last(&path.path),
                _ => "call".to_owned(),
            };
            let inner = call.args.iter().find_map(|argument| match argument {
                syn::Expr::Closure(closure) => first_await(&closure.body),
                _ => None,
            });
            match inner {
                Some(inner) => format!("{name}({inner})"),
                None => name,
            }
        }
        syn::Expr::Paren(paren) => awaited(&paren.expr),
        syn::Expr::Path(path) => last(&path.path),
        _ => "async".to_owned(),
    }
}

/// The name of the first call that `expr` awaits.
fn first_await(expr: &syn::Expr) -> Option<String> {
    #[derive(Default)]
    struct First(Option<String>);

    impl Visit<'_> for First {
        fn visit_expr_await(&mut self, expr: &syn::ExprAwait) {
            if self.0.is_none() {
                self.0 = Some(awaited(&expr.base));
            }
        }
    }

    let mut first = First::default();
    first.visit_expr(expr);
    first.0
}

impl Visit<'_> for Functions {
    fn visit_item_mod(&mut self, item: &syn::ItemMod) {
        if item.ident != "tests" {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_item_impl(&mut self, item: &syn::ItemImpl) {
        let of_type = match &*item.self_ty {
            syn::Type::Path(path) => path.path.segments.last().map(|last| last.ident.to_string()),
            _ => None,
        };
        let outer = std::mem::replace(&mut self.of_type, of_type);
        visit::visit_item_impl(self, item);
        self.of_type = outer;
    }

    fn visit_item_fn(&mut self, item: &syn::ItemFn) {
        self.enter(item.sig.ident.to_string(), item.sig.asyncness.is_some());
        visit::visit_item_fn(self, item);
        self.within.pop();
    }

    fn visit_impl_item_fn(&mut self, item: &syn::ImplItemFn) {
        let name = item.sig.ident.to_string();
        let name = match &self.of_type {
            Some(of_type) => format!("{of_type}::{name}"),
            None => name,
        };
        self.enter(name, item.sig.asyncness.is_some());
        visit::visit_impl_item_fn(self, item);
        self.within.pop();
    }

    fn visit_expr_await(&mut self, expr: &syn::ExprAwait) {
        if let Some(function) = self.within.last() {
            let call = awaited(&expr.base);
            let found = self.found.entry(function.clone()).or_default();
            found.awaits.push(call);
        }
        visit::visit_expr_await(self, expr);
    }

    fn visit_expr_call(&mut self, call: &syn::ExprCall) {
        if let (syn::Expr::Path(callee), Some(function)) = (&*call.func, self.within.last()) {
            let mut path: Vec<String> = callee
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect();
            if let (Some(first), Some(of_type)) = (path.first_mut(), &self.of_type)
                && first == "Self"
            {
                first.clone_from(of_type);
            }
            let found = self.found.entry(function.clone()).or_default();
            found.paths.push(path);
        }
        visit::visit_expr_call(self, call);
    }
}
