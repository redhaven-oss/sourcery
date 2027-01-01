//! Rules for the shape of `src/`, read from its syntax. Each failure says how to fix it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use syn::Item;
use syn::spanned::Spanned;
use syn::visit::{self, Visit};

#[path = "architecture/model.rs"]
mod model;
#[path = "architecture/shape.rs"]
mod shape;

use model::{Model, array, string};
use shape::{Library, Paths, Surface, last};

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
const SURFACES: [Surface; 11] = [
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

/// The library of `redhaven-sourcery`.
fn library() -> Library {
    Library {
        folder: "src".to_owned(),
        layers: &LAYERS,
        surfaces: SURFACES.to_vec(),
    }
}

/// The library of the crate, and the crates of `crates/`, whose owners `SURFACES` names.
fn libraries() -> Vec<Library> {
    let crates = crates().into_iter().map(|krate| Library {
        folder: format!("crates/{}/src", krate.folder),
        layers: &[],
        surfaces: Vec::new(),
    });
    std::iter::once(library()).chain(crates).collect()
}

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
    let broken = shape::layers(&libraries());
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn only_its_owners_use_each_framework_surface() {
    let broken = shape::surfaces(&libraries());
    assert!(broken.is_empty(), "\n{broken}\n");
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
    let broken = shape::hidden(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn the_library_has_no_comments() {
    let broken = shape::comments(&libraries());
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn private_items_have_no_docs() {
    let broken = shape::private_docs(&libraries());
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn each_switch_of_connection_runs_an_async_block() {
    let mut switches = Switches::default();
    for (file, text) in shape::files(&libraries()) {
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
    let broken = shape::unmutated(&libraries());
    assert!(broken.is_empty(), "\n{broken}\n");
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
    let mut texts = library().files();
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
    let broken = Model::read("tests/order_model.rs", &library()).names();
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn the_order_model_has_the_awaits_of_src() {
    let broken = Model::read("tests/order_model.rs", &library()).awaits();
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn each_async_call_of_the_order_model_is_in_it_or_outside_it() {
    let broken = Model::read("tests/order_model.rs", &library()).calls();
    assert!(broken.is_empty(), "\n{broken}\n");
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
        let statement = string(statement, "tests/order_model.rs");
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
            let proof = string(proof, "tests/order_model.rs");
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
