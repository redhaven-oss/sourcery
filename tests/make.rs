//! `make:aggregate`, `make:projector`, `make:reactor` and `sourcery:install`, on a folder of its own for each test. The
//! program has no projector and no reactor. `tests/generated.rs` compiles what the commands write.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use laravel::testing::MakesConsoleRequests;
use laravel::testing::prelude::*;

const AGGREGATE: &str = include_str!("generated/aggregates/order.rs");
const PROJECTOR: &str = include_str!("generated/projectors/order_summary.rs");
const REACTOR: &str = include_str!("generated/reactors/order_mail.rs");

/// An application in a new folder, which goes with the value.
struct Folder {
    path: PathBuf,
    app: Application,
}

impl Folder {
    /// The folder with the files `files`, each a path and its text.
    fn with(files: &[(&str, &str)]) -> Self {
        let path = std::env::temp_dir().join(format!("sourcery-make-{}", laravel::str::uuid7()));
        fs::create_dir_all(&path).unwrap();
        for (file, text) in files {
            let file = path.join(file);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, text).unwrap();
        }
        let base = path.clone();
        let app = common::configure()
            .with_config(move |config, _| config.app.base_path.clone_from(&base))
            .create();
        Self { path, app }
    }

    /// Each file under the folder, by its path, with its text.
    fn files(&self) -> BTreeMap<String, String> {
        let mut files = BTreeMap::new();
        read(&self.path, &self.path, &mut files);
        files
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}

fn read(root: &Path, folder: &Path, files: &mut BTreeMap<String, String>) {
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            read(root, &path, files);
        } else {
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            files.insert(name.to_owned(), fs::read_to_string(&path).unwrap());
        }
    }
}

fn texts(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(file, text)| ((*file).to_owned(), (*text).to_owned()))
        .collect()
}

#[laravel::test]
async fn the_commands_write_the_files_that_compile_and_declare_their_modules() {
    for [aggregate, projector, reactor] in [
        ["Order", "OrderSummary", "OrderMail"],
        ["order", "order_summary", "order_mail"],
    ] {
        let folder = Folder::with(&[("src/lib.rs", "")]);

        for (command, output) in [
            (
                format!("make:aggregate {aggregate}"),
                "Created the aggregate at `src/aggregates/order.rs`.\n\
                 Added `pub mod order;` to `src/aggregates/mod.rs`.\n\
                 Added `pub mod aggregates;` to `src/lib.rs`.\n",
            ),
            (
                format!("make:projector {projector} {aggregate}"),
                "Created the projector at `src/projectors/order_summary.rs`.\n\
                 Added `pub mod order_summary;` to `src/projectors/mod.rs`.\n\
                 Added `pub mod projectors;` to `src/lib.rs`.\n",
            ),
            (
                format!("make:reactor {reactor} {aggregate}"),
                "Created the reactor at `src/reactors/order_mail.rs`.\n\
                 Added `pub mod order_mail;` to `src/reactors/mod.rs`.\n\
                 Added `pub mod reactors;` to `src/lib.rs`.\n",
            ),
        ] {
            let result = folder.app.command(&command).await;
            result.assert_successful();
            assert_eq!(result.error_output(), output);
        }

        assert_eq!(
            folder.files(),
            texts(&[
                ("src/aggregates/mod.rs", "pub mod order;\n"),
                ("src/aggregates/order.rs", AGGREGATE),
                (
                    "src/lib.rs",
                    "pub mod aggregates;\npub mod projectors;\npub mod reactors;\n"
                ),
                ("src/projectors/mod.rs", "pub mod order_summary;\n"),
                ("src/projectors/order_summary.rs", PROJECTOR),
                ("src/reactors/mod.rs", "pub mod order_mail;\n"),
                ("src/reactors/order_mail.rs", REACTOR),
            ])
        );
    }
}

#[laravel::test]
async fn a_name_of_two_words_is_snake_pascal_or_kebab_case_where_rust_and_the_store_need_it() {
    let folder = Folder::with(&[("src/lib.rs", "")]);

    for command in [
        "make:aggregate purchase_order",
        "make:projector PurchaseTotal PurchaseOrder",
        "make:projector PurchaseTotals PurchaseOrder",
    ] {
        folder.app.command(command).await.assert_successful();
    }

    let files = folder.files();
    let aggregate = &files["src/aggregates/purchase_order.rs"];
    for part in [
        "#[event(name = \"purchase-order.created\")]\npub struct PurchaseOrderCreated {}",
        "const NAME: &'static str = \"purchase-order\";",
        "\"the purchase order exists already\"",
        "fn a_new_purchase_order_is_created()",
    ] {
        assert!(aggregate.contains(part), "{part} isn't in:\n{aggregate}");
    }
    let head = |attribute: &str, signature: &str| {
        format!(
            "use redhaven_sourcery::{{EventSet, Recorded, projector}};\n\n\
             use crate::aggregates::purchase_order::PurchaseOrderEvent;\n\n\
             /// Runs in the background. With `sync` after the name, it runs inside the save.\n\
             {attribute}\n{signature}\n"
        )
    };
    let of_100_columns = "pub async fn purchase_total(event: PurchaseOrderEvent, recorded: \
                          &Recorded) -> laravel::Result<()> {";
    assert_eq!(of_100_columns.len(), 100);
    for (file, start) in [
        (
            "src/projectors/purchase_total.rs",
            head("#[projector(name = \"purchase-total\")]", of_100_columns),
        ),
        (
            "src/projectors/purchase_totals.rs",
            head(
                "#[projector(name = \"purchase-totals\")]",
                "pub async fn purchase_totals(\n    event: PurchaseOrderEvent,\n    recorded: \
                 &Recorded,\n) -> laravel::Result<()> {",
            ),
        ),
    ] {
        let projector = &files[file];
        assert!(projector.starts_with(&start), "{file}:\n{projector}");
    }
}

#[laravel::test]
async fn a_module_that_a_file_declares_already_stays_as_it_is() {
    for (library, modules) in [
        ("mod aggregates;\n", "mod order;\n"),
        ("pub mod aggregates;\n", "pub mod order; // The orders.\n"),
        ("pub(crate) mod aggregates;", "    pub(crate) mod order;"),
    ] {
        let folder = Folder::with(&[("src/lib.rs", library), ("src/aggregates/mod.rs", modules)]);

        let result = folder.app.command("make:aggregate Order").await;

        result.assert_successful();
        assert_eq!(
            result.error_output(),
            "Created the aggregate at `src/aggregates/order.rs`.\n"
        );
        assert_eq!(
            folder.files(),
            texts(&[
                ("src/aggregates/mod.rs", modules),
                ("src/aggregates/order.rs", AGGREGATE),
                ("src/lib.rs", library),
            ])
        );
    }
}

#[laravel::test]
async fn a_missing_module_goes_on_a_line_of_its_own_at_the_end() {
    let library = "// pub mod aggregates;\npub mod my_aggregates;\nfn last() {}";
    let modules = "pub mod sales_order;\npub mod order_line;\n";
    let folder = Folder::with(&[("src/lib.rs", library), ("src/aggregates.rs", modules)]);

    let result = folder.app.command("make:aggregate Order").await;

    result.assert_successful();
    assert_eq!(
        folder.files(),
        texts(&[
            ("src/aggregates.rs", &format!("{modules}pub mod order;\n")),
            ("src/aggregates/order.rs", AGGREGATE),
            ("src/lib.rs", &format!("{library}\npub mod aggregates;\n")),
        ])
    );
}

#[laravel::test]
async fn a_refusal_changes_no_file_and_names_the_fix() {
    let library = ("src/lib.rs", "");
    let taken = [library, ("src/aggregates/order.rs", "mine")];
    let not_a_name = "can't name a file and a type of Rust; use a letter, then letters, digits \
                      and underscores, as in `OrderSummary`, and no keyword of Rust";
    let none: &[(&str, &str)] = &[];
    for (files, command, message) in [
        (
            &taken[..],
            "make:aggregate Order",
            "`src/aggregates/order.rs` exists already; give the aggregate another name, or delete \
             the file",
        ),
        (none, "make:aggregate Order", "there is no `src/lib.rs` in"),
        (
            none,
            "make:reactor OrderMail Order",
            "run `make:reactor` where the code of the application is",
        ),
        (&[library], "make:aggregate 'Order!'", not_a_name),
        (&[library], "make:aggregate 1Order", not_a_name),
        (&[library], "make:aggregate _order", not_a_name),
        (&[library], "make:aggregate ../Order", not_a_name),
        (&[library], "make:aggregate Commandé", not_a_name),
        (&[library], "make:aggregate ''", not_a_name),
        (&[library], "make:aggregate Type", not_a_name),
        (&[library], "make:projector Self Order", not_a_name),
        (&[library], "make:reactor OrderMail Order-Line", not_a_name),
        (
            &[library],
            "make:aggregate event",
            "the file of an aggregate uses the name `Event` already; give the aggregate another \
             name",
        ),
        (&[library], "make:projector OrderSummary", "<AGGREGATE>"),
    ] {
        let folder = Folder::with(files);

        let result = folder.app.command(command).await;

        result.assert_failed();
        result.assert_error_output_contains(message);
        assert_eq!(folder.files(), texts(files), "{command}");
    }
}

#[laravel::test]
async fn a_file_that_the_command_cannot_read_stops_it_before_it_writes() {
    let folder = Folder::with(&[("src/lib.rs", "")]);
    fs::create_dir_all(folder.path.join("src/aggregates/mod.rs")).unwrap();

    let result = folder.app.command("make:aggregate Order").await;

    result.assert_failed();
    result.assert_error_output_contains("failed to read `src/aggregates/mod.rs`");
    assert_eq!(folder.files(), texts(&[("src/lib.rs", "")]));
}

#[laravel::test]
async fn sourcery_install_writes_each_migration_that_the_application_lacks_in_their_order() {
    let library = ("src/lib.rs", "");
    let each = [
        ("235958_create_sourcery_tables", "create_tables"),
        ("235959_add_sourcery_event_details", "add_event_details"),
        (
            "000000_add_sourcery_reactions_and_snapshots",
            "add_reactions_and_snapshots",
        ),
        ("000001_add_sourcery_personal_values", "add_personal_values"),
        ("000002_add_sourcery_sync_projectors", "add_sync_projectors"),
    ]
    .map(|(name, migration)| {
        let day = if name.starts_with("23") {
            "2026_12_31"
        } else {
            "2027_01_01"
        };
        (
            format!("database/migrations/{day}_{name}.rs"),
            format!("redhaven_sourcery::{migration}!();\n"),
        )
    });
    let folder = Folder::with(&[library]);
    let midnight = "2026-12-31T23:59:58Z";
    folder
        .app
        .travel_to(midnight.parse::<laravel::time::Timestamp>().unwrap());

    let result = folder.app.command("sourcery:install").await;

    result.assert_successful();
    let mut output = each
        .clone()
        .map(|(path, _)| format!("Created the migration at `{path}`."))
        .to_vec();
    output.push("Run `laravel migrate` next.\n".to_owned());
    assert_eq!(result.error_output(), output.join("\n"));
    let mut files = texts(&[library]);
    files.extend(each.clone());
    assert_eq!(folder.files(), files);

    let again = folder.app.command("sourcery:install").await;
    again.assert_successful();
    assert_eq!(
        again.error_output(),
        "The application has each migration of Sourcery already.\n"
    );
    assert_eq!(folder.files(), files);
}

#[laravel::test]
async fn sourcery_install_finds_a_migration_under_any_name_in_any_folder_and_in_code_alone() {
    let folder = Folder::with(&[
        ("src/lib.rs", ""),
        (
            "database/migrations/tenant/2026_01_01_000000_events.rs",
            "use redhaven_sourcery::create_tables;\ncreate_tables!();",
        ),
        (
            "database/migrations/2026_01_01_000001_more.rs",
            "redhaven_sourcery::add_event_details!();\n// add_sync_projectors!();\n",
        ),
        ("database/migrations/notes.txt", "add_personal_values!();"),
    ]);

    let result = folder.app.command("sourcery:install").await;

    result.assert_successful();
    let output = result.error_output();
    assert_eq!(
        output.matches("Created the migration").count(),
        3,
        "{output}"
    );
    for name in [
        "add_sourcery_reactions_and_snapshots.rs",
        "add_sourcery_personal_values.rs",
        "add_sourcery_sync_projectors.rs",
    ] {
        assert!(output.contains(name), "{name} isn't in:\n{output}");
    }
}

#[laravel::test]
async fn sourcery_install_stops_at_a_file_that_it_cannot_read_and_where_no_code_is() {
    let folder = Folder::with(&[("src/lib.rs", ""), ("database/migrations", "a file")]);
    let result = folder.app.command("sourcery:install").await;
    result.assert_failed();
    result.assert_error_output_contains("failed to read `database/migrations`");

    let folder = Folder::with(&[]);
    let result = folder.app.command("sourcery:install").await;
    result.assert_failed();
    result.assert_error_output_contains("run `sourcery:install` where the code of the application");
    assert_eq!(folder.files(), texts(&[]));
}

#[laravel::test(app = common::create)]
async fn the_list_of_a_program_without_projectors_says_so(app: Application) {
    app.command("sourcery:list")
        .await
        .assert_error_output_contains("No projectors or reactors found.");
    assert_eq!(app.command("sourcery:list --json").await.output(), "[]\n");
}
