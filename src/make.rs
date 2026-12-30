#![expect(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    reason = "the framework takes the handler of a command as an `async fn` alone"
)]

use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};

use laravel::ErrorContext;
use laravel::console::{Console, clap};
use laravel::str::Str;
use laravel::time::ToSpan;

use crate::projector::projectors;

const LIBRARY: &str = "src/lib.rs";
const MIGRATIONS: &str = "database/migrations";
const EACH_MIGRATION: [(&str, &str); 5] = [
    ("create_tables", "create_sourcery_tables"),
    ("add_event_details", "add_sourcery_event_details"),
    (
        "add_reactions_and_snapshots",
        "add_sourcery_reactions_and_snapshots",
    ),
    ("add_personal_values", "add_sourcery_personal_values"),
    ("add_sync_projectors", "add_sourcery_sync_projectors"),
];
const RUSTFMT_WIDTH: usize = 100;
const KEYWORDS: [&str; 51] = [
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "static", "struct", "super", "trait", "true", "try", "type", "typeof",
    "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];
const NAMES_IN_THE_FILE_OF_AN_AGGREGATE: [&str; 6] = [
    "Aggregate",
    "Deserialize",
    "Event",
    "EventSet",
    "Serialize",
    "Vec",
];

#[derive(clap::Parser)]
#[command(
    name = "make:aggregate",
    about = "Creates an aggregate with an event, a command, and a test"
)]
pub(crate) struct MakeAggregate {
    #[arg(help = "The name of the aggregate, such as `Order`")]
    name: String,
}

#[laravel::console::command]
impl MakeAggregate {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let name = Name::of(&self.name)?;
        if NAMES_IN_THE_FILE_OF_AN_AGGREGATE.contains(&name.pascal.as_str()) {
            return Err(laravel::Error::msg(format!(
                "the file of an aggregate uses the name `{}` already; give the aggregate another \
                 name",
                name.pascal
            )));
        }
        create(console, "aggregate", &name, &aggregate(&name))
    }
}

#[derive(clap::Parser)]
#[command(
    name = "make:projector",
    about = "Creates a projector for the events of an aggregate"
)]
pub(crate) struct MakeProjector {
    #[arg(help = "The name of the projector, such as `OrderSummary`")]
    name: String,
    #[arg(help = "The aggregate whose events it takes, such as `Order`")]
    aggregate: String,
}

#[laravel::console::command]
impl MakeProjector {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        make_handler(
            console,
            "projector",
            "Runs in the background. With `sync` after the name, it runs inside the save.",
            &self.name,
            &self.aggregate,
        )
    }
}

#[derive(clap::Parser)]
#[command(
    name = "make:reactor",
    about = "Creates a reactor to the events of an aggregate"
)]
pub(crate) struct MakeReactor {
    #[arg(help = "The name of the reactor, such as `OrderMail`")]
    name: String,
    #[arg(help = "The aggregate whose events it takes, such as `Order`")]
    aggregate: String,
}

#[laravel::console::command]
impl MakeReactor {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        make_handler(
            console,
            "reactor",
            "Runs in a job on the queue. A replay never runs it.",
            &self.name,
            &self.aggregate,
        )
    }
}

#[derive(clap::Parser)]
#[command(
    name = "sourcery:install",
    about = "Creates each migration of Sourcery that the application lacks"
)]
pub(crate) struct Install {}

#[laravel::console::command]
impl Install {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let base = folder_of_the_code("sourcery:install")?;
        let mut code = String::new();
        read_each(&base.join(MIGRATIONS), &mut code)
            .with_context(|| format!("failed to read `{MIGRATIONS}`"))?;
        let mut at = laravel::now();
        let mut has_each = true;
        for (migration, name) in EACH_MIGRATION {
            if code.contains(&format!("{migration}!(")) {
                continue;
            }
            has_each = false;
            let path = format!("{MIGRATIONS}/{}_{name}.rs", at.strftime("%Y_%m_%d_%H%M%S"));
            write_new(
                &base.join(&path),
                &format!("redhaven_sourcery::{migration}!();\n"),
            )
            .with_context(|| format!("failed to write `{path}`"))?;
            console.success(format!("Created the migration at `{path}`."));
            at = at.checked_add(1.second())?;
        }
        console.info(if has_each {
            "The application has each migration of Sourcery already."
        } else {
            "Run `laravel migrate` next."
        });
        Ok(())
    }
}

fn read_each(folder: &Path, code: &mut String) -> io::Result<()> {
    let entries = match fs::read_dir(folder) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let path = entry?.path();
        if path.is_dir() {
            read_each(&path, code)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            for line in fs::read_to_string(&path)?.lines() {
                code.extend(line.split("//").next());
            }
        }
    }
    Ok(())
}

fn folder_of_the_code(command: &str) -> laravel::Result<PathBuf> {
    let base = laravel::config().app.base_path.clone();
    if !base.join(LIBRARY).exists() {
        return Err(laravel::Error::msg(format!(
            "there is no `{LIBRARY}` in `{}`; run `{command}` where the code of the application is",
            base.display()
        )));
    }
    Ok(base)
}

fn write_new(file: &Path, code: &str) -> io::Result<()> {
    if let Some(folder) = file.parent() {
        fs::create_dir_all(folder)?;
    }
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(file)?
        .write_all(code.as_bytes())
}

struct Name {
    snake: String,
    pascal: String,
    kebab: String,
}

impl Name {
    fn of(given: &str) -> laravel::Result<Self> {
        let pascal = given.studly();
        let snake = pascal.snake();
        let plain = given.starts_with(|first: char| first.is_ascii_alphabetic())
            && given.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !plain || KEYWORDS.contains(&snake.as_str()) {
            return Err(laravel::Error::msg(format!(
                "`{given}` can't name a file and a type of Rust; use a letter, then letters, \
                 digits and underscores, as in `OrderSummary`, and no keyword of Rust"
            )));
        }
        Ok(Self {
            kebab: pascal.kebab(),
            snake,
            pascal,
        })
    }
}

fn make_handler(
    console: &mut Console,
    kind: &str,
    doc: &str,
    name: &str,
    aggregate: &str,
) -> laravel::Result<()> {
    let name = Name::of(name)?;
    let aggregate = Name::of(aggregate)?;
    if let Some(taken) = projectors()?
        .into_iter()
        .find(|projector| projector.name() == name.kebab)
    {
        return Err(laravel::Error::msg(format!(
            "the stored name `{}` is taken at {}; give the {kind} another name",
            name.kebab,
            taken.at()
        )));
    }
    create(console, kind, &name, &handler(kind, doc, &name, &aggregate))
}

fn create(console: &mut Console, kind: &str, name: &Name, code: &str) -> laravel::Result<()> {
    let base = folder_of_the_code(&format!("make:{kind}"))?;
    let folder = format!("{kind}s");
    let path = format!("src/{folder}/{}.rs", name.snake);
    if base.join(&path).exists() {
        return Err(laravel::Error::msg(format!(
            "`{path}` exists already; give the {kind} another name, or delete the file"
        )));
    }
    let beside = format!("src/{folder}.rs");
    let modules = if base.join(&beside).exists() {
        beside
    } else {
        format!("src/{folder}/mod.rs")
    };
    let mut missing = Vec::new();
    for (file, module) in [(modules, &name.snake), (LIBRARY.to_owned(), &folder)] {
        let text = match fs::read_to_string(base.join(&file)) {
            Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
            read => read.with_context(|| format!("failed to read `{file}`"))?,
        };
        if !declares(&text, module) {
            missing.push((file, module, line_after(&text, module)));
        }
    }

    write_new(&base.join(&path), code).with_context(|| format!("failed to write `{path}`"))?;
    console.success(format!("Created the {kind} at `{path}`."));
    for (file, module, line) in missing {
        let append = || {
            OpenOptions::new()
                .append(true)
                .create(true)
                .open(base.join(&file))?
                .write_all(line.as_bytes())
        };
        append().with_context(|| format!("failed to add `pub mod {module};` to `{file}`"))?;
        console.success(format!("Added `pub mod {module};` to `{file}`."));
    }
    Ok(())
}

fn declares(text: &str, module: &str) -> bool {
    let declaration = format!("mod {module};");
    text.lines()
        .filter_map(|line| line.split("//").next())
        .any(|code| code.trim().ends_with(&declaration))
}

fn line_after(text: &str, module: &str) -> String {
    let end_of_the_last_line = if text.is_empty() || text.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    format!("{end_of_the_last_line}pub mod {module};\n")
}

fn aggregate(name: &Name) -> String {
    let Name {
        snake,
        pascal,
        kebab,
    } = name;
    let words = snake.replace('_', " ");
    format!(
        r#"use redhaven_sourcery::{{Aggregate, Event, EventSet}};
use serde::{{Deserialize, Serialize}};

#[derive(Debug, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "{kebab}.created")]
pub struct {pascal}Created {{}}

#[derive(Debug, PartialEq, EventSet)]
pub enum {pascal}Event {{
    Created({pascal}Created),
}}

#[derive(Default)]
pub struct {pascal} {{
    created: bool,
}}

impl Aggregate for {pascal} {{
    const NAME: &'static str = "{kebab}";
    type Event = {pascal}Event;

    fn apply(&mut self, event: &{pascal}Event) {{
        match event {{
            {pascal}Event::Created(_) => self.created = true,
        }}
    }}
}}

impl {pascal} {{
    pub fn create(&self) -> laravel::Result<Vec<{pascal}Event>> {{
        if self.created {{
            return Err(laravel::Error::msg("the {words} exists already"));
        }}
        Ok(vec![{pascal}Created {{}}.into()])
    }}
}}

#[cfg(test)]
mod tests {{
    use redhaven_sourcery::testing::given;

    use super::*;

    #[test]
    fn a_new_{snake}_is_created() {{
        given::<{pascal}>([])
            .when({pascal}::create)
            .then([{pascal}Created {{}}.into()]);
    }}
}}
"#
    )
}

fn handler(kind: &str, doc: &str, name: &Name, aggregate: &Name) -> String {
    let Name { snake, kebab, .. } = name;
    let Name {
        snake: module,
        pascal,
        ..
    } = aggregate;
    let mut signature = format!(
        "pub async fn {snake}(event: {pascal}Event, recorded: &Recorded) -> laravel::Result<()> {{"
    );
    if signature.len() > RUSTFMT_WIDTH {
        signature = format!(
            "pub async fn {snake}(\n    event: {pascal}Event,\n    recorded: &Recorded,\n\
             ) -> laravel::Result<()> {{"
        );
    }
    format!(
        r#"use redhaven_sourcery::{{EventSet, Recorded, {kind}}};

use crate::aggregates::{module}::{pascal}Event;

/// {doc}
#[{kind}(name = "{kebab}")]
{signature}
    todo!("handle {{}} of {{}}", event.name(), recorded.stream_id)
}}
"#
    )
}
