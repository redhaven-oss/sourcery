//! Each Rust example of a README of this repository is code of this crate, so it compiles. Each
//! README names the version of the framework that the examples compile with.

use std::fs;
use std::path::{Path, PathBuf};

use proc_macro2::{Delimiter, TokenStream, TokenTree};

#[test]
fn each_rust_example_of_a_readme_is_compiled() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = here.parent().expect("the crate is in the repository");
    let compiled: Vec<_> = files(here, &|path| path.extension().is_some_and(|it| it == "rs"))
        .iter()
        .map(|path| tokens(read(path).parse().expect("a file of this crate lexes")))
        .collect();
    let readmes = files(root, &|path| path.ends_with("README.md"));

    let broken: Vec<_> = readmes
        .iter()
        .flat_map(|path| {
            let name = path.strip_prefix(root).expect("a file of the repository");
            broken(&read(path), &compiled)
                .into_iter()
                .map(move |(line, problem)| format!("{}:{line} {problem}", name.display()))
        })
        .collect();

    assert!(!compiled.is_empty() && !readmes.is_empty());
    assert!(broken.is_empty(), "\n{}\n", broken.join("\n"));
}

#[test]
fn an_example_that_differs_from_the_code_is_found() {
    let code = "use a::run;\nfn main() { let a = run(1); // one\n }";
    let compiled = [tokens(code.parse().unwrap())];
    let broken = |readme: &str| broken(readme, &compiled);

    assert_eq!(broken("```rust\nlet a =\n    run(1); // 1\n```\n"), []);
    assert_eq!(broken("```rust\nuse a::run;\n\nrun(1)\n```\n"), []);
    assert_eq!(broken("```rust\nrun(\n    1,\n)\n```\n"), []);
    assert_eq!(broken("```sh\nrun 1\n```\n"), []);
    let differs = broken("Text.\n\n```rust,ignore\nlet a =\n    run(2);\n```\n");
    assert_eq!(differs.len(), 1);
    assert_eq!(differs[0].0, 5);
    assert!(differs[0].1.contains("`2`"), "{}", differs[0].1);
    assert_eq!(broken("```rust\nlet a = (\n```\n")[0].0, 1);
    assert_eq!(broken("```\nlet a = 1;\n```\n")[0].0, 1);
}

#[test]
fn each_readme_names_the_framework_that_its_examples_compile_with() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = here.parent().expect("the crate is in the repository");
    let lock = read(&root.join("Cargo.lock"));
    let locked = lock
        .split_once("\nname = \"laravel-rust\"\nversion = \"")
        .map_or("", |(_, rest)| number(rest));

    let stale: Vec<_> = files(root, &|path| path.ends_with("README.md"))
        .iter()
        .flat_map(|path| {
            let name = path.strip_prefix(root).expect("a file of the repository");
            stale(&read(path), locked)
                .into_iter()
                .map(move |(line, problem)| format!("{}:{line} {problem}", name.display()))
        })
        .collect();

    assert!(stale.is_empty(), "\n{}\n", stale.join("\n"));
}

#[test]
fn a_framework_version_that_the_daily_run_leaves_behind_is_found() {
    let lines = |readme: &str| -> Vec<usize> {
        let stale = stale(readme, "0.7.1");
        stale.into_iter().map(|(line, _)| line).collect()
    };

    assert_eq!(lines("It needs `laravel-rust` 0.7.\n"), []);
    assert_eq!(
        lines("It needs `laravel-rust` 0.7.1, for Laravel for Rust.\n"),
        []
    );
    assert_eq!(lines("The `laravel-rust` of the application.\n"), []);
    assert_eq!(
        lines("One.\nIt needs `laravel-rust` 0.6 or `laravel-rust` 0.7.\n"),
        [2]
    );
    assert_eq!(lines("It needs `laravel-rust` 0.70.\n"), [1]);
    assert_eq!(lines("It needs Laravel for Rust 0.7.\n"), [1]);
}

/// Each version of the framework in `readme` that isn't `locked`, or that has words which the daily
/// run doesn't update, with its line and the fix.
fn stale(readme: &str, locked: &str) -> Vec<(usize, String)> {
    let updated = "`laravel-rust` ";
    let mut stale = Vec::new();
    for (line, text) in (1..).zip(readme.lines()) {
        for words in [updated, "Laravel for Rust "] {
            for named in text.split(words).skip(1).map(number) {
                let fits =
                    words == updated && format!("{locked}.").starts_with(&format!("{named}."));
                if !named.is_empty() && !fits {
                    stale.push((
                        line,
                        format!(
                            "says \"{words}{named}\", and Cargo.lock has the version {locked} of \
                             `laravel-rust`. Write \"`laravel-rust` \" with that version, without \
                             its patch number, and name no other version. The daily run of \
                             redhaven-maintenance updates only those words."
                        ),
                    ));
                }
            }
        }
    }
    stale
}

/// The version number that `text` starts with, or nothing.
fn number(text: &str) -> &str {
    let end = text.find(|it: char| !it.is_ascii_digit() && it != '.');
    text[..end.unwrap_or(text.len())].trim_end_matches('.')
}

/// A token of Rust as text, with its line. A `//` comment is no token. Neither is a comma that ends
/// a list, because rustfmt writes one when it gives each item a line.
type Token = (String, usize);

/// Each example of `readme` that `compiled` doesn't have, with its line and the fix.
fn broken(readme: &str, compiled: &[Vec<Token>]) -> Vec<(usize, String)> {
    let mut broken = Vec::new();
    let mut lines = readme.lines().zip(1..);
    while let Some((line, fence)) = lines.next() {
        let Some(language) = line.trim_start().strip_prefix("```") else {
            continue;
        };
        let code: Vec<_> = lines
            .by_ref()
            .map(|(line, _)| line)
            .take_while(|line| line.trim() != "```")
            .collect();
        if language.is_empty() {
            let fix = "is a code block without a language. Name it, such as ```rust or ```sh.";
            broken.push((fence, fix.to_owned()));
        }
        if !language.starts_with("rust") {
            continue;
        }
        let Ok(example) = code.join("\n").parse() else {
            let fix = "is a Rust example with a delimiter or a literal that doesn't end. End it.";
            broken.push((fence, fix.to_owned()));
            continue;
        };
        for part in parts(example) {
            let same = compiled.iter().map(|file| longest(&part, file)).max();
            if let Some((token, line)) = part.get(same.unwrap_or_default()) {
                broken.push((
                    fence + line,
                    format!(
                        "has a Rust example that no file of readme/ has. The nearest code differs \
                         from it at `{token}`. Write the same code in both: in a \
                         test of readme/tests/, or in readme/database/ for a migration. Only the \
                         layout and the `//` comments can differ. An example that doesn't compile \
                         there is wrong, so correct it in the README."
                    ),
                ));
            }
        }
    }
    broken
}

/// How many of the first tokens of `example` are together in `file`, at most.
fn longest(example: &[Token], file: &[Token]) -> usize {
    (0..file.len())
        .map(|start| {
            let pairs = example.iter().zip(&file[start..]);
            pairs.take_while(|(one, other)| one.0 == other.0).count()
        })
        .max()
        .unwrap_or_default()
}

/// The parts of `example`, with an empty line or a comment between them. An application can have
/// each part in a place of its own, such as a macro call in a module and an expression in a
/// function.
fn parts(example: TokenStream) -> Vec<Vec<Token>> {
    let mut parts: Vec<TokenStream> = Vec::new();
    let mut end = 0;
    for token in example {
        let span = token.span();
        match parts.last_mut() {
            Some(part) if span.start().line <= end + 1 => part.extend([token]),
            _ => parts.push(token.into()),
        }
        end = span.end().line;
    }
    parts.into_iter().map(tokens).collect()
}

fn tokens(stream: TokenStream) -> Vec<Token> {
    let mut tokens = Vec::new();
    flatten(stream, &mut tokens);
    tokens
}

fn flatten(stream: TokenStream, tokens: &mut Vec<Token>) {
    for token in stream {
        let line = token.span().start().line;
        let TokenTree::Group(group) = token else {
            tokens.push((token.to_string(), line));
            continue;
        };
        let (open, close) = match group.delimiter() {
            Delimiter::Parenthesis => ("(", ")"),
            Delimiter::Brace => ("{", "}"),
            Delimiter::Bracket => ("[", "]"),
            Delimiter::None => ("", ""),
        };
        tokens.push((open.to_owned(), line));
        flatten(group.stream(), tokens);
        tokens.push((close.to_owned(), group.span_close().start().line));
    }
    tokens.pop_if(|(last, _)| last == ",");
}

/// The files under `folder` that `wanted` picks, without build output, packages of Node, hidden
/// folders, and `examples/`, whose applications have checks of their own.
fn files(folder: &Path, wanted: &dyn Fn(&Path) -> bool) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(folder).expect("a folder of the repository is readable") {
        let path = entry
            .expect("a folder of the repository is readable")
            .path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            if !name.starts_with('.') && !["target", "node_modules", "examples"].contains(&&*name) {
                found.extend(files(&path, wanted));
            }
        } else if wanted(&path) {
            found.push(path);
        }
    }
    found.sort();
    found
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).expect("a file of the repository is readable")
}
