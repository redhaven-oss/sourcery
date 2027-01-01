//! Rules for the shape of a library, read from its syntax. The Red Haven repositories share them.
//! Each rule is a function that says what breaks it and how to fix that, or nothing. The
//! `tests/architecture.rs` of a package names its libraries, and has a test for each rule.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use proc_macro2::{LineColumn, TokenStream, TokenTree};
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{Item, UseTree};

/// A path, such as `laravel::db`, with the only modules that use it, and what the others do
/// instead.
pub type Surface = (&'static str, &'static [&'static str], &'static str);

/// The library of a package.
pub struct Library {
    /// The folder of its files, from the root of the repository, such as `src`.
    pub folder: String,
    /// Its modules, from the bottom layer up. A module uses only the modules below it.
    pub layers: &'static [&'static str],
    /// The surfaces that only some of its modules use. A path is on the longest one that it starts
    /// with.
    pub surfaces: Vec<Surface>,
}

impl Library {
    /// Each file of the library, by its module, with its text.
    pub fn files(&self) -> Vec<(String, String)> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .find(|folder| folder.join(".github").is_dir())
            .expect("the repository has a folder .github");
        let mut files: Vec<_> = fs::read_dir(root.join(&self.folder))
            .unwrap_or_else(|_| panic!("{} is readable", self.folder))
            .map(|entry| {
                let path = entry.expect("a folder of the library is readable").path();
                let module = path.file_stem().expect("a file").to_string_lossy();
                let text = fs::read_to_string(&path).expect("a file of the library is readable");
                (module.into_owned(), text)
            })
            .collect();
        files.sort();
        files
    }

    /// The paths of the library.
    pub fn source(&self) -> Source {
        let mut modules = BTreeMap::new();
        let mut root = BTreeMap::new();
        for (module, text) in self.files() {
            let file = syn::parse_file(&text).expect("a file of the library parses");
            if module == "lib" {
                root = root_names(&file);
            }
            let mut paths = Paths::default();
            paths.visit_file(&file);
            modules.insert(module, paths.found);
        }
        Source {
            modules,
            root,
            layers: self.layers,
        }
    }

    fn layer(&self, module: &str) -> usize {
        self.layers
            .iter()
            .position(|layer| *layer == module)
            .unwrap_or(usize::MAX)
    }
}

/// Each module uses only the modules below it.
pub fn layers(libraries: &[Library]) -> String {
    let mut broken = Vec::new();
    for library in libraries {
        let folder = &library.folder;
        let source = library.source();
        for module in source.modules.keys().filter(|module| *module != "lib") {
            if !library.layers.contains(&module.as_str()) {
                broken.push(format!(
                    "{folder}/{module}.rs has no layer. Add `{module}` to the layers of {folder} in \
                     tests/architecture.rs of this package, above every module that it uses."
                ));
            }
        }
        for ((from, to), line) in source.uses() {
            if library.layer(&to) > library.layer(&from) {
                let below = library
                    .layers
                    .get(..library.layer(&from))
                    .unwrap_or_default();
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
                    "{folder}/{from}.rs:{line} uses `{to}`, which is above it. {fix}"
                ));
            }
        }
    }
    broken.join("\n")
}

/// Only its owners use each surface.
pub fn surfaces(libraries: &[Library]) -> String {
    let mut broken = Vec::new();
    for library in libraries {
        for (module, paths) in library.source().modules {
            for (path, line) in paths {
                let path = path.join("::");
                let on = library
                    .surfaces
                    .iter()
                    .filter(|(surface, ..)| {
                        path == *surface || path.starts_with(&format!("{surface}::"))
                    })
                    .max_by_key(|(surface, ..)| surface.len());
                if let Some((surface, owners, why)) = on
                    && !owners.contains(&module.as_str())
                {
                    broken.push(format!(
                        "{}/{module}.rs:{line} uses `{surface}`. {why}",
                        library.folder
                    ));
                }
            }
        }
    }
    broken.dedup();
    broken.join("\n")
}

/// A library uses no item that another crate hides.
pub fn hidden(libraries: &[Library]) -> String {
    let mut broken = Vec::new();
    for library in libraries {
        for (module, paths) in library.source().modules {
            for (path, line) in paths {
                let own = ["crate", "self", "super"].contains(&path[0].as_str());
                let hidden =
                    |segment: &String| segment.starts_with("__") || segment.ends_with("Internals");
                if !own && path.iter().any(hidden) {
                    broken.push(format!(
                        "{}/{module}.rs:{line} uses `{}`. A name that starts with `__` or ends in \
                         `Internals` is outside the public API of its crate, so a release can \
                         change it. Build what you need from the public API of the crate, such as \
                         `laravel`.",
                        library.folder,
                        path.join("::"),
                    ));
                }
            }
        }
    }
    broken.dedup();
    broken.join("\n")
}

/// A library has no `//` comment. A doc comment doesn't count, and neither does `//` in a string.
pub fn comments(libraries: &[Library]) -> String {
    let mut found = Vec::new();
    for (file, text) in files(libraries) {
        let tokens: TokenStream = text.parse().expect("a file of the library lexes");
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
    if found.is_empty() {
        return String::new();
    }
    format!(
        "The library has `//` comments:\n{}\nPut the fact of each comment in a name, a type, an \
         assert's message, or a test that fails without it. Then delete the comment.",
        found.join("\n"),
    )
}

/// An item that isn't `pub` has no doc lines.
pub fn private_docs(libraries: &[Library]) -> String {
    let mut found = Vec::new();
    for (file, text) in files(libraries) {
        let mut docs = PrivateDocs::default();
        docs.visit_file(&syn::parse_file(&text).expect("a file of the library parses"));
        found.extend(docs.0.into_iter().map(|line| format!("{file}:{line}")));
    }
    if found.is_empty() {
        return String::new();
    }
    format!(
        "Items that aren't `pub` have doc lines:\n{}\nRustdoc shows no private item, so its doc is \
         a comment. Put the fact of each line in a name, a type, an assert's message, or a test \
         that fails without it. Then delete the line. Text that a derive reads, such as clap's \
         help, goes in its attribute: `#[arg(help = \"...\")]`.",
        found.join("\n"),
    )
}

/// A function that cargo-mutants skips holds no logic.
pub fn unmutated(libraries: &[Library]) -> String {
    let mut found = Vec::new();
    for (file, text) in files(libraries) {
        let mut unmutated = Unmutated::default();
        unmutated.visit_file(&syn::parse_file(&text).expect("a file of the library parses"));
        found.extend(unmutated.found.into_iter().map(|((line, function), code)| {
            format!("{file}:{line} `{function}` holds {}", code.join(", "))
        }));
    }
    if found.is_empty() {
        return String::new();
    }
    format!(
        "cargo-mutants makes no mutant in a function named `new`, or in an `impl Default`. So \
         `scripts/mutants-in-diff` asks for no test of these lines:\n{}\nMove the logic into a \
         function with another name, and call that from `new` or from `default`. cargo-mutants \
         mutates it there, and a missed mutant names each line that no test checks.",
        found.join("\n"),
    )
}

/// Each file of the libraries, as `src/lib.rs`, with its text.
pub fn files(libraries: &[Library]) -> Vec<(String, String)> {
    libraries
        .iter()
        .flat_map(|library| {
            library
                .files()
                .into_iter()
                .map(|(module, text)| (format!("{}/{module}.rs", library.folder), text))
        })
        .collect()
}

/// The paths in each file of a library, by module, with the line of each path.
pub struct Source {
    pub modules: BTreeMap<String, Vec<(Vec<String>, usize)>>,
    /// The module that each name of the crate root comes from.
    root: BTreeMap<String, String>,
    layers: &'static [&'static str],
}

impl Source {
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
        if self.layers.contains(&name.as_str()) {
            return Some(name.clone());
        }
        self.root.get(name).cloned()
    }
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
pub fn root_names(lib: &syn::File) -> BTreeMap<String, String> {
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
pub fn expand(tree: &UseTree) -> Vec<Vec<String>> {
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
pub struct Paths {
    /// How many `mod` blocks deep the visit is.
    depth: usize,
    pub found: Vec<(Vec<String>, usize)>,
}

impl Paths {
    fn add(&mut self, mut path: Vec<String>, line: usize) {
        if path.first().is_some_and(|first| first == "super") {
            // Inside a `mod` block, `super` is the module itself. At the top, it is the root.
            if self.depth > 0 {
                return;
            }
            "crate".clone_into(&mut path[0]);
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
pub fn last(path: &syn::Path) -> String {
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
pub fn is_a_test(attributes: &[syn::Attribute]) -> bool {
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
