//! Rules that keep a Stateright model beside the code that it models. The Red Haven repositories
//! share them. Each rule is a function that says what breaks it and how to fix that, or nothing.
//! The `tests/architecture.rs` of a package names its model, and has a test for each rule.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use syn::Item;
use syn::spanned::Spanned;
use syn::visit::{self, Visit};

use super::shape::{Library, expand, last, root_names};

/// What a model says of a library, and what the library holds.
pub struct Model {
    /// The file of the model, such as `tests/lifecycle.rs`.
    file: &'static str,
    /// Each function of the library.
    functions: BTreeMap<String, Function>,
    /// Each `module::function` or `module::Type::method` of src/ in a doc of the model.
    named: BTreeSet<String>,
    /// Its `AWAITS`: each function, with the calls that it awaits, as `Functions` finds them.
    awaits: BTreeMap<String, Vec<String>>,
    /// Its `OUTSIDE_THE_MODEL`: each function, with why the model has no step in it.
    outside: BTreeMap<String, String>,
}

impl Model {
    /// Reads the model in `file`, a path from the folder of the package.
    pub fn read(file: &'static str, library: &Library) -> Self {
        let text = fs::read_to_string(format!("{}/{file}", env!("CARGO_MANIFEST_DIR")))
            .unwrap_or_else(|_| panic!("{file} is readable"));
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
                library.layers.contains(&module)
                    && (1..=2).contains(&rest.len())
                    && rest.iter().all(|segment| {
                        !segment.is_empty()
                            && segment.chars().all(|c| c == '_' || c.is_alphanumeric())
                    })
            })
            .map(str::to_owned)
            .collect();
        assert!(!named.is_empty(), "{file} names no function of src/");

        let syntax = syn::parse_file(&text).unwrap_or_else(|_| panic!("{file} parses"));
        let awaits = pairs(&syntax, "AWAITS", file)
            .into_iter()
            .map(|(name, awaits)| {
                let awaits = array(awaits, "an entry of `AWAITS`")
                    .into_iter()
                    .map(|call| string(call, file));
                (name, awaits.collect())
            })
            .collect();
        let outside = pairs(&syntax, "OUTSIDE_THE_MODEL", file)
            .into_iter()
            .map(|(name, why)| (name, string(why, file)))
            .collect();

        Self {
            file,
            functions: functions(library),
            named,
            awaits,
            outside,
        }
    }

    /// The model names only functions that the library has.
    pub fn names(&self) -> String {
        let missing: Vec<_> = self
            .named
            .iter()
            .filter(|name| !self.functions.contains_key(*name))
            .map(String::as_str)
            .collect();
        if missing.is_empty() {
            return String::new();
        }
        format!(
            "{} models {}, which src/ no longer has. Change the steps of the model to match the \
             code, then name the functions that they model now.",
            self.file,
            missing.join(", "),
        )
    }

    /// `AWAITS` has each function that the model names, with the calls that it awaits.
    pub fn awaits(&self) -> String {
        let file = self.file;
        let mut broken = Vec::new();
        for name in &self.named {
            let Some(Function { awaits: code, .. }) = self.functions.get(name) else {
                continue;
            };
            match self.awaits.get(name) {
                None => broken.push(format!(
                    "{file} models `{name}`, and `AWAITS` doesn't have it. Check that the \
                     steps of the model match its `.await`s, then add it: (\"{name}\", &{code:?})."
                )),
                Some(modeled) if modeled != code => broken.push(format!(
                    "`{name}` awaits {code:?} in src/. The model in {file} is of {modeled:?}. \
                     Another task can run at each `.await`, so the model has a step for each. Change \
                     the steps of the model to match the code, then set its entry in `AWAITS`."
                )),
                Some(_) => {}
            }
        }
        for name in self
            .awaits
            .keys()
            .filter(|name| !self.named.contains(*name))
        {
            broken.push(format!(
                "`AWAITS` in {file} has `{name}`, and no doc of the model names it. Name \
                 it in the doc of the step that models it, or remove it from `AWAITS`."
            ));
        }

        broken.join("\n")
    }

    /// Each `async fn` that a function of the model calls is in the model or outside it.
    pub fn calls(&self) -> String {
        let file = self.file;
        let mut broken = Vec::new();
        let mut called = BTreeSet::new();
        for name in &self.named {
            let Some(function) = self.functions.get(name) else {
                continue;
            };
            for call in &function.calls {
                called.insert(call);
                if !self.named.contains(call) && !self.outside.contains_key(call) {
                    broken.push(format!(
                        "`{name}` calls `{call}`, an `async fn` of src/, and {file} \
                         neither models it nor has it in `OUTSIDE_THE_MODEL`. Another task can run at \
                         each `.await` inside it, such as one that waits for a lock. If that task can \
                         change what the model checks, model it: name `{call}` in the doc of the step \
                         that models it, and add its `.await`s to `AWAITS`. Else add it to \
                         `OUTSIDE_THE_MODEL`, with why."
                    ));
                }
            }
        }
        for name in self.outside.keys() {
            if self.named.contains(name) {
                broken.push(format!(
                    "`OUTSIDE_THE_MODEL` in {file} has `{name}`, and a doc of the model \
                     names it. A function is in the model or outside it. Remove it from \
                     `OUTSIDE_THE_MODEL`, or its name from the doc."
                ));
            } else if !called.contains(name) {
                broken.push(format!(
                    "`OUTSIDE_THE_MODEL` in {file} has `{name}`, and no function of the \
                     model calls it. Remove it from `OUTSIDE_THE_MODEL`."
                ));
            }
        }

        broken.join("\n")
    }
}

/// The entries of `const name: &[(&str, ..)]` in `file`, each with its string first.
fn pairs<'a>(syntax: &'a syn::File, name: &str, file: &str) -> Vec<(String, &'a syn::Expr)> {
    let list = syntax
        .items
        .iter()
        .find_map(|item| match item {
            Item::Const(item) if item.ident == name => Some(&*item.expr),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{file} has `const {name}`"));
    array(list, &format!("`{name}`"))
        .iter()
        .map(|entry| match entry {
            syn::Expr::Tuple(tuple) if tuple.elems.len() == 2 => {
                (string(&tuple.elems[0], file), &tuple.elems[1])
            }
            _ => panic!("an entry of `{name}` is a pair"),
        })
        .collect()
}

/// The elements of `&[...]`. `what` names `expr` in the panic when it is something else.
pub fn array<'a>(expr: &'a syn::Expr, what: &str) -> Vec<&'a syn::Expr> {
    if let syn::Expr::Reference(reference) = expr
        && let syn::Expr::Array(array) = &*reference.expr
    {
        return array.elems.iter().collect();
    }
    panic!("{what} is `&[...]`");
}

/// The text of a string literal of `file`.
pub fn string(expr: &syn::Expr, file: &str) -> String {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) => text.value(),
        _ => panic!(
            "{file}:{} has no string where tests/architecture.rs reads one",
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

/// Each function of src/, as `module::function` or `module::Type::method`. A method is there as
/// `module::method` too.
fn functions(library: &Library) -> BTreeMap<String, Function> {
    let files: Vec<(String, syn::File)> = library
        .files()
        .into_iter()
        .map(|(module, text)| {
            let file = syn::parse_file(&text).expect("a file of src/ parses");
            (module, file)
        })
        .collect();
    let visit = |asynchronous: &BTreeSet<String>| {
        let mut functions = Vec::new();
        for (module, file) in &files {
            let mut found = Functions {
                asynchronous: asynchronous.clone(),
                ..Functions::default()
            };
            found.visit_file(file);
            let found = found.found.into_iter();
            functions.extend(found.map(|(name, function)| (module.clone(), name, function)));
        }
        functions
    };
    let asynchronous: BTreeSet<String> = visit(&BTreeSet::new())
        .into_iter()
        .filter(|(.., function)| function.is_async)
        .map(|(module, name, _)| format!("{module}::{name}"))
        .collect();
    let bare = asynchronous
        .iter()
        .filter_map(|name| name.rsplit("::").next().map(str::to_owned))
        .collect();
    let root = files
        .iter()
        .find(|(module, _)| module == "lib")
        .map_or_default(|(_, lib)| root_names(lib));
    let imports: BTreeMap<&str, BTreeMap<String, String>> = files
        .iter()
        .map(|(module, file)| (module.as_str(), imports(file, &root)))
        .collect();

    visit(&bare)
        .into_iter()
        .map(|(module, name, found)| {
            let calls = found
                .paths
                .iter()
                .map(|path| {
                    resolve(
                        path,
                        &module,
                        &imports[module.as_str()],
                        &root,
                        library.layers,
                    )
                })
                .filter(|call| asynchronous.contains(call))
                .collect();
            let function = Function {
                awaits: found.awaits,
                calls,
            };
            (format!("{module}::{name}"), function)
        })
        .collect()
}

/// The names that a file takes from the crate with `use crate::...`, each as
/// `module::function`, such as `tenant::central` for `central`.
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
    layers: &[&str],
) -> String {
    match path {
        [first, name] if first == "crate" => root
            .get(name)
            .map_or_default(|module| format!("{module}::{name}")),
        [first, rest @ ..] if first == "crate" => rest.join("::"),
        [first, _, ..] if layers.contains(&first.as_str()) => path.join("::"),
        [name] => imports
            .get(name)
            .cloned()
            .unwrap_or_else(|| format!("{module}::{name}")),
        _ => format!("{module}::{}", path.join("::")),
    }
}

/// The functions of a file, outside its tests, as `function` or `Type::method`. Each has the
/// calls that it awaits, in the order of the code: `claim` for `claim::<F>(&tenant, id).await`,
/// `read` for `source.read(cursor, limit).await`, and `transaction(insert)` for
/// `db::transaction(async |_| { update().await; insert().await })`. A local variable is the call
/// that it holds.
#[derive(Default)]
struct Functions {
    /// The name of each `async fn` of src/, without its module or type, such as `claim`.
    asynchronous: BTreeSet<String>,
    found: BTreeMap<String, Found>,
    /// The function that the visit is in, innermost last.
    within: Vec<String>,
    /// For each function of `within`, the call that each of its local variables holds.
    locals: Vec<BTreeMap<String, Held>>,
    /// The type of the `impl` that the visit is in.
    of_type: Option<String>,
}

/// What `Functions` finds in one function.
#[derive(Default)]
struct Found {
    is_async: bool,
    awaits: Vec<String>,
    /// The path of each call, such as `["input", "check"]`. `Self` is the type of the `impl`.
    paths: Vec<Vec<String>>,
}

/// The call that a local variable holds.
struct Held {
    call: String,
    /// The call is of an `async fn` of src/, so the variable holds its future.
    future: bool,
}

impl Functions {
    fn enter(&mut self, name: String, is_async: bool) {
        self.found.entry(name.clone()).or_default().is_async = is_async;
        self.within.push(name);
        self.locals.push(BTreeMap::new());
    }

    fn leave(&mut self) {
        self.within.pop();
        self.locals.pop();
    }

    fn calls(&self) -> Calls<'_> {
        static NO_LOCALS: BTreeMap<String, Held> = BTreeMap::new();
        Calls {
            locals: self.locals.last().unwrap_or(&NO_LOCALS),
            asynchronous: &self.asynchronous,
        }
    }
}

/// Reads the calls in an expression of the function that the visit is in.
struct Calls<'a> {
    locals: &'a BTreeMap<String, Held>,
    asynchronous: &'a BTreeSet<String>,
}

impl Calls<'_> {
    /// The name of the call that `expr` awaits.
    fn awaited(&self, expr: &syn::Expr) -> String {
        match expr {
            syn::Expr::Call(call) => {
                let callee = match &*call.func {
                    syn::Expr::Path(path) => &path.path,
                    other => return self.awaited(other),
                };
                if let (true, Some(pinned)) = (is_a_pin(callee), call.args.first()) {
                    return self.awaited(pinned);
                }
                let inner: Vec<String> = call
                    .args
                    .iter()
                    .filter_map(|argument| match argument {
                        syn::Expr::Closure(closure) => Some(self.awaited(&closure.body)),
                        other => self.future(other),
                    })
                    .collect();
                if inner.is_empty() {
                    last(callee)
                } else {
                    format!("{}({})", last(callee), inner.join(", "))
                }
            }
            syn::Expr::MethodCall(call) => call.method.to_string(),
            syn::Expr::Path(path) => {
                let name = last(&path.path);
                match path.path.get_ident().and_then(|_| self.locals.get(&name)) {
                    Some(held) => held.call.clone(),
                    None => name,
                }
            }
            syn::Expr::Field(field) => match &field.member {
                syn::Member::Named(name) => name.to_string(),
                syn::Member::Unnamed(index) => index.index.to_string(),
            },
            syn::Expr::Paren(inner) => self.awaited(&inner.expr),
            syn::Expr::Await(inner) => self.awaited(&inner.base),
            syn::Expr::Async(_) => "async".to_owned(),
            syn::Expr::Block(block) => match block.block.stmts.last() {
                Some(syn::Stmt::Expr(last, None)) => self.awaited(last),
                _ => "_".to_owned(),
            },
            _ => "_".to_owned(),
        }
    }

    /// The name of the future of src/ that `expr` is: a call of an `async fn` of src/, pinned or
    /// not, or a local variable that holds one. `None` for any other value.
    fn future(&self, expr: &syn::Expr) -> Option<String> {
        match expr {
            syn::Expr::Paren(inner) => self.future(&inner.expr),
            syn::Expr::Call(call) => match &*call.func {
                syn::Expr::Path(path) if is_a_pin(&path.path) => {
                    call.args.first().and_then(|pinned| self.future(pinned))
                }
                syn::Expr::Path(path) if self.asynchronous.contains(&last(&path.path)) => {
                    Some(self.awaited(expr))
                }
                _ => None,
            },
            syn::Expr::Path(path) => path
                .path
                .get_ident()
                .and_then(|name| self.locals.get(&name.to_string()))
                .filter(|held| held.future)
                .map(|held| held.call.clone()),
            _ => None,
        }
    }
}

/// `Box::pin` or `pin::pin`, whose future is its argument's.
fn is_a_pin(path: &syn::Path) -> bool {
    path.segments.len() == 2 && last(path) == "pin"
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
        self.leave();
    }

    fn visit_impl_item_fn(&mut self, item: &syn::ImplItemFn) {
        let name = item.sig.ident.to_string();
        self.found.entry(name.clone()).or_default();
        let name = match &self.of_type {
            Some(of_type) => format!("{of_type}::{name}"),
            None => name,
        };
        self.enter(name, item.sig.asyncness.is_some());
        visit::visit_impl_item_fn(self, item);
        self.leave();
    }

    fn visit_local(&mut self, local: &syn::Local) {
        visit::visit_local(self, local);
        if let (syn::Pat::Ident(variable), Some(init)) = (&local.pat, &local.init) {
            let calls = self.calls();
            let held = Held {
                call: calls.awaited(&init.expr),
                future: calls.future(&init.expr).is_some(),
            };
            if let Some(locals) = self.locals.last_mut() {
                locals.insert(variable.ident.to_string(), held);
            }
        }
    }

    fn visit_expr_await(&mut self, expr: &syn::ExprAwait) {
        if let Some(function) = self.within.last() {
            let call = self.calls().awaited(&expr.base);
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
