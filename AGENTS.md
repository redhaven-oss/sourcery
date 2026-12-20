# redhaven-sourcery

Run `scripts/check` before you finish a change. It runs what CI runs on SQLite. CI also runs the tests on PostgreSQL, MySQL, and MariaDB. To run them on one of those, set `SOURCERY_TEST_DATABASE` to its URL, as `.github/workflows/tests.yml` does.

## Rules are checks

Each rule of this crate is a check, and each failure names its fix:

- `Cargo.toml`: the lints for each target. `clippy.toml`: what a test may do that the library may not. A banned function or type goes there, with its fix as the `reason`.
- The top of `src/lib.rs`: the lints for the library alone.
- `crates/`: code that needs nothing of the framework, so the compiler keeps the framework out. One module of `src/` is the way in to each crate. `crates/macros` holds the derives `Event` and `EventSet`, and `src/event.rs` is the way in to it.
- `tests/architecture.rs`: which module uses which, in `LAYERS`, and which modules use each framework surface and each crate of `crates/`, in `SURFACES`. The library crates have no `//` comments, and no doc lines on items that aren't `pub`. The manifest of `redhaven-sourcery` never names Tenantry, and each member of the workspace outside `crates/` has `publish = false`. `with-tenantry/` is such a member: it holds the tests of Sourcery with Tenantry. `with-old-tenantry/` holds the tests with Tenantry 0.12.0, outside the workspace, with its own lock file. Each package that the workspace excludes has `publish = false`, and `scripts/check` runs its tests. Each crate of `crates/` says in its README, its description, and its docs that it is internal.
- `scripts/semver`: CI compares the public API of each crate with its version on crates.io. A break needs a new minor version in `Cargo.toml`. A tag such as `v0.2.0` on main publishes each crate, from `.github/workflows/release.yml`.
- `scripts/mutants-in-diff`: CI runs it on each pull request, on each database. A missed mutant is a changed line that no test checks. A mutant that runs the tests past the timeout is not caught either: bound the loop of the test that waited, so that the mutant fails it fast. cargo-mutants makes no mutant in a function named `new` or in an `impl Default`, so `tests/architecture.rs` fails when one holds logic. The mutants run in CI only. Locally, run cargo-mutants only on one mutant that CI reported as missed or timed out, with `--file` and `--re`.

When a review corrects the same mistake twice, add a check instead of a line in this file. Take the first that fits: a type that makes the mistake impossible, a `clippy.toml` entry, a lint, a rule in `tests/architecture.rs`, a behaviour test. Write its message for the next agent, and name the fix in it.

## Docs

Write doc comments in short sentences, one fact each, in the crate's own words. One thing has one name everywhere.
