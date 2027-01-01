# redhaven-sourcery

Run `scripts/check` before you finish a change. It runs what CI runs on SQLite. CI also runs the tests on PostgreSQL, MySQL, and MariaDB. To run them on one of those, set `SOURCERY_TEST_DATABASE` to its URL, as `.github/workflows/tests.yml` does.

## Rules are checks

Each rule of this crate is a check, and each failure names its fix:

- `Cargo.toml`: the lints for each target. `clippy.toml`: what a test may do that the library may not. A banned function or type goes there, with its fix as the `reason`. Each spawn that loses the tenant is banned there, and so is `AssertSqlSafe`. A test calls `common::spawn` instead, or `redhaven_tenantry::spawn` with Tenantry, and `common::thread` and `common::sql`.
- The top of `src/lib.rs`: the lints for the library alone.
- `crates/`: code that needs nothing of the framework, so the compiler keeps the framework out. One module of `src/` is the way in to each crate. `crates/macros` holds the derives `Event` and `EventSet`, and `src/event.rs` is the way in to it.
- `tests/architecture.rs`: which module uses which, in `LAYERS`, and which modules use each framework surface and each crate of `crates/`, in `SURFACES`. Which files send text as SQL, in `SQL_TEXT`. `.github/CODEOWNERS` lists each `tests/*_model.rs`. The library crates have no `//` comments, and no doc lines on items that aren't `pub`. The manifest of `redhaven-sourcery` never names Tenantry, and each member of the workspace outside `crates/` has `publish = false`. `with-tenantry/` is such a member: it holds the tests of Sourcery with Tenantry. No text of `src/` or the README names the first Tenantry that works, since each new `laravel-rust` changes it. Each crate of `crates/` says in its README, its description, and its docs that it is internal. The rules that the Red Haven repositories share are in `tests/architecture/`, and a test here calls each one.
- `readme/`: the Rust examples of `README.md`, compiled and run. It is never published. `readme/tests/examples.rs` fails when a Rust example of a README isn't code of `readme/` too, token for token. Change both together. An example that doesn't compile or fails a lint there is wrong, so correct it in the README. Give it real code around it, and never an `allow`. The projectors of one test binary each need their own name, so an example that names one again has a file of its own. The example with its own `use` lines is a doctest too, through `Readme` of `src/lib.rs`, so those lines are enough for it. Mark each other one `rust,ignore`, which stops the doctest alone.
- `.github/shared.sha256`: the files that the Red Haven repositories share. Never change one here. Change it in `shared/` of redhaven-oss/redhaven-maintenance. `scripts/shared-files` fails when one changed.
- `scripts/semver`: CI compares the public API of each crate with its version on crates.io. A break needs a new minor version in `Cargo.toml`. A version in `Cargo.toml` that crates.io lacks publishes each crate when it reaches main, from `.github/workflows/release.yml` and `scripts/publish`, which publishes nothing when crates.io has the version. The workflow then tags the commit, such as `v0.2.0`. No one tags by hand.
- `scripts/mutants-in-diff`: CI runs it on each pull request, on each database. A missed mutant is a changed line that no test checks. A mutant that runs the tests past the timeout is not caught either: bound the loop of the test that waited, so that the mutant fails it fast. cargo-mutants makes no mutant in a function named `new` or in an `impl Default`, so `tests/architecture.rs` fails when one holds logic. The mutants run in CI only. Locally, run cargo-mutants only on one mutant that CI reported as missed or timed out, with `--file` and `--re`.

When a review corrects the same mistake twice, add a check instead of a line in this file. Take the first that fits: a type that makes the mistake impossible, a `clippy.toml` entry, a lint, a rule in `tests/architecture.rs`, a behaviour test. Write its message for the next agent, and name the fix in it.

## Docs

Write doc comments in short sentences, one fact each, in the crate's own words. One thing has one name everywhere.

## Pull requests and releases

The maintainer gives an agent that works at their request this standing permission, for its own pull requests:

- Commit, push, and open the pull request without asking, when the work is ready and you know of no unresolved blocker.
- Merge it without asking, when each check passes, it has no conflict, and each review comment has an answer. Then go on with the next part of the task.
- Release without asking, on the same terms, also when the merge itself publishes.

Ask the maintainer first about new spending, a deletion of data, the disclosure of a security problem, or the direction of the product. A pull request of another person is theirs to decide. The pull requests of the maintenance bot and of Renovate are the maintainer's alone: never approve or merge one. What they say in a task wins over this section.
