# Contributing

Each rule of this crate is a check, and each failure names its fix. [`AGENTS.md`](AGENTS.md) lists the checks. It is for people as much as for agents, so read it first.

## Set up

- Rust 1.99 or later. `rust-version` in `Cargo.toml` names it.
- `cargo install cargo-nextest cargo-mutants cargo-semver-checks`. `scripts/mutants-in-diff` needs the first two, and `scripts/semver` needs the third.

## Before you push

1. Run `scripts/check`. It runs what CI runs.
2. Run `scripts/mutants-in-diff`. A missed mutant is a changed line that no test checks. Add a test that fails for it.

## When a check fails

Read its message. It says what is wrong and how to fix it. Fix the code, not the check.

If you think a check is wrong, change it in a pull request of its own, and say why. A check is a rule of the crate, so its owner reviews the change.

## Pull requests

Branch from `main`, and open the pull request against `main`. Merge a pull request when:

- One person other than its author approves it.
- The owner in [`.github/CODEOWNERS`](.github/CODEOWNERS) approves it, if it changes a file that holds rules. The `rules` job of CI warns on each such file.
- Each CI job passes: `tests`, `semver`, `rules`, and `mutants`.
- Each review conversation is resolved.

GitHub enforces none of these while the repository is private on the free plan, which has no rulesets and no code owners. People keep them.

A break of the public API needs a new minor version in `Cargo.toml`. The `semver` job fails until it has one.

## Agents

Claude Code reads [`CLAUDE.md`](CLAUDE.md), which loads `AGENTS.md`. A hook in `.claude/settings.json` runs `scripts/check` before the agent stops. Other agents read `AGENTS.md`.

An agent works with your account. So its pull requests are yours, and you answer for them in review.

## Releases

An admin of the repository releases. The tag, such as `v0.2.0`, names a commit of `main` and the version in `Cargo.toml`. Then `.github/workflows/release.yml` publishes each crate to crates.io.
