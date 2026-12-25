# redhaven-sourcery-macros

This crate is internal to [`redhaven-sourcery`](https://crates.io/crates/redhaven-sourcery). Don't add it to your `Cargo.toml`.

To use Sourcery, add `redhaven-sourcery`. It brings this crate with it.

This crate holds the macros of Sourcery: the derives `Event` for an event and `EventSet` for the events of an aggregate, and the attributes `projector` and `reactor` for the handler of a projector and of a reactor. Its API changes when `redhaven-sourcery` needs a change, so don't build on it.
