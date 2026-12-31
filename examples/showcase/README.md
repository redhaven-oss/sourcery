# Sourcery showcase

A small order desk on [Laravel for Rust](https://github.com/laravel/rust), with [Sourcery](../../README.md). Three shops use it. Each shop is a tenant of [Tenantry](https://crates.io/crates/redhaven-tenantry), and all of them share one database.

An order is one aggregate with four events: placed, paid, shipped, and cancelled. The pages are HTML views of the framework, with one CSS file.

The showcase is a package of its own, outside Sourcery's workspace. `scripts/check` doesn't build it. CI does, in the job `showcase`.

## Start

You need Rust 1.99. SQLite needs no other server.

```sh
cd examples/showcase
cp .env.example .env
cargo run -- key:generate
cargo run -- migrate
cargo run -- demo:install
cargo run
```

Start a queue worker in a second terminal. It mails the customers:

```sh
cargo run -- queue:work
```

Then open <http://localhost:8000>, and choose a shop. Each shop has a host of its own, such as `acme.localhost:8000`. Chromium sends each `*.localhost` host to your own machine.

There are no passwords. Pick a name, and the history shows it beside what you do.

To use PostgreSQL, set `DATABASE_URL` in `.env`, as `.env.example` shows. Then run `migrate` and `demo:install` again.

## Things to try

- **Let an order refuse a command.** Press "Ship" on an order that isn't paid.
- **Race a colleague.** Open one order in two browsers, with two names, and press "Pay" in both. One payment is saved. The other person reads why theirs was not.
- **See the mail.** Pay and ship an order. The log of the queue worker shows the mail.
- **Replay the sales.** `cargo run -- sourcery:replay sales` clears the table of the sales, and writes it again from the events. The server does it within about 10 seconds.
- **List the handlers.** `cargo run -- sourcery:list` shows the projectors and the reactor.

## Feature map

The tests are in `tests/`.

| Feature | File | Page or command | Test |
| --- | --- | --- | --- |
| Aggregate, events, and commands | `src/aggregates/order.rs` | The buttons of an order | `rules.rs`: `an_order_ships_once_and_only_after_the_payment` |
| Refused command, with its reason | `src/app.rs` | "Ship" on an unpaid order | `orders.rs`: `the_second_of_two_people_learns_that_the_first_was_faster` |
| Projector in the save, with `sync` | `src/projectors/orders.rs` | `/orders` | `orders.rs`: `a_placed_order_is_in_the_list_at_once` |
| Projector in the background | `src/projectors/sales.rs` | `/sales` | `background.rs`: `the_sales_of_a_day_follow_in_the_background` |
| Replay, with `clear` | `src/projectors/sales.rs` | `sourcery:replay sales` | `background.rs`: `a_replay_writes_the_sales_again` |
| Reactor on the queue | `src/reactors/shipped_mail.rs` | "Ship", and the worker's log | `background.rs`: `a_shipped_order_mails_its_customer` |
| Metadata: who acts | `src/http/middleware.rs` | `/staff` | `orders.rs`: `the_history_shows_who_did_what` |
| History of a stream | `src/http/handlers/orders.rs` | `/orders/{id}` | `orders.rs`: `the_history_shows_who_did_what` |
| Personal data, and its erasure | `src/aggregates/order.rs`, `src/http/handlers/customers.rs`, `src/projectors/orders.rs` | `/customers` | `customers.rs`: `an_erased_customer_is_gone_and_the_order_stays` |
| Event that changed its shape | `src/aggregates/order.rs`, `src/console/demo.rs` | The order "Coffee beans, 1 kg" | `demo.rs`: `an_order_of_the_older_shape_reads_as_one_in_euros` |
| Import of an old order, with its real days | `src/console/demo.rs` | The order "Milk jug", and `/sales` | `demo.rs`: `an_imported_order_keeps_its_days_and_mails_nobody` |
| Tenants | `src/app.rs`, `src/models/order_summary.rs` | `localhost:8000` | `shops.rs`: `a_shop_never_sees_or_changes_the_order_of_another` |
| Demo data | `src/console/demo.rs` | `demo:install` | `demo.rs`: `demo_install_can_run_twice` |

## Tests

```sh
cargo test                                                                     # SQLite
DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5432/showcase cargo test   # PostgreSQL
```

## What it leaves out

- Snapshots. An order has three events at most, so it needs none.
- Accounts and passwords.
- Several workers for the projectors, and `sourcery:work`.
- MySQL and MariaDB. Its tests run on SQLite and PostgreSQL.
