# Sourcery

Event sourcing for [Laravel for Rust](https://github.com/laravel/rust).

- **Aggregates.** A command reads the state of one stream, and returns new events. Two writers of one stream never overwrite each other.
- **Projectors.** An `async fn` keeps your tables up to date with the events, in order. Its writes commit once for each event. It runs in the background, in the processes that you already have.
- **Projectors that show a change at once.** With `sync`, a projector runs inside the save of the events, so the next page shows the change.
- **Reactors.** An `async fn` does the work outside the database that an event asks for, such as a mail. It runs in a job on your queue, and no event is lost.
- **Events that change.** Give an event a new struct, and write a `From` of the old one. The stored events stay as they are, and your code sees today's struct alone.
- **A new projector builds its history** in the background, while the others go on.
- **Metadata.** Say once who acts, and each event carries it, with an ID that links the events of a request and its jobs.
- **History.** Read the events of one stream, newest first, a page at a time, with who did what.
- **Personal data.** Mark a value of an event as personal, and say whose it is. It lies in a table of its own, never in the event, and one command erases a person.
- **Snapshots.** One line lets a stream of thousands of events load from its saved state. A deploy never meets an old state.
- **Tenants.** With [Tenantry](https://crates.io/crates/redhaven-tenantry), each tenant has its own streams, order, and projections.

The [showcase](https://github.com/redhaven-oss/sourcery/tree/main/examples/showcase) is a small order desk that uses each of these but the snapshots.

It needs `laravel-rust` 0.7 and Rust 1.99. Its tests run on SQLite, PostgreSQL, MySQL, and MariaDB.

## Installation

```toml
[dependencies]
laravel-rust = { version = "0.7", features = ["database-postgres"] }
redhaven-sourcery = "0.7"
serde = { version = "1", features = ["derive"] }
```

Your application's `laravel-rust` selects the database driver, and Sourcery uses it.

Add the provider to the application:

```rust,ignore
Application::configure()
    .with_providers(|providers| {
        providers.add(redhaven_sourcery::SourceryServiceProvider);
    })
```

Then write Sourcery's migrations, and run them:

```console
$ laravel sourcery:install
$ laravel migrate
```

After an update of Sourcery, run both again. `sourcery:install` writes only the migrations that your application lacks.

## Events, commands, and a projector

```rust
use laravel::db::{self, values};
use redhaven_sourcery::{Aggregate, Event, EventSet, Recorded, projector};
use serde::{Deserialize, Serialize};

#[derive(Event, Serialize, Deserialize, Debug, PartialEq)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: i64,
}

#[derive(EventSet, Debug, PartialEq)]
enum OrderEvent {
    Placed(OrderPlaced),
}

#[derive(Default)]
struct Order {
    placed: bool,
}

impl Aggregate for Order {
    const NAME: &'static str = "order";
    type Event = OrderEvent;

    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Placed(_) => self.placed = true,
        }
    }
}

impl Order {
    fn place(&self, total: i64) -> laravel::Result<Vec<OrderEvent>> {
        if self.placed {
            return Err(laravel::Error::msg("the order is placed already"));
        }
        Ok(vec![OrderPlaced { total }.into()])
    }
}

/// Keeps the application's table `orders`.
#[projector(name = "orders")]
async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    match event {
        OrderEvent::Placed(placed) => {
            db::table("orders")
                .insert(values! {
                    tenant_id: recorded.tenant.as_str(),
                    id: recorded.stream_id.as_str(),
                    total: placed.total,
                })
                .await?;
        }
    }
    Ok(())
}
```

Run a command from a controller, a job, or anywhere else in the application:

```rust,ignore
redhaven_sourcery::stream::<Order>(id).execute(|order| order.place(2500)).await?;
```

A handler writes through `laravel::db`, and does nothing outside the database: no mail, no queued job, no request to another service. A round that fails rolls back, and runs the handler again. The projectors of a tenant can commit together, so a failure of one can run the handlers of the others again.

## Start from a command

These commands write the first version of each file, and add its module to `src/lib.rs`:

```console
$ laravel make:aggregate Order
$ laravel make:projector OrderSummary Order
$ laravel make:reactor OrderMail Order
```

The aggregate comes with an event, a command, and a test. A projector or a [reactor](#a-reactor) takes the events of the aggregate that you name last. Its body is a `todo!()`, which fails at each event until you write it, so no event is lost. If it failed 10 times by then, run `laravel sourcery:restart` for the projector, or `laravel queue:retry` for the reactor.

`laravel sourcery:list` lists each projector and each reactor of your program: when it runs, its events, and its place in the code. `--json` prints the same as JSON.

## A synchronous projector

A projector runs in the background, a moment after the command. With `sync`, it runs inside `execute`, in the same transaction. The handler stays the same:

```rust,ignore
#[projector(name = "orders", sync)]
```

Use `sync` when users must see their own change on the next page, and the projector is quick. Use the background for the rest.

- A broken one stops the saves: `execute` returns its error, and appends nothing.
- A slow one slows each save. On SQLite, it slows each write of the database.
- The order holds within one stream only.
- Two saves can run it at the same time. So change a row that streams share in one statement, such as `increment`. Never read it and then write it.
- `recorded.position` is `None`. Use `recorded.id` or `recorded.version`.
- A tenant that is there when you add `sync` shows its first change a moment later. While processes of the older program still run, that can take 5 minutes. During a build or a replay, old streams show their changes later.

You can add or remove `sync` at any time, with no replay. From Sourcery 0.4, `recorded.position` is now an `Option`. While a process of 0.4 runs, ask it for no replay. After a rollback to 0.4, such a projector stands still, with a report, until you replay it.

## A reactor

A reactor does what a projector can't. Its handler runs in a job on your queue:

```rust,ignore
#[reactor(name = "order-mail")]
async fn order_mail(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    send_receipt(&recorded.stream_id, placed.total).await
}
```

- No event is lost. An event whose handler fails runs again, 10 times in all. Then it is in the queue's failed jobs, and `laravel queue:retry` runs it again.
- An effect repeats only when a process stops, runs out of time, or loses the database between the effect and the record of it, or when the handler fails after the effect. No library can close that gap, so give a payment service `recorded.id` as the idempotency key.
- The order of the events isn't kept, and a handler has 60 seconds.
- A new reactor handles the events since the first web server, queue worker, or `sourcery:work` with it started. An event that another command appended before that is an old one. A reactor never replays.

## Who did it

Say it once, as in a middleware. Each event that the request and its jobs append after that carries it:

```rust,ignore
redhaven_sourcery::metadata::add("user_id", user.id);
```

A projector or a reactor reads it:

```rust,ignore
let user: Option<i64> = recorded.metadata("user_id");
```

Sourcery adds a `correlation_id`, which the events of one request and its jobs share. An event is never deleted, and its metadata never changes, so add the ID of a user, and add a name, an email address, or an IP address only as a `Personal`.

## History

An audit screen reads the events of one stream, newest first, a page at a time:

```rust,ignore
let page = stream::<Order>(id).history(50).await?;
for past in &page {
    let user: Option<i64> = past.metadata("user_id");
    match &past.event {
        Ok(OrderEvent::Placed(placed)) => {
            println!("{} {user:?} placed {}", past.appended_at, placed.total);
        }
        Err(_) => println!("{} an event that this version can't show", past.appended_at),
    }
}
if let Some(last) = page.last() {
    let older = stream::<Order>(id).history_before(last.version, 50).await?;
    println!("the next page has {} events", older.len());
}
```

An event that your program can't read is an `Err` in its place. The others come as they are. Never show the text of the error: it can quote a personal value. Sourcery checks the tenant, and not who asks, so give the route a permission check of its own.

For a screen across streams, such as everything that user 7 did, keep a table with a projector:

```rust,ignore
#[projector(name = "activity", clear = clear_activity)]
async fn activity(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let Some(user) = recorded.metadata::<i64>("user_id") else {
        return Ok(());
    };
    let OrderEvent::Placed(placed) = event;
    db::table("activity")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            position: recorded.position,
            user_id: user,
            what: format!("placed order {} of {}", recorded.stream_id, placed.total),
        })
        .await?;
    Ok(())
}

async fn clear_activity(tenant: &str) -> laravel::Result<()> {
    db::table("activity").filter(col("tenant_id").eq(tenant)).delete().await?;
    Ok(())
}
```

With `clear`, you can change what the table holds and write it again from the first event. An erasure of a person does the same, unless the projector has an `erase`.

## Import old data

`import` brings an order of an older system in as a new stream. Each event keeps the time at which it happened:

```rust,ignore
let imported = stream::<Order>(old.id)
    .import([
        (old.placed_at, OrderPlaced { total: old.total }.into()),
        (old.shipped_at, OrderShipped {}.into()),
    ])
    .await?;
if imported == Imported::StreamExists {
    println!("the order {} is there already", old.id);
}
```

- `appended_at` is the time that you give, so your projectors put each old sale on its own day. `imported_at` is the time of the import, and it is `None` for each other event.
- No reactor handles an imported event, so no old order sends a mail.
- A stream that has events already stays as it is. So an import that stopped can run again from its start.
- Finish the deploy of a program with Sourcery 0.7.4 first. The reactors of an older one can handle an imported event.
- New events of the tenant wait behind a large import in the background, so run it at a quiet time.

## Personal data

An event stays for ever, so a value that belongs to a person never goes in it as it is. Give the value the type `Personal`, and say whose it is:

```rust,ignore
#[derive(Event, Serialize, Deserialize)]
#[event(name = "order.placed")]
struct OrderPlaced {
    total: i64,
    email: Personal<String>,
}

OrderPlaced { total, email: Personal::new(customer.id, email) }
```

The event keeps the person's ID, so use a key of your own, and never an email address. The value lies in the table `sourcery_personal_values`, and `event.email.get()` gives it back as an `Option`: `None` when the table has it no more. In a test, `Personal::erased(customer.id)` is such a value.

When a person asks for it, erase their data:

```rust,ignore
redhaven_sourcery::personal::erase(customer.id).await?;
```

Or run `laravel sourcery:erase 42 --tenant=acme`. It deletes the values and the saved states that held them, and closes the person for ever. When Sourcery had no data of the person, the command warns you, as after a typing error. The erasure also cleans your projections, so tell each projector how:

```rust,ignore
#[projector(name = "orders", erase = forget)]
async fn orders(event: OrderEvent, recorded: &Recorded) -> laravel::Result<()> {
    let OrderEvent::Placed(placed) = event;
    db::table("orders")
        .insert(values! {
            tenant_id: recorded.tenant.as_str(),
            id: recorded.stream_id.as_str(),
            total: placed.total,
            customer_id: placed.email.person(),
            email: placed.email.get(),
        })
        .await?;
    Ok(())
}

async fn forget(tenant: &str, person: &str) -> laravel::Result<()> {
    db::table("orders")
        .filter(col("tenant_id").eq(tenant) & col("customer_id").eq(person))
        .delete()
        .await?;
    Ok(())
}
```

- `clear` and `erase` run in the scope of the tenant, as the handler does. So the scopes of your tenancy package work in them.
- A projector without `erase` runs its `clear`, and writes its tables again from the first event. One with neither stops the erasure before anything changed.
- When an erasure stops in the middle, run it again.
- An older event that holds a plain value changes only when you write a function for it, with `#[event(name = "order.placed", redact = redact_placed)]`. It is the one thing that changes a stored event. A replay then reads the blank value, so link your rows by an ID, and never by an email address.
- Erase only when no process of an older version of your program runs.
- No library reaches your backups, mails, logs, queued jobs, or the copies that you made elsewhere. After you restore a backup, run the erasures since then again.

## Snapshots

A stream of 1,000 small events loads in a few milliseconds, so most aggregates need no snapshots. For streams of thousands of events, derive `PartialEq`, `Serialize`, and `Deserialize` on the aggregate, and add one line to its `impl Aggregate`:

```rust,ignore
const SNAPSHOTS: Option<Snapshots<Self>> = Snapshots::ON;
```

Sourcery then saves the state each 1,000 events, and loads only the events after it. After a deploy, each long stream loads in full once. You can delete the rows of `sourcery_snapshots` at any time. When you change stored events by hand, delete the snapshot of their stream too.

## Tests

No projector and no reactor runs in the background of a test. A `sync` projector is up to date after the command. For the others, call `project` after the commands:

```rust,ignore
stream::<Order>("7").execute(|order| order.place(2500)).await?;
redhaven_sourcery::testing::project().await?;
assert_eq!(db::table("orders").count().await?, 1);
```

`redhaven_sourcery::testing::react` runs the reactors, with no queue. `redhaven_sourcery::testing::given` tests a command without a database. `redhaven_sourcery::fold` builds an aggregate's state from a list of events, also without one. To store an event of an older shape in a test, see [`Event`](https://docs.rs/redhaven-sourcery/latest/redhaven_sourcery/trait.Event.html#an-older-event-in-a-test).

## In production

- The web server and the queue workers run the projectors. One of them at a time leads, and another takes over when it stops. An application with neither runs `laravel sourcery:work`.
- Each `laravel sourcery:work` is a worker, and all of them run projectors at once. Start it once for each worker. On SQLite, one works at a time.
  - Raise `SOURCERY_VISITS` first. More workers are for projectors that need much processor time, and for a faster recovery.
  - The visits of all workers add up, and each uses a database connection. A web server or a queue worker that leads runs projectors too.
  - More workers don't speed up one tenant.
  - When a worker dies, its tenants wait up to 30 seconds.
  - Before 0.7, only one `sourcery:work` ran projectors, and the others were spares. If you run several, you now have several workers. While a process of an earlier version leads, the others wait as spares.
- The reactors run on the queue workers, so run `laravel queue:work`. Restart the workers when you deploy a new reactor.
- `SOURCERY_VISITS` sets how many tenants run at once in a process: 8 by default. On SQLite, one runs at a time. Keep 8 when the database is near. When it is in another zone or region, try 16 to 32. Each visit uses a database connection, and too many near the database slow the saves. More visits do nothing for one tenant.
- Sourcery reports what needs you through `laravel::report`, and each report names its fix: a projector that failed 10 times and stopped, a handler that runs too long, projections that fall behind, no process that runs the projectors, and no queue worker that runs the reactors.
- `laravel sourcery:restart` starts a stopped projector again.
- After a fix of a projector, raise its revision, as in `#[projector(name = "orders", revision = 2, clear = clear_orders)]`. Sourcery then writes its tables again for each tenant, in the background. `clear_orders` deletes the tenant's rows. `laravel sourcery:replay` does the same without a change of the code, and begins within about 10 seconds. Each process must run Sourcery 0.2 before you raise the first revision.

## Not there yet

- A database for each tenant. Sourcery keeps the events of every tenant in the application's database.

[The documentation](https://docs.rs/redhaven-sourcery) says how each part works.

## License

[MIT](LICENSE)
