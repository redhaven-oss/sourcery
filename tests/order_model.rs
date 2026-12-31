//! A model of the order of each tenant's events: appends, steps that give the events their
//! positions, and readers that keep a position. Stateright checks the properties in each order of
//! their statements.
//!
//! A step of the model is one statement or one commit. A plain read sees only committed rows. A
//! write locks its rows until its transaction ends, and another write of those rows waits, as on
//! PostgreSQL, MySQL and MariaDB. A transaction can commit at any later step. A step of the order
//! can stop at any statement of its round, and its transaction rolls back: so the model has each
//! error of the database there, as MariaDB's error 1020. The clock of a client can be behind
//! another's, so the IDs of events are in no order of their commits. The delete of a tenant
//! deletes its rows of each table, in one transaction, in Tenantry's order or the reverse one. On
//! PostgreSQL its delete skips the rows of transactions that are still open, and on `InnoDB` it
//! waits for them. The model is of a server: on SQLite, one transaction writes at a time, which is
//! one of the orders of the model.
//!
//! `LOCKS` names the test on a real server that proves what the model takes of each statement.
//!
//! The doc of each statement names the functions of src/ that send it. `tests/architecture.rs`
//! checks that they exist, and that `AWAITS` has the `.await`s that they have in src/.
//! `the_step_sends_the_statements_of_the_model` checks the SQL of each statement of a step, from
//! `STATEMENTS`, on the database of the test.
//!
//! A `limit!` scenario breaks one property: a limit of the order that the crate's docs name. A
//! `broken!` scenario removes one rule of the step, and shows the properties that break then.

mod common;

use std::collections::BTreeSet;

use common::deployment::{Deployment, driver};
use common::scoped::position;
use common::{Order, attempts};
use laravel::db::Driver;
use redhaven_sourcery::__private::LIMITS;
use redhaven_sourcery::stream;
use stateright::{Checker, Expectation, Model, Property};

/// The `async fn`s of src/ that the functions of the model call, and that the model has no step
/// of their own for, each with why. `tests/architecture.rs` fails on a call of any other `async fn`
/// of src/ that no doc of the model names.
#[expect(dead_code, reason = "tests/architecture.rs reads it")]
const OUTSIDE_THE_MODEL: &[(&str, &str)] = &[
    (
        "order::first_of_round",
        "It sends one statement only on a slot's connection, first in the round's transaction. \
         On PostgreSQL it reads the session's PID and the clock and sets the transaction's lock \
         and idle limits. On MySQL and MariaDB it reads the session's ID and its lock wait \
         timeout. It locks no row and reads no table of the order.",
    ),
    (
        "lease::watch",
        "It resolves the watch of the lease and, at most once a minute, starts a background task \
         that reads the one row of `sourcery_poller`, before the append's transaction. It locks \
         no row and reads no table of the order.",
    ),
    (
        "queue::signal",
        "It inserts one row of `sourcery_signals`, a central table that no statement of the step \
         reads or locks. The row of each append is new, so it waits on no other row.",
    ),
    (
        "projector::project",
        "It sends no statement in a program without a `sync` projector. Else it runs after the \
         append's own inserts, in the append's transaction. It reads the head without a lock, \
         locks the tenant's row of `sourcery_gates`, and inserts rows of `sourcery_checkpoints` \
         and `sourcery_projected`. No statement of the step locks or writes those tables. A handler \
         that fails rolls the append back, as a failed commit does.",
    ),
    (
        "snapshot::build",
        "It reads the program's own file, once in a process, before the append's transaction. It \
         sends no statement.",
    ),
    (
        "snapshot::find",
        "It reads one row of `sourcery_snapshots`, without a lock, and only for an aggregate with \
         snapshots. No statement of the step reads or locks that table.",
    ),
    (
        "marker::put_back",
        "It reads rows of `sourcery_personal_values`, and which of their people are erased, without a \
         lock, and only for events that refer to them. The values commit with their event, and no \
         statement of the step reads or locks those tables.",
    ),
    (
        "marker::admit",
        "It sends no statement for an append without a personal value. Else it locks the rows of the \
         append's people in `sourcery_people`, or inserts them, before the append locks another row. \
         The delete of a tenant deletes that table before the tables that an append writes, so it \
         waits for the append there and holds nothing that the append needs. No statement of the \
         step reads or locks that table.",
    ),
    (
        "marker::add",
        "It inserts new rows of `sourcery_personal_values`, with the new events' IDs in the key, so \
         it waits on no other append. No statement of the step reads or locks that table.",
    ),
];

/// What the model takes of each statement: what it locks, what it waits for, and what it sees,
/// with the tests that prove it on PostgreSQL, MySQL and MariaDB, by the path of their file. Each
/// statement of `At` has an entry. `tests/architecture.rs` fails on a statement without one, and
/// on a test that its file doesn't have.
#[expect(dead_code, reason = "tests/architecture.rs reads it")]
const LOCKS: &[(&str, &str, &[&str])] = &[
    (
        "Load",
        "reads the committed events of the stream, without a lock",
        &["tests/production.rs::many_writers_of_one_stream_append_each_version_once"],
    ),
    (
        "InsertEvents",
        "locks its new rows alone; a second writer of one version waits for the first, then fails \
         on the unique key",
        &[
            "tests/production.rs::many_writers_of_one_stream_append_each_version_once",
            "tests/conflict.rs::the_unique_index_stops_a_second_writer_of_one_version",
        ],
    ),
    (
        "InsertEvents",
        "on MySQL and MariaDB, waits until the delete of a tenant ends, when that delete runs at \
         REPEATABLE READ and the new key falls in a gap at the edge of the deleted tenant's rows",
        &[
            "tests/order.rs::at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends",
            "tests/order.rs::at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round",
        ],
    ),
    (
        "Add",
        "locks its new rows alone, and waits for no step whose batch is 1 to the most events, \
         with one tenant or two, with each row of the table in the batch, and with an open append",
        &[
            "tests/order.rs::a_step_of_a_batch_that_is_the_whole_table_locks_its_rows_alone_and_waits_for_no_append",
            "tests/order.rs::no_append_waits_for_a_step_that_is_open_and_a_step_waits_for_no_open_append",
        ],
    ),
    (
        "Add",
        "on MySQL and MariaDB, waits until the delete of a tenant ends, when that delete runs at \
         REPEATABLE READ and the new key falls in a gap at the edge of the deleted tenant's rows, \
         or the delete's plan scans the table; at READ COMMITTED no append of another tenant waits",
        &[
            "tests/order.rs::at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends",
            "tests/order.rs::at_repeatable_read_a_delete_that_scans_the_table_makes_each_append_wait_and_each_step_busy",
            "tests/order.rs::at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round",
        ],
    ),
    (
        "CommitAppend",
        "makes the rows of the append seen by each later read, with their keys",
        &[
            "tests/order.rs::an_append_that_commits_after_a_step_gets_a_later_position_and_no_reader_skips_it",
        ],
    ),
    (
        "HasWork",
        "reads the committed rows without a position, without a lock",
        &["tests/order.rs::a_step_without_events_to_move_sends_one_read_and_opens_no_transaction"],
    ),
    (
        "Exists",
        "reads the committed head, without a lock",
        &[
            "tests/order.rs::a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails",
        ],
    ),
    (
        "Create",
        "inserts the head; a second insert waits for the first, then fails on the key, and the \
         step goes on",
        &[
            "tests/order.rs::a_step_whose_head_another_writer_creates_at_the_same_moment_still_moves",
        ],
    ),
    (
        "Create",
        "on MySQL and MariaDB, waits until the delete of the tenant before it ends, when that \
         delete runs at REPEATABLE READ",
        &[
            "tests/order.rs::at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends",
            "tests/order.rs::at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round",
        ],
    ),
    (
        "Lock",
        "locks the head alone, and skips a head that another transaction holds or deletes",
        &[
            "tests/order.rs::two_steps_of_one_tenant_at_once_one_moves_and_the_other_leaves_at_once",
            "tests/order.rs::a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails",
            "with-tenantry/tests/tenantry.rs::a_step_during_the_delete_of_its_tenant_ends_at_once_and_the_delete_never_fails",
        ],
    ),
    (
        "Read",
        "reads the committed rows without a position, and whether each has its event, without a \
         lock",
        &[
            "tests/order.rs::an_append_that_commits_after_a_step_gets_a_later_position_and_no_reader_skips_it",
            "tests/order.rs::a_row_whose_event_is_gone_is_removed_and_gets_no_position",
        ],
    ),
    (
        "Claim",
        "locks the rows of the batch alone, by the primary key, and skips each that another \
         transaction holds; MariaDB fails it with 1020 instead, and the round rolls back, busy",
        &[
            "tests/order.rs::a_round_whose_row_another_writer_holds_changes_nothing_and_waits_for_no_lock",
            "tests/order.rs::a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails",
            "tests/order.rs::a_step_of_a_batch_that_is_the_whole_table_locks_its_rows_alone_and_waits_for_no_append",
            "tests/order.rs::at_repeatable_read_a_delete_that_scans_the_table_makes_each_append_wait_and_each_step_busy",
            "tests/order.rs::a_round_inside_the_caller_s_transaction_returns_the_error_that_ended_that_transaction",
        ],
    ),
    (
        "Claim",
        "on MySQL and MariaDB, the lock of a row at the end of a page of the index locks the gap \
         after it too: an insert of a key in that gap waits for one open round, and no longer",
        &[
            "tests/order.rs::an_insert_below_a_key_of_a_round_waits_only_at_the_end_of_a_page_and_only_for_that_round",
        ],
    ),
    (
        "Insert",
        "locks its new positions alone, and waits for no delete of the tenant, which reaches the \
         head or the rows without a position first",
        &[
            "tests/order.rs::a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails",
            "tests/order.rs::the_delete_of_a_tenant_waits_for_a_step_that_holds_its_rows_and_then_deletes_them",
        ],
    ),
    (
        "Insert",
        "on MySQL and MariaDB, waits until the delete of the tenant after it ends, when that \
         delete runs at REPEATABLE READ; when the delete then waits for the round's rows, the \
         database ends the round in a deadlock, the round changes nothing, and the step is busy; \
         past the lock wait timeout the step returns the database's error, and the round changes \
         nothing",
        &[
            "tests/order.rs::at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends",
            "tests/order.rs::a_deadlock_with_the_delete_of_the_tenant_beside_it_ends_the_round_as_busy_and_changes_nothing",
            "tests/order.rs::on_postgresql_a_round_that_the_database_ends_in_a_deadlock_is_busy_and_changes_nothing",
            "tests/order.rs::a_round_that_waits_past_the_lock_timeout_is_the_database_s_error_and_changes_nothing",
            "tests/order.rs::at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round",
            "tests/order.rs::appends_and_steps_keep_each_order_whole_while_the_tenants_beside_them_come_and_go",
        ],
    ),
    (
        "Delete",
        "deletes the rows that the claim locked, by the primary key, and locks nothing more",
        &[
            "tests/order.rs::a_step_of_a_batch_that_is_the_whole_table_locks_its_rows_alone_and_waits_for_no_append",
        ],
    ),
    (
        "Update",
        "writes the head that the round locked",
        &[
            "tests/order.rs::a_step_of_a_batch_that_is_the_whole_table_locks_its_rows_alone_and_waits_for_no_append",
        ],
    ),
    (
        "Commit",
        "commits the round's positions, its deletes and its head together",
        &["tests/order.rs::a_step_that_fails_at_any_statement_changes_nothing"],
    ),
    (
        "Reading",
        "reads the committed positions after the reader's, without a lock",
        &[
            "tests/order.rs::a_reader_reads_the_events_after_its_position_in_order_and_stops_at_a_gap",
        ],
    ),
    (
        "Deleting",
        "locks the tenant's rows of one table, and waits for each that another transaction \
         holds; on PostgreSQL it skips the rows of open inserts",
        &[
            "tests/order.rs::the_delete_of_a_tenant_waits_for_a_step_that_holds_its_rows_and_then_deletes_them",
            "with-tenantry/tests/tenantry.rs::the_delete_of_a_tenant_waits_for_a_round_of_its_step_and_then_deletes_its_rows",
        ],
    ),
    (
        "Deleting",
        "on MySQL and MariaDB at REPEATABLE READ, locks the gaps at both edges of the tenant's \
         rows in each index, and each row and gap of a table whose plan scans it, until the delete \
         ends; at READ COMMITTED it locks the tenant's rows alone; PostgreSQL locks no gap",
        &[
            "tests/order.rs::at_repeatable_read_the_delete_of_a_tenant_makes_an_insert_beside_its_rows_wait_until_it_ends",
            "tests/order.rs::at_repeatable_read_a_delete_that_scans_the_table_makes_each_append_wait_and_each_step_busy",
            "tests/order.rs::at_read_committed_the_delete_of_a_tenant_makes_no_other_tenant_wait_and_ends_no_round",
        ],
    ),
    (
        "CommitDelete",
        "removes the rows that the delete locked",
        &[
            "tests/order.rs::a_step_during_the_delete_of_its_tenant_waits_for_no_lock_and_the_delete_never_fails",
        ],
    ),
];

/// The calls that each function of the model awaits, in the order of its code. Another task can
/// run at each `.await`, so the steps of the model follow them. `tests/architecture.rs` reads the
/// same list from src/, and fails when the code changes. Then change the model first, and this
/// list after it.
#[expect(dead_code, reason = "tests/architecture.rs reads it")]
const AWAITS: &[(&str, &[&str])] = &[
    ("order::add", &["insert"]),
    ("order::claim", &["select_as", "get"]),
    ("order::create", &["transaction(insert)", "insert", "last"]),
    ("order::exists", &["exists"]),
    ("order::has_work", &["exists"]),
    ("order::in_order", &["put_back"]),
    (
        "order::position",
        &[
            "has_work",
            "exists",
            "create",
            "transaction(round_of)",
            "round_of",
        ],
    ),
    ("order::read_in", &["rows_from", "in_order"]),
    ("order::remove", &["statement", "delete"]),
    ("order::round", &["transaction(round_of)", "round_of"]),
    (
        "order::round_of",
        &[
            "first_of_round",
            "first",
            "exists",
            "get",
            "claim",
            "insert",
            "remove",
            "update",
            "last",
        ],
    ),
    ("order::rows_from", &["get"]),
    (
        "store::Stream::decide",
        &[
            "exists", "load", "admit", "insert", "add", "add", "signal", "project",
        ],
    ),
    ("store::Stream::exists", &["exists"]),
    (
        "store::Stream::append",
        &[
            "watch",
            "build",
            "transaction(decide)",
            "decide",
            "last",
            "sleep",
            "save",
        ],
    ),
    ("store::Stream::load", &["find", "get", "put_back"]),
];

/// The SQL of each statement of a step, as the database gets it: in lower case, without quotes
/// around names, and with `?` for each value. The rows of one insert, and the keys of one delete,
/// are each one statement. On SQLite, the lock is the read without its `for update skip locked`,
/// and a round has no claim: one transaction writes at a time. MySQL and MariaDB get the claim and
/// the delete of `INNODB`.
const STATEMENTS: &[(At, &str)] = &[
    (
        At::HasWork,
        "select exists(select * from sourcery_unpositioned where tenant_id = ?) as exists",
    ),
    (
        At::Exists,
        "select exists(select * from sourcery_heads where tenant_id = ?) as exists",
    ),
    (
        At::Create,
        "insert into sourcery_heads (tenant_id, position) values (?, ?)",
    ),
    (
        At::Lock,
        "select position from sourcery_heads where tenant_id = ? limit 1 for update skip locked",
    ),
    (
        At::Read,
        "select sourcery_unpositioned.id, sourcery_unpositioned.event_id, sourcery_events.id from \
         sourcery_unpositioned left join sourcery_events on sourcery_events.id = \
         sourcery_unpositioned.event_id where sourcery_unpositioned.tenant_id = ? order by \
         sourcery_unpositioned.id asc limit ?",
    ),
    (
        At::Claim,
        "select id from sourcery_unpositioned where tenant_id = ? and id in (?) for update skip \
         locked",
    ),
    (
        At::Insert,
        "insert into sourcery_positions (tenant_id, position, event_id) values (?, ?, ?)",
    ),
    (
        At::Delete,
        "delete from sourcery_unpositioned where tenant_id = ? and id in (?)",
    ),
    (
        At::Update,
        "update sourcery_heads set position = ? where tenant_id = ?",
    ),
];

/// The claim and the delete of a round on MySQL and MariaDB, by the primary key alone.
const INNODB: [(At, &str); 2] = [
    (
        At::Claim,
        "select u.id from sourcery_unpositioned as u force index (primary) where u.tenant_id = ? \
         and u.id in (?) for update skip locked",
    ),
    (
        At::Delete,
        "delete u from sourcery_unpositioned as u force index (primary) where u.tenant_id = ? and \
         u.id in (?)",
    ),
];

type Tenant = u8;
/// A key of an index whose first column is the tenant's ID, as `InnoDB` orders it.
type IndexKey = (Tenant, u8, u8);
type Key = u8;
/// The ID of an event, as its client made it.
type Id = i8;
/// A task, by its place in `Order::tasks`.
type TaskId = u8;

/// The key of `sourcery_unpositioned` above each other: the supremum of `InnoDB`.
const SUPREMUM: Key = Key::MAX;

/// Where the database takes the keys of `sourcery_unpositioned` from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keys {
    /// One primary: each key is higher than each key before it.
    OnePrimary,
    /// Two primaries, as in a Galera cluster: each takes every second key. A task writes to the
    /// primary of its parity.
    TwoPrimaries,
}

/// A rule of the step that a `broken!` scenario removes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rule {
    /// The lock of the head: the step reads its head without a lock.
    HeadLock,
    /// The read of each row without a position: the step reads only the keys after the last key
    /// that it moved, as with a cursor on the key.
    EachRow,
    /// The order of the keys: the step reads its batch in the order of the events' IDs.
    KeyOrder,
    /// The delete by the keys of the batch: the step deletes each row up to its last key.
    DeleteByKeys,
    /// The claim of the batch: the step deletes its rows without a claim first, and waits for a
    /// row that another transaction holds.
    Claim,
}

/// What the delete of a tenant sees of the rows of transactions that are still open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engine {
    /// It waits for them, and deletes them after their commit, and it locks the gap after the
    /// tenant's positions, as `InnoDB` does.
    InnoDb,
    /// It skips them, as PostgreSQL does.
    Postgres,
}

/// The isolation of the delete of a tenant on `InnoDB`. PostgreSQL locks no gap at either.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Isolation {
    /// `InnoDB` locks the gaps at both edges of the tenant's rows in each index, and each row and
    /// gap of a table whose plan scans it.
    RepeatableRead,
    /// `InnoDB` locks the tenant's rows alone.
    ReadCommitted,
}

/// A table of the order, in the order of a delete of a tenant.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Table {
    Events,
    Heads,
    Positions,
    Unpositioned,
}

/// The order of the names of the tables, as Tenantry deletes the rows of a tenant.
const TENANTRY: [Table; 4] = [
    Table::Events,
    Table::Heads,
    Table::Positions,
    Table::Unpositioned,
];

/// The reverse order.
const REVERSE: [Table; 4] = [
    Table::Unpositioned,
    Table::Positions,
    Table::Heads,
    Table::Events,
];

/// An order that reaches the positions first: what the step can't stand.
const POSITIONS_FIRST: [Table; 4] = [
    Table::Positions,
    Table::Unpositioned,
    Table::Heads,
    Table::Events,
];

/// What a task of the model does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    /// An append of `events` events to the stream `stream` of the tenant.
    Append {
        tenant: Tenant,
        stream: u8,
        events: u8,
    },
    /// A step of the tenant's order, with `events` events in each round, and `rounds` rounds at
    /// most. It can stop at any statement of a round.
    Step {
        tenant: Tenant,
        events: u8,
        rounds: u8,
    },
    /// A reader of the tenant's order.
    Reader { tenant: Tenant },
    /// The delete of the tenant: of its rows of each table, in the order of `tables`, in one
    /// transaction. With `head`, a step gave the tenant its head before. With `scan`, its plan
    /// scans the whole of `sourcery_unpositioned`, as when the tenant holds most of its rows.
    Delete {
        tenant: Tenant,
        tables: [Table; 4],
        head: bool,
        isolation: Isolation,
        scan: bool,
    },
    /// The step of the tenant's order that runs after each other task ends, until no event waits.
    Last { tenant: Tenant },
}

impl Work {
    fn tenant(self) -> Tenant {
        match self {
            Self::Append { tenant, .. }
            | Self::Step { tenant, .. }
            | Self::Reader { tenant }
            | Self::Delete { tenant, .. }
            | Self::Last { tenant } => tenant,
        }
    }

    fn is_step(self) -> bool {
        matches!(self, Self::Step { .. } | Self::Last { .. })
    }

    /// The events of each round, and the rounds, of a step.
    fn limits(self) -> (u8, u8) {
        match self {
            Self::Step { events, rounds, .. } => (events, rounds),
            _ => (u8::MAX, u8::MAX),
        }
    }
}

/// The next statement of a task.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum At {
    /// The read of the stream's events: `store::Stream::load`, in `store::Stream::decide`, in a
    /// transaction of `store::Stream::append`. An import reads whether there is one instead, without
    /// a lock too: `store::Stream::exists`.
    Load,
    /// The insert of the events, in `store::Stream::decide`.
    InsertEvents,
    /// The insert of a row without a position for each event, in `order::add`.
    Add,
    /// The commit of the append's transaction, in `store::Stream::append`.
    CommitAppend,
    /// The read of whether the tenant has a row without a position: `order::has_work`, in
    /// `order::position`. Without one, the step ends.
    HasWork,
    /// The read of whether the tenant has a head: `order::exists`.
    Exists,
    /// The insert of the head at the position 0, on its own: `order::create`. A head that
    /// another step inserted first is a duplicate, and the step goes on.
    Create,
    /// The first statement of a round, in a transaction of its own: the read of the head with a
    /// lock, which skips a head that another transaction holds. `order::round_of`, in
    /// `order::position` and in `order::round`. Without the head, the read of whether it exists,
    /// `order::exists`, tells a head that another holds from no head.
    Lock,
    /// The read of the batch, without a lock, in the order of the keys, with whether each row has
    /// its event.
    Read,
    /// The lock of the batch's rows, by their keys, which skips each row that another
    /// transaction holds: `order::claim`. With fewer rows, the round rolls back, and is busy.
    Claim,
    /// The insert of the positions after the head, for the rows with their events, in the order
    /// of the batch.
    Insert,
    /// The delete of the batch's rows, by their keys: `order::remove`.
    Delete,
    /// The update of the head to the last position.
    Update,
    /// The commit of the round. A round that filled its batch is followed by another, up to the
    /// step's rounds.
    Commit,
    /// The read of the order after the reader's position: `order::read_in`, with the query of
    /// `order::rows_from` and the checks of `order::in_order`.
    Reading,
    /// The delete of the tenant's rows of the table at `Task::tables` of the delete's order.
    Deleting,
    /// The commit of the delete of the tenant.
    CommitDelete,
    Done(End),
}

impl At {
    /// Whether a step is in a round: after its lock, before its commit ends.
    fn in_round(self) -> bool {
        matches!(
            self,
            Self::Read | Self::Claim | Self::Insert | Self::Delete | Self::Update | Self::Commit
        )
    }
}

/// How a task ended.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum End {
    Committed,
    /// Another append wrote the version first.
    Conflict,
    /// The step had no event to move, or moved each.
    Moved,
    /// Another transaction held the head.
    Taken,
    /// Another transaction held a row of the batch, and the round rolled back.
    Busy,
    /// The tenant had no head.
    NoHead,
    /// The database stopped the task, which rolled back: a duplicate key, or a deadlock.
    Failed,
    /// The database stopped the task in a deadlock with a step, and it rolled back.
    FailedWithAStep,
    /// The database ended the step's round in a deadlock, and the round rolled back: the step is
    /// busy.
    Deadlocked,
    Stopped,
}

/// A row of a table, with the transaction that inserted it until that commits, and the one that
/// deletes it until that commits.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Row<T> {
    value: T,
    writer: Option<TaskId>,
    deleter: Option<TaskId>,
}

impl<T> Row<T> {
    fn committed(&self) -> bool {
        self.writer.is_none()
    }

    /// The task that holds a lock on the row, other than `task`.
    fn locked_by(&self, task: TaskId) -> Option<TaskId> {
        [self.writer, self.deleter]
            .into_iter()
            .flatten()
            .find(|&holder| holder != task)
    }
}

/// A row of `sourcery_events`.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Event {
    tenant: Tenant,
    stream: u8,
    version: u8,
    id: Id,
}

/// A row of `sourcery_unpositioned`.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Unpositioned {
    tenant: Tenant,
    key: Key,
    id: Id,
}

/// A row of `sourcery_positions`.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Positioned {
    tenant: Tenant,
    position: i8,
    id: Id,
}

/// A row of `sourcery_heads`. A head is inserted on its own, so it is committed.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Head {
    tenant: Tenant,
    position: i8,
    /// The last key that a step moved, for the rule `EachRow` alone.
    last_key: Key,
    /// The task that holds the row's lock: a step, or the delete of the tenant.
    holder: Option<TaskId>,
    /// The delete of the tenant holds the lock, and removes the row when it commits.
    deleted: bool,
    /// The position and the last key that the holder's update writes when it commits.
    update: Option<(i8, Key)>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Task {
    at: At,
    /// An append: the last version of the stream, from its read.
    version: u8,
    /// A step: the head's position, from its lock.
    head: i8,
    /// A step: the key and the event of each row of its batch, and whether the event exists.
    batch: Vec<(Key, Id, bool)>,
    /// A delete of a tenant: the tables that it deleted from.
    tables: u8,
    /// A step: its committed rounds.
    rounds: u8,
    /// A reader: its position.
    position: i8,
    /// A reader: each event that it read, in the order of its reads.
    read: Vec<Id>,
    /// A reader: it found a position without an event, before a later position.
    gap: bool,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct State {
    tasks: Vec<Task>,
    events: Vec<Row<Event>>,
    unpositioned: Vec<Row<Unpositioned>>,
    positions: Vec<Row<Positioned>>,
    heads: Vec<Head>,
    /// The gaps that a delete by a range locks: each key up to the bound, of each tenant.
    ranges: Vec<(TaskId, Key)>,
    /// The gaps at both edges of a tenant's rows in the index of a table, that the delete of the
    /// tenant locks on `InnoDB` at REPEATABLE READ: from the last key of a tenant before it to the
    /// first key of a tenant after it.
    gaps: Vec<(TaskId, Tenant, Table)>,
    /// The deletes that lock each row and each gap of `sourcery_unpositioned`, as a scan of the
    /// whole table does on `InnoDB` at REPEATABLE READ.
    scans: Vec<TaskId>,
    /// The next key of each primary.
    keys: [Key; 2],
    /// The clock of the clients: the next ID of an event.
    clock: Id,
    /// A step stopped already. One stop covers each statement, at less cost.
    stopped: bool,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Action {
    /// The task's next statement.
    Run(TaskId),
    /// The task's next statement, from a client whose clock is behind: the IDs of its events are
    /// below each ID before them. An insert of events alone has it.
    Behind(TaskId),
    /// The step stops, and its transaction rolls back.
    Stop(TaskId),
    /// The database stops a task that waits in a deadlock, and its transaction rolls back.
    Deadlock(TaskId),
}

struct OrderModel {
    tasks: Vec<Work>,
    keys: Keys,
    engine: Engine,
    broken: Option<Rule>,
}

impl OrderModel {
    fn new(tasks: &[Work], keys: Keys, engine: Engine, broken: Option<Rule>) -> Self {
        let mut tasks = tasks.to_vec();
        let tenants: BTreeSet<Tenant> = tasks.iter().map(|work| work.tenant()).collect();
        tasks.extend(tenants.into_iter().map(|tenant| Work::Last { tenant }));
        Self {
            tasks,
            keys,
            engine,
            broken,
        }
    }

    /// Whether a delete of `tenant` is among the tasks.
    fn deletes(&self, tenant: Tenant) -> bool {
        self.tasks
            .iter()
            .any(|work| matches!(work, Work::Delete { .. }) && work.tenant() == tenant)
    }

    /// The isolation of the delete `task`.
    fn isolation(&self, task: TaskId) -> Isolation {
        match self.work(task) {
            Work::Delete { isolation, .. } => isolation,
            _ => Isolation::RepeatableRead,
        }
    }

    /// Whether the plan of the delete `task` scans the whole of `sourcery_unpositioned`.
    fn scans(&self, task: TaskId) -> bool {
        matches!(self.work(task), Work::Delete { scan: true, .. })
    }

    fn breaks(&self, rule: Rule) -> bool {
        self.broken == Some(rule)
    }

    fn work(&self, task: TaskId) -> Work {
        self.tasks[usize::from(task)]
    }

    fn ids(&self) -> impl Iterator<Item = TaskId> {
        (0..self.tasks.len()).map(|task| u8::try_from(task).unwrap())
    }
}

impl State {
    fn task(&self, task: TaskId) -> &Task {
        &self.tasks[usize::from(task)]
    }

    fn task_mut(&mut self, task: TaskId) -> &mut Task {
        &mut self.tasks[usize::from(task)]
    }

    fn head(&self, tenant: Tenant) -> Option<&Head> {
        self.heads.iter().find(|head| head.tenant == tenant)
    }

    fn head_mut(&mut self, tenant: Tenant) -> &mut Head {
        self.heads
            .iter_mut()
            .find(|head| head.tenant == tenant)
            .expect("a head")
    }

    /// Whether each task ended, but the readers.
    fn writers_ended(&self, model: &OrderModel) -> bool {
        model.ids().all(|task| {
            matches!(model.work(task), Work::Reader { .. })
                || matches!(self.task(task).at, At::Done(_))
        })
    }

    /// Whether each task but the last steps and the readers ended.
    fn others_ended(&self, model: &OrderModel) -> bool {
        model.ids().all(|task| {
            matches!(model.work(task), Work::Reader { .. } | Work::Last { .. })
                || matches!(self.task(task).at, At::Done(_))
        })
    }

    /// The committed positions of `tenant`, in their order.
    fn order(&self, tenant: Tenant) -> Vec<Positioned> {
        let mut order: Vec<Positioned> = self
            .positions
            .iter()
            .filter(|row| row.committed() && row.value.tenant == tenant)
            .map(|row| row.value)
            .collect();
        order.sort_by_key(|row| row.position);
        order
    }

    fn event(&self, id: Id) -> Option<Event> {
        self.events
            .iter()
            .find(|row| row.value.id == id)
            .map(|row| row.value)
    }

    /// The tenants of the events that no task of the model deletes.
    fn tenants(&self, model: &OrderModel) -> BTreeSet<Tenant> {
        self.events
            .iter()
            .map(|row| row.value.tenant)
            .filter(|&tenant| !model.deletes(tenant))
            .collect()
    }

    /// The table that the delete `task` deletes from next.
    fn table(&self, model: &OrderModel, task: TaskId) -> Table {
        let Work::Delete { tables, .. } = model.work(task) else {
            unreachable!()
        };
        tables[usize::from(self.task(task).tables)]
    }

    /// The task, other than `task`, whose lock the next statement of `task` waits for.
    #[expect(clippy::too_many_lines, reason = "one arm for each statement")]
    fn waits_for(&self, model: &OrderModel, task: TaskId) -> Option<TaskId> {
        let state = self.task(task);
        let work = model.work(task);
        let tenant = work.tenant();
        let range = |key: Key| {
            self.ranges
                .iter()
                .find(|&&(holder, bound)| holder != task && key <= bound)
                .map(|&(holder, _)| holder)
        };
        let gap = |table: Table, key: IndexKey| self.locked_gap(task, table, key);
        match state.at {
            At::InsertEvents => {
                let Work::Append { stream, events, .. } = work else {
                    unreachable!()
                };
                let versions = state.version + 1..=state.version + events;
                self.events
                    .iter()
                    .filter(|row| {
                        row.value.tenant == tenant
                            && row.value.stream == stream
                            && versions.contains(&row.value.version)
                    })
                    .find_map(|row| row.locked_by(task))
                    .or_else(|| {
                        versions
                            .clone()
                            .find_map(|version| gap(Table::Events, (tenant, stream, version)))
                    })
            }
            At::Add => {
                let Work::Append { events, .. } = work else {
                    unreachable!()
                };
                let keys = self.next_keys(model, task, events);
                keys.iter()
                    .copied()
                    .find_map(range)
                    .or_else(|| {
                        keys.iter()
                            .find_map(|&key| gap(Table::Unpositioned, (tenant, key, 0)))
                    })
                    .or_else(|| self.scans.iter().copied().find(|&holder| holder != task))
            }
            At::Insert => {
                let found = state.batch.iter().filter(|&&(.., found)| found);
                let positions: Vec<(i8, Id)> = (state.head + 1..)
                    .zip(found)
                    .map(|(position, &(_, id, _))| (position, id))
                    .collect();
                positions
                    .iter()
                    .find_map(|&(position, id)| {
                        self.positions
                            .iter()
                            .filter(|row| {
                                row.value.tenant == tenant
                                    && (row.value.position == position || row.value.id == id)
                            })
                            .find_map(|row| row.locked_by(task))
                    })
                    .or_else(|| {
                        positions.iter().find_map(|&(position, _)| {
                            gap(Table::Positions, (tenant, position.unsigned_abs(), 0))
                        })
                    })
            }
            At::Delete if model.breaks(Rule::DeleteByKeys) => {
                let bound = self.range_bound(state);
                self.unpositioned
                    .iter()
                    .filter(|row| row.value.key <= bound)
                    .find_map(|row| row.locked_by(task))
                    .or_else(|| {
                        self.ranges
                            .iter()
                            .find(|&&(holder, _)| holder != task)
                            .map(|&(holder, _)| holder)
                    })
            }
            At::Delete => state.batch.iter().find_map(|&(key, ..)| {
                self.unpositioned
                    .iter()
                    .filter(|row| row.value.key == key)
                    .find_map(|row| row.locked_by(task))
                    .or_else(|| range(key))
            }),
            At::Update => self
                .head(tenant)
                .and_then(|head| head.holder)
                .filter(|&holder| holder != task),
            At::Create => gap(Table::Heads, (tenant, 0, 0)),
            At::Deleting => {
                let skips = model.engine == Engine::Postgres;
                let held = |writer: Option<TaskId>, deleter: Option<TaskId>| {
                    let writer = writer.filter(|_| !skips);
                    [writer, deleter]
                        .into_iter()
                        .flatten()
                        .find(|&holder| holder != task)
                };
                match self.table(model, task) {
                    Table::Events => self
                        .events
                        .iter()
                        .filter(|row| row.value.tenant == tenant)
                        .find_map(|row| held(row.writer, row.deleter)),
                    Table::Unpositioned if model.scans(task) => self
                        .unpositioned
                        .iter()
                        .find_map(|row| held(row.writer, row.deleter)),
                    Table::Unpositioned => self
                        .unpositioned
                        .iter()
                        .filter(|row| row.value.tenant == tenant)
                        .find_map(|row| held(row.writer, row.deleter)),
                    Table::Positions => self
                        .positions
                        .iter()
                        .filter(|row| row.value.tenant == tenant)
                        .find_map(|row| held(row.writer, row.deleter)),
                    Table::Heads => self
                        .head(tenant)
                        .and_then(|head| head.holder)
                        .filter(|&holder| holder != task),
                }
            }
            _ => None,
        }
    }

    /// The keys of the index of `table` that a delete of a tenant reads: its rows, in the order of
    /// the index, from the tenant on.
    fn index_keys(&self, table: Table) -> Vec<IndexKey> {
        match table {
            Table::Events => self
                .events
                .iter()
                .map(|row| (row.value.tenant, row.value.stream, row.value.version))
                .collect(),
            Table::Unpositioned => self
                .unpositioned
                .iter()
                .map(|row| (row.value.tenant, row.value.key, 0))
                .collect(),
            Table::Positions => self
                .positions
                .iter()
                .map(|row| (row.value.tenant, row.value.position.unsigned_abs(), 0))
                .collect(),
            Table::Heads => self.heads.iter().map(|head| (head.tenant, 0, 0)).collect(),
        }
    }

    /// The delete, other than `task`, that locks the gap of the index of `table` where the key
    /// `key` goes: between the last key of a tenant before the deleted tenant and the first key of
    /// a tenant after it.
    fn locked_gap(&self, task: TaskId, table: Table, key: IndexKey) -> Option<TaskId> {
        let keys = self.index_keys(table);
        self.gaps
            .iter()
            .filter(|&&(holder, _, locked)| holder != task && locked == table)
            .find(|&&(_, deleted, _)| {
                let after = keys.iter().filter(|key| key.0 < deleted).max();
                let before = keys.iter().filter(|key| key.0 > deleted).min();
                after.is_none_or(|after| *after < key) && before.is_none_or(|before| key < *before)
            })
            .map(|&(holder, ..)| holder)
    }

    /// The bound of the gap that a delete by a range locks: the first key after the batch's last
    /// key, of any tenant, as the next-key lock of `InnoDB` takes it.
    fn range_bound(&self, task: &Task) -> Key {
        let last = task.batch.iter().map(|&(key, ..)| key).max().unwrap_or(0);
        self.unpositioned
            .iter()
            .map(|row| row.value.key)
            .filter(|&key| key > last)
            .min()
            .unwrap_or(SUPREMUM)
    }

    /// The keys that the next insert of `events` rows of `task` takes.
    fn next_keys(&self, model: &OrderModel, task: TaskId, events: u8) -> Vec<Key> {
        match model.keys {
            Keys::OnePrimary => (self.keys[0]..self.keys[0] + events).collect(),
            Keys::TwoPrimaries => {
                let primary = task % 2;
                let next = self.keys[usize::from(primary)];
                (0..events)
                    .map(|row| 2 * (next + row) + primary + 1)
                    .collect()
            }
        }
    }

    /// The tasks that wait, each with the task that it waits for.
    fn waits(&self, model: &OrderModel) -> Vec<(TaskId, TaskId)> {
        model
            .ids()
            .filter_map(|task| self.waits_for(model, task).map(|holder| (task, holder)))
            .collect()
    }

    /// The tasks of the cycle of waits that `task` waits in.
    fn in_a_cycle(&self, model: &OrderModel, task: TaskId) -> Vec<TaskId> {
        let mut cycle = vec![task];
        let mut next = self.waits_for(model, task);
        while let Some(holder) = next.filter(|&holder| holder != task) {
            if cycle.contains(&holder) {
                break;
            }
            cycle.push(holder);
            next = self.waits_for(model, holder);
        }
        cycle
    }

    /// Whether `task` waits in a cycle of waits.
    fn in_deadlock(&self, model: &OrderModel, task: TaskId) -> bool {
        let mut seen = BTreeSet::new();
        let mut next = self.waits_for(model, task);
        while let Some(holder) = next {
            if holder == task {
                return true;
            }
            if !seen.insert(holder) {
                return false;
            }
            next = self.waits_for(model, holder);
        }
        false
    }

    fn commit(&mut self, task: TaskId) {
        for row in &mut self.events {
            row.writer = row.writer.filter(|&writer| writer != task);
        }
        self.events.retain(|row| row.deleter != Some(task));
        for row in &mut self.unpositioned {
            row.writer = row.writer.filter(|&writer| writer != task);
        }
        self.unpositioned.retain(|row| row.deleter != Some(task));
        for row in &mut self.positions {
            row.writer = row.writer.filter(|&writer| writer != task);
        }
        self.positions.retain(|row| row.deleter != Some(task));
        self.heads
            .retain(|head| !(head.deleted && head.holder == Some(task)));
        for head in &mut self.heads {
            if head.holder == Some(task) {
                if let Some((position, last_key)) = head.update.take() {
                    head.position = position;
                    head.last_key = last_key;
                }
                head.holder = None;
            }
        }
        self.ranges.retain(|&(holder, _)| holder != task);
        self.gaps.retain(|&(holder, ..)| holder != task);
        self.scans.retain(|&holder| holder != task);
    }

    fn roll_back(&mut self, task: TaskId) {
        let kept = |deleter: &mut Option<TaskId>| *deleter = deleter.filter(|&by| by != task);
        self.events.retain(|row| row.writer != Some(task));
        self.events
            .iter_mut()
            .for_each(|row| kept(&mut row.deleter));
        self.unpositioned.retain(|row| row.writer != Some(task));
        self.unpositioned
            .iter_mut()
            .for_each(|row| kept(&mut row.deleter));
        self.positions.retain(|row| row.writer != Some(task));
        self.positions
            .iter_mut()
            .for_each(|row| kept(&mut row.deleter));
        for head in &mut self.heads {
            if head.holder == Some(task) {
                head.holder = None;
                head.update = None;
                head.deleted = false;
            }
        }
        self.ranges.retain(|&(holder, _)| holder != task);
        self.gaps.retain(|&(holder, ..)| holder != task);
        self.scans.retain(|&holder| holder != task);
    }

    /// Runs the next statement of `task`, which waits for no lock.
    #[expect(clippy::too_many_lines, reason = "one arm for each statement")]
    fn run(&mut self, model: &OrderModel, task: TaskId, behind: bool) {
        let work = model.work(task);
        let tenant = work.tenant();
        let (events, rounds) = work.limits();
        let at = self.task(task).at;
        let next = match at {
            At::Load => {
                let Work::Append { stream, .. } = work else {
                    unreachable!()
                };
                let version = self
                    .events
                    .iter()
                    .filter(|row| {
                        row.committed() && row.value.tenant == tenant && row.value.stream == stream
                    })
                    .map(|row| row.value.version)
                    .max()
                    .unwrap_or(0);
                self.task_mut(task).version = version;
                At::InsertEvents
            }
            At::InsertEvents => {
                let Work::Append { stream, events, .. } = work else {
                    unreachable!()
                };
                let version = self.task(task).version;
                let taken = self.events.iter().any(|row| {
                    row.value.tenant == tenant
                        && row.value.stream == stream
                        && row.value.version == version + 1
                });
                if taken {
                    self.roll_back(task);
                    At::Done(End::Conflict)
                } else {
                    for event in 1..=events {
                        let tick = self.clock + i8::try_from(event).unwrap();
                        let id = if behind { -tick } else { tick };
                        self.events.push(Row {
                            value: Event {
                                tenant,
                                stream,
                                version: version + event,
                                id,
                            },
                            writer: Some(task),
                            deleter: None,
                        });
                    }
                    self.clock += i8::try_from(events).unwrap();
                    At::Add
                }
            }
            At::Add => {
                let ids: Vec<Id> = self
                    .events
                    .iter()
                    .filter(|row| row.writer == Some(task))
                    .map(|row| row.value.id)
                    .collect();
                let keys = self.next_keys(model, task, u8::try_from(ids.len()).unwrap());
                let primary = match model.keys {
                    Keys::OnePrimary => 0,
                    Keys::TwoPrimaries => usize::from(task % 2),
                };
                self.keys[primary] += u8::try_from(ids.len()).unwrap();
                for (key, id) in keys.into_iter().zip(ids) {
                    self.unpositioned.push(Row {
                        value: Unpositioned { tenant, key, id },
                        writer: Some(task),
                        deleter: None,
                    });
                }
                At::CommitAppend
            }
            At::CommitAppend | At::CommitDelete => {
                self.commit(task);
                At::Done(End::Committed)
            }
            At::HasWork => {
                let work = self
                    .unpositioned
                    .iter()
                    .any(|row| row.committed() && row.value.tenant == tenant);
                if work {
                    At::Exists
                } else {
                    At::Done(End::Moved)
                }
            }
            At::Exists => {
                if self.head(tenant).is_some() {
                    At::Lock
                } else {
                    At::Create
                }
            }
            At::Create => {
                if self.head(tenant).is_none() {
                    self.heads.push(Head {
                        tenant,
                        position: 0,
                        last_key: 0,
                        holder: None,
                        deleted: false,
                        update: None,
                    });
                }
                At::Lock
            }
            At::Lock => match self.head(tenant) {
                Some(head) if model.breaks(Rule::HeadLock) => {
                    let position = head.position;
                    self.task_mut(task).head = position;
                    At::Read
                }
                Some(head) if head.holder.is_none() => {
                    let position = head.position;
                    self.head_mut(tenant).holder = Some(task);
                    self.task_mut(task).head = position;
                    At::Read
                }
                Some(_) => {
                    self.roll_back(task);
                    At::Done(End::Taken)
                }
                None => {
                    self.roll_back(task);
                    At::Done(End::NoHead)
                }
            },
            At::Read => {
                let after = if model.breaks(Rule::EachRow) {
                    self.head(tenant).map_or(0, |head| head.last_key)
                } else {
                    0
                };
                let mut batch: Vec<(Key, Id, bool)> = self
                    .unpositioned
                    .iter()
                    .filter(|row| {
                        row.committed() && row.value.tenant == tenant && row.value.key > after
                    })
                    .map(|row| {
                        let id = row.value.id;
                        let found = self
                            .events
                            .iter()
                            .any(|event| event.committed() && event.value.id == id);
                        (row.value.key, id, found)
                    })
                    .collect();
                if model.breaks(Rule::KeyOrder) {
                    batch.sort_by_key(|&(_, id, _)| id);
                } else {
                    batch.sort_unstable();
                }
                batch.truncate(usize::from(events));
                let empty = batch.is_empty();
                self.task_mut(task).batch = batch;
                if empty {
                    At::Commit
                } else if model.breaks(Rule::Claim) {
                    At::Insert
                } else {
                    At::Claim
                }
            }
            At::Claim => {
                let batch = self.task(task).batch.clone();
                let scanned = self.scans.iter().any(|&holder| holder != task);
                let free = !scanned
                    && batch.iter().all(|&(key, ..)| {
                        self.unpositioned.iter().any(|row| {
                            row.value.key == key
                                && row.value.tenant == tenant
                                && row.locked_by(task).is_none()
                        })
                    });
                if free {
                    for row in &mut self.unpositioned {
                        if batch.iter().any(|&(key, ..)| key == row.value.key) {
                            row.deleter = Some(task);
                        }
                    }
                    At::Insert
                } else {
                    self.roll_back(task);
                    At::Done(End::Busy)
                }
            }
            At::Insert => {
                let state = self.task(task).clone();
                let positions: Vec<(i8, Id)> = (state.head + 1..)
                    .zip(
                        state
                            .batch
                            .iter()
                            .filter(|&&(.., found)| found)
                            .map(|&(_, id, _)| id),
                    )
                    .collect();
                let duplicate = positions.iter().any(|&(position, id)| {
                    self.positions.iter().any(|row| {
                        row.value.tenant == tenant
                            && (row.value.position == position || row.value.id == id)
                    })
                });
                if duplicate {
                    self.roll_back(task);
                    At::Done(End::Failed)
                } else {
                    for (position, id) in positions {
                        self.positions.push(Row {
                            value: Positioned {
                                tenant,
                                position,
                                id,
                            },
                            writer: Some(task),
                            deleter: None,
                        });
                    }
                    At::Delete
                }
            }
            At::Delete => {
                let state = self.task(task).clone();
                if model.breaks(Rule::DeleteByKeys) {
                    let last = state.batch.iter().map(|&(key, ..)| key).max().unwrap_or(0);
                    let bound = self.range_bound(&state);
                    for row in &mut self.unpositioned {
                        if row.value.tenant == tenant && row.value.key <= last && row.committed() {
                            row.deleter = Some(task);
                        }
                    }
                    self.ranges.push((task, bound));
                } else {
                    for row in &mut self.unpositioned {
                        let in_batch = state.batch.iter().any(|&(key, ..)| key == row.value.key);
                        if in_batch && row.value.tenant == tenant {
                            row.deleter = Some(task);
                        }
                    }
                }
                At::Update
            }
            At::Update => {
                let state = self.task(task).clone();
                let found = state.batch.iter().filter(|&&(.., found)| found).count();
                let moved = i8::try_from(found).unwrap();
                let last_key = state.batch.iter().map(|&(key, ..)| key).max().unwrap_or(0);
                if let Some(head) = self.heads.iter_mut().find(|head| head.tenant == tenant) {
                    head.holder = Some(task);
                    head.update = Some((head.position + moved, last_key.max(head.last_key)));
                }
                At::Commit
            }
            At::Commit => {
                self.commit(task);
                let state = self.task_mut(task);
                state.rounds += 1;
                let full = state.batch.len() == usize::from(events);
                if full && state.rounds < rounds {
                    At::Lock
                } else {
                    At::Done(End::Moved)
                }
            }
            At::Deleting => {
                let table = self.table(model, task);
                let skips = model.engine == Engine::Postgres;
                let seen =
                    |writer: Option<TaskId>| writer.is_none() || writer == Some(task) || !skips;
                match table {
                    Table::Events => {
                        for row in &mut self.events {
                            if row.value.tenant == tenant && seen(row.writer) {
                                row.deleter = Some(task);
                            }
                        }
                    }
                    Table::Unpositioned => {
                        for row in &mut self.unpositioned {
                            if row.value.tenant == tenant && seen(row.writer) {
                                row.deleter = Some(task);
                            }
                        }
                    }
                    Table::Positions => {
                        for row in &mut self.positions {
                            if row.value.tenant == tenant && seen(row.writer) {
                                row.deleter = Some(task);
                            }
                        }
                    }
                    Table::Heads => {
                        if let Some(head) = self.heads.iter_mut().find(|head| head.tenant == tenant)
                        {
                            head.holder = Some(task);
                            head.deleted = true;
                        }
                    }
                }
                if !skips && model.isolation(task) == Isolation::RepeatableRead {
                    self.gaps.push((task, tenant, table));
                    if table == Table::Unpositioned && model.scans(task) {
                        self.scans.push(task);
                    }
                }
                let state = self.task_mut(task);
                state.tables += 1;
                if state.tables == 4 {
                    At::CommitDelete
                } else {
                    At::Deleting
                }
            }
            At::Reading => {
                let position = self.task(task).position;
                let next = self
                    .order(tenant)
                    .into_iter()
                    .find(|row| row.position > position);
                let state = self.task_mut(task);
                match next {
                    Some(row) if row.position == position + 1 => {
                        state.position = row.position;
                        state.read.push(row.id);
                    }
                    _ => state.gap = true,
                }
                At::Reading
            }
            At::Done(_) => unreachable!("an ended task runs no statement"),
        };
        self.task_mut(task).at = next;
    }

    /// Whether the reader `task` has a position after its own to read.
    fn has_more(&self, model: &OrderModel, task: TaskId) -> bool {
        let state = self.task(task);
        let tenant = model.work(task).tenant();
        !state.gap
            && self
                .order(tenant)
                .iter()
                .any(|row| row.position > state.position)
    }

    fn ended(&self, model: &OrderModel) -> bool {
        self.writers_ended(model)
            && model
                .ids()
                .filter(|&task| matches!(model.work(task), Work::Reader { .. }))
                .all(|task| !self.has_more(model, task))
    }
}

impl OrderModel {
    /// Whether the database spares `task` in its deadlock: `InnoDB` rolls back the transaction
    /// that changed and locked the least, and a delete whose plan scans the table locked more than
    /// a step or an append.
    fn spared(&self, state: &State, task: TaskId) -> bool {
        self.scans(task)
            && state
                .in_a_cycle(self, task)
                .iter()
                .any(|&other| !matches!(self.work(other), Work::Delete { .. }))
    }
}

impl Model for OrderModel {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let tasks = self
            .tasks
            .iter()
            .map(|work| Task {
                at: match work {
                    Work::Append { .. } => At::Load,
                    Work::Step { .. } | Work::Last { .. } => At::HasWork,
                    Work::Reader { .. } => At::Reading,
                    Work::Delete { .. } => At::Deleting,
                },
                version: 0,
                head: 0,
                batch: Vec::new(),
                tables: 0,
                rounds: 0,
                position: 0,
                read: Vec::new(),
                gap: false,
            })
            .collect();
        vec![State {
            tasks,
            events: Vec::new(),
            unpositioned: Vec::new(),
            positions: Vec::new(),
            heads: self
                .tasks
                .iter()
                .filter_map(|work| match *work {
                    Work::Delete {
                        tenant, head: true, ..
                    } => Some(Head {
                        tenant,
                        position: 0,
                        last_key: 0,
                        holder: None,
                        deleted: false,
                        update: None,
                    }),
                    _ => None,
                })
                .collect(),
            ranges: Vec::new(),
            gaps: Vec::new(),
            scans: Vec::new(),
            keys: match self.keys {
                Keys::OnePrimary => [1, 0],
                Keys::TwoPrimaries => [0, 0],
            },
            clock: 0,
            stopped: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for task in self.ids() {
            let work = self.work(task);
            let at = state.task(task).at;
            if matches!(at, At::Done(_)) {
                continue;
            }
            if matches!(work, Work::Step { .. }) && at.in_round() && !state.stopped {
                actions.push(Action::Stop(task));
            }
            if state.waits_for(self, task).is_some() {
                if state.in_deadlock(self, task) && !self.spared(state, task) {
                    actions.push(Action::Deadlock(task));
                }
                continue;
            }
            match work {
                Work::Last { .. } if !state.others_ended(self) => {}
                Work::Reader { .. } if !state.has_more(self, task) => {}
                _ => {
                    actions.push(Action::Run(task));
                    if at == At::InsertEvents {
                        actions.push(Action::Behind(task));
                    }
                }
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Run(task) => state.run(self, task, false),
            Action::Behind(task) => state.run(self, task, true),
            Action::Stop(task) => {
                state.roll_back(task);
                state.task_mut(task).at = At::Done(End::Stopped);
                state.stopped = true;
            }
            Action::Deadlock(task) => {
                let cycle = state.in_a_cycle(self, task);
                let with_a_step = cycle.iter().any(|&other| self.work(other).is_step());
                state.roll_back(task);
                state.task_mut(task).at = At::Done(if self.work(task).is_step() {
                    End::Deadlocked
                } else if with_a_step {
                    End::FailedWithAStep
                } else {
                    End::Failed
                });
            }
        }
        Some(state)
    }

    #[expect(clippy::too_many_lines, reason = "one property after another")]
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::<Self>::always("positions are 1, 2, 3 … with no gap", |model, state| {
                state.tenants(model).into_iter().all(|tenant| {
                    let order = state.order(tenant);
                    let contiguous = (1..).zip(&order).all(|(at, row)| row.position == at);
                    let last = order.last().map_or(0, |row| row.position);
                    contiguous && state.head(tenant).is_none_or(|head| head.position == last)
                })
            }),
            Property::<Self>::always(
                "each committed event is in one place: without a position, or at one position",
                |model, state| {
                    state
                        .events
                        .iter()
                        .filter(|row| row.committed() && !model.deletes(row.value.tenant))
                        .all(|row| {
                            let id = row.value.id;
                            let waiting = state
                                .unpositioned
                                .iter()
                                .filter(|row| row.committed() && row.value.id == id)
                                .count();
                            let positioned = state
                                .positions
                                .iter()
                                .filter(|row| row.committed() && row.value.id == id)
                                .count();
                            waiting + positioned == 1
                        })
                },
            ),
            Property::<Self>::always(
                "in the end, each committed event has a position",
                |model, state| {
                    !state.ended(model)
                        || state
                            .unpositioned
                            .iter()
                            .all(|row| !row.committed() || model.deletes(row.value.tenant))
                },
            ),
            Property::<Self>::always(
                "within a stream, positions follow versions",
                |model, state| {
                    state.tenants(model).into_iter().all(|tenant| {
                        let mut last = std::collections::BTreeMap::new();
                        state.order(tenant).iter().all(|row| {
                            let Some(event) = state.event(row.id) else {
                                return false;
                            };
                            let before = last.insert(event.stream, event.version).unwrap_or(0);
                            event.version == before + 1
                        })
                    })
                },
            ),
            Property::<Self>::always(
                "the delete of a tenant never fails because of a step",
                |model, state| {
                    model.ids().all(|task| {
                        !matches!(model.work(task), Work::Delete { .. })
                            || state.task(task).at != At::Done(End::FailedWithAStep)
                    })
                },
            ),
            Property::<Self>::always(
                "a reader that keeps its position finds no gap, and reads the order as it is",
                |model, state| {
                    model
                        .ids()
                        .filter(|&task| matches!(model.work(task), Work::Reader { .. }))
                        .all(|task| {
                            let reader = state.task(task);
                            let order = state.order(model.work(task).tenant());
                            let read: Vec<Id> = order
                                .iter()
                                .take(usize::try_from(reader.position).unwrap())
                                .map(|row| row.id)
                                .collect();
                            !reader.gap && reader.read == read
                        })
                },
            ),
            Property::<Self>::always(
                "in the end, each reader read each committed event of its tenant",
                |model, state| {
                    !state.ended(model)
                        || model
                            .ids()
                            .filter(|&task| matches!(model.work(task), Work::Reader { .. }))
                            .all(|task| {
                                let tenant = model.work(task).tenant();
                                let committed = state
                                    .events
                                    .iter()
                                    .filter(|row| row.committed() && row.value.tenant == tenant)
                                    .count();
                                state.task(task).read.len() == committed
                            })
                },
            ),
            Property::<Self>::always(
                "two steps of one tenant never run a round at once",
                |model, state| {
                    let rounds: Vec<Tenant> = model
                        .ids()
                        .filter(|&task| state.task(task).at.in_round())
                        .map(|task| model.work(task).tenant())
                        .collect();
                    let tenants: BTreeSet<Tenant> = rounds.iter().copied().collect();
                    tenants.len() == rounds.len()
                },
            ),
            Property::<Self>::always("a step never waits for a lock", |model, state| {
                state
                    .waits(model)
                    .iter()
                    .all(|&(task, _)| !model.work(task).is_step())
            }),
            Property::<Self>::always("an append never waits for a step", |model, state| {
                state.waits(model).iter().all(|&(task, holder)| {
                    !matches!(model.work(task), Work::Append { .. })
                        || !model.work(holder).is_step()
                })
            }),
            Property::<Self>::always(
                "no task of another tenant waits for the delete of a tenant",
                |model, state| {
                    state.waits(model).iter().all(|&(task, holder)| {
                        !matches!(model.work(holder), Work::Delete { .. })
                            || model.work(task).tenant() == model.work(holder).tenant()
                    })
                },
            ),
            Property::<Self>::always(
                "a task that ends, as a step that stops, holds no row and no lock",
                |model, state| {
                    model
                        .ids()
                        .filter(|&task| matches!(state.task(task).at, At::Done(_)))
                        .all(|task| {
                            let holds = |writer: Option<TaskId>| writer == Some(task);
                            !state.events.iter().any(|row| holds(row.writer))
                                && !state
                                    .unpositioned
                                    .iter()
                                    .any(|row| holds(row.writer) || holds(row.deleter))
                                && !state.positions.iter().any(|row| holds(row.writer))
                                && !state.heads.iter().any(|head| holds(head.holder))
                                && !state.ranges.iter().any(|&(holder, _)| holder == task)
                                && !state.events.iter().any(|row| holds(row.deleter))
                                && !state.positions.iter().any(|row| holds(row.deleter))
                                && !state.gaps.iter().any(|&(holder, ..)| holder == task)
                                && !state.scans.contains(&task)
                        })
                },
            ),
            Property::<Self>::always("each task can end", |model, state| {
                let mut actions = Vec::new();
                model.actions(state, &mut actions);
                state.ended(model) || !actions.is_empty()
            }),
            Property::<Self>::sometimes("an event gets its position", |_, state| {
                state.positions.iter().any(Row::committed)
            }),
        ];
        let steps = |tenant: Tenant| {
            self.tasks
                .iter()
                .filter(|work| matches!(work, Work::Step { .. }) && work.tenant() == tenant)
                .count()
        };
        if self.tasks.iter().any(|work| steps(work.tenant()) > 1) {
            properties.push(Property::<Self>::sometimes(
                "a step finds the head of its tenant taken",
                |_, state| {
                    state
                        .tasks
                        .iter()
                        .any(|task| task.at == At::Done(End::Taken))
                },
            ));
        }
        if self
            .tasks
            .iter()
            .any(|work| matches!(work, Work::Step { .. }))
        {
            properties.push(Property::<Self>::sometimes(
                "a step stops in its round",
                |_, state| {
                    state
                        .tasks
                        .iter()
                        .any(|task| task.at == At::Done(End::Stopped))
                },
            ));
        }
        if self.tasks.iter().any(|work| {
            matches!(work, Work::Delete { .. })
                && self.tasks.iter().any(
                    |other| matches!(other, Work::Step { tenant, .. } if *tenant == work.tenant()),
                )
        }) {
            properties.push(Property::<Self>::sometimes(
                "a step ends at once during the delete of its tenant",
                |_, state| {
                    state.tasks.iter().any(|task| {
                        matches!(task.at, At::Done(End::Busy | End::Taken | End::NoHead))
                    })
                },
            ));
        }
        if self.tasks.iter().any(|work| {
            matches!(
                work,
                Work::Delete {
                    scan: true,
                    isolation: Isolation::RepeatableRead,
                    ..
                }
            )
        }) {
            properties.push(Property::<Self>::sometimes(
                "the database ends a round in a deadlock, and its step is busy",
                |_, state| {
                    state
                        .tasks
                        .iter()
                        .any(|task| task.at == At::Done(End::Deadlocked))
                },
            ));
        }
        if self
            .tasks
            .iter()
            .any(|work| matches!(work, Work::Reader { .. }))
        {
            properties.push(Property::<Self>::sometimes(
                "a reader reads an event",
                |_, state| state.tasks.iter().any(|task| !task.read.is_empty()),
            ));
        }
        properties
    }
}

/// The properties that the model of `tasks` breaks, with each that a `sometimes` property finds.
fn broken(
    tasks: &[Work],
    keys: Keys,
    engine: Engine,
    rule: Option<Rule>,
) -> (BTreeSet<&'static str>, usize) {
    let model = OrderModel::new(tasks, keys, engine, rule);
    let properties = model.properties();
    let checker = model.checker().spawn_bfs().join();
    let found = checker.discoveries();
    let failed = properties
        .into_iter()
        .filter(|property| {
            let discovered = found.contains_key(property.name);
            match property.expectation {
                Expectation::Sometimes => !discovered,
                _ => discovered,
            }
        })
        .map(|property| property.name)
        .collect();
    (failed, checker.unique_state_count())
}

fn check(tasks: &[Work], engine: Engine) {
    let model = OrderModel::new(tasks, Keys::OnePrimary, engine, None);
    model.checker().spawn_bfs().join().assert_properties();
}

/// Checks that the model of `tasks` breaks the properties `expected` alone.
fn check_broken(tasks: &[Work], keys: Keys, engine: Engine, rule: Option<Rule>, expected: &[&str]) {
    let (failed, _) = broken(tasks, keys, engine, rule);
    let expected: BTreeSet<&str> = expected.iter().copied().collect();
    assert_eq!(
        failed, expected,
        "\nThe model without the rule {rule:?}, with keys from {keys:?}, no longer breaks just \
         these properties. Find the rule of the step that keeps each property now, and set the \
         properties that the scenario breaks.\n"
    );
}

fn append(tenant: Tenant, stream: u8, events: u8) -> Work {
    Work::Append {
        tenant,
        stream,
        events,
    }
}

fn step(tenant: Tenant, events: u8, rounds: u8) -> Work {
    Work::Step {
        tenant,
        events,
        rounds,
    }
}

fn reader(tenant: Tenant) -> Work {
    Work::Reader { tenant }
}

/// The delete of `tenant`, whose head a step made before, at REPEATABLE READ, as Tenantry runs
/// it on MySQL and MariaDB.
fn delete(tenant: Tenant, tables: [Table; 4]) -> Work {
    Work::Delete {
        tenant,
        tables,
        head: true,
        isolation: Isolation::RepeatableRead,
        scan: false,
    }
}

/// The delete of `tenant`, which has no head yet.
fn delete_without_a_head(tenant: Tenant, tables: [Table; 4]) -> Work {
    Work::Delete {
        tenant,
        tables,
        head: false,
        isolation: Isolation::RepeatableRead,
        scan: false,
    }
}

/// The delete of `tenant` at READ COMMITTED, as a tenancy package can run it.
fn delete_at_read_committed(tenant: Tenant, tables: [Table; 4]) -> Work {
    Work::Delete {
        tenant,
        tables,
        head: true,
        isolation: Isolation::ReadCommitted,
        scan: false,
    }
}

/// The delete of `tenant` at READ COMMITTED, whose plan scans `sourcery_unpositioned`.
fn delete_at_read_committed_that_scans(tenant: Tenant) -> Work {
    Work::Delete {
        tenant,
        tables: TENANTRY,
        head: true,
        isolation: Isolation::ReadCommitted,
        scan: true,
    }
}

/// The delete of `tenant` at REPEATABLE READ, whose plan scans `sourcery_unpositioned`.
fn delete_that_scans(tenant: Tenant) -> Work {
    Work::Delete {
        tenant,
        tables: TENANTRY,
        head: true,
        isolation: Isolation::RepeatableRead,
        scan: true,
    }
}

/// A test of the model of the tasks, on `InnoDB`, or on the engine `$engine`.
macro_rules! scenario {
    ($name:ident, $tasks:expr) => {
        scenario!($name, Engine::InnoDb, $tasks);
    };
    ($name:ident, $engine:expr, $tasks:expr) => {
        #[test]
        fn $name() {
            check(&$tasks, $engine);
        }
    };
}

/// A test that the model of the tasks breaks the properties, with the keys of `$keys`: a limit
/// that the docs of the crate name.
macro_rules! limit {
    ($name:ident, $keys:expr, $tasks:expr, $properties:expr) => {
        #[test]
        fn $name() {
            check_broken(&$tasks, $keys, Engine::InnoDb, None, &$properties);
        }
    };
}

/// A test that the model of the tasks without the rule `$rule` breaks the properties.
macro_rules! broken {
    ($name:ident, $rule:expr, $tasks:expr, $properties:expr) => {
        #[test]
        fn $name() {
            check_broken(
                &$tasks,
                Keys::OnePrimary,
                Engine::InnoDb,
                Some($rule),
                &$properties,
            );
        }
    };
}

scenario!(
    two_appends_to_one_stream_a_step_and_a_reader,
    [append(0, 0, 1), append(0, 0, 1), step(0, 1, 2), reader(0)]
);
scenario!(
    an_append_of_two_events_between_appends_of_another_stream,
    [
        append(0, 1, 1),
        append(0, 0, 2),
        append(0, 1, 1),
        step(0, 2, 2)
    ]
);
scenario!(
    two_steps_of_one_tenant_and_a_reader,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        step(0, 2, 1),
        reader(0)
    ]
);
scenario!(
    two_tenants_with_a_step_each,
    [
        append(0, 0, 1),
        append(1, 0, 1),
        step(0, 1, 1),
        step(1, 1, 1),
        reader(1)
    ]
);
scenario!(
    a_late_append_and_an_append_after_the_step_read,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        append(0, 2, 1),
        step(0, 3, 1)
    ]
);

scenario!(
    at_read_committed_a_step_and_an_append_during_the_delete_of_the_tenant_in_tenantry_s_order,
    [
        append(0, 0, 1),
        append(1, 0, 1),
        step(0, 1, 1),
        step(1, 1, 1),
        delete_at_read_committed(0, TENANTRY),
    ]
);
scenario!(
    at_read_committed_a_step_and_an_append_during_the_delete_of_the_tenant_in_the_reverse_order,
    [
        append(0, 0, 1),
        append(1, 0, 1),
        step(0, 1, 1),
        step(1, 1, 1),
        delete_at_read_committed(0, REVERSE),
    ]
);
scenario!(
    at_read_committed_no_task_of_the_tenant_before_waits_for_a_delete_that_scans,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        delete_at_read_committed_that_scans(1),
    ]
);
scenario!(
    on_postgresql_the_delete_in_tenantry_s_order_leaves_the_rows_of_an_open_append,
    Engine::Postgres,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        delete(0, TENANTRY)
    ]
);
scenario!(
    on_postgresql_the_delete_in_the_reverse_order_leaves_rows_without_their_events,
    Engine::Postgres,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        delete(0, REVERSE)
    ]
);

limit!(
    at_repeatable_read_the_step_of_the_tenant_after_the_deleted_one_waits_in_tenantry_s_order,
    Keys::OnePrimary,
    [
        append(0, 0, 1),
        append(1, 0, 1),
        step(0, 1, 1),
        step(1, 1, 1),
        delete(0, TENANTRY),
    ],
    [
        "a step never waits for a lock",
        "no task of another tenant waits for the delete of a tenant"
    ]
);
limit!(
    at_repeatable_read_the_step_of_the_tenant_after_the_deleted_one_waits_in_the_reverse_order,
    Keys::OnePrimary,
    [
        append(0, 0, 1),
        append(1, 0, 1),
        step(0, 1, 1),
        step(1, 1, 1),
        delete(0, REVERSE),
    ],
    [
        "a step never waits for a lock",
        "no task of another tenant waits for the delete of a tenant"
    ]
);
limit!(
    at_repeatable_read_the_append_and_the_step_of_the_tenant_before_the_deleted_one_wait,
    Keys::OnePrimary,
    [append(0, 0, 1), step(0, 1, 1), delete(1, TENANTRY)],
    [
        "a step never waits for a lock",
        "no task of another tenant waits for the delete of a tenant"
    ]
);
limit!(
    at_repeatable_read_a_step_beside_a_delete_that_scans_is_busy_after_a_deadlock,
    Keys::OnePrimary,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        delete_that_scans(1),
    ],
    [
        "a step never waits for a lock",
        "no task of another tenant waits for the delete of a tenant"
    ]
);
limit!(
    on_innodb_the_first_step_of_a_tenant_during_its_delete_waits_to_make_the_head,
    Keys::OnePrimary,
    [
        append(0, 0, 1),
        step(0, 1, 1),
        delete_without_a_head(0, TENANTRY)
    ],
    ["a step never waits for a lock"]
);
limit!(
    a_delete_that_reaches_the_positions_first_makes_a_step_wait,
    Keys::OnePrimary,
    [append(0, 0, 1), step(0, 1, 1), delete(0, POSITIONS_FIRST)],
    [
        "a step never waits for a lock",
        "the delete of a tenant never fails because of a step"
    ]
);
limit!(
    two_primaries_give_a_later_version_a_lower_key,
    Keys::TwoPrimaries,
    [append(0, 0, 1), append(0, 0, 1), step(0, 2, 1)],
    ["within a stream, positions follow versions"]
);

broken!(
    without_the_head_lock_two_steps_run_a_round_at_once,
    Rule::HeadLock,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        step(0, 1, 1),
        step(0, 2, 1)
    ],
    [
        "two steps of one tenant never run a round at once",
        "a step never waits for a lock",
        "a step finds the head of its tenant taken"
    ]
);
broken!(
    with_a_cursor_on_the_key_a_late_commit_never_gets_a_position,
    Rule::EachRow,
    [append(0, 0, 1), append(0, 1, 1), step(0, 1, 1), reader(0)],
    [
        "in the end, each committed event has a position",
        "in the end, each reader read each committed event of its tenant"
    ]
);
broken!(
    in_the_order_of_the_ids_a_stream_s_positions_break_its_versions,
    Rule::KeyOrder,
    [append(0, 0, 2), step(0, 2, 1)],
    ["within a stream, positions follow versions"]
);
broken!(
    without_the_claim_a_step_waits_for_the_delete_of_its_tenant,
    Rule::Claim,
    [append(0, 0, 1), step(0, 1, 1), delete(0, REVERSE)],
    [
        "a step never waits for a lock",
        "the delete of a tenant never fails because of a step"
    ]
);
broken!(
    a_delete_by_a_range_waits_for_appends_and_appends_wait_for_it,
    Rule::DeleteByKeys,
    [
        append(0, 0, 1),
        append(0, 1, 1),
        append(0, 2, 1),
        step(0, 3, 1)
    ],
    [
        "a step never waits for a lock",
        "an append never waits for a step",
        "each committed event is in one place: without a position, or at one position"
    ]
);

/// Normalizes the SQL of a statement as `STATEMENTS` has it.
fn normalized(sql: &str) -> String {
    let sql = sql.to_ascii_lowercase().replace(['`', '"'], "");
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '$' && chars.peek().is_some_and(char::is_ascii_digit) {
            while chars.peek().is_some_and(char::is_ascii_digit) {
                chars.next();
            }
            out.push('?');
        } else {
            out.push(c);
        }
    }
    out.replace("limit 200", "limit ?")
}

#[laravel::test]
async fn the_step_sends_the_statements_of_the_model() {
    let deployment = Deployment::new("order_model");
    deployment
        .run(deployment.configure().create(), async || {
            stream::<Order>("7").execute(|order| order.place(1)).await?;
            let attempts = attempts();

            position("", LIMITS).await?;

            let sent: Vec<String> = attempts
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| !sql.starts_with("a transaction"))
                .map(|sql| normalized(sql))
                .collect();
            let innodb = matches!(driver(), Driver::MySql | Driver::MariaDb);
            let expected: Vec<String> = STATEMENTS
                .iter()
                .filter(|(at, _)| driver() != Driver::Sqlite || *at != At::Claim)
                .map(|(at, sql)| {
                    let on_innodb = INNODB.iter().find(|(of, _)| of == at).filter(|_| innodb);
                    match on_innodb {
                        Some((_, sql)) => (*sql).to_owned(),
                        None if driver() == Driver::Sqlite => {
                            sql.replace(" for update skip locked", "")
                        }
                        None => (*sql).to_owned(),
                    }
                })
                .collect();
            let at: Vec<At> = STATEMENTS.iter().map(|(at, _)| *at).collect();
            assert_eq!(
                sent, expected,
                "\nThe step sends other statements than the model's {at:?}. Change the model \
                 first, then `STATEMENTS`, then the code.\n"
            );
            Ok(())
        })
        .await;
}
