//! Turso for `hex/turso`: SQLite written again in Rust (the
//! crate `turso_core`), whose MVCC mode lets transactions write at once
//! (`BEGIN CONCURRENT`). `lib/hex/Turso.hex` turns these functions into a
//! `Turso.t`; the values, answers and failures are those of `Sqlite`
//! ([`crate::values`]). A program that does not name `Turso` calls none of
//! them, and the linker leaves Turso's code out of it.
//!
//! A statement runs its io inside `step`, so each call here is a
//! blocking one (`#[export(blocking)]`) that steps its statement to the end
//! ([`next`]). The driver is over `turso_core` rather than the crate
//! `turso`, which does not give its connections out: the writer
//! of a replication marks its connections and wraps the io.
//!
//! A database lends a connection to each call, and keeps a few for the
//! next calls; a call opens another when every one is lent, rather than
//! wait. All of them see one database, also in memory. Two modes:
//!
//! - **MVCC** (`PRAGMA journal_mode = 'mvcc'`, the default): a
//!   transaction is `BEGIN CONCURRENT`, and transactions write at once. One
//!   that writes a row another changed since it began fails at that
//!   statement with a conflict, `SQLITE_BUSY_SNAPSHOT`, and the engine
//!   rolls it back; [`Transaction`] remembers it, refuses the statements
//!   after it, and `finish` gives it, so `Sql.transaction` sees it whatever
//!   the transaction's function made of it. A statement
//!   outside a transaction waits for its turn.
//! - **WAL** (`~mvcc=false`): one writer at a time, as in SQLite; writers
//!   take turns in order on a queue of the database's, as `Sqlite`'s do,
//!   and a transaction is `BEGIN IMMEDIATE`.

use std::collections::HashMap;
use std::fs;
use std::num::NonZero;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Wake, Waker};
use std::time::Duration;

use hex_ffi::{export, opaque, Bytes};
use turso_core::storage::database::DatabaseFile;
use turso_core::{
    CompletionError, DatabaseOpts, IOResult, LimboError, Numeric, OpenDbAsyncState, OpenFlags,
    OpenOptions, SqliteDialect, Statement, StepResult, IO,
};

use crate::values::{counted, inserts, path_of, Answer, Failure, Value};

mod databases;
mod feed;
mod hub;
mod link;
mod replica;
mod replication;

use databases::Pin;
use hub::{Found, Hub};
use replica::Follow;
use replication::{Log, WriterIo};

/// Arguments as a statement binds them: by position, or, when a named one
/// is used, each by its placeholder (`?1`, `:name`).
enum Params {
    Positional(Vec<turso_core::Value>),
    Named(Vec<(String, turso_core::Value)>),
}

/// A connection, and the statements it has prepared, by their text, to run
/// again rather than prepare again.
struct Connection {
    inner: Arc<turso_core::Connection>,
    /// Which of the databases of [`Opened`] it is a connection of.
    of: u64,
    prepared: HashMap<String, Statement>,
}

/// As many prepared statements as a connection keeps.
const PREPARED: usize = 64;

impl Connection {
    /// Runs statements separated by `;`, with no arguments.
    fn execute_batch(&self, sql: &str) -> Result<(), LimboError> {
        let mut sql = sql;
        while let Some((mut statement, offset)) = self.inner.consume_stmt(sql)? {
            let mut waits = 0;
            while next(&mut statement, &mut waits)? {}
            sql = &sql[offset..];
        }
        Ok(())
    }

    fn is_autocommit(&self) -> bool {
        self.inner.get_auto_commit()
    }

    fn last_insert_rowid(&self) -> i64 {
        self.inner.last_insert_rowid()
    }
}

/// Steps `statement` to its next row (`true`) or its end (`false`). The io
/// of `turso_core` runs inside `step`: the statement asks for it to be run
/// (`IO`, `Yield`, `Sleep`), and is stepped again after it, as the crate
/// `turso` and its `block_on` did: at once the first 64 times
/// of a statement (`waits`), and after a park of 200 µs from then on, so a
/// statement that waits for others, such as for a busy file or for an MVCC
/// commit, does not spin; the statement is stepped with this thread's
/// waker, so `turso_core` ends the park as soon as what it waits for is
/// done. Waiting for another connection's lock is also in the busy handler,
/// inside `step`.
fn next(statement: &mut Statement, waits: &mut u32) -> Result<bool, LimboError> {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    thread_local! {
        /// This thread's waker, made once rather than for every call.
        static WAKER: Waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    }
    let waker = WAKER.with(Waker::clone);
    loop {
        match statement.step_with_waker(&waker)? {
            StepResult::Row => return Ok(true),
            StepResult::Done => return Ok(false),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                statement._io().step()?;
                if *waits < 64 {
                    *waits += 1;
                    std::thread::yield_now();
                } else {
                    std::thread::park_timeout(Duration::from_micros(200));
                }
            }
            StepResult::Busy => return Err(LimboError::Busy),
            StepResult::Interrupt => return Err(LimboError::Interrupt),
        }
    }
}

/// The code of a conflict, as SQLite's for a snapshot too old to write
///.
const BUSY_SNAPSHOT: &str = "SQLITE_BUSY_SNAPSHOT";

/// SQLite's code for a failure of `turso_core`, with its message, as the
/// crate `turso` gives them. The test `a_conflict_has_its_own_error`
/// fails when an update changes how a write-write conflict is told.
fn failure(e: LimboError) -> Failure {
    let (code, message) = match e {
        LimboError::ForeignKeyConstraint(m) | LimboError::Constraint(m) => (constraint(&m), m),
        LimboError::Corrupt(m) => ("SQLITE_CORRUPT", m),
        LimboError::NotADB => ("SQLITE_NOTADB", "file is not a database".to_string()),
        e @ (LimboError::DatabaseFull | LimboError::SequenceExhausted { .. }) => {
            ("SQLITE_FULL", e.to_string())
        }
        LimboError::ReadOnly => ("SQLITE_READONLY", "database is readonly".to_string()),
        LimboError::Busy => ("SQLITE_BUSY", "database is locked".to_string()),
        e @ LimboError::StatementsInProgress(_) => ("SQLITE_BUSY", e.to_string()),
        LimboError::BusySnapshot => (
            BUSY_SNAPSHOT,
            "database snapshot is stale, rollback and retry the transaction".to_string(),
        ),
        LimboError::CommitDependencyAborted => (
            BUSY_SNAPSHOT,
            "Commit dependency aborted, rollback and retry the whole transaction".to_string(),
        ),
        e @ LimboError::WriteWriteConflict => (BUSY_SNAPSHOT, e.to_string()),
        LimboError::Interrupt => ("SQLITE_INTERRUPT", "interrupted".to_string()),
        LimboError::CompletionError(CompletionError::IOError(kind, op)) => {
            ("SQLITE_IOERR", format!("I/O error ({op}): {kind}"))
        }
        // SQLite's message, without the stage of Turso's that found it.
        other => {
            let m = other.to_string();
            match m.strip_prefix("Parse error: ") {
                Some(rest) => ("SQLITE_ERROR", rest.to_string()),
                None => ("SQLITE_ERROR", m),
            }
        }
    };
    Failure {
        code: code.to_string(),
        message,
    }
}

/// SQLite's extended code of a constraint, from the message, since the
/// crate gives the kind of error alone.
fn constraint(message: &str) -> &'static str {
    let kinds = [
        ("UNIQUE constraint failed", "SQLITE_CONSTRAINT_UNIQUE"),
        ("NOT NULL constraint failed", "SQLITE_CONSTRAINT_NOTNULL"),
        (
            "FOREIGN KEY constraint failed",
            "SQLITE_CONSTRAINT_FOREIGNKEY",
        ),
        ("CHECK constraint failed", "SQLITE_CONSTRAINT_CHECK"),
        (
            "PRIMARY KEY constraint failed",
            "SQLITE_CONSTRAINT_PRIMARYKEY",
        ),
    ];
    (kinds.iter())
        .find(|(text, _)| message.contains(text))
        .map_or("SQLITE_CONSTRAINT", |(_, code)| code)
}

fn closed() -> Failure {
    Failure {
        code: String::new(),
        message: "the database is closed".to_string(),
    }
}

fn again(f: &Failure) -> Failure {
    Failure {
        code: f.code.clone(),
        message: f.message.clone(),
    }
}

fn ended() -> Failure {
    Failure {
        code: String::new(),
        message: "the transaction has ended".to_string(),
    }
}

/// How long a write waits for its turn before it fails with SQLITE_BUSY, as
/// `Sqlite`'s does.
const WRITE_WAIT: Duration = Duration::from_secs(30);

/// The database that is open: one for as long as the program has it, but
/// on a replica that takes a new copy, which is opened in its place.
/// Turso knows a file by its inode, so both are open until the last
/// connection of the old one ends, which reads what it did.
struct Opened {
    /// The database, and how many were open before it.
    now: Mutex<(u64, Arc<turso_core::Database>)>,
}

impl Opened {
    fn new(database: Arc<turso_core::Database>) -> Opened {
        Opened {
            now: Mutex::new((0, database)),
        }
    }

    fn now(&self) -> std::sync::MutexGuard<'_, (u64, Arc<turso_core::Database>)> {
        self.now.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn database(&self) -> Arc<turso_core::Database> {
        self.now().1.clone()
    }

    /// The calls from here on are of `database`.
    fn replace(&self, database: Arc<turso_core::Database>) {
        let mut now = self.now();
        *now = (now.0 + 1, database);
    }
}

struct Shared {
    opened: Arc<Opened>,
    /// MVCC (`BEGIN CONCURRENT`), or WAL with one writer at a time.
    mvcc: bool,
    /// As many connections as it keeps when no call has them.
    most: usize,
    /// The connections no call has.
    idle: Mutex<Vec<Connection>>,
    closed: AtomicBool,
    /// Whether a connection of this database writes alone: in WAL mode any
    /// write, in MVCC mode one outside a transaction and a migration. They
    /// take turns here.
    writing: Mutex<bool>,
    written: Condvar,
    /// The writer of a replication: its log, and the address its
    /// replicas connect to.
    writer: Option<Writer>,
    /// A replica of a replication: what it follows, and how far.
    follow: Option<Arc<Follow>>,
    /// One of the many databases of a folder ([`databases`]).
    many: bool,
}

struct Writer {
    log: Arc<Log>,
    /// What replicas connect to, once it serves, and the name of the
    /// database there.
    hub: Option<Arc<Hub>>,
    name: String,
}

/// The only database of a writer, as its [`Hub`] sees it.
struct Alone {
    log: Arc<Log>,
    /// Weak: the threads that serve replicas do not keep the file open once
    /// the program closes the database.
    database: std::sync::Weak<turso_core::Database>,
}

impl hub::Source for Alone {
    fn find(&self, name: &str, _has: Option<[u8; 16]>) -> std::io::Result<Found> {
        Ok(match name {
            "" => Found::Here(self.log.clone()),
            _ => Found::Unknown,
        })
    }

    fn hold(&self, _name: &str) -> std::io::Result<Option<Box<dyn Send>>> {
        let database = (self.database.upgrade())
            .ok_or_else(|| std::io::Error::other("the database is closed"))?;
        held(&database)
    }

    fn buried(&self, _names: &[String]) -> Vec<(String, [u8; 16])> {
        Vec::new()
    }
}

/// [`hold`] for a copy, or `None` when a checkpoint runs.
fn held(database: &Arc<turso_core::Database>) -> std::io::Result<Option<Box<dyn Send>>> {
    match hold(database) {
        Ok(held) => Ok(Some(Box::new(held))),
        Err(LimboError::Busy) => Ok(None),
        Err(e) => Err(std::io::Error::other(e)),
    }
}

fn take_writer(shared: &Shared) -> Result<(), Failure> {
    let mut writing = shared.writing.lock().unwrap_or_else(|e| e.into_inner());
    let start = std::time::Instant::now();
    while *writing {
        let left = WRITE_WAIT.saturating_sub(start.elapsed());
        if left.is_zero() {
            return Err(Failure {
                code: "SQLITE_BUSY".to_string(),
                message: format!(
                    "another write to this database has gone on for {} s; \
                     inside a transaction, write through its database",
                    WRITE_WAIT.as_secs()
                ),
            });
        }
        writing = shared
            .written
            .wait_timeout(writing, left)
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
    *writing = true;
    Ok(())
}

/// Whether a transaction takes the turn to write for as long as it runs:
/// each in WAL mode, and a migration, which is `BEGIN IMMEDIATE`. In MVCC
/// mode the others run at once.
fn takes_turn(shared: &Shared, migration: bool) -> bool {
    migration || !shared.mvcc
}

fn free_writer(shared: &Shared) {
    *shared.writing.lock().unwrap_or_else(|e| e.into_inner()) = false;
    shared.written.notify_one();
}

/// A database, as `Turso.connect` opens it.
#[opaque]
pub struct Database {
    shared: Arc<Shared>,
    /// Of a database of a folder: keeps it open while the program has it.
    pin: Option<Arc<Pin>>,
}

/// One connection inside a transaction, from `begin`. Dropped without
/// `finish`, it rolls back.
#[opaque]
pub struct Transaction {
    shared: Arc<Shared>,
    held: Mutex<Held>,
    /// Whether foreign keys are off on the connection while it runs, for
    /// a migration (`beginMigration`).
    migration: bool,
    /// As [`Database::pin`]; dropped after the connection is given back.
    _pin: Option<Arc<Pin>>,
}

struct Held {
    /// The connection, until the transaction ends.
    connection: Option<Connection>,
    /// The failure that ended the transaction inside the engine, such as
    /// a conflict: the statements after it are refused with it, and
    /// `finish` gives it.
    lost: Option<Failure>,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        let taken = self.held.get_mut().map(|h| h.connection.take());
        if let Ok(Some(connection)) = taken {
            let _ = connection.execute_batch("ROLLBACK");
            if self.migration {
                let _ = connection.execute_batch(KEYS_ON);
            }
            give_back(&self.shared, connection);
            if takes_turn(&self.shared, self.migration) {
                free_writer(&self.shared);
            }
        }
    }
}

/// Foreign keys on again after a migration; `foreign_keys` cannot change
/// inside a transaction.
const KEYS_ON: &str = "PRAGMA foreign_keys = ON";

fn open_connection(shared: &Shared) -> Result<Connection, Failure> {
    let (of, database) = shared.opened.now().clone();
    let connection = Connection {
        inner: database.connect().map_err(failure)?,
        of,
        prepared: HashMap::new(),
    };
    connection.inner.set_busy_timeout(Duration::from_secs(5));
    if shared.writer.is_some() {
        // Each frame names its tables, for the replicas.
        connection.inner.set_portable_logical_changes_enabled(true);
    }
    if shared.many {
        // The first write of a connection makes a temporary database. In a
        // file, turso 0.8.4 notes it in a list of the process's and never
        // takes it out (some 500 bytes), and these databases open and
        // close all day. In memory it is not noted. The price: a sort too
        // large for memory does not go to a file.
        connection
            .execute_batch("PRAGMA temp_store = memory")
            .map_err(failure)?;
    }
    // As `Sqlite`'s: references and `on delete` hold.
    connection.execute_batch(KEYS_ON).map_err(failure)?;
    if shared.follow.is_some() {
        // A replica's rows come from its writer alone.
        connection.inner.set_query_only(true);
    }
    Ok(connection)
}

/// A failure as the program sees it: on a replica, a write that Turso
/// refused for `query_only` is `SQLITE_READONLY`, naming the writer.
fn told(shared: &Shared, f: Failure) -> Failure {
    match &shared.follow {
        Some(follow) if f.message.contains("in query_only mode") => Failure {
            code: "SQLITE_READONLY".to_string(),
            message: follow.refused_write(),
        },
        _ => f,
    }
}

/// A connection of the database's: an idle one, or a new one when every
/// one is lent. A call never waits here for another to give one back: the
/// task that holds one in a transaction may need this worker to go on,
/// as a task that sleeps inside its transaction does, and with
/// every worker waiting for a connection none would come back.
fn lend(shared: &Shared) -> Result<Connection, Failure> {
    let idle = {
        let mut idle = shared.idle.lock().unwrap_or_else(|e| e.into_inner());
        if shared.closed.load(Ordering::SeqCst) {
            return Err(closed());
        }
        // Those of a replica's database before its new copy end here.
        let now = shared.opened.now().0;
        idle.retain(|connection| connection.of == now);
        idle.pop()
    };
    match idle {
        Some(connection) => Ok(connection),
        None => open_connection(shared),
    }
}

/// Keeps `connection` for the next call, unless as many are kept already.
fn give_back(shared: &Shared, connection: Connection) {
    let mut idle = shared.idle.lock().unwrap_or_else(|e| e.into_inner());
    let current = connection.of == shared.opened.now().0;
    if current && !shared.closed.load(Ordering::SeqCst) && idle.len() < shared.most {
        idle.push(connection);
    }
}

/// The placeholders of a statement, as SQLite numbers them: the largest
/// number, and the names (`:a`, `@a`, `$a`) in order. Quoted text and
/// comments hold none. The crate gives no count of its own, and an
/// argument missing must be `SQLITE_RANGE`, as in `Sqlite`.
fn placeholders(sql: &str) -> (usize, Vec<String>) {
    let bytes = sql.as_bytes();
    let (mut most, mut names) = (0usize, Vec::<(String, usize)>::new());
    let mut i = 0;
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
    while i < bytes.len() {
        match bytes[i] {
            // `\x22` is a double quote: written as itself, `hex build` takes it
            // for the start of a string and misses the exports after it.
            quote @ (b'\'' | b'\x22' | b'`') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        // A quote written twice stays inside.
                        if bytes.get(i + 1) == Some(&quote) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'[' => {
                while i < bytes.len() && bytes[i] != b']' {
                    i += 1;
                }
                i += 1;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
                    i += 1;
                }
                i += 2;
            }
            b'?' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                most = match sql[start..i].parse::<usize>() {
                    Ok(n) => most.max(n),
                    Err(_) => most + 1,
                };
            }
            b':' | b'@' | b'$' if bytes.get(i + 1).is_some_and(|&c| word(c)) => {
                let start = i;
                i += 1;
                while i < bytes.len() && word(bytes[i]) {
                    i += 1;
                }
                let name = &sql[start..i];
                if !names.iter().any(|(n, _)| n == name) {
                    most += 1;
                    names.push((name.to_string(), most));
                }
            }
            c if word(c) => {
                // A word such as `a$b` or `x:y`'s left side: no placeholder
                // starts inside it.
                while i < bytes.len() && (word(bytes[i]) || bytes[i] == b'$') {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    (most, names.into_iter().map(|(n, _)| n).collect())
}

fn stored(value: Value) -> turso_core::Value {
    match value {
        Value::Null => turso_core::Value::Null,
        Value::Int(n) => turso_core::Value::from_i64(n),
        // NaN is stored as NULL, as SQLite stores it.
        Value::Float(f) => turso_core::Value::from_f64(f),
        Value::Text(s) => turso_core::Value::from_text(s),
        Value::Blob(b) => turso_core::Value::from_blob(b.as_slice().to_vec()),
    }
}

fn read(value: &turso_core::Value) -> Value {
    match value {
        turso_core::Value::Null => Value::Null,
        turso_core::Value::Numeric(Numeric::Integer(n)) => Value::Int(*n),
        turso_core::Value::Numeric(Numeric::Float(f)) => Value::Float(f64::from(*f)),
        turso_core::Value::Text(t) => Value::Text(t.as_str().to_string()),
        turso_core::Value::Blob(b) => Value::Blob(Bytes::from(b.to_vec())),
    }
}

/// The arguments of a statement as the crate binds them: each positional
/// one by its number, and each named one the statement uses by its
/// placeholder. A named argument the statement does not use is left out,
/// as `Sqlite` does.
fn bound(
    sql: &str,
    args: Vec<Value>,
    names: Vec<String>,
    named: Vec<Value>,
) -> Result<Params, Failure> {
    let (wanted, written) = placeholders(sql);
    let given = args.len();
    if given != wanted && names.is_empty() {
        return Err(Failure {
            code: "SQLITE_RANGE".to_string(),
            message: format!(
                "the statement takes {}, and {} given",
                counted(wanted, "argument"),
                counted(given, "was")
            ),
        });
    }
    let positional = args.into_iter().take(wanted).map(stored);
    let mut used = Vec::new();
    for (name, value) in names.iter().zip(named) {
        let at = [":", "@", "$"]
            .iter()
            .map(|sigil| format!("{sigil}{name}"))
            .find(|p| written.contains(p));
        if let Some(at) = at {
            used.push((at, stored(value)));
        }
    }
    if used.is_empty() {
        return Ok(Params::Positional(positional.collect()));
    }
    let mut params: Vec<_> = (positional.enumerate())
        .map(|(i, value)| (format!("?{}", i + 1), value))
        .collect();
    params.append(&mut used);
    Ok(Params::Named(params))
}

/// The statement of `sql` on `connection`: the one prepared before, made
/// ready to run again, or a new one.
fn prepare(connection: &mut Connection, sql: &str) -> Result<Statement, LimboError> {
    match connection.prepared.remove(sql) {
        Some(mut statement) => {
            statement.reset()?;
            statement.clear_bindings();
            Ok(statement)
        }
        None => connection.inner.prepare(sql),
    }
}

/// The number of the placeholder `name` (`:a`, `?2`) in `statement`.
fn position(statement: &Statement, name: &str) -> Result<NonZero<usize>, LimboError> {
    if let Some(at) = statement.parameter_index(name) {
        return Ok(at);
    }
    let numbered = (name.strip_prefix('?'))
        .and_then(|n| n.parse::<usize>().ok())
        .and_then(NonZero::new)
        .filter(|&at| statement.parameters().is_indexed(at));
    numbered.ok_or_else(|| LimboError::InvalidArgument(format!("named parameter {name} not found")))
}

fn bind(statement: &mut Statement, params: Params) -> Result<(), LimboError> {
    match params {
        Params::Positional(values) => {
            for (i, value) in values.into_iter().enumerate() {
                statement.bind_at(NonZero::new(i + 1).expect("one or more"), value)?;
            }
        }
        Params::Named(values) => {
            for (name, value) in values {
                let at = position(statement, &name)?;
                statement.bind_at(at, value)?;
            }
        }
    }
    Ok(())
}

fn run(connection: &mut Connection, sql: &str, params: Params) -> Result<Answer, Failure> {
    let mut statement = prepare(connection, sql).map_err(failure)?;
    let width = statement.num_columns();
    let columns: Vec<String> = (0..width)
        .map(|i| statement.get_column_name(i).into_owned())
        .collect();
    let mut rows = Vec::new();
    let ran = bind(&mut statement, params).and_then(|()| {
        let mut waits = 0;
        while next(&mut statement, &mut waits)? {
            if let Some(row) = statement.row() {
                rows.push(row.get_values().map(read).collect());
            }
        }
        Ok(())
    });
    if let Err(e) = ran {
        // Not kept: a statement that failed is prepared again.
        statement.reset_best_effort();
        return Err(failure(e));
    }
    let changed = statement.n_change();
    let inserted = (changed > 0 && inserts(sql)).then(|| connection.last_insert_rowid());
    // Reset now, so that the connection holds no statement in progress
    // (which `COMMIT` refuses), and kept for the next time.
    statement.reset_best_effort();
    if connection.prepared.len() >= PREPARED {
        connection.prepared.clear();
    }
    connection.prepared.insert(sql.to_string(), statement);
    Ok(Answer {
        columns,
        rows,
        changed,
        inserted,
    })
}

/// Whether a statement only reads: it starts with `SELECT`, `VALUES`,
/// `EXPLAIN` or `PRAGMA`, or with `WITH` and writes nothing after. In WAL
/// mode the others take the turn to write first; one taken for a read
/// waits for its turn, and a write taken for a read waits in the
/// crate's busy handler instead.
fn reads(sql: &str) -> bool {
    let mut words = sql
        .split(|c: char| !c.is_ascii_alphabetic())
        .filter(|w| !w.is_empty())
        .map(str::to_ascii_lowercase);
    match words.next().as_deref() {
        Some("select" | "values" | "explain" | "pragma") => true,
        Some("with") => {
            !words.any(|w| matches!(w.as_str(), "insert" | "update" | "delete" | "replace"))
        }
        _ => false,
    }
}

/// Runs a statement outside a transaction.
fn run_outside(
    shared: &Shared,
    connection: &mut Connection,
    sql: &str,
    params: Params,
) -> Result<Answer, Failure> {
    if reads(sql) {
        return run(connection, sql, params);
    }
    if shared.mvcc {
        // The engine runs one write outside a transaction at a time too,
        // and the others look again now and then for `busy_timeout`: on a
        // slow disk one could find it busy each time, and got SQLITE_BUSY.
        take_writer(shared)?;
        let answer = run(connection, sql, params);
        free_writer(shared);
        return answer;
    }
    // In WAL mode a write takes its turn and the write lock first, as
    // `Sqlite`'s does.
    take_writer(shared)?;
    let answer = connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(failure)
        .and_then(|()| {
            let answer = run(connection, sql, params);
            let ended = match answer {
                Ok(_) => connection.execute_batch("COMMIT").map_err(failure),
                Err(_) => Ok(()),
            };
            if answer.is_err() || ended.is_err() {
                let _ = connection.execute_batch("ROLLBACK");
            }
            ended.and(answer)
        });
    free_writer(shared);
    answer
}

/// Opens the database file at `path`, or one in memory for `:memory:`, as
/// the crate `turso` did: with the platform's io, and without the
/// experimental features.
fn open_database(
    path: &str,
    read_only: bool,
    log: Option<Arc<Log>>,
) -> Result<Arc<turso_core::Database>, LimboError> {
    let io: Arc<dyn IO> = match log {
        _ if path == ":memory:" => Arc::new(turso_core::MemoryIO::new()),
        // A writer's: the writes of its log are seen.
        Some(log) => Arc::new(WriterIo {
            inner: Arc::new(turso_core::PlatformIO::new()?),
            log,
        }),
        None => Arc::new(turso_core::PlatformIO::new()?),
    };
    let flags = if read_only {
        OpenFlags::ReadOnly
    } else {
        OpenFlags::default()
    };
    let file = io.open_file(path, flags, true)?;
    let options = OpenOptions::new(Arc::new(SqliteDialect))
        .storage(Arc::new(DatabaseFile::new(file)))
        .flags(flags)
        .db_opts(DatabaseOpts::new());
    let mut state = OpenDbAsyncState::new();
    loop {
        match turso_core::Database::open_async(&mut state, io.clone(), path, &options)? {
            IOResult::Done(database) => return Ok(database),
            IOResult::IO(waiting) => waiting.wait(io.as_ref())?,
        }
    }
}

/// Opens the database at `url` (`sqlite:` or `file:`, as `Sqlite`'s),
/// creating its file, in MVCC mode when `mvcc` is 1 and WAL mode
/// otherwise.
#[export(blocking)]
pub fn turso_open(url: String, mvcc: i64) -> Result<Database, Failure> {
    open(&url, mvcc == 1, None)
}

/// [`turso_open`] in MVCC mode for the writer of a replication: it listens at `listen` for replicas that prove `token`, and
/// keeps `keep` bytes of its past log for them.
#[export(blocking)]
pub fn turso_open_writer(
    url: String,
    listen: String,
    token: String,
    keep: i64,
) -> Result<Database, Failure> {
    open(
        &url,
        true,
        Some(Role::Writer(Wanted {
            listen,
            token,
            keep,
            tls: None,
        })),
    )
}

/// [`turso_open_writer`] whose replicas connect with TLS, as the server
/// whose certificate chain and key are the PEM texts `cert` and `key`.
#[export(blocking)]
pub fn turso_open_writer_tls(
    url: String,
    listen: String,
    token: String,
    keep: i64,
    cert: String,
    key: String,
) -> Result<Database, Failure> {
    let tls = Some(Arc::new(
        crate::tls::server_config(&key, &cert).map_err(refused)?,
    ));
    open(
        &url,
        true,
        Some(Role::Writer(Wanted {
            listen,
            token,
            keep,
            tls,
        })),
    )
}

/// [`turso_open`] in MVCC mode for a replica of the writer at `writer`
///, proving `token`; with `tls` 1 the connection is TLS, the
/// writer's certificate checked against the PEM authorities of `ca` (the
/// system's when empty) for `servername` (the writer's host when empty).
#[export(blocking)]
pub fn turso_open_replica(
    url: String,
    writer: String,
    token: String,
    tls: i64,
    ca: String,
    servername: String,
) -> Result<Database, Failure> {
    let tls = trust_of(&writer, tls, &ca, &servername)?;
    let reach = replica::Reach { writer, token, tls };
    open(
        &url,
        true,
        Some(Role::Replica(Box::new(Follow::new(reach)))),
    )
}

/// How a replica checks the certificate of `writer`; not at all unless
/// `tls` is 1.
fn trust_of(
    writer: &str,
    tls: i64,
    ca: &str,
    servername: &str,
) -> Result<Option<replica::Trust>, Failure> {
    let trust = if tls == 1 {
        let config = crate::tls::client_config(ca).map_err(refused)?;
        let host = match servername {
            "" => host_of(writer),
            name => name.to_string(),
        };
        let name = rustls::pki_types::ServerName::try_from(host.clone()).map_err(|_| {
            refused(format!(
                "\"{host}\" is not a host name or address, to check the writer's certificate"
            ))
        })?;
        Some(replica::Trust {
            config: Arc::new(config),
            name,
        })
    } else {
        None
    };
    Ok(trust)
}

/// The host of `host:port`, without the brackets of an IPv6 address.
fn host_of(address: &str) -> String {
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .to_string()
}

/// The role `~replication` gives a database.
enum Role {
    Writer(Wanted),
    Replica(Box<Follow>),
}

/// What `~replication=Turso.Writer(...)` asks for.
struct Wanted {
    listen: String,
    token: String,
    keep: i64,
    tls: Option<Arc<rustls::ServerConfig>>,
}

impl Wanted {
    fn check(&self) -> Result<(), Failure> {
        if self.token.is_empty() {
            return Err(refused(
                "the token of a replication is empty: give both sides the same secret".into(),
            ));
        }
        if self.keep < 0 {
            return Err(refused(format!(
                "`keep` is {} bytes: it cannot be less than 0",
                self.keep
            )));
        }
        Ok(())
    }
}

/// One of the many databases of a folder ([`databases`]), and what its
/// replicas follow, if the folder is replicated.
struct OfMany {
    log: Option<Arc<Log>>,
    hub: Option<Arc<Hub>>,
    name: String,
}

fn refused(message: String) -> Failure {
    Failure {
        code: String::new(),
        message,
    }
}

/// A transaction on a connection of its own, which holds off any
/// checkpoint while it is open (an MVCC transaction holds the checkpoint's
/// lock to read), and is rolled back when dropped.
struct Holding(Connection);

impl Drop for Holding {
    fn drop(&mut self) {
        let _ = self.0.execute_batch("ROLLBACK");
    }
}

fn hold(database: &Arc<turso_core::Database>) -> Result<Holding, LimboError> {
    let connection = Connection {
        inner: database.connect()?,
        of: 0,
        prepared: HashMap::new(),
    };
    // Not long: other databases wait for the thread that asks.
    connection
        .inner
        .set_busy_timeout(Duration::from_millis(100));
    connection.execute_batch("BEGIN")?;
    let held = Holding(connection);
    // The transaction begins at its first read.
    held.0.execute_batch("SELECT count(*) FROM sqlite_schema")?;
    Ok(held)
}

fn open(url: &str, mvcc: bool, role: Option<Role>) -> Result<Database, Failure> {
    let path = path_of(url)?;
    let (path, read_only) = match path.strip_prefix("file:").and_then(|p| p.split_once('?')) {
        Some((file, query)) => {
            let mut read_only = false;
            for pair in query.split('&') {
                match pair {
                    "mode=ro" => read_only = true,
                    "mode=rw" | "mode=rwc" => read_only = false,
                    _ => {
                        return Err(Failure {
                            code: String::new(),
                            message: format!(
                                "\"{url}\" asks for `{pair}`, which Turso does not take; \
                                 its URL takes `?mode=ro` alone"
                            ),
                        })
                    }
                }
            }
            (file.to_string(), read_only)
        }
        None => (path, false),
    };
    let (replication, follow) = match role {
        Some(Role::Writer(wanted)) => (Some(wanted), None),
        Some(Role::Replica(follow)) => (None, Some(follow)),
        None => (None, None),
    };
    if let Some(follow) = follow {
        if path == ":memory:" || read_only {
            return Err(refused(format!(
                "\"{url}\" cannot be replicated: a replica writes what it follows to a file"
            )));
        }
        return open_replica(&path, follow);
    }
    let shared = open_shared(url, path, read_only, mvcc, replication, None)?;
    Ok(Database {
        shared: Arc::new(shared),
        pin: None,
    })
}

/// Opens the database file at `path`, which `url` named; `many` for one of
/// the many databases of a folder, whose replication is the folder's.
fn open_shared(
    url: &str,
    path: String,
    read_only: bool,
    mvcc: bool,
    replication: Option<Wanted>,
    many: Option<OfMany>,
) -> Result<Shared, Failure> {
    let mut listener = None;
    let mut log = many.as_ref().and_then(|m| m.log.clone());
    if let Some(wanted) = &replication {
        if path == ":memory:" || read_only {
            return Err(refused(format!(
                "\"{url}\" cannot be replicated: the writer of a replication writes a file"
            )));
        }
        wanted.check()?;
        listener = Some(hub::listen(&wanted.listen).map_err(|e| {
            refused(format!(
                "the writer of {path} cannot listen at {}: {e}",
                wanted.listen
            ))
        })?);
        let opened = Log::open(Path::new(&path), wanted.keep as u64, false)
            .map_err(|e| refused(format!("cannot keep the log of {path}: {e}")))?;
        log = Some(Arc::new(opened));
    }
    let database =
        open_database(&path, read_only, log.clone()).map_err(|e| not_opened(&path, e))?;
    let mut shared = shared_of(Arc::new(Opened::new(database)), mvcc, None);
    if many.is_some() {
        shared.many = true;
        // Thousands of them: each keeps few connections.
        shared.most = 2;
    }
    if let Some(log) = &log {
        // Marks the connections.
        shared.writer = Some(Writer {
            log: log.clone(),
            hub: many.as_ref().and_then(|m| m.hub.clone()),
            name: many.map_or(String::new(), |m| m.name),
        });
    }
    // The first connection sets the mode, which the file keeps: a file in
    // the other mode changes to this one, keeping its rows.
    let first = open_connection(&shared)?;
    let mode = if shared.mvcc { "'mvcc'" } else { "'wal'" };
    if !read_only {
        (first.execute_batch(&format!("PRAGMA journal_mode = {mode}"))).map_err(failure)?;
        // A new database's first page is made by the first transaction,
        // here, before any other connection: in turso 0.8.4 two connections
        // whose first transactions began at once could both make it, and
        // the second failed an assertion (`! self.db_initialized()`), as
        // tasks that migrated a new database did on Linux.
        first
            .execute_batch("BEGIN IMMEDIATE; COMMIT")
            .map_err(failure)?;
    }
    if log.as_ref().is_some_and(|log| log.foreign()) {
        // A log written without replication, or by another writer:
        // its frames name no tables, so they go into the file, which a
        // replica copies, before any replica is served.
        (first.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")).map_err(failure)?;
    }
    if let (Some(log), Some(listener), Some(wanted)) = (&log, listener, replication) {
        let alone = Alone {
            log: log.clone(),
            database: Arc::downgrade(&shared.opened.database()),
        };
        let cannot = |e| refused(format!("the writer of {path} cannot serve: {e}"));
        let source = Box::new(alone);
        let hub = Hub::new(&listener, log.id, wanted.token, wanted.tls, source).map_err(cannot)?;
        hub.serve(listener).map_err(cannot)?;
        if let Some(writer) = &mut shared.writer {
            writer.hub = Some(hub);
        }
    }
    shared
        .idle
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(first);
    Ok(shared)
}

/// Why the file at `path` did not open.
fn not_opened(path: &str, e: LimboError) -> Failure {
    // Turso locks the file for the process that opens it.
    let text = e.to_string();
    if text.contains("locked by another process") {
        return Failure {
            code: String::new(),
            message: format!(
                "cannot open {path}: another program has it open; Turso lets one \
                 program open a file at a time"
            ),
        };
    }
    let (code, message) = match e {
        LimboError::CompletionError(CompletionError::IOError(..)) => (
            "SQLITE_CANTOPEN".to_string(),
            "unable to open database file".to_string(),
        ),
        other => {
            let f = failure(other);
            (f.code, f.message)
        }
    };
    Failure {
        code: String::new(),
        message: format!("cannot open {path}: {message} ({code})"),
    }
}

fn shared_of(opened: Arc<Opened>, mvcc: bool, follow: Option<Arc<Follow>>) -> Shared {
    let most = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(2, 8);
    Shared {
        opened,
        mvcc,
        most,
        idle: Mutex::new(Vec::new()),
        closed: AtomicBool::new(false),
        writing: Mutex::new(false),
        written: Condvar::new(),
        writer: None,
        follow,
        many: false,
    }
}

/// Opens the file of a replica, in MVCC mode; `copied` is its place when it
/// is a copy just taken, which the file is given.
fn open_followed(
    path: &str,
    copied: Option<replication::Place>,
) -> Result<Arc<turso_core::Database>, Failure> {
    let database = open_database(path, false, None).map_err(|e| not_opened(path, e))?;
    let setup = database.connect().map_err(failure)?;
    setup
        .execute("PRAGMA journal_mode = 'mvcc'")
        .map_err(failure)?;
    drop(setup);
    if let Some(place) = copied {
        replica::save_place(&database, place).map_err(failure)?;
    }
    Ok(database)
}

/// Opens the replica at `path`: from its place, or from a copy the
/// writer sends, inside `connect`; then it follows on a thread of its own.
fn open_replica(path: &str, follow: Box<Follow>) -> Result<Database, Failure> {
    if follow.token_is_empty() {
        return Err(refused(
            "the token of a replication is empty: give both sides the same secret".into(),
        ));
    }
    let file = Path::new(path);
    // Where it is, from its own file, if it has one.
    let mut at = None;
    if fs::metadata(file).is_ok_and(|m| m.len() > 0) {
        let database = open_database(path, false, None).map_err(|e| not_opened(path, e))?;
        at = replica::read_place(&database).map_err(failure)?;
    }
    let writer = follow.writer.clone();
    let mut copied = None;
    let mut first = None;
    // A replica waits for its writer a while: the writer may be starting,
    // or waking from a suspended machine. Then it waits to be as far
    // as the writer, in the same time, so that the program serves
    // nothing before the replica is ready.
    let start = std::time::Instant::now();
    let until = start + replica::FIRST_REACH;
    let mut reached = follow.reach(at);
    let mut wait = Duration::from_millis(100);
    let mut told = false;
    while let Err(e) = &reached {
        if !replica::not_there_yet(e) || start.elapsed() >= replica::FIRST_REACH {
            break;
        }
        if !told {
            eprintln!(
                "hex: the replica at {path} cannot reach its writer at {writer} yet: {e}; \
                 trying again for up to {} s",
                replica::FIRST_REACH.as_secs()
            );
            told = true;
        }
        std::thread::sleep(wait.min(replica::FIRST_REACH.saturating_sub(start.elapsed())));
        wait = (wait * 2).min(Duration::from_secs(5));
        reached = follow.reach(at);
    }
    let stream = match reached {
        Ok((mut stream, _)) => {
            let message = (stream.receive())
                .map_err(|e| refused(format!("the replica lost its writer at {writer}: {e}")))?;
            match message {
                replication::Message::Copy {
                    writer: id,
                    generation,
                    database,
                    wal,
                } => {
                    replica::take_copy(&mut stream, file, database, wal).map_err(|e| {
                        refused(format!("the replica cannot take a copy from {writer}: {e}"))
                    })?;
                    copied = Some((id, generation, 0));
                }
                replication::Message::Refused(why) => {
                    return Err(refused(format!("the writer at {writer} refused: {why}")))
                }
                other => match replica::ended(&other) {
                    Some(why) => {
                        return Err(refused(format!(
                            "the replica cannot follow the writer at {writer}: {why}"
                        )))
                    }
                    None => first = Some(other),
                },
            }
            Some(stream)
        }
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            return Err(refused(format!(
                "the writer at {writer} refused the replica: {e}"
            )));
        }
        Err(e) if at.is_some() => {
            // Reads are answered from what it has meanwhile; it
            // is not ready until it reaches its writer.
            eprintln!(
                "hex: the replica cannot reach its writer at {writer}: {e}; it serves what it \
                 has, and is not ready until it reaches the writer"
            );
            None
        }
        Err(e) => {
            return Err(refused(format!(
                "the replica at {path} has no copy of the database yet, and cannot reach \
                 its writer at {writer}: {e}"
            )))
        }
    };
    let database = open_followed(path, copied)?;
    at = copied.or(at);
    follow.state().at = at;
    let follow: Arc<Follow> = Arc::from(follow);
    let reached = stream.is_some();
    if reached {
        follow.mark_connected();
    }
    match first {
        Some(replication::Message::Frames {
            generation,
            start,
            seed,
            bytes,
        }) => {
            replica::apply(&follow, &database, generation, start, seed, &bytes).map_err(refused)?;
        }
        Some(replication::Message::At { generation, offset }) => {
            follow.heard_at((generation, replication::settled(offset)));
        }
        _ => {}
    }
    let opened = Arc::new(Opened::new(database));
    replica::follow(follow.clone(), opened.clone(), path.into(), stream)
        .map_err(|e| refused(format!("the replica of {writer} cannot follow: {e}")))?;
    if reached && !follow.wait_ready(until) {
        eprintln!(
            "hex: the replica of {writer} did not catch up within {} s; it serves what it has, \
             and is not ready until it does",
            replica::FIRST_REACH.as_secs()
        );
    }
    let shared = shared_of(opened, true, Some(follow));
    let first = open_connection(&shared)?;
    shared
        .idle
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(first);
    Ok(Database {
        shared: Arc::new(shared),
        pin: None,
    })
}

/// On a replica, which runs no migration: waits up to 5 s for
/// the migrations `names` of the schema `key` to come from the writer.
#[export(blocking)]
pub fn turso_wait_migrations(
    db: &Database,
    key: String,
    names: Vec<String>,
) -> Result<i64, Failure> {
    let Some(follow) = &db.shared.follow else {
        return Ok(0);
    };
    let start = std::time::Instant::now();
    loop {
        let mut connection = lend(&db.shared)?;
        let sql = "select \"name\" from \"hex_migrations\" where \"schema\" = ?";
        let found = run(
            &mut connection,
            sql,
            Params::Positional(vec![turso_core::Value::from_text(key.clone())]),
        );
        give_back(&db.shared, connection);
        let ran: Vec<String> = match found {
            Ok(answer) => (answer.rows.iter())
                .filter_map(|row| match row.first() {
                    Some(Value::Text(name)) => Some(name.clone()),
                    _ => None,
                })
                .collect(),
            Err(f) if f.message.contains("no such table") => Vec::new(),
            Err(f) => return Err(f),
        };
        let missing: Vec<&String> = names.iter().filter(|n| !ran.contains(n)).collect();
        if missing.is_empty() {
            return Ok(0);
        }
        if start.elapsed() >= Duration::from_secs(5) {
            let listed = (missing.iter())
                .map(|n| format!("`{n}`"))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Failure {
                code: "HEX_MIGRATION".to_string(),
                message: format!(
                    "this replica runs no migration, and after 5 s it has not got {listed} \
                     of `{key}` from its writer at {}; run the program that migrates as the \
                     writer first",
                    follow.writer
                ),
            });
        }
        let state = follow.state();
        let _ = follow
            .changed
            .wait_timeout(state, Duration::from_millis(50));
    }
}

// The replication of a database, as `lib/hex/Turso.hex` asks for it
//: a `Turso.t` is `Sql`'s record of functions, so `Turso.position`,
// `waitFor` and `replication` run these statements, which Turso never
// sees.

/// The position of a database as text: the writer's id, the generation
/// and the offset, `.` between them; the id is empty without replication.
fn position_text(at: Option<replication::Place>) -> (String, i64, i64) {
    match at {
        Some((writer, generation, offset)) => {
            (replication::hex(&writer), generation as i64, offset as i64)
        }
        None => (String::new(), 0, 0),
    }
}

/// How far the database is: on the writer what it has committed, on a
/// replica what it has applied.
fn position_of(shared: &Shared) -> Option<replication::Place> {
    if let Some(writer) = &shared.writer {
        let (generation, offset) = writer.log.position();
        return Some((writer.log.id, generation, replication::settled(offset)));
    }
    shared.follow.as_ref().and_then(|f| f.position())
}

fn texts(columns: &[&str], rows: Vec<Vec<Value>>) -> Answer {
    Answer {
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows,
        changed: 0,
        inserted: None,
    }
}

/// Waits until the database is at `wanted` (the text of a position), for
/// up to `ms` milliseconds.
fn wait_for(shared: &Shared, wanted: &str, ms: i64) -> Result<Answer, Failure> {
    let done = Ok(texts(&[], Vec::new()));
    let parts: Vec<&str> = wanted.split('.').collect();
    let parsed = match parts.as_slice() {
        [id, g, o] => (id.parse::<String>().ok())
            .zip(g.parse::<u64>().ok())
            .zip(o.parse::<u64>().ok())
            .map(|((id, g), o)| (id, g, o)),
        _ => None,
    };
    let Some((id, generation, offset)) = parsed else {
        return Err(refused(format!(
            "\"{wanted}\" is not a position of a Turso database"
        )));
    };
    let wanted_at = (generation, replication::settled(offset));
    if let Some(writer) = &shared.writer {
        if id == replication::hex(&writer.log.id) || id.is_empty() {
            return done;
        }
        return Err(refused(
            "the position is another writer's: this database is the writer of its own log".into(),
        ));
    }
    let Some(follow) = &shared.follow else {
        return done;
    };
    if id.is_empty() {
        return done;
    }
    let limit = Duration::from_millis(ms.max(0) as u64);
    let start = std::time::Instant::now();
    loop {
        let at = follow.position();
        if let Some((writer, g, o)) = at {
            if replication::hex(&writer) != id {
                return Err(refused(format!(
                    "the position is another writer's than the one this replica follows, at {}",
                    follow.writer
                )));
            }
            if (g, o) >= wanted_at {
                return done;
            }
        }
        let left = limit.saturating_sub(start.elapsed());
        if left.is_zero() {
            let (_, g, o) = position_text(at);
            return Err(refused(format!(
                "the replica of {} is at {g}.{o}, and did not reach {generation}.{offset} \
                 within {ms} ms",
                follow.writer
            )));
        }
        // Behind, with a writer silent for a while: a new connection now.
        follow.nudge();
        let state = follow.state();
        let _ = follow
            .changed
            .wait_timeout(state, left.min(Duration::from_millis(100)));
    }
}

/// The replication of a database: one row, or none without replication.
fn status(shared: &Shared) -> Answer {
    let columns = [
        "role",
        "writer",
        "generation",
        "offset",
        "address",
        "connected",
        "writer_generation",
        "writer_offset",
        "heard_ms",
        "stopped",
        "ready",
    ];
    let (id, generation, offset) = position_text(position_of(shared));
    let row = |role: &str,
               address: String,
               connected: bool,
               writer_at: Option<(u64, u64)>,
               heard: Option<i64>,
               stopped: Option<String>,
               ready: bool| {
        let int = |n: Option<i64>| n.map_or(Value::Null, Value::Int);
        vec![
            Value::Text(role.into()),
            Value::Text(id.clone()),
            Value::Int(generation),
            Value::Int(offset),
            Value::Text(address),
            Value::Int(connected as i64),
            int(writer_at.map(|(g, _)| g as i64)),
            int(writer_at.map(|(_, o)| o as i64)),
            int(heard),
            stopped.map_or(Value::Null, Value::Text),
            Value::Int(ready as i64),
        ]
    };
    if let Some(writer) = &shared.writer {
        let (g, o) = writer.log.position();
        let at = Some((g, replication::settled(o)));
        return texts(
            &columns,
            vec![row(
                "writer",
                (writer.hub.as_ref()).map_or(String::new(), |hub| hub.at().to_string()),
                true,
                at,
                Some(0),
                None,
                true,
            )],
        );
    }
    if let Some(follow) = &shared.follow {
        let ready = follow.check();
        let state = follow.state();
        let heard = (follow.last_heard(&state)).map(|t| t.elapsed().as_millis() as i64);
        let r = row(
            "replica",
            follow.writer.clone(),
            state.connected,
            state.writer_at,
            heard,
            state.stopped_because.clone(),
            ready && state.ready,
        );
        return texts(&columns, vec![r]);
    }
    texts(&columns, Vec::new())
}

/// The replicas connected to a writer, and how far each has been sent.
fn replicas(shared: &Shared) -> Answer {
    let writer = shared.writer.as_ref();
    let sent = writer.and_then(|w| Some(w.hub.as_ref()?.replicas(&w.name)));
    let rows = (sent.unwrap_or_default().into_iter())
        .map(|(address, at)| {
            let (g, o) = at.unwrap_or((0, 0));
            vec![
                Value::Text(address.to_string()),
                Value::Int(g as i64),
                Value::Int(o as i64),
            ]
        })
        .collect();
    texts(&["address", "generation", "offset"], rows)
}

/// The statements of replication, or `None` for any other.
fn replication_statement(
    shared: &Shared,
    sql: &str,
    args: &[Value],
) -> Option<Result<Answer, Failure>> {
    Some(match sql {
        "PRAGMA hex_position" => {
            let (id, g, o) = position_text(position_of(shared));
            Ok(texts(
                &["writer", "generation", "offset"],
                vec![vec![Value::Text(id), Value::Int(g), Value::Int(o)]],
            ))
        }
        "PRAGMA hex_wait_for" => match args {
            [Value::Text(wanted), Value::Int(ms)] => wait_for(shared, wanted, *ms),
            _ => Err(refused(
                "hex_wait_for takes a position and milliseconds".into(),
            )),
        },
        "PRAGMA hex_replication" => Ok(status(shared)),
        "PRAGMA hex_replicas" => Ok(replicas(shared)),
        _ => return None,
    })
}

/// Runs one statement with positional `args`, and `named` values for the
/// `:name`, `@name` or `$name` placeholders in `names`.
#[export(blocking)]
pub fn turso_execute(
    db: &Database,
    sql: String,
    args: Vec<Value>,
    names: Vec<String>,
    named: Vec<Value>,
) -> Result<Answer, Failure> {
    if let Some(answer) = replication_statement(&db.shared, &sql, &args) {
        return answer;
    }
    let params = bound(&sql, args, names, named)?;
    let mut connection = lend(&db.shared)?;
    let answer = run_outside(&db.shared, &mut connection, &sql, params);
    give_back(&db.shared, connection);
    answer.map_err(|f| told(&db.shared, f))
}

/// Runs statements separated by `;`, with no arguments.
#[export(blocking)]
pub fn turso_execute_multiple(db: &Database, sql: String) -> Result<i64, Failure> {
    let connection = lend(&db.shared)?;
    let done = take_writer(&db.shared).and_then(|()| {
        let done = connection.execute_batch(&sql).map_err(failure);
        free_writer(&db.shared);
        done
    });
    give_back(&db.shared, connection);
    done.map(|()| 0).map_err(|f| told(&db.shared, f))
}

/// A connection inside a transaction: `BEGIN CONCURRENT` in MVCC mode,
/// `BEGIN IMMEDIATE` in WAL mode.
#[export(blocking)]
pub fn turso_begin(db: &Database) -> Result<Transaction, Failure> {
    begin(db, false)
}

/// [`turso_begin`] for a migration: foreign keys off on its
/// connection until it ends, and checked before it commits, as `Sqlite`'s.
#[export(blocking)]
pub fn turso_begin_migration(db: &Database) -> Result<Transaction, Failure> {
    begin(db, true)
}

fn begin(db: &Database, migration: bool) -> Result<Transaction, Failure> {
    let shared = &db.shared;
    let connection = lend(shared)?;
    if takes_turn(shared, migration) {
        if let Err(f) = take_writer(shared) {
            give_back(shared, connection);
            return Err(f);
        }
    }
    let start = match (migration, shared.mvcc) {
        (true, _) => "PRAGMA foreign_keys = OFF; BEGIN IMMEDIATE",
        (false, true) => "BEGIN CONCURRENT",
        (false, false) => "BEGIN IMMEDIATE",
    };
    if let Err(e) = connection.execute_batch(start) {
        if migration {
            let _ = connection.execute_batch(KEYS_ON);
        }
        give_back(shared, connection);
        if takes_turn(shared, migration) {
            free_writer(shared);
        }
        return Err(told(shared, failure(e)));
    }
    Ok(Transaction {
        shared: shared.clone(),
        held: Mutex::new(Held {
            connection: Some(connection),
            lost: None,
        }),
        migration,
        _pin: db.pin.clone(),
    })
}

/// Runs `f` on the transaction's connection. A failure after which the
/// engine holds no transaction any more, such as a conflict, is kept: the
/// statements after it are refused with it.
fn within<T>(
    tx: &Transaction,
    f: impl FnOnce(&mut Connection) -> Result<T, Failure>,
) -> Result<T, Failure> {
    let mut held = tx.held.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(lost) = &held.lost {
        return Err(again(lost));
    }
    let Some(connection) = held.connection.as_mut() else {
        return Err(ended());
    };
    let answer = f(connection).map_err(|f| told(&tx.shared, f));
    let autocommit = connection.is_autocommit();
    if let Err(failure) = &answer {
        if failure.code == BUSY_SNAPSHOT || autocommit {
            held.lost = Some(again(failure));
        }
    }
    answer
}

#[export(blocking)]
pub fn turso_tx_execute(
    tx: &Transaction,
    sql: String,
    args: Vec<Value>,
    names: Vec<String>,
    named: Vec<Value>,
) -> Result<Answer, Failure> {
    if let Some(answer) = replication_statement(&tx.shared, &sql, &args) {
        return answer;
    }
    let params = bound(&sql, args, names, named)?;
    within(tx, |connection| run(connection, &sql, params))
}

#[export(blocking)]
pub fn turso_tx_execute_multiple(tx: &Transaction, sql: String) -> Result<i64, Failure> {
    within(tx, |connection| {
        connection.execute_batch(&sql).map_err(failure)?;
        Ok(0)
    })
}

/// The references of a migration that name no row, as `PRAGMA
/// foreign_key_check` finds them.
fn broken_references(connection: &mut Connection) -> Result<Vec<String>, Failure> {
    let answer = run(
        connection,
        "PRAGMA foreign_key_check",
        Params::Positional(Vec::new()),
    )?;
    Ok((answer.rows.iter())
        .map(|row| {
            let text = |i: usize| match row.get(i) {
                Some(Value::Text(s)) => s.clone(),
                _ => String::new(),
            };
            let at = match row.get(1) {
                Some(Value::Int(id)) => format!(" row {id}"),
                _ => String::new(),
            };
            format!("{}{at} references {}", text(0), text(2))
        })
        .collect())
}

/// Commits (`commit` is 1) or rolls back the transaction, and gives its
/// connection back. A transaction the engine ended, as a conflict does,
/// gives that failure either way, so that `Sql.transaction` sees it.
#[export(blocking)]
pub fn turso_finish(tx: &Transaction, commit: i64) -> Result<i64, Failure> {
    let (taken, lost) = {
        let mut held = tx.held.lock().unwrap_or_else(|e| e.into_inner());
        (held.connection.take(), held.lost.take())
    };
    let Some(mut connection) = taken else {
        return Err(ended());
    };
    let done = if let Some(lost) = lost {
        let _ = connection.execute_batch("ROLLBACK");
        Err(lost)
    } else {
        let broken = match (tx.migration, commit == 1) {
            (true, true) => broken_references(&mut connection),
            _ => Ok(Vec::new()),
        };
        let done = match broken {
            Ok(broken) if broken.is_empty() => {
                let sql = if commit == 1 { "COMMIT" } else { "ROLLBACK" };
                connection.execute_batch(sql).map_err(failure)
            }
            Ok(broken) => Err(Failure {
                code: "SQLITE_CONSTRAINT_FOREIGNKEY".to_string(),
                message: format!("a reference names no row: {}", broken.join("; ")),
            }),
            Err(f) => Err(f),
        };
        if done.is_err() && commit == 1 {
            let _ = connection.execute_batch("ROLLBACK");
        }
        done
    };
    if tx.migration {
        let _ = connection.execute_batch(KEYS_ON);
    }
    give_back(&tx.shared, connection);
    if takes_turn(&tx.shared, tx.migration) {
        free_writer(&tx.shared);
    }
    done.map(|()| 0)
}

/// Closes the idle connections; the others close when they come back. A
/// writer first sends its replicas what is left of its log. One of the many
/// databases of a folder is the folder's to close: here nothing happens.
#[export(blocking)]
pub fn turso_close(db: &Database) -> i64 {
    if db.pin.is_none() {
        close_shared(&db.shared);
    }
    0
}

fn close_shared(shared: &Shared) {
    let mut idle = shared.idle.lock().unwrap_or_else(|e| e.into_inner());
    shared.closed.store(true, Ordering::SeqCst);
    idle.clear();
    if let Some(writer) = &shared.writer {
        if let (Some(hub), false) = (&writer.hub, shared.many) {
            hub.stop();
        }
    }
    if let Some(follow) = &shared.follow {
        follow.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(url: &str, mvcc: bool) -> Database {
        turso_open(url.into(), mvcc as i64).unwrap_or_else(|f| panic!("{}", f.message))
    }

    fn ok(db: &Database, sql: &str) -> Answer {
        turso_execute(db, sql.into(), vec![], vec![], vec![])
            .unwrap_or_else(|f| panic!("{sql}: {}", f.message))
    }

    #[test]
    fn placeholders_as_sqlite_numbers_them() {
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(placeholders("select ?, ?"), (2, vec![]));
        assert_eq!(placeholders("select ?3, ?"), (4, vec![]));
        assert_eq!(
            placeholders("select :a, @b, :a, $c"),
            (3, names(&[":a", "@b", "$c"]))
        );
        assert_eq!(placeholders("select ?, :a, ?"), (3, names(&[":a"])));
        assert_eq!(
            placeholders("select '?', \"?\", `:x`, [@y], 'it''s ?' -- ?\n /* :z */ , ?"),
            (1, vec![])
        );
        assert_eq!(placeholders("select a$b"), (0, vec![]));
    }

    #[test]
    fn statements_that_read() {
        assert!(reads("select 1"));
        assert!(reads("  WITH t AS (select 1) select * from t"));
        assert!(!reads("with t as (select 1) insert into u select * from t"));
        assert!(!reads("insert into t values (1)"));
    }

    #[test]
    fn a_conflict_has_its_own_error() {
        // `turso_core` tells a write-write conflict by an error of
        // its own, which `failure` turns into SQLITE_BUSY_SNAPSHOT. An update
        // that tells it otherwise fails here.
        let path =
            std::env::temp_dir().join(format!("hex-turso-conflict-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let database = open_database(path.to_str().unwrap(), false, None).unwrap();
        let connect = || Connection {
            inner: database.connect().unwrap(),
            of: 0,
            prepared: HashMap::new(),
        };
        let (a, b) = (connect(), connect());
        a.execute_batch("PRAGMA journal_mode = 'mvcc'").unwrap();
        a.execute_batch(
            "create table t (id integer primary key, n integer); insert into t values (1, 0)",
        )
        .unwrap();
        a.execute_batch("BEGIN CONCURRENT").unwrap();
        b.execute_batch("BEGIN CONCURRENT").unwrap();
        a.execute_batch("update t set n = n + 1 where id = 1")
            .unwrap();
        let second = b.execute_batch("update t set n = n + 1 where id = 1");
        assert!(
            matches!(&second, Err(LimboError::WriteWriteConflict)),
            "{second:?}"
        );
        assert_eq!(failure(second.unwrap_err()).code, BUSY_SNAPSHOT);
        drop((a, b, database));
        for end in ["", "-wal", "-log", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{end}", path.display()));
        }
    }

    #[test]
    fn single_writes_take_turns_in_mvcc_mode() {
        // While one write has the turn, another outside a transaction and a
        // migration wait for it, rather than for the engine's
        // `busy_timeout`; a read and a transaction go on.
        let dir = std::env::temp_dir().join(format!("hex-turso-turn-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = open(&format!("file:{}/a.db", dir.display()), true);
        ok(&db, "create table t (n integer)");
        take_writer(&db.shared).unwrap_or_else(|f| panic!("{}", f.message));
        std::thread::scope(|s| {
            let single = s.spawn(|| ok(&db, "insert into t values (1)").changed);
            let migration = s.spawn(|| turso_begin_migration(&db).map(|tx| turso_finish(&tx, 1)));
            let tx = turso_begin(&db).unwrap_or_else(|f| panic!("{}", f.message));
            let insert = "insert into t values (2)".to_string();
            assert!(turso_tx_execute(&tx, insert, vec![], vec![], vec![]).is_ok());
            assert!(turso_finish(&tx, 1).is_ok());
            assert_eq!(ok(&db, "select * from t").rows.len(), 1);
            std::thread::sleep(Duration::from_millis(100));
            assert!(!single.is_finished() && !migration.is_finished());
            free_writer(&db.shared);
            assert_eq!(single.join().unwrap(), 1);
            assert!(matches!(migration.join().unwrap(), Ok(Ok(_))));
        });
        assert_eq!(ok(&db, "select * from t").rows.len(), 2);
        // Every turn was given back.
        take_writer(&db.shared).unwrap_or_else(|f| panic!("{}", f.message));
        free_writer(&db.shared);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_conflict_ends_the_transaction() {
        let dir = std::env::temp_dir().join(format!("hex-turso-tx-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let db = open(&format!("file:{}/a.db", dir.display()), true);
        ok(&db, "create table t (id integer primary key, n integer)");
        ok(&db, "insert into t values (1, 0)");
        let first = turso_begin(&db).unwrap_or_else(|f| panic!("{}", f.message));
        let second = turso_begin(&db).unwrap_or_else(|f| panic!("{}", f.message));
        let bump = || "update t set n = n + 1 where id = 1".to_string();
        turso_tx_execute(&first, bump(), vec![], vec![], vec![])
            .unwrap_or_else(|f| panic!("{}", f.message));
        let lost = turso_tx_execute(&second, bump(), vec![], vec![], vec![]).err();
        assert_eq!(lost.map(|f| f.code).as_deref(), Some(BUSY_SNAPSHOT));
        // Refused after it, and given by `finish` whether it commits or not.
        let after = turso_tx_execute(&second, "select 1".into(), vec![], vec![], vec![]).err();
        assert_eq!(after.map(|f| f.code).as_deref(), Some(BUSY_SNAPSHOT));
        let finished = turso_finish(&second, 0).err();
        assert_eq!(finished.map(|f| f.code).as_deref(), Some(BUSY_SNAPSHOT));
        turso_finish(&first, 1).unwrap_or_else(|f| panic!("{}", f.message));
        let n = ok(&db, "select n from t").rows;
        assert!(matches!(n[0].as_slice(), [Value::Int(1)]));
        turso_close(&db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn foreign_keys_hold() {
        let db = open("sqlite::memory:", true);
        ok(&db, "create table a (id integer primary key)");
        ok(&db, "create table b (id integer primary key, a integer references a (id) on delete cascade)");
        ok(&db, "insert into a values (1)");
        ok(&db, "insert into b values (1, 1)");
        let missing = turso_execute(
            &db,
            "insert into b values (2, 9)".into(),
            vec![],
            vec![],
            vec![],
        )
        .err();
        assert_eq!(
            missing.map(|f| f.code).as_deref(),
            Some("SQLITE_CONSTRAINT_FOREIGNKEY")
        );
        ok(&db, "delete from a where id = 1");
        assert!(matches!(
            ok(&db, "select count(*) from b").rows[0].as_slice(),
            [Value::Int(0)]
        ));
    }
}

#[cfg(test)]
mod race {
    use super::*;

    #[test]
    fn a_new_database_written_at_once() {
        // Eight threads begin the first transactions of a new database at
        // once, in each mode; without the transaction `turso_open` runs,
        // turso 0.8.4 panicked within a few rounds on Linux.
        for round in 0..1000 {
            let start = Arc::new(std::sync::Barrier::new(8));
            let db = turso_open("sqlite::memory:".into(), (round % 2) as i64)
                .unwrap_or_else(|f| panic!("{}", f.message));
            let db = Arc::new(db);
            let threads: Vec<_> = (0..8)
                .map(|t| {
                    let (db, start) = (db.clone(), start.clone());
                    std::thread::spawn(move || {
                        start.wait();
                        let sql = format!("create table if not exists t{t} (x)");
                        turso_execute(&db, sql, vec![], vec![], vec![])
                            .unwrap_or_else(|f| panic!("{}", f.message));
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
        }
    }
}
