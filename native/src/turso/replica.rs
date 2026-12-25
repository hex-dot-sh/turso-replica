//! The replica of a replicated Turso database: a program with
//! a file of its own, which follows the writer's log and answers reads
//! from that file.
//!
//! - **Its place.** Where the replica is in the writer's log (the
//!   writer's id, a generation and an offset in it) is the row of the table
//!   `hex_replication` in its own file, written in the transaction that
//!   applies the frames up to there. So a replica stopped at any moment
//!   goes on from where its rows are, with nothing lost or applied twice.
//! - **A copy.** Inside `connect`, a replica with no place, or with one the
//!   writer no longer has (another writer's, or past what it keeps), is
//!   sent a copy of the writer's database, which replaces its file before
//!   Turso opens it. One that falls behind what the writer keeps while it
//!   follows, as on a machine suspended for long, is sent one too: its
//!   database is opened beside the old one, which answers reads until then,
//!   and the calls after it are of the new one.
//! - **Ready.** Whether it is as far as its writer is asked of the writer
//!   each time, on a connection of its own ([`Follow::check`]): a machine
//!   woken from a suspend has its old connection and its old clock, and
//!   nothing on it says that time has passed.
//! - **Applying.** Each message of frames is whole transactions, as many as
//!   were waiting (up to a megabyte): it is decoded by
//!   `turso_sync_engine` and applied as SQL through its replay session, on
//!   a connection of the replica's own, in one transaction with the place.
//! - **Reading and writing.** The program's connections are
//!   `query_only`: Turso itself refuses a write, which is told as
//!   `SQLITE_READONLY` naming the writer.
//! - **The writer away.** A replica that loses its writer, or cannot reach
//!   it at `connect` while it has a place, answers reads from what it has
//!   and tries again, a little later each time, up to [`LONGEST`] apart.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use genawaiter::GeneratorState;
use rustls::pki_types::ServerName;
use rustls::ClientConfig;
use turso_core::{LimboError, OpenFlags, IO};
use turso_sync_engine::database_sync_operations::{
    apply_logical_transactions_file_without_commit_excluding_client_txns_with_table_map_and_stats as apply_file,
    decode_raw_mvcc_logical_log_to_file,
};
use turso_sync_engine::database_tape::{
    DatabaseReplaySession, DatabaseReplaySessionOpts, DatabaseTape, DatabaseTapeOpts,
};
use turso_sync_engine::server_proto::{
    MvccLogicalLogMetadataProto, MvccLogicalLogRangeProto, PullUpdatesApplyMode,
    PullUpdatesProtocol, PullUpdatesRespProtoBody, PullUpdatesStreamKind,
};
use turso_sync_engine::types::Coro;

use super::feed::Feed;
use super::hub::WINDOW;
use super::replication::{
    greet, greeted, hex, proof, proves, receive, send, send_on, settled, Message, Place, Stream,
    HEADER,
};
use super::Opened;

/// The table of a replica's place, in its own file.
pub(crate) const PLACE_TABLE: &str = "hex_replication";

/// How long a replica waits at most between two tries to reach its writer.
pub(crate) const LONGEST: Duration = Duration::from_secs(5);
/// The first wait, doubled at each try that fails.
pub(crate) const SHORTEST: Duration = Duration::from_millis(100);
/// How long a writer may be silent before the replica takes it for gone:
/// an idle writer says that it is there every second.
/// A replica suspended with its machine wakes with a connection that may
/// be dead or stalled; it is given up this soon.
pub(crate) const SILENT: Duration = Duration::from_secs(3);
/// How long `waitFor` lets a writer be silent before it asks for a new
/// connection at once, not waiting for [`SILENT`].
pub(crate) const QUIET: Duration = Duration::from_secs(2);
/// How long a replica asked whether it is ready takes to find out, at most:
/// to ask its writer where it is, and to get there.
pub(crate) const CHECK: Duration = Duration::from_secs(1);
/// How long `connect` keeps trying to reach the writer of a replica with
/// no copy yet, before it gives up: a writer may be starting, or waking.
pub(crate) const FIRST_REACH: Duration = if cfg!(test) {
    Duration::from_secs(5)
} else {
    Duration::from_secs(30)
};

/// The stream of the only database this replica follows, and its name on the
/// writer: a writer of one database gives it none.
const STREAM: u32 = 1;
const NAME: &str = "";

/// A connection on which one database is followed. What came is told to the
/// writer as dealt with when the next message is asked for, so that it has
/// no more under way than the replica keeps up with.
pub(crate) struct Line {
    stream: Box<dyn Stream>,
    took: u64,
}

impl Line {
    pub(crate) fn receive(&mut self) -> io::Result<Message> {
        // Not for each commit.
        if self.took >= WINDOW / 4 {
            send_on(&mut self.stream, STREAM, &Message::Took(self.took))?;
            self.took = 0;
        }
        let message = receive(&mut self.stream)?;
        match &message {
            Message::Frames { bytes, .. } | Message::Piece(bytes) => {
                self.took += bytes.len() as u64
            }
            _ => {}
        }
        Ok(message)
    }
}

/// Why a writer ended the stream of its only database.
pub(crate) fn ended(message: &Message) -> Option<String> {
    match message {
        Message::Unknown | Message::Removed => Some(
            "it serves the databases of a folder (`Turso.Databases`), and `Turso.connect` follows \
             a writer of one database"
                .into(),
        ),
        Message::Lost(why) => Some(why.clone()),
        _ => None,
    }
}

/// The client side of a replica's connection, when it is TLS.
pub(crate) struct Trust {
    pub(crate) config: Arc<ClientConfig>,
    pub(crate) name: ServerName<'static>,
}

/// How a writer is reached.
pub(crate) struct Reach {
    /// Its address, as given.
    pub(crate) writer: String,
    pub(crate) token: String,
    pub(crate) tls: Option<Trust>,
}

/// Who has the connection on which a database is followed.
enum By {
    /// The replica itself, of a writer of one database.
    Itself(Reach),
    /// The folder the database is in, where it has this name.
    Folder(Weak<Feed>, String),
}

/// What applies the writer's transactions, kept from one message to the
/// next: a connection made for each would leave a trace in Turso's list of
/// databases, as `open_connection` says, and take longer.
#[derive(Default)]
struct Applying {
    /// The names of the writer's tables by their ids, as its frames give
    /// them.
    tables: BTreeMap<u64, String>,
    replay: Option<(Arc<turso_core::Database>, DatabaseReplaySession)>,
}

/// A replica of one database, as `connect` or a folder opened it, and how
/// far it is.
pub(crate) struct Follow {
    /// The address of the writer, as given.
    pub(crate) writer: String,
    by: By,
    pub(crate) state: Mutex<FollowState>,
    /// Told when the replica applies frames, hears from the writer, or
    /// stops.
    pub(crate) changed: Condvar,
    pub(crate) stopped: AtomicBool,
    /// Set by `waitFor` for a replica that is away: try now, not after the
    /// wait.
    retry: AtomicBool,
    /// When `waitFor` last nudged: at most every half second.
    nudged: Mutex<Option<Instant>>,
    /// The connection to the writer, to end it when the database closes.
    socket: Mutex<Option<TcpStream>>,
    applying: Mutex<Applying>,
}

pub(crate) struct FollowState {
    pub(crate) at: Option<Place>,
    pub(crate) connected: bool,
    /// Where the writer last said it was, and when: the replica had been
    /// sent its whole log up to there.
    pub(crate) writer_at: Option<(u64, u64)>,
    pub(crate) heard: Option<Instant>,
    /// Connected, and told by the writer that it has been sent everything:
    /// the replica is as far as its writer. False again as soon as
    /// the connection is lost.
    pub(crate) ready: bool,
    /// Why the replica stopped following, when it did.
    pub(crate) stopped_because: Option<String>,
}

impl Reach {
    /// A connection to the writer's address, waiting so long for each of
    /// its steps.
    pub(crate) fn dial(
        &self,
        connect: Duration,
        read: Duration,
        write: Duration,
    ) -> io::Result<TcpStream> {
        let addresses: Vec<_> = self.writer.to_socket_addrs()?.collect();
        let mut last = io::Error::new(io::ErrorKind::NotFound, "the address names no host");
        let mut tcp = None;
        for address in addresses {
            match TcpStream::connect_timeout(&address, connect) {
                Ok(stream) => {
                    tcp = Some(stream);
                    break;
                }
                Err(e) => last = e,
            }
        }
        let tcp = tcp.ok_or(last)?;
        tcp.set_nodelay(true)?;
        tcp.set_read_timeout(Some(read))?;
        tcp.set_write_timeout(Some(write))?;
        Ok(tcp)
    }

    /// The connection with TLS, if any.
    fn stream(&self, tcp: TcpStream) -> io::Result<Box<dyn Stream>> {
        Ok(match &self.tls {
            Some(trust) => {
                let connection =
                    rustls::ClientConnection::new(trust.config.clone(), trust.name.clone())
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                Box::new(rustls::StreamOwned::new(connection, tcp))
            }
            None => Box::new(tcp),
        })
    }

    /// The greeting and the proofs: the writer's id.
    pub(crate) fn introduce(&self, mut stream: impl Read + Write) -> io::Result<[u8; 16]> {
        let theirs = greeted(&mut stream)?;
        let ours = greet(&mut stream)?;
        send(
            &mut stream,
            &Message::Proof(proof(&self.token, "replica", &theirs, &ours)),
        )?;
        match receive(&mut stream)? {
            Message::Accepted { proof, writer } => {
                if !proves(&self.token, "writer", &theirs, &ours, &proof) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "the writer did not prove the token",
                    ));
                }
                Ok(writer)
            }
            Message::Refused(why) => Err(io::Error::new(io::ErrorKind::PermissionDenied, why)),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the writer answered the proof with {other:?}"),
            )),
        }
    }
}

impl Follow {
    pub(crate) fn new(reach: Reach) -> Follow {
        Follow::by(reach.writer.clone(), By::Itself(reach))
    }

    /// The database `name` of a folder, followed over the folder's connection.
    pub(crate) fn within(feed: &Arc<Feed>, name: &str) -> Follow {
        let by = By::Folder(Arc::downgrade(feed), name.into());
        Follow::by(feed.writer().into(), by)
    }

    fn by(writer: String, by: By) -> Follow {
        Follow {
            writer,
            by,
            state: Mutex::new(FollowState {
                at: None,
                connected: false,
                writer_at: None,
                heard: None,
                ready: false,
                stopped_because: None,
            }),
            changed: Condvar::new(),
            stopped: AtomicBool::new(false),
            retry: AtomicBool::new(false),
            nudged: Mutex::new(None),
            socket: Mutex::new(None),
            applying: Mutex::default(),
        }
    }

    pub(crate) fn state(&self) -> std::sync::MutexGuard<'_, FollowState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn token_is_empty(&self) -> bool {
        matches!(&self.by, By::Itself(reach) if reach.token.is_empty())
    }

    /// The replica reached its writer inside `connect`.
    pub(crate) fn mark_connected(&self) {
        self.heard(None);
    }

    /// The first message inside `connect` said the replica has it all.
    pub(crate) fn heard_at(&self, writer_at: (u64, u64)) {
        self.heard(Some(writer_at));
    }

    /// How far the replica is: its place, or where the writer said it had
    /// been sent everything, when that is further.
    pub(crate) fn position(&self) -> Option<Place> {
        let state = self.state();
        let (writer, generation, offset) = state.at?;
        let mut at = (generation, settled(offset));
        if let Some(sent) = state.writer_at {
            at = at.max(sent);
        }
        Some((writer, at.0, at.1))
    }

    /// The message of a write refused on this replica.
    pub(crate) fn refused_write(&self) -> String {
        format!(
            "this database is a replica: writes go to its writer, at {}",
            self.writer
        )
    }

    /// Connects to the writer, proves the token and says where the replica
    /// is: the connection, and the writer's id.
    pub(crate) fn reach(&self, at: Option<Place>) -> io::Result<(Line, [u8; 16])> {
        let By::Itself(reach) = &self.by else {
            return Err(io::Error::other("a folder reaches the writer"));
        };
        let tcp = reach.dial(Duration::from_secs(5), SILENT, Duration::from_secs(30))?;
        *self.socket.lock().unwrap_or_else(|e| e.into_inner()) = Some(tcp.try_clone()?);
        if self.stopped.load(Ordering::SeqCst) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "closed"));
        }
        let mut stream = reach.stream(tcp)?;
        let writer = reach.introduce(&mut stream)?;
        let follow = Message::Follow {
            name: NAME.into(),
            at,
        };
        send_on(&mut stream, STREAM, &follow)?;
        Ok((Line { stream, took: 0 }, writer))
    }

    /// Asks the writer where it is: a folder over its connection, and a
    /// replica of one database on a new one.
    fn ask(&self) -> io::Result<Place> {
        let reach = match &self.by {
            By::Itself(reach) => reach,
            By::Folder(feed, name) => {
                let at = match feed.upgrade() {
                    Some(feed) => feed.ask(name)?,
                    None => None,
                };
                return at.ok_or_else(|| io::ErrorKind::NotFound.into());
            }
        };
        let mut stream = reach.stream(reach.dial(CHECK, CHECK, CHECK)?)?;
        reach.introduce(&mut stream)?;
        send(&mut stream, &Message::Where { name: NAME.into() })?;
        match receive(&mut stream)? {
            Message::Answer(Some(at)) => Ok(at),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the writer answered where it is with {other:?}"),
            )),
        }
    }

    /// When the writer was last heard. A folder hears it for all of its
    /// databases at once.
    pub(crate) fn last_heard(&self, state: &FollowState) -> Option<Instant> {
        match &self.by {
            By::Itself(_) => state.heard,
            // Of a database that never heard it, the writer has said nothing.
            By::Folder(feed, _) => state.heard.and(feed.upgrade()).map(|f| f.last_heard()),
        }
    }

    /// Ends the connection to the writer and the thread that follows.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(socket) = self.socket.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = socket.shutdown(Shutdown::Both);
        }
        self.changed.notify_all();
    }

    /// Called by `waitFor` while the replica is behind: a connection the
    /// writer has been silent on for [`QUIET`] is ended, and a replica that
    /// is away tries again now. A replica woken from a suspended machine
    /// gets on in a moment, not when its old connection times out.
    pub(crate) fn nudge(&self) {
        if let By::Folder(feed, _) = &self.by {
            if let Some(feed) = feed.upgrade() {
                feed.nudge();
            }
            return;
        }
        let state = self.state();
        let quiet = state.heard.is_none_or(|t| t.elapsed() >= QUIET);
        let connected = state.connected;
        drop(state);
        if !quiet {
            return;
        }
        {
            let mut nudged = self.nudged.lock().unwrap_or_else(|e| e.into_inner());
            if nudged.is_some_and(|t| t.elapsed() < Duration::from_millis(500)) {
                return;
            }
            *nudged = Some(Instant::now());
        }
        if connected {
            if let Some(socket) = self
                .socket
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            {
                let _ = socket.shutdown(Shutdown::Both);
            }
        } else {
            self.retry.store(true, Ordering::SeqCst);
            self.changed.notify_all();
        }
    }

    /// Whether the replica is ready now: told it has everything, on a
    /// connection the writer spoke on within [`SILENT`]. A replica woken
    /// from a suspended machine has its old state, connection and all; the
    /// time since it heard its writer says it is not ready.
    pub(crate) fn ready(&self, state: &FollowState) -> bool {
        state.ready && (self.last_heard(state)).is_some_and(|t| t.elapsed() < SILENT)
    }

    /// Whether the replica is ready, asked of its writer: it is as far as
    /// the writer was when asked, or gets there within [`CHECK`]. What the
    /// replica heard before says nothing on a machine just woken from a
    /// suspend, whose clock stood still too.
    pub(crate) fn check(&self) -> bool {
        if !self.ready(&self.state()) {
            return false;
        }
        let until = Instant::now() + CHECK;
        let Ok((writer, generation, offset)) = self.ask() else {
            return false;
        };
        loop {
            let there = self
                .position()
                .is_some_and(|(w, g, o)| w == writer && (g, o) >= (generation, offset));
            let left = until.saturating_duration_since(Instant::now());
            if there || left.is_zero() {
                return there;
            }
            let state = self.state();
            if !state.connected {
                return false;
            }
            let _ = self
                .changed
                .wait_timeout(state, left.min(Duration::from_millis(20)));
        }
    }

    /// Waits until the replica is ready, or `until`: whether it is.
    pub(crate) fn wait_ready(&self, until: Instant) -> bool {
        let mut state = self.state();
        while !state.ready && state.stopped_because.is_none() {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            state = self
                .changed
                .wait_timeout(state, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        state.ready
    }

    /// The database is another one now: a copy just taken.
    pub(crate) fn renewed(&self) {
        *self.applying() = Applying::default();
    }

    fn applying(&self) -> std::sync::MutexGuard<'_, Applying> {
        self.applying.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The connection is lost: not connected, not ready.
    pub(crate) fn lost(&self) {
        let mut state = self.state();
        state.connected = false;
        state.ready = false;
        drop(state);
        self.changed.notify_all();
    }

    /// Notes what the writer said of where it is.
    pub(crate) fn heard(&self, writer_at: Option<(u64, u64)>) {
        let mut state = self.state();
        state.connected = true;
        state.heard = Some(Instant::now());
        if writer_at.is_some() {
            state.writer_at = writer_at;
            state.ready = true;
        }
        drop(state);
        self.changed.notify_all();
    }
}

/// Whether `connect` keeps trying after this error: the writer is not
/// there yet (refused, unreachable, timed out, its name not known yet), as
/// opposed to a writer that answered wrongly (a token or certificate).
pub(crate) fn not_there_yet(e: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        e.kind(),
        ConnectionRefused
            | ConnectionReset
            | ConnectionAborted
            | NotConnected
            | TimedOut
            | WouldBlock
            | HostUnreachable
            | NetworkUnreachable
            | NetworkDown
            | AddrNotAvailable
            | UnexpectedEof
            | NotFound
            | Interrupted
    ) || e.raw_os_error().is_some()
        && !matches!(e.kind(), PermissionDenied | InvalidData | InvalidInput)
}

/// Runs a coroutine of `turso_sync_engine`: its io is stepped each time it
/// yields, as the crate's own tests do.
pub(crate) fn drive<T>(
    io: &Arc<dyn IO>,
    work: impl AsyncFnOnce(&Coro<()>) -> turso_sync_engine::Result<T>,
) -> turso_sync_engine::Result<T> {
    let mut generator = genawaiter::sync::Gen::new(|co| async move {
        let coro: Coro<()> = co.into();
        work(&coro).await
    });
    loop {
        match generator.resume_with(Ok(())) {
            GeneratorState::Yielded(_) => io.step()?,
            GeneratorState::Complete(result) => return result,
        }
    }
}

/// The SQL that writes the replica's place.
fn place_sql(at: Place) -> String {
    let (writer, generation, offset) = at;
    format!(
        "INSERT OR REPLACE INTO {PLACE_TABLE} (id, writer, generation, at) \
         VALUES (1, x'{}', {generation}, {offset})",
        hex(&writer)
    )
}

/// Makes the table of the place, and writes `at` there.
pub(crate) fn save_place(
    database: &Arc<turso_core::Database>,
    at: Place,
) -> Result<(), LimboError> {
    let connection = database.connect()?;
    connection.set_busy_timeout(Duration::from_secs(30));
    connection.execute(format!(
        "CREATE TABLE IF NOT EXISTS {PLACE_TABLE} \
         (id INTEGER PRIMARY KEY, writer BLOB NOT NULL, generation INTEGER NOT NULL, \
         at INTEGER NOT NULL)"
    ))?;
    connection.execute(place_sql(at))
}

/// The place written in the file at `path`, if any.
pub(crate) fn read_place(
    database: &Arc<turso_core::Database>,
) -> Result<Option<Place>, LimboError> {
    let connection = database.connect()?;
    let sql = format!("SELECT writer, generation, at FROM {PLACE_TABLE} WHERE id = 1");
    let mut statement = match connection.prepare(&sql) {
        Ok(statement) => statement,
        Err(LimboError::ParseError(m)) if m.contains("no such table") => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut place = None;
    let mut waits = 0;
    while super::next(&mut statement, &mut waits)? {
        let Some(row) = statement.row() else { continue };
        let values: Vec<_> = row.get_values().cloned().collect();
        if let [turso_core::Value::Blob(writer), turso_core::Value::Numeric(g), turso_core::Value::Numeric(o)] =
            values.as_slice()
        {
            let number = |n: &turso_core::Numeric| match n {
                turso_core::Numeric::Integer(n) => u64::try_from(*n).ok(),
                _ => None,
            };
            if let (Ok(writer), Some(g), Some(o)) = (
                <[u8; 16]>::try_from(writer.as_slice()),
                number(g),
                number(o),
            ) {
                place = Some((writer, g, o));
            }
        }
    }
    Ok(place)
}

/// Takes a copy the writer sends after `Copy`, into the files of `path`:
/// once it is here whole, `app.db` and `app.db-wal` are replaced, and the
/// log of the file there before is removed. A database open on the old
/// files keeps them, without their names. Should the program stop in
/// between, `app.db` is missing, or has no place, and a copy is taken again.
pub(crate) fn take_copy(stream: &mut Line, path: &Path, database: u64, wal: u64) -> io::Result<()> {
    let name = |end: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(end);
        PathBuf::from(p)
    };
    let received = receive_copy(
        stream,
        [(database, name(".copy")), (wal, name("-wal.copy"))],
    );
    if let Err(e) = received {
        let _ = fs::remove_file(name(".copy"));
        let _ = fs::remove_file(name("-wal.copy"));
        return Err(e);
    }
    put_copy(path)
}

/// Puts a copy that is here whole, as `.copy` and `-wal.copy`, in place of
/// the database at `path`.
pub(crate) fn put_copy(path: &Path) -> io::Result<()> {
    let name = |end: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(end);
        PathBuf::from(p)
    };
    // Turso puts `.db-log` in place of the name's extension.
    for old in [
        path.with_extension("db-log"),
        name("-log"),
        name("-wal"),
        name(""),
    ] {
        match fs::remove_file(old) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    fs::rename(name("-wal.copy"), name("-wal"))?;
    fs::rename(name(".copy"), path)
}

fn receive_copy(stream: &mut Line, files: [(u64, PathBuf); 2]) -> io::Result<()> {
    for (len, file) in files {
        let mut out = fs::File::create(&file)?;
        let mut got = 0u64;
        while got < len {
            let piece = match stream.receive()? {
                Message::Piece(piece) => piece,
                Message::Beat => continue,
                other => {
                    let why = ended(&other).unwrap_or_else(|| "it was cut short".into());
                    return Err(io::Error::new(io::ErrorKind::InvalidData, why));
                }
            };
            got += piece.len() as u64;
            out.write_all(&piece)?;
        }
        out.sync_all()?;
    }
    Ok(())
}

/// Takes the copy the writer sends a replica that follows, and opens it in
/// place of the database before it.
fn renew(
    follow: &Follow,
    opened: &Opened,
    path: &str,
    stream: &mut Line,
    (generation, database, wal): (u64, u64, u64),
) -> Result<(), String> {
    let Some((writer, _, _)) = follow.state().at else {
        return Err("a copy came before the replica had a place".into());
    };
    take_copy(stream, Path::new(path), database, wal).map_err(|e| e.to_string())?;
    let place = (writer, generation, 0);
    let database = super::open_followed(path, Some(place)).map_err(|f| f.message)?;
    // The database first, then the place: whoever waited for a place reads
    // it.
    opened.replace(database);
    follow.renewed();
    follow.state().at = Some(place);
    Ok(())
}

/// Whether frames from `(generation, start)` go on from `at`.
fn continues(at: Option<Place>, generation: u64, start: u64) -> bool {
    match at {
        Some((_, g, o)) if g == generation => start == if o <= HEADER { 0 } else { o },
        Some((_, g, _)) => generation > g && start == 0,
        None => false,
    }
}

/// Applies the frames of a message, with the place after them, in one
/// transaction of the replica's.
pub(crate) fn apply(
    follow: &Follow,
    database: &Arc<turso_core::Database>,
    generation: u64,
    start: u64,
    seed: Option<u32>,
    bytes: &[u8],
) -> Result<(), String> {
    let at = follow.state().at;
    let Some((writer, _, _)) = at else {
        return Err("frames came before the replica had a place".into());
    };
    if !continues(at, generation, start) {
        return Err(format!(
            "frames from {generation}:{start} do not go on from {:?}",
            at.map(|a| (a.1, a.2))
        ));
    }
    let after = (writer, generation, start + bytes.len() as u64);
    let header = PullUpdatesRespProtoBody {
        server_revision: String::new(),
        db_size: 0,
        raw_encoding: None,
        zstd_encoding: None,
        stream_kind: PullUpdatesStreamKind::MvccLogicalLog as i32,
        apply_mode: PullUpdatesApplyMode::Incremental as i32,
        mvcc_log: Some(MvccLogicalLogMetadataProto {
            format: "lml3".into(),
            checkpoint_transition: false,
            ranges: vec![MvccLogicalLogRangeProto {
                generation,
                start_offset: start,
                end_offset: after.2,
                starts_with_header: start == 0,
                crc_seed: seed.map(|s| s.to_le_bytes().to_vec()),
            }],
        }),
        protocol: PullUpdatesProtocol::MvccLogical as i32,
    };
    let io = database.io.clone();
    // The transactions, decoded, in memory: the file is cut each time.
    let txns = turso_core::MemoryIO::new()
        .open_file("txns", OpenFlags::Create, false)
        .map_err(|e| e.to_string())?;
    let tape = DatabaseTape::new_with_opts(
        database.clone(),
        DatabaseTapeOpts {
            cdc_table: None,
            cdc_mode: Some("off".into()),
            disable_auto_checkpoint: false,
        },
    );
    let mut applying = follow.applying();
    let Applying { tables, replay } = &mut *applying;
    if (replay.as_ref()).is_some_and(|(of, _)| !Arc::ptr_eq(of, database)) {
        *replay = None;
    }
    let started = Instant::now();
    loop {
        let (first, mut begun) = (replay.is_none(), false);
        let applied = drive(&io, async |coro| {
            decode_raw_mvcc_logical_log_to_file(coro, &txns, bytes, &header).await?;
            // It takes itself to be in the transaction it began with, so
            // the others are begun and committed here, on its connection.
            let session = match replay {
                Some((_, session)) => {
                    session.conn().execute("BEGIN IMMEDIATE")?;
                    begun = true;
                    session
                }
                None => {
                    let opts = DatabaseReplaySessionOpts {
                        use_implicit_rowid: true,
                    };
                    let session = tape.start_replay_session(coro, opts).await?;
                    &mut replay.insert((database.clone(), session)).1
                }
            };
            // Transactions of a client of this id are left out; the
            // writer's have none, and an empty id would leave them all out.
            apply_file(coro, session, &txns, "hex: no client", tables).await?;
            session.conn().execute(place_sql(after))?;
            session.conn().execute("COMMIT")?;
            Ok(())
        });
        match applied {
            Ok(()) => {
                if let (true, Some((_, session))) = (first, &replay) {
                    // The temporary database in a file ends here: those of
                    // the next transactions are in memory.
                    let _ = session.conn().execute("PRAGMA temp_store = memory");
                }
                break;
            }
            Err(e) => {
                // One that found the file busy as it began has done nothing,
                // and is kept.
                if first || begun {
                    if let Some((_, session)) = replay.take() {
                        let _ = session.conn().execute("ROLLBACK");
                    }
                }
                let text = e.to_string();
                // Another transaction of the file's, such as a checkpoint:
                // tried again, as `busy_timeout` would.
                let busy = text.contains("busy") || text.contains("Busy");
                if !busy || started.elapsed() > Duration::from_secs(30) {
                    return Err(format!("applying {generation}:{start}: {text}"));
                }
                if follow.stopped.load(Ordering::SeqCst) {
                    return Err("the database closes".into());
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
    drop(applying);
    follow.state().at = Some(after);
    follow.changed.notify_all();
    Ok(())
}

/// Follows the writer on a thread of its own until the database closes:
/// `stream` is the connection `connect` made, if it reached the writer.
pub(crate) fn follow(
    follow: Arc<Follow>,
    opened: Arc<Opened>,
    path: String,
    stream: Option<Line>,
) -> io::Result<()> {
    std::thread::Builder::new()
        .name("hex-turso-follow".into())
        .spawn(move || run(&follow, &opened, &path, stream))?;
    Ok(())
}

fn run(follow: &Follow, opened: &Opened, path: &str, mut stream: Option<Line>) {
    let mut wait = SHORTEST;
    loop {
        if follow.stopped.load(Ordering::SeqCst) {
            return;
        }
        let Some(connection) = stream.as_mut() else {
            // Away: tried again, a little later each time.
            {
                let state = follow.state();
                let _ = follow.changed.wait_timeout_while(state, wait, |_| {
                    !follow.stopped.load(Ordering::SeqCst) && !follow.retry.load(Ordering::SeqCst)
                });
            }
            follow.retry.store(false, Ordering::SeqCst);
            if follow.stopped.load(Ordering::SeqCst) {
                return;
            }
            let at = follow.state().at;
            match follow.reach(at) {
                Ok((reached, writer)) => {
                    if at.is_some_and(|(w, _, _)| w != writer) {
                        stop_following(
                            follow,
                            format!(
                                "the writer at {} is another writer than the one this replica \
                                 follows; the replica takes a copy of it when it starts again",
                                follow.writer
                            ),
                        );
                        return;
                    }
                    stream = Some(reached);
                    follow.heard(None);
                }
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    stop_following(follow, e.to_string());
                    return;
                }
                Err(_) => wait = (wait * 2).min(LONGEST),
            }
            continue;
        };
        match connection.receive() {
            Ok(Message::Frames {
                generation,
                start,
                seed,
                bytes,
            }) => match apply(follow, &opened.database(), generation, start, seed, &bytes) {
                Ok(()) => {
                    wait = SHORTEST;
                    follow.heard(None)
                }
                Err(e) => {
                    if !follow.stopped.load(Ordering::SeqCst) {
                        eprintln!("hex: the replica of {} cannot apply: {e}", follow.writer);
                    }
                    stream = None;
                    follow.lost();
                }
            },
            Ok(Message::At { generation, offset }) => {
                wait = SHORTEST;
                follow.heard(Some((generation, settled(offset))))
            }
            Ok(Message::Beat) => follow.heard(None),
            Ok(Message::Refused(why)) => {
                stop_following(follow, why);
                return;
            }
            Ok(message @ (Message::Unknown | Message::Removed)) => {
                stop_following(follow, ended(&message).unwrap_or_default());
                return;
            }
            // Behind what the writer keeps.
            Ok(Message::Copy {
                writer: _,
                generation,
                database,
                wal,
            }) => {
                follow.state().ready = false;
                eprintln!(
                    "hex: the replica of {} is behind what its writer keeps of its log, and \
                     takes a new copy of the database",
                    follow.writer
                );
                match renew(
                    follow,
                    opened,
                    path,
                    connection,
                    (generation, database, wal),
                ) {
                    Ok(()) => {
                        wait = SHORTEST;
                        follow.heard(None)
                    }
                    Err(e) => {
                        if !follow.stopped.load(Ordering::SeqCst) {
                            eprintln!(
                                "hex: the replica of {} cannot take a copy: {e}; trying again",
                                follow.writer
                            );
                        }
                        // Longer each time: a copy may be large.
                        wait = (wait * 2).min(LONGEST);
                        stream = None;
                        follow.lost();
                    }
                }
            }
            Ok(_) | Err(_) => {
                stream = None;
                follow.lost();
            }
        }
    }
}

fn stop_following(follow: &Follow, why: String) {
    if !follow.stopped.load(Ordering::SeqCst) {
        eprintln!(
            "hex: the replica of {} stopped following: {why}",
            follow.writer
        );
    }
    let mut state = follow.state();
    state.connected = false;
    state.ready = false;
    state.stopped_because = Some(why);
    drop(state);
    follow.changed.notify_all();
}

#[cfg(test)]
mod follows;

#[cfg(test)]
pub(super) mod fails;
