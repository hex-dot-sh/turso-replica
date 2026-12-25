//! The many databases of one folder, as `Turso.Databases` gives them: one
//! per tenant, each a file of its own, opened when it is used and closed
//! when it has been still for a while. `docs/many-databases.md` says why.
//!
//! - **Files.** `<folder>/<two digits>/<name>.db`, the digits from a hash of
//!   the name, so that no folder holds more than its share. `<folder>/group`
//!   is locked for as long as the folder is open: one program at a time.
//! - **Slots.** A database that is open, opening or closing has a slot in
//!   [`State`]. The state's lock is held for bookkeeping alone, never while
//!   a file is opened or closed.
//! - **Pins.** Each [`Database`] lent, and each transaction of it, holds the
//!   [`Pin`] of its lending; a slot closes only with none. A pin is dropped
//!   with the value that holds it, so a program that panics, or keeps the
//!   database past `use`, is counted as well.
//! - **Replication** is the folder's: one [`Hub`] serves all of its
//!   databases. A replica follows a [`Log`], which is there with or without
//!   an engine: [`Group::logs`] sees to it that a file has one log at most,
//!   shared by the engine that writes it and the streams that read it.
//! - **A replica** of a folder has a [`Feed`] in place of the hub. A
//!   database is followed while it has a slot, and only then: its first use
//!   takes the slot ([`Slot::Coming`]), and lends it once the database is
//!   as far as the writer's, or as far as it can be. Its file stays when
//!   the slot goes, for the next use to go on from.
//! - **Removed** databases are noted in `<folder>/removed` by the id of
//!   their log before their files are deleted. A replica deletes its own
//!   only when the writer finds the id there: a writer that merely lacks a
//!   database, as one that started with an empty disk, says so and nothing
//!   more.
//! - **Waiting** is the caller's: a call that would wait (the database is
//!   being opened or prepared, or every slot is in use) answers `None`, and
//!   the Hex side sleeps and asks again. A task that holds a database may
//!   need the worker a waiting call would keep.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use hex_ffi::{export, opaque, record};
use ring::digest;
use ring::rand::{SecureRandom, SystemRandom};

use super::feed::{self, copy_of, Feed, Has, Tail};
use super::hub::{self, Found, Hub};
use super::replica::{Reach, FIRST_REACH};
use super::replication::{hex, id_of, unhex, Log};
use super::{
    close_shared, held, open_shared, refused, shared_of, trust_of, Database, OfMany, Shared, Wanted,
};
use crate::values::Failure;

/// As many databases as are open at once, when the program does not say.
const MOST: u64 = 1000;
/// Files an open database has, at most: its file, the WAL, the log, and
/// those of the writer of a replication, with a few to spare.
const FILES: u64 = 8;
/// Files left to the rest of the program.
const SPARE: u64 = 256;

/// A folder of databases, as `Turso.Databases.connect` opens it.
#[opaque]
pub struct Databases {
    group: Arc<Group>,
}

/// How many databases there are, are open, and are in use.
#[record]
pub struct Counted {
    pub databases: i64,
    pub opened: i64,
    pub used: i64,
    /// The replicas connected.
    pub replicas: i64,
    /// Whether the writer answers now, 1 or 0; 1 on what is no replica.
    pub connected: i64,
}

pub(super) struct Group {
    folder: PathBuf,
    /// `<folder>/group`, locked until the last database is closed.
    lock: Mutex<Option<fs::File>>,
    /// As many databases as are open at once.
    most: usize,
    /// How long a database is still before it is closed.
    idle: Duration,
    state: Mutex<State>,
    /// What replicas connect to, and as many bytes as each log keeps.
    pub(super) hub: OnceLock<(Arc<Hub>, u64)>,
    /// What follows the writer, on a replica.
    pub(super) feed: OnceLock<Arc<Feed>>,
    /// The logs in use, by the names of their databases. Locked before
    /// `state` when both are.
    logs: Mutex<HashMap<String, Weak<Log>>>,
    pub(super) graves: Mutex<Graves>,
    /// Tells the thread that closes still databases to end.
    ended: Arc<(Mutex<bool>, Condvar)>,
}

#[derive(Default)]
struct State {
    names: BTreeSet<String>,
    slots: HashMap<String, Slot>,
    /// The databases `~prepare` has run on since the program began.
    prepared: HashSet<String>,
    /// Those being removed: lent to nobody any more.
    leaving: HashSet<String>,
    closed: bool,
}

/// The databases removed: the ids of their logs, and the file they are in.
#[derive(Default)]
pub(super) struct Graves {
    path: PathBuf,
    ids: HashMap<[u8; 16], String>,
}

impl Graves {
    /// Reads `<folder>/removed`, and gives the names in it with their ids.
    fn read(folder: &Path) -> io::Result<(Graves, HashMap<String, [u8; 16]>)> {
        let path = folder.join("removed");
        let mut text = match fs::read_to_string(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
            got => got?,
        };
        // A line cut short, by a crash, is of a removal that had not begun.
        let whole = text.rfind('\n').map_or(0, |at| at + 1);
        if whole < text.len() {
            text.truncate(whole);
            let file = fs::OpenOptions::new().write(true).open(&path)?;
            file.set_len(whole as u64)?;
        }
        let (mut ids, mut names) = (HashMap::new(), HashMap::new());
        for line in text.lines() {
            let mut words = line.split(' ');
            let (Some(what), Some(id), Some(name)) =
                (words.next(), words.next().and_then(unhex), words.next())
            else {
                continue;
            };
            if what == "removed" {
                ids.insert(id, name.to_string());
                names.insert(name.to_string(), id);
            } else {
                ids.remove(&id);
                names.remove(name);
            }
        }
        Ok((Graves { path, ids }, names))
    }

    /// Notes that the database `name` is removed, or was `kept` after all.
    pub(super) fn note(&mut self, kept: bool, id: [u8; 16], name: &str) -> io::Result<()> {
        let mut file = (fs::OpenOptions::new().create(true).append(true)).open(&self.path)?;
        let what = if kept { "kept" } else { "removed" };
        file.write_all(format!("{what} {} {name}\n", hex(&id)).as_bytes())?;
        file.sync_all()?;
        if kept {
            self.ids.remove(&id);
        } else if self.ids.insert(id, name.into()).is_none() && self.ids.len() == 1 {
            // The file may be new.
            sync(self.path.parent().unwrap_or(Path::new(".")))?;
        }
        Ok(())
    }
}

/// The databases of a folder, as its [`Hub`] sees them.
struct Served(Weak<Group>);

impl hub::Source for Served {
    fn find(&self, name: &str, has: Option<[u8; 16]>) -> io::Result<Found> {
        let Some(group) = self.0.upgrade() else {
            return Ok(Found::Later);
        };
        let found = group.find(name, has)?;
        if let Found::Here(log) = &found {
            // Written before the folder was replicated: opening it folds
            // that into the file, which is then copied.
            if log.foreign() {
                let opened = group.lend(name, For::Copy).map_err(failed)?;
                if opened.is_none() || log.foreign() {
                    return Ok(Found::Later);
                }
            }
        }
        Ok(found)
    }

    fn hold(&self, name: &str) -> io::Result<Option<Box<dyn Send>>> {
        /// Ended in this order.
        struct Copying {
            _transaction: Box<dyn Send>,
            _pin: Pin,
        }
        let Some(group) = self.0.upgrade() else {
            return Ok(None);
        };
        let Some((shared, pin)) = group.lend(name, For::Copy).map_err(failed)? else {
            return Ok(None);
        };
        Ok(held(&shared.opened.database())?.map(|transaction| {
            Box::new(Copying {
                _transaction: transaction,
                _pin: pin,
            }) as Box<dyn Send>
        }))
    }

    fn buried(&self, names: &[String]) -> Vec<(String, [u8; 16])> {
        let Some(group) = self.0.upgrade() else {
            return Vec::new();
        };
        let names: HashSet<&String> = names.iter().collect();
        let graves = group.graves.lock().unwrap_or_else(|e| e.into_inner());
        (graves.ids.iter())
            .filter(|(_, name)| names.contains(name))
            .map(|(id, name)| (name.clone(), *id))
            .collect()
    }
}

/// The databases of a folder, as its [`Feed`] sees them.
struct Followed(Weak<Group>);

impl feed::Folder for Followed {
    fn names(&self) -> Vec<String> {
        let group = self.0.upgrade();
        group.map_or(Vec::new(), |g| g.state().names.iter().cloned().collect())
    }

    fn arrived(&self, name: &str) {
        if let Some(group) = self.0.upgrade() {
            group.state().names.insert(name.into());
        }
    }

    fn buried(&self, name: &str, id: [u8; 16]) -> bool {
        self.0.upgrade().is_none_or(|group| group.buried(name, id))
    }
}

fn failed(f: Failure) -> io::Error {
    io::Error::other(f.message)
}

/// What a database is lent for.
#[derive(Clone, Copy, PartialEq)]
enum For {
    Use,
    /// It is made, and must not be there.
    Create,
    /// To be copied to a replica, prepared or not.
    Copy,
}

enum Slot {
    /// Being opened, closed or removed by a call that will say how it went.
    Busy,
    Open(Open),
    /// On a replica: followed, and not as far as the writer's yet.
    Coming(Coming),
}

impl Slot {
    /// Since when nobody has it, if nobody does.
    fn still(&self) -> Option<Instant> {
        match self {
            Slot::Open(open) if open.pins == 0 => Some(open.used),
            Slot::Coming(coming) => Some(coming.used),
            _ => None,
        }
    }
}

struct Coming {
    tail: Arc<Tail>,
    since: Instant,
    /// When someone last asked for it.
    used: Instant,
}

struct Open {
    shared: Arc<Shared>,
    /// On a replica: what follows the writer's.
    tail: Option<Arc<Tail>>,
    /// The lendings of it that the program still has.
    pins: usize,
    /// When it was last lent or given back.
    used: Instant,
    /// Whether one lending is running `~prepare`; the others wait.
    preparing: bool,
}

/// A lending of a database: its slot stays open until this is dropped.
pub(super) struct Pin {
    group: Arc<Group>,
    name: String,
    /// Whether this lending is the one that runs `~prepare`.
    prepares: AtomicBool,
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut state = self.group.state();
        let closed = state.closed;
        let Some(Slot::Open(open)) = state.slots.get_mut(&self.name) else {
            return;
        };
        open.pins -= 1;
        open.used = Instant::now();
        if self.prepares.load(Ordering::SeqCst) {
            // It ended without saying so, as by a panic: another tries.
            open.preparing = false;
        }
        if closed && open.pins == 0 {
            let slot = state.slots.insert(self.name.clone(), Slot::Busy);
            drop(state);
            self.group.end(slot);
            self.group.gone(&self.name);
        }
    }
}

#[cfg(test)]
impl Databases {
    pub(super) fn group(&self) -> &Group {
        &self.group
    }
}

impl Drop for Databases {
    fn drop(&mut self) {
        self.group.close();
    }
}

impl Group {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn path(&self, name: &str) -> PathBuf {
        let hash = digest::digest(&digest::SHA256, name.as_bytes());
        self.folder
            .join(format!("{:02x}", hash.as_ref()[0]))
            .join(format!("{name}.db"))
    }

    fn logs(&self) -> MutexGuard<'_, HashMap<String, Weak<Log>>> {
        self.logs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The log of `name`, for its engine; none without replication.
    pub(super) fn log(&self, name: &str) -> io::Result<Option<Arc<Log>>> {
        self.log_in(&mut self.logs(), name)
    }

    fn log_in(
        &self,
        logs: &mut HashMap<String, Weak<Log>>,
        name: &str,
    ) -> io::Result<Option<Arc<Log>>> {
        let Some((_, keep)) = self.hub.get() else {
            return Ok(None);
        };
        if let Some(log) = logs.get(name).and_then(Weak::upgrade) {
            return Ok(Some(log));
        }
        let log = Arc::new(Log::open(&self.path(name), *keep, true)?);
        if logs.len() == logs.capacity() {
            // Rather than grow, if some are no longer used.
            logs.retain(|_, log| log.strong_count() > 0);
        }
        logs.insert(name.to_string(), Arc::downgrade(&log));
        Ok(Some(log))
    }

    /// What `name` is to a replica that has the log of the id `has`.
    fn find(&self, name: &str, has: Option<[u8; 16]>) -> io::Result<Found> {
        // Locked throughout: a removal that begins meanwhile finds the log.
        let mut logs = self.logs();
        {
            let state = self.state();
            if state.closed || state.leaving.contains(name) {
                return Ok(Found::Later);
            }
            if !state.names.contains(name) {
                let graves = self.graves.lock().unwrap_or_else(|e| e.into_inner());
                return Ok(match has {
                    Some(id) if graves.ids.contains_key(&id) => Found::Removed,
                    _ => Found::Unknown,
                });
            }
        }
        let log = self.log_in(&mut logs, name)?;
        Ok(log.map_or(Found::Later, Found::Here))
    }

    /// The log of `name`, if anyone has it.
    fn followed(&self, name: &str) -> Option<Arc<Log>> {
        self.logs().get(name).and_then(Weak::upgrade)
    }

    /// Closes what a slot held.
    fn end(&self, slot: Option<Slot>) {
        let tail = match slot {
            Some(Slot::Open(open)) => {
                close_shared(&open.shared);
                open.tail
            }
            Some(Slot::Coming(coming)) => Some(coming.tail),
            Some(Slot::Busy) | None => None,
        };
        if let (Some(tail), Some(feed)) = (tail, self.feed.get()) {
            feed.unfollow(&tail);
        }
    }

    /// The slot of `name` is no more. The last one of a closed folder lets
    /// another program open it.
    fn gone(&self, name: &str) {
        self.state().slots.remove(name);
        self.unlock();
    }

    fn unlock(&self) {
        let state = self.state();
        if state.closed && state.slots.is_empty() {
            drop(self.lock.lock().unwrap_or_else(|e| e.into_inner()).take());
        }
    }

    fn close(&self) {
        self.state().closed = true;
        self.close_those(|state| {
            (state.slots.iter())
                .filter(|(_, slot)| slot.still().is_some())
                .map(|(name, _)| name.clone())
                .collect()
        });
        if let Some((hub, _)) = self.hub.get() {
            hub.stop();
        }
        if let Some(feed) = self.feed.get() {
            feed.stop();
        }
        self.unlock();
        *self.ended.0.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.ended.1.notify_all();
    }

    /// Closes the databases `which` picks among those nobody has. Their
    /// slots are busy meanwhile, so that none is opened while it closes.
    fn close_those(&self, which: impl FnOnce(&State) -> Vec<String>) {
        let taken: Vec<(String, Slot)> = {
            let mut state = self.state();
            (which(&state).into_iter())
                .filter_map(|name| {
                    let slot = state.slots.insert(name.clone(), Slot::Busy)?;
                    Some((name, slot))
                })
                .collect()
        };
        for (name, slot) in taken {
            self.end(Some(slot));
            self.gone(&name);
        }
    }

    /// Closes the databases that have been still for long enough, and gives
    /// how long until the next one has.
    fn close_still(&self) -> Duration {
        let now = Instant::now();
        self.close_those(|state| {
            (state.slots.iter())
                .filter(|(_, slot)| {
                    (slot.still()).is_some_and(|used| now.duration_since(used) >= self.idle)
                })
                .map(|(name, _)| name.clone())
                .collect()
        });
        let state = self.state();
        (state.slots.values())
            .filter_map(|slot| Some(self.idle.saturating_sub(slot.still()?.elapsed())))
            .min()
            .unwrap_or(self.idle)
            .max(Duration::from_millis(10))
    }

    /// Room for one more: whether there is, after closing the database that
    /// has been still the longest if there was none.
    fn room(&self) -> bool {
        if self.state().slots.len() < self.most {
            return true;
        }
        self.close_those(|state| {
            (state.slots.iter())
                .filter_map(|(name, slot)| match slot {
                    // Someone waits for it: two of them would close each
                    // other's for ever.
                    Slot::Coming(c) if c.used.elapsed() < Duration::from_secs(1) => None,
                    slot => Some((slot.still()?, name)),
                })
                .min()
                .map(|(_, name)| name.clone())
                .into_iter()
                .collect()
        });
        self.state().slots.len() < self.most
    }
}

/// The names a database may have: they are file names, on any file system,
/// and come from outside.
fn checked(name: &str) -> Result<(), Failure> {
    let plain = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let bytes = name.as_bytes();
    let good = matches!(bytes.first(), Some(&c) if plain(c))
        && bytes.len() <= 64
        && bytes.iter().all(|&c| plain(c) || c == b'-' || c == b'_');
    if good {
        return Ok(());
    }
    Err(refused(format!(
        "\"{}\" is not a name for a database: use 1 to 64 of a-z, 0-9, `-` and `_`, \
         beginning with a letter or a digit",
        name.escape_debug()
    )))
}

fn missing(name: &str) -> Failure {
    refused(format!(
        "there is no database \"{name}\"; `Turso.Databases.create` makes one"
    ))
}

/// Why a replica makes and removes no database.
fn on_the_writer(feed: &Feed, what: &str) -> Failure {
    Failure {
        code: "SQLITE_READONLY".into(),
        message: format!(
            "these databases are a replica's: they are {what} on their writer, at {}",
            feed.writer()
        ),
    }
}

fn ended() -> Failure {
    refused("the databases are closed".into())
}

/// Lets the program have `most` databases open: raises its limit of open
/// files as far as that takes. Without `most`, as many as the limit allows,
/// up to [`MOST`].
fn room_for(most: Option<u64>) -> Result<usize, Failure> {
    let wanted = most.unwrap_or(MOST);
    let files = wanted.saturating_mul(FILES).saturating_add(SPARE);
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid `rlimit` to write to.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Ok(wanted as usize);
    }
    // macOS says there is no limit, and has one.
    let most_files = limit.rlim_max.min(files_of_the_kernel());
    limit.rlim_cur = limit.rlim_cur.min(most_files);
    if limit.rlim_cur < files {
        let raised = libc::rlimit {
            rlim_cur: files.min(most_files),
            rlim_max: limit.rlim_max,
        };
        // SAFETY: `raised` is a valid `rlimit` to read.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
            limit = raised;
        }
    }
    if limit.rlim_cur >= files {
        return Ok(wanted as usize);
    }
    let fits = limit.rlim_cur.saturating_sub(SPARE) / FILES;
    match most {
        None => Ok(fits.max(1) as usize),
        Some(most) => Err(refused(format!(
            "~maxOpen is {most}, which takes {files} open files, and this program may have {}: \
             raise its limit (`ulimit -n`), or give a ~maxOpen of at most {fits}",
            limit.rlim_cur
        ))),
    }
}

/// The files the kernel lets a program open, whatever its limit says.
#[cfg(target_os = "macos")]
fn files_of_the_kernel() -> u64 {
    let (mut files, mut size) = (0i32, size_of::<i32>());
    // SAFETY: `files` is an `i32` to write to, `size` its size, and nothing
    // is set.
    let got = unsafe {
        libc::sysctlbyname(
            c"kern.maxfilesperproc".as_ptr(),
            (&raw mut files).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if got == 0 && files > 0 {
        files as u64
    } else {
        u64::MAX
    }
}

#[cfg(not(target_os = "macos"))]
fn files_of_the_kernel() -> u64 {
    u64::MAX
}

/// Puts the names in `folder` on the disk, as a new or deleted file changes them.
fn sync(folder: &Path) -> io::Result<()> {
    fs::File::open(folder)?.sync_all()
}

/// Opens the folder of databases `folder`, making it if it is not there: at
/// most `most` of them are open at once (0 for as many as fit, up to 1000),
/// and one still for `idle_ms` milliseconds is closed.
#[export(blocking)]
pub fn databases_open(folder: String, most: i64, idle_ms: i64) -> Result<Databases, Failure> {
    open_folder(folder, most, idle_ms, Kind::Alone)
}

/// [`databases_open`] for a replica of the folder the writer at `writer`
/// serves, proving `token`; `tls`, `ca` and `servername` as
/// [`super::turso_open_replica`]'s.
#[allow(clippy::too_many_arguments)]
#[export(blocking)]
pub fn databases_open_replica(
    folder: String,
    most: i64,
    idle_ms: i64,
    writer: String,
    token: String,
    tls: i64,
    ca: String,
    servername: String,
) -> Result<Databases, Failure> {
    if token.is_empty() {
        return Err(refused(
            "the token of a replication is empty: give both sides the same secret".into(),
        ));
    }
    let tls = trust_of(&writer, tls, &ca, &servername)?;
    let reach = Reach { writer, token, tls };
    open_folder(folder, most, idle_ms, Kind::Replica(reach))
}

/// What `~replication` makes of a folder.
enum Kind {
    Alone,
    Writer(Wanted),
    Replica(Reach),
}

/// [`databases_open`] for the writer of a replication: it listens at `listen`
/// for replicas that prove `token`, and each database keeps up to `keep`
/// bytes of its past log for them, or as many as it is large. With `tls` 1
/// they connect with TLS, to a server whose certificate chain and key are
/// the PEM texts `cert` and `key`.
#[allow(clippy::too_many_arguments)]
#[export(blocking)]
pub fn databases_open_writer(
    folder: String,
    most: i64,
    idle_ms: i64,
    listen: String,
    token: String,
    keep: i64,
    tls: i64,
    cert: String,
    key: String,
) -> Result<Databases, Failure> {
    let tls = match tls {
        1 => Some(Arc::new(
            crate::tls::server_config(&key, &cert).map_err(refused)?,
        )),
        _ => None,
    };
    let wanted = Wanted {
        listen,
        token,
        keep,
        tls,
    };
    wanted.check()?;
    open_folder(folder, most, idle_ms, Kind::Writer(wanted))
}

fn open_folder(folder: String, most: i64, idle_ms: i64, kind: Kind) -> Result<Databases, Failure> {
    let cannot = |e: io::Error| refused(format!("cannot open the databases in `{folder}`: {e}"));
    if folder.is_empty() {
        return Err(refused(
            "the databases need a folder, such as \"data/tenants\"".into(),
        ));
    }
    let most = room_for((most > 0).then_some(most as u64))?;
    fs::create_dir_all(&folder).map_err(cannot)?;
    let path = fs::canonicalize(&folder).map_err(cannot)?;
    let mut lock = (fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true))
    .open(path.join("group"))
    .map_err(cannot)?;
    lock.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => refused(format!(
            "the databases in `{folder}` are open already, here or in another program: \
             one program at a time opens a folder, once"
        )),
        fs::TryLockError::Error(e) => cannot(e),
    })?;
    let (mut names, mut cut_short) = (BTreeSet::new(), Vec::new());
    for part in fs::read_dir(&path).map_err(cannot)? {
        let part = part.map_err(cannot)?;
        if !part.file_type().map_err(cannot)?.is_dir() {
            continue;
        }
        for file in fs::read_dir(part.path()).map_err(cannot)? {
            let file = file.map_err(cannot)?;
            let (at, file) = (file.path(), file.file_name());
            if at.extension().is_some_and(|end| end == "copy") {
                cut_short.push(at);
                continue;
            }
            let name = file.to_str().and_then(|f| f.strip_suffix(".db"));
            if let Some(name) = name.filter(|n| checked(n).is_ok()) {
                names.insert(name.to_string());
            }
        }
    }
    let (graves, buried) = Graves::read(&path).map_err(cannot)?;
    let mut said = String::new();
    lock.read_to_string(&mut said).map_err(cannot)?;
    let copies = said.lines().any(|l| l == COPIES);
    let mut id = [0; 16];
    match &kind {
        Kind::Replica(reach) if !copies => {
            // Those of a writer, or of no replication, would be replaced by
            // the writer's of the same names.
            if !names.is_empty() {
                return Err(refused(format!(
                    "`{folder}` has databases of its own, and a replica of the writer at {} \
                     would replace them: give the replica another folder",
                    reach.writer
                )));
            }
            say(&mut lock, &format!("{COPIES}\n")).map_err(cannot)?;
        }
        Kind::Replica(_) => {
            // Of a program that ended while they came.
            for copy in cut_short {
                fs::remove_file(copy).map_err(cannot)?;
            }
        }
        Kind::Writer(_) => id = folder_id(&mut lock, &said).map_err(cannot)?,
        // Written to from here on: no copies any more.
        Kind::Alone if copies => say(&mut lock, "").map_err(cannot)?,
        Kind::Alone => {}
    }
    let group = Arc::new(Group {
        folder: path,
        lock: Mutex::new(Some(lock)),
        most,
        idle: Duration::from_millis(idle_ms.max(1) as u64),
        state: Mutex::new(State {
            names,
            ..State::default()
        }),
        hub: OnceLock::new(),
        feed: OnceLock::new(),
        logs: Mutex::default(),
        graves: Mutex::new(graves),
        ended: Arc::default(),
    });
    for (name, id) in buried {
        // A removal the program did not live to finish.
        let file = group.path(&name);
        if group.state().names.contains(&name) && id_of(&file) == Some(id) {
            delete(&file).map_err(cannot)?;
            group.state().names.remove(&name);
        }
    }
    if let Kind::Writer(wanted) = kind {
        let cannot = |e: io::Error| {
            refused(format!(
                "the writer of `{folder}` cannot listen at {}: {e}",
                wanted.listen
            ))
        };
        let listener = hub::listen(&wanted.listen).map_err(cannot)?;
        let source = Box::new(Served(Arc::downgrade(&group)));
        let hub = Hub::new(&listener, id, wanted.token, wanted.tls, source).map_err(cannot)?;
        let _ = group.hub.set((hub.clone(), wanted.keep as u64));
        hub.serve(listener).map_err(cannot)?;
    } else if let Kind::Replica(reach) = kind {
        follow_folder(&group, reach, &folder)?;
    }
    let (weak, told) = (Arc::downgrade(&group), group.ended.clone());
    std::thread::Builder::new()
        .name("hex-turso-idle".into())
        .spawn(move || close_when_still(&weak, &told))
        .map_err(cannot)?;
    Ok(Databases { group })
}

/// Follows the writer, and waits a while for it: it may be starting, or
/// waking. Without it, a folder that has databases answers from those.
fn follow_folder(group: &Arc<Group>, reach: Reach, folder: &str) -> Result<(), Failure> {
    let writer = reach.writer.clone();
    let cannot = |why: String| {
        refused(format!(
            "the replica in `{folder}` cannot follow the writer at {writer}: {why}"
        ))
    };
    let followed = Box::new(Followed(Arc::downgrade(group)));
    let feed = Feed::start(reach, followed).map_err(|e| cannot(e.to_string()))?;
    let _ = group.feed.set(feed.clone());
    let why = match feed.wait_connected(Instant::now() + FIRST_REACH) {
        Ok(true) => return Ok(()),
        Err(why) => why,
        Ok(false) if !group.state().names.is_empty() => {
            eprintln!(
                "hex: the replica in `{folder}` cannot reach its writer at {writer}; it serves \
                 what it has until it does"
            );
            return Ok(());
        }
        Ok(false) => format!(
            "it cannot be reached after {} s, and there is no database here yet",
            FIRST_REACH.as_secs()
        ),
    };
    group.close();
    Err(cannot(why))
}

/// What the file `group` says of a folder whose databases are copies.
const COPIES: &str = "replica";

/// Writes `text` in the file `group`.
fn say(file: &mut fs::File, text: &str) -> io::Result<()> {
    file.set_len(0)?;
    file.rewind()?;
    file.write_all(text.as_bytes())?;
    file.sync_all()
}

/// The id of a folder, in its file `group`, which says `text`: made the
/// first time.
fn folder_id(file: &mut fs::File, text: &str) -> io::Result<[u8; 16]> {
    let id = text.lines().find_map(|l| l.strip_prefix("id "));
    if let Some(id) = id.and_then(unhex) {
        return Ok(id);
    }
    let mut id = [0u8; 16];
    (SystemRandom::new().fill(&mut id))
        .map_err(|_| io::Error::other("no random numbers for the folder's id"))?;
    say(file, &format!("id {}\n", hex(&id)))?;
    Ok(id)
}

/// Closes still databases until the group ends.
fn close_when_still(group: &Weak<Group>, told: &(Mutex<bool>, Condvar)) {
    loop {
        let Some(wait) = group.upgrade().map(|g| g.close_still()) else {
            return;
        };
        let ended = told.0.lock().unwrap_or_else(|e| e.into_inner());
        let (ended, _) =
            (told.1.wait_timeout_while(ended, wait, |e| !*e)).unwrap_or_else(|e| e.into_inner());
        if *ended {
            return;
        }
    }
}

/// Lends the database `name`, opening it if it is not open; with `create` 1
/// it is made, and must not be there. `None` when that has to wait. A
/// database not prepared yet is lent to one caller, which
/// [`databases_prepares`] tells to prepare it.
#[export(blocking)]
pub fn databases_lend(
    all: &Databases,
    name: String,
    create: i64,
) -> Result<Option<Database>, Failure> {
    let purpose = if create == 1 { For::Create } else { For::Use };
    let lent = all.group.lend(&name, purpose)?;
    Ok(lent.map(|(shared, pin)| Database {
        shared,
        pin: Some(Arc::new(pin)),
    }))
}

impl Group {
    fn lend(
        self: &Arc<Group>,
        name: &str,
        purpose: For,
    ) -> Result<Option<(Arc<Shared>, Pin)>, Failure> {
        checked(name)?;
        if let Some(feed) = self.feed.get() {
            if purpose == For::Create {
                return Err(on_the_writer(feed, "made"));
            }
            return self.lend_followed(feed, name);
        }
        let there = |state: &State| -> Result<bool, Failure> {
            let there = state.names.contains(name);
            if purpose == For::Copy {
                return Ok(there && !state.closed && !state.leaving.contains(name));
            }
            match (purpose == For::Create, there) {
                _ if state.closed => Err(ended()),
                _ if state.leaving.contains(name) => {
                    Err(refused(format!("the database \"{name}\" is being removed")))
                }
                (true, true) => Err(refused(format!("there is a database \"{name}\" already"))),
                (false, false) => Err(missing(name)),
                _ => Ok(true),
            }
        };
        {
            let mut state = self.state();
            if !there(&state)? {
                return Ok(None);
            }
            if let Some(lent) = lend_open(self, &mut state, name, purpose) {
                return Ok(lent);
            }
        }
        if !self.room() {
            return Ok(None);
        }
        {
            let mut state = self.state();
            // Another call may have been faster.
            if !there(&state)? || state.slots.contains_key(name) || state.slots.len() >= self.most {
                return Ok(None);
            }
            state.slots.insert(name.to_string(), Slot::Busy);
        }
        let opened = self.open_file(name, purpose == For::Create);
        let mut state = self.state();
        match opened {
            Ok(shared) => {
                state.names.insert(name.to_string());
                state.slots.insert(
                    name.to_string(),
                    Slot::Open(Open {
                        shared: Arc::new(shared),
                        tail: None,
                        pins: 0,
                        used: Instant::now(),
                        preparing: false,
                    }),
                );
                // Closed meanwhile: it is still lent, and closes when it is
                // given back.
                Ok(lend_open(self, &mut state, name, purpose).flatten())
            }
            Err(f) => {
                drop(state);
                self.gone(name);
                Err(f)
            }
        }
    }

    /// [`Group::lend`] on a replica.
    fn lend_followed(
        self: &Arc<Group>,
        feed: &Arc<Feed>,
        name: &str,
    ) -> Result<Option<(Arc<Shared>, Pin)>, Failure> {
        let mut state = self.state();
        if state.closed {
            return Err(ended());
        }
        if state.leaving.contains(name) {
            // Being deleted now, it takes a moment, and the writer may have
            // another of the name. As long as someone has it, it may take
            // any time.
            return match state.slots.get(name) {
                Some(Slot::Open(open)) if open.pins > 0 => {
                    Err(refused(format!("the database \"{name}\" is being removed")))
                }
                _ => Ok(None),
            };
        }
        if let Some(Slot::Coming(coming)) = state.slots.get_mut(name) {
            coming.used = Instant::now();
            let tail = coming.tail.clone();
            let why = match feed.has(&tail, coming.since) {
                Has::Wait => return Ok(None),
                Has::Database(opened) => {
                    let mut shared = shared_of(opened, true, Some(tail.follow.clone()));
                    // As the writer's.
                    shared.many = true;
                    shared.most = 2;
                    let open = Open {
                        shared: Arc::new(shared),
                        tail: Some(tail),
                        pins: 0,
                        used: Instant::now(),
                        preparing: false,
                    };
                    state.slots.insert(name.into(), Slot::Open(open));
                    return Ok(lend_open(self, &mut state, name, For::Use).flatten());
                }
                Has::Unknown => format!(
                    "there is no database \"{name}\" on the writer at {}",
                    feed.writer()
                ),
                Has::Nothing(why) => format!("\"{name}\" is not on this replica yet: {why}"),
            };
            let slot = state.slots.insert(name.into(), Slot::Busy);
            drop(state);
            self.end(slot);
            self.gone(name);
            return Err(refused(why));
        }
        if let Some(lent) = lend_open(self, &mut state, name, For::Use) {
            return Ok(lent);
        }
        drop(state);
        if !self.room() {
            return Ok(None);
        }
        {
            let mut state = self.state();
            if state.closed || state.slots.contains_key(name) || state.slots.len() >= self.most {
                return Ok(None);
            }
            state.slots.insert(name.into(), Slot::Busy);
        }
        let tail = match feed.follow(name, &self.path(name)) {
            Ok(tail) => tail,
            Err(why) => {
                self.gone(name);
                return Err(refused(format!("\"{name}\" does not open: {why}")));
            }
        };
        let (since, mut state) = (Instant::now(), self.state());
        let coming = Slot::Coming(Coming {
            tail,
            since,
            used: since,
        });
        if state.closed {
            drop(state);
            self.end(Some(coming));
            self.gone(name);
            return Err(ended());
        }
        state.slots.insert(name.into(), coming);
        Ok(None)
    }

    /// The writer removed the database `name` whose log had the id `id`.
    /// Whether that is done here; not while it is in use.
    fn buried(&self, name: &str, id: [u8; 16]) -> bool {
        let slot = {
            let mut state = self.state();
            if state.closed || !state.names.contains(name) {
                return true;
            }
            let (tail, used) = match state.slots.get(name) {
                Some(Slot::Busy) => return false,
                Some(Slot::Open(open)) => (open.tail.as_ref(), open.pins > 0),
                Some(Slot::Coming(coming)) => (Some(&coming.tail), false),
                None => (None, false),
            };
            if tail.is_some_and(|tail| tail.id() != Some(id)) {
                // Another of the name, made since.
                state.leaving.remove(name);
                return true;
            }
            state.leaving.insert(name.into());
            if used {
                return false;
            }
            state.slots.insert(name.into(), Slot::Busy)
        };
        self.end(slot);
        let path = self.path(name);
        if copy_of(&path) == Some(id) {
            let deleted = delete(&path).and_then(|()| sync(path.parent().unwrap_or(&self.folder)));
            if let Err(e) = deleted {
                eprintln!("hex: \"{name}\", which the writer removed, cannot be deleted here: {e}");
            }
        }
        let gone = !path.exists();
        {
            let mut state = self.state();
            if gone {
                state.names.remove(name);
                state.prepared.remove(name);
            }
            state.leaving.remove(name);
        }
        self.gone(name);
        true
    }

    fn open_file(&self, name: &str, create: bool) -> Result<Shared, Failure> {
        let path = &self.path(name);
        let text = path.display().to_string();
        let folder = path.parent().unwrap_or(Path::new("."));
        if create {
            let cannot = |e: io::Error| refused(format!("cannot create `{text}`: {e}"));
            let made = !folder.is_dir();
            fs::create_dir_all(folder).map_err(cannot)?;
            if made {
                sync(folder.parent().unwrap_or(folder)).map_err(cannot)?;
            }
            // What is left of a database removed halfway is not this one's.
            delete(path).map_err(cannot)?;
        }
        let log = (self.log(name))
            .map_err(|e| refused(format!("cannot keep the log of `{text}`: {e}")))?;
        let many = OfMany {
            log,
            hub: self.hub.get().map(|(hub, _)| hub.clone()),
            name: name.to_string(),
        };
        let shared = open_shared(&text, text.clone(), false, true, None, Some(many))?;
        if create {
            // The new file's place in its folder is on the disk as well.
            sync(folder).map_err(|e| refused(format!("cannot create `{text}`: {e}")))?;
        }
        Ok(shared)
    }
}

/// Lends the database of a slot: `Some(None)` to wait for it, and `None`
/// when it has no slot.
fn lend_open(
    group: &Arc<Group>,
    state: &mut State,
    name: &str,
    purpose: For,
) -> Option<Option<(Arc<Shared>, Pin)>> {
    // A copy prepares nothing, and waits for nobody who does.
    let ready = purpose == For::Copy || state.prepared.contains(name);
    let open = match state.slots.get_mut(name)? {
        Slot::Open(open) if ready || !open.preparing => open,
        _ => return Some(None),
    };
    open.pins += 1;
    open.used = Instant::now();
    if !ready {
        open.preparing = true;
    }
    let pin = Pin {
        group: group.clone(),
        name: name.to_string(),
        prepares: AtomicBool::new(!ready),
    };
    Some(Some((open.shared.clone(), pin)))
}

/// Deletes the files of a database, its own first: without it, the others
/// are nobody's, and [`Group::open_file`] deletes them before it makes a new one.
fn delete(path: &Path) -> io::Result<()> {
    let name = |end: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(end);
        PathBuf::from(p)
    };
    for file in [
        path.to_path_buf(),
        name("-wal"),
        path.with_extension("db-log"),
        name("-shm"),
        name("-tshm"),
    ] {
        match fs::remove_file(file) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    match fs::remove_dir_all(name("-replication")) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Whether this lending is the one to prepare the database: 1 or 0.
#[export]
pub fn databases_prepares(db: &Database) -> i64 {
    (db.pin.as_ref()).map_or(0, |pin| pin.prepares.load(Ordering::SeqCst) as i64)
}

/// The lending that prepares the database has done it.
#[export]
pub fn databases_prepared(db: &Database) -> i64 {
    if let Some(pin) = &db.pin {
        if pin.prepares.swap(false, Ordering::SeqCst) {
            let mut state = pin.group.state();
            state.prepared.insert(pin.name.clone());
            if let Some(Slot::Open(open)) = state.slots.get_mut(&pin.name) {
                open.preparing = false;
            }
        }
    }
    0
}

/// Removes the database `name` and its files: 1 when it is done, and 0 when
/// it has to wait for those who have it. From the first call on it is lent
/// to nobody else, until a call with `stay` 1 gives up on removing it.
#[export(blocking)]
pub fn databases_remove(all: &Databases, name: String, stay: i64) -> Result<i64, Failure> {
    let group = &all.group;
    checked(&name)?;
    if let Some(feed) = group.feed.get() {
        return Err(on_the_writer(feed, "removed"));
    }
    let slot = {
        let mut state = group.state();
        if stay == 1 {
            state.leaving.remove(&name);
            drop(state);
            if let Some(log) = group.followed(&name) {
                log.leaves(false);
            }
            return Ok(0);
        }
        if state.closed {
            return Err(ended());
        }
        if !state.names.contains(&name) {
            return Err(missing(&name));
        }
        if state.leaving.insert(name.clone()) {
            // A copy on its way to a replica is not waited for.
            drop(state);
            if let Some(log) = group.followed(&name) {
                log.leaves(true);
            }
            state = group.state();
        }
        match state.slots.get(&name) {
            Some(Slot::Busy) => return Ok(0),
            Some(Slot::Open(open)) if open.pins > 0 => return Ok(0),
            _ => {}
        }
        state.slots.insert(name.clone(), Slot::Busy)
    };
    group.end(slot);
    let path = group.path(&name);
    let graves = || group.graves.lock().unwrap_or_else(|e| e.into_inner());
    // The id replicas know it by, if it was ever replicated. Noted before
    // anything is deleted: a program that ends in between finishes it when it
    // starts again.
    let id = id_of(&path);
    let noted = id.map_or(Ok(()), |id| graves().note(false, id, &name));
    let deleted = noted
        .and_then(|()| delete(&path))
        .and_then(|()| sync(path.parent().unwrap_or(&group.folder)));
    let gone = !path.exists();
    if let (Some(id), false) = (id, gone) {
        let _ = graves().note(true, id, &name);
    }
    let log = {
        let mut logs = group.logs();
        match gone {
            // The next of the name has a log of its own.
            true => logs.remove(&name),
            false => logs.get(&name).cloned(),
        }
    };
    {
        let mut state = group.state();
        if gone {
            state.names.remove(&name);
            state.prepared.remove(&name);
        }
        state.leaving.remove(&name);
    }
    if let Some(log) = log.and_then(|log| log.upgrade()) {
        if gone {
            log.remove();
        } else {
            log.leaves(false);
        }
    }
    group.gone(&name);
    if let (Some(id), true, Some((hub, _))) = (id, gone, group.hub.get()) {
        hub.bury(&name, id);
    }
    match deleted {
        Ok(()) => Ok(1),
        Err(e) => Err(refused(format!("cannot remove \"{name}\": {e}"))),
    }
}

/// Whether there is a database `name`: 1 or 0. A replica that has none asks
/// its writer.
#[export(blocking)]
pub fn databases_has(all: &Databases, name: String) -> i64 {
    {
        let state = all.group.state();
        if state.leaving.contains(&name) {
            return 0;
        }
        if state.names.contains(&name) {
            return 1;
        }
    }
    match all.group.feed.get() {
        Some(feed) if checked(&name).is_ok() => matches!(feed.ask(&name), Ok(Some(_))) as i64,
        _ => 0,
    }
}

/// The first `limit` names after `after`, in order.
#[export]
pub fn databases_names(all: &Databases, after: String, limit: i64) -> Vec<String> {
    use std::ops::Bound::{Excluded, Unbounded};
    let state = all.group.state();
    (state
        .names
        .range::<str, _>((Excluded(after.as_str()), Unbounded)))
    .take(limit.max(0) as usize)
    .cloned()
    .collect()
}

/// Counts them, and on a replica asks the writer whether it is there.
#[export(blocking)]
pub fn databases_count(all: &Databases) -> Counted {
    // The writer of a folder has no database without a name: any answer will do.
    let connected = (all.group.feed.get()).is_none_or(|feed| feed.ask("").is_ok());
    let state = all.group.state();
    let open = |used: bool| {
        (state.slots.values())
            .filter(|slot| match slot {
                Slot::Open(open) => !used || open.pins > 0,
                Slot::Busy | Slot::Coming(_) => !used,
            })
            .count() as i64
    };
    Counted {
        databases: state.names.len() as i64,
        opened: open(false),
        used: open(true),
        replicas: (all.group.hub.get()).map_or(0, |(hub, _)| hub.connected()) as i64,
        connected: connected as i64,
    }
}

/// Closes the databases: those in use when they are given back.
#[export(blocking)]
pub fn databases_close(all: &Databases) -> i64 {
    all.group.close();
    0
}

#[cfg(test)]
mod tests;
