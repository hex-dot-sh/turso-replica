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
//! - **Waiting** is the caller's: a call that would wait (the database is
//!   being opened or prepared, or every slot is in use) answers `None`, and
//!   the Hex side sleeps and asks again. A task that holds a database may
//!   need the worker a waiting call would keep.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use hex_ffi::{export, opaque, record};
use ring::digest;

use super::{close_shared, open_shared, refused, Database, Shared};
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
}

struct Group {
    folder: PathBuf,
    /// `<folder>/group`, locked until the last database is closed.
    lock: Mutex<Option<fs::File>>,
    /// As many databases as are open at once.
    most: usize,
    /// How long a database is still before it is closed.
    idle: Duration,
    state: Mutex<State>,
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

enum Slot {
    /// Being opened, closed or removed by a call that will say how it went.
    Busy,
    Open(Open),
}

struct Open {
    shared: Arc<Shared>,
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
            end(slot);
            self.group.gone(&self.name);
        }
    }
}

/// Closes what a slot held.
fn end(slot: Option<Slot>) {
    if let Some(Slot::Open(open)) = slot {
        close_shared(&open.shared);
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

    fn path(&self, name: &str) -> PathBuf {
        let hash = digest::digest(&digest::SHA256, name.as_bytes());
        self.folder
            .join(format!("{:02x}", hash.as_ref()[0]))
            .join(format!("{name}.db"))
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
                .filter(|(_, slot)| matches!(slot, Slot::Open(open) if open.pins == 0))
                .map(|(name, _)| name.clone())
                .collect()
        });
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
            end(Some(slot));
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
                    matches!(slot, Slot::Open(open)
                        if open.pins == 0 && now.duration_since(open.used) >= self.idle)
                })
                .map(|(name, _)| name.clone())
                .collect()
        });
        let state = self.state();
        (state.slots.values())
            .filter_map(|slot| match slot {
                Slot::Open(open) if open.pins == 0 => {
                    Some(self.idle.saturating_sub(open.used.elapsed()))
                }
                _ => None,
            })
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
                    Slot::Open(open) if open.pins == 0 => Some((open.used, name)),
                    _ => None,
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
    let cannot = |e: io::Error| refused(format!("cannot open the databases in `{folder}`: {e}"));
    if folder.is_empty() {
        return Err(refused(
            "the databases need a folder, such as \"data/tenants\"".into(),
        ));
    }
    let most = room_for((most > 0).then_some(most as u64))?;
    fs::create_dir_all(&folder).map_err(cannot)?;
    let path = fs::canonicalize(&folder).map_err(cannot)?;
    let lock = (fs::OpenOptions::new()
        .create(true)
        .truncate(false)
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
    let mut names = BTreeSet::new();
    for part in fs::read_dir(&path).map_err(cannot)? {
        let part = part.map_err(cannot)?;
        if !part.file_type().map_err(cannot)?.is_dir() {
            continue;
        }
        for file in fs::read_dir(part.path()).map_err(cannot)? {
            let file = file.map_err(cannot)?.file_name();
            let name = file.to_str().and_then(|f| f.strip_suffix(".db"));
            if let Some(name) = name.filter(|n| checked(n).is_ok()) {
                names.insert(name.to_string());
            }
        }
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
        ended: Arc::default(),
    });
    let (weak, told) = (Arc::downgrade(&group), group.ended.clone());
    std::thread::Builder::new()
        .name("hex-turso-idle".into())
        .spawn(move || close_when_still(&weak, &told))
        .map_err(cannot)?;
    Ok(Databases { group })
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
    let group = &all.group;
    let create = create == 1;
    checked(&name)?;
    let there = |state: &State| -> Result<(), Failure> {
        match (create, state.names.contains(&name)) {
            _ if state.closed => Err(ended()),
            _ if state.leaving.contains(&name) => {
                Err(refused(format!("the database \"{name}\" is being removed")))
            }
            (true, true) => Err(refused(format!("there is a database \"{name}\" already"))),
            (false, false) => Err(missing(&name)),
            _ => Ok(()),
        }
    };
    {
        let mut state = group.state();
        there(&state)?;
        if let Some(lent) = lend_open(group, &mut state, &name) {
            return Ok(lent);
        }
    }
    if !group.room() {
        return Ok(None);
    }
    {
        let mut state = group.state();
        // Another call may have been faster.
        there(&state)?;
        if state.slots.contains_key(&name) || state.slots.len() >= group.most {
            return Ok(None);
        }
        state.slots.insert(name.clone(), Slot::Busy);
    }
    let opened = open_file(&group.path(&name), create);
    let mut state = group.state();
    match opened {
        Ok(shared) => {
            state.names.insert(name.clone());
            state.slots.insert(
                name.clone(),
                Slot::Open(Open {
                    shared: Arc::new(shared),
                    pins: 0,
                    used: Instant::now(),
                    preparing: false,
                }),
            );
            // Closed meanwhile: it is still lent, and closes when it is
            // given back.
            Ok(lend_open(group, &mut state, &name).flatten())
        }
        Err(f) => {
            drop(state);
            group.gone(&name);
            Err(f)
        }
    }
}

/// Lends the database of a slot: `Some(None)` to wait for it, and `None`
/// when it has no slot.
fn lend_open(group: &Arc<Group>, state: &mut State, name: &str) -> Option<Option<Database>> {
    let prepared = state.prepared.contains(name);
    let open = match state.slots.get_mut(name)? {
        Slot::Open(open) if prepared || !open.preparing => open,
        _ => return Some(None),
    };
    open.pins += 1;
    open.used = Instant::now();
    open.preparing = !prepared;
    Some(Some(Database {
        shared: open.shared.clone(),
        pin: Some(Arc::new(Pin {
            group: group.clone(),
            name: name.to_string(),
            prepares: AtomicBool::new(!prepared),
        })),
    }))
}

fn open_file(path: &Path, create: bool) -> Result<Shared, Failure> {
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
    let shared = open_shared(&text, text.clone(), false, true, None, true)?;
    if create {
        // The new file's place in its folder is on the disk as well.
        sync(folder).map_err(|e| refused(format!("cannot create `{text}`: {e}")))?;
    }
    Ok(shared)
}

/// Deletes the files of a database, its own first: without it, the others
/// are nobody's, and [`open_file`] deletes them before it makes a new one.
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
    let slot = {
        let mut state = group.state();
        if stay == 1 {
            state.leaving.remove(&name);
            return Ok(0);
        }
        if state.closed {
            return Err(ended());
        }
        if !state.names.contains(&name) {
            return Err(missing(&name));
        }
        state.leaving.insert(name.clone());
        match state.slots.get(&name) {
            Some(Slot::Busy) => return Ok(0),
            Some(Slot::Open(open)) if open.pins > 0 => return Ok(0),
            _ => {}
        }
        state.slots.insert(name.clone(), Slot::Busy)
    };
    end(slot);
    let path = group.path(&name);
    let deleted = delete(&path).and_then(|()| sync(path.parent().unwrap_or(&group.folder)));
    {
        let mut state = group.state();
        if !path.exists() {
            state.names.remove(&name);
            state.prepared.remove(&name);
        }
        state.leaving.remove(&name);
    }
    group.gone(&name);
    match deleted {
        Ok(()) => Ok(1),
        Err(e) => Err(refused(format!("cannot remove \"{name}\": {e}"))),
    }
}

/// Whether there is a database `name`: 1 or 0.
#[export]
pub fn databases_has(all: &Databases, name: String) -> i64 {
    let state = all.group.state();
    (state.names.contains(&name) && !state.leaving.contains(&name)) as i64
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

#[export]
pub fn databases_count(all: &Databases) -> Counted {
    let state = all.group.state();
    let open = |used: bool| {
        (state.slots.values())
            .filter(|slot| match slot {
                Slot::Open(open) => !used || open.pins > 0,
                Slot::Busy => !used,
            })
            .count() as i64
    };
    Counted {
        databases: state.names.len() as i64,
        opened: open(false),
        used: open(true),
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
