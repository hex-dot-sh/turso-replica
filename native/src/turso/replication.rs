//! The writer of a replicated Turso database: what it commits
//! goes to the replicas that follow it, each a program with its own file.
//!
//! In MVCC mode each commit appends one frame to the logical log
//! (`app.db-log`) and syncs it; a checkpoint copies the rows into `app.db`
//! and cuts the log to nothing, and the next commit starts it again with a
//! new header (a new salt). The connections of a writer mark their frames
//! portable (`set_portable_logical_changes_enabled`), so that each carries
//! the names of its tables ("lml3"), which a replica needs to apply it
//! through `turso_sync_engine`.
//!
//! - **The log.** [`WriterIo`] wraps the platform's io; for the log file it
//!   notes each write and each sync, so [`Log`] knows how far the log is
//!   synced (`durable`): only that much is ever sent, so a replica is never
//!   ahead of the writer. The bytes are read back from the file, not
//!   copied as they are written, so a commit costs what it did.
//! - **Generations.** A log from one cut to the next is a generation,
//!   numbered from 1. When the log is cut, the generation that ends is
//!   first copied to `app.db-replication/<number>.log`; such files are kept
//!   up to `keep` bytes, the oldest removed first. A position is a
//!   generation and an offset in it, under the writer's id.
//! - **A copy.** A replica with no position, or one the writer no longer
//!   has, first gets `app.db` (and `app.db-wal`, empty outside a
//!   checkpoint): an MVCC transaction holds off every checkpoint while it
//!   is open, so the file read inside one is the database at the start of
//!   the generation that runs, and the replica goes on from its start.
//!   The same goes for one that fell behind while it followed.
//! - **A question.** A replica that is asked whether it is ready asks the
//!   writer where it is ([`Message::Where`]), on a connection of its own
//!   that ends with the answer.
//! - **The connection.** One thread accepts on `listen`, and one serves
//!   each replica, with blocking sockets. Both sides prove they
//!   know `token` with an HMAC of two fresh nonces, without sending it;
//!   with a TLS context the connection is TLS.
//!
//! The wire, after the greeting (`HEXTURSO`, a version and a nonce each
//! way), is messages of a tag, a length (u32) and that many bytes, numbers
//! little-endian; [`Message`] lists them.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Duration;

use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use rustls::ServerConfig;
use turso_core::io::{FileId, FileSyncType};
use turso_core::{
    Buffer, Clock, Completion, File, MemoryIO, MonotonicInstant, OpenFlags, WallClockInstant, IO,
};

/// The size of the log's header.
pub(crate) const HEADER: u64 = 56;
/// The magic numbers of a frame, as `turso_core` 0.8.4 writes them: one
/// without an extension block, one with (a portable frame), and its end.
const FRAME_MAGIC: u32 = 0x5854_564D;
const EXT_FRAME_MAGIC: u32 = 0x5845_564D;
const END_MAGIC: u32 = 0x4554_564D;
/// The sizes of a frame's header, with and without the extension fields,
/// and of its trailer (a CRC and the end magic).
const TX_HEADER: usize = 24;
const EXT_HEADER: usize = 40;
const TRAILER: usize = 8;

/// What a replica is sent at most in one message of frames, unless one
/// frame is larger.
const CHUNK: usize = 1 << 20;
/// How long a replica's connection may be silent before the writer sends
/// where it is, so a replica knows the writer is there.
pub(crate) const BEAT: Duration = Duration::from_secs(1);

fn u32_at(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn u64_at(bytes: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
}

/// The length of the whole frame at the start of `bytes`, or `None` when
/// they do not start with one.
pub(crate) fn frame_len(bytes: &[u8]) -> Option<usize> {
    let magic = u32_at(bytes, 0)?;
    let header = match magic {
        FRAME_MAGIC => TX_HEADER,
        EXT_FRAME_MAGIC => EXT_HEADER,
        _ => return None,
    };
    let payload = usize::try_from(u64_at(bytes, 4)?).ok()?;
    let extension = match magic {
        EXT_FRAME_MAGIC => usize::try_from(u64_at(bytes, 24)?).ok()?,
        _ => 0,
    };
    let len = (header.checked_add(extension)?)
        .checked_add(payload)?
        .checked_add(TRAILER)?;
    (u32_at(bytes, len.checked_sub(4)?)? == END_MAGIC).then_some(len)
}

/// How many bytes at the start of `frames` are whole frames, up to `limit`
/// bytes, or the first frame alone when it is longer.
pub(crate) fn whole_frames(frames: &[u8], limit: usize) -> usize {
    let mut at = 0;
    while let Some(len) = frame_len(&frames[at..]) {
        if at > 0 && at + len > limit {
            break;
        }
        at += len;
    }
    at
}

/// Where a writer's log is: what is synced in the generation that runs,
/// and the generations kept as files.
pub(crate) struct Log {
    /// The log file Turso writes, `app.db-log`.
    live: PathBuf,
    /// The database file, `app.db`.
    database: PathBuf,
    /// `app.db-replication`, with the kept generations and `writer`.
    dir: PathBuf,
    /// As many bytes of kept generations as are kept.
    keep: u64,
    /// The writer's id, made once for the file, so that a replica does
    /// not take positions of another writer's log for its own.
    pub(crate) id: [u8; 16],
    state: Mutex<State>,
    /// Told when the log is synced further, or cut.
    changed: Condvar,
    /// Held by a reader of the live log while it reads, and by the cut,
    /// which copies the generation out before Turso cuts the file.
    cutting: RwLock<()>,
    /// Whether the writer has stopped, so the replicas' threads end.
    pub(crate) stopped: AtomicBool,
    /// Held while `writer` is written, by one thread at a time.
    saving: Mutex<()>,
}

struct State {
    generation: u64,
    /// The end of what is written with no gap before it.
    written: u64,
    /// Writes that ended beyond a gap, by their start.
    ahead: BTreeMap<u64, u64>,
    /// The end of what is synced.
    durable: u64,
    /// The salt of the generation's header once it is synced, and one
    /// written and not yet synced.
    salt: Option<[u8; 8]>,
    staged: Option<[u8; 8]>,
    /// The generations kept as files, oldest first, with their sizes.
    kept: VecDeque<(u64, u64)>,
    /// Whether the log Turso opened was not this writer's (written without
    /// replication, or by another writer): its frames are not portable,
    /// so it is folded into `app.db` before any replica is served
    /// ([`Log::foreign`]), and not kept.
    foreign: bool,
}

/// A piece of the log, as the reader asked for it.
#[derive(Debug)]
pub(crate) enum Piece {
    /// Frames of `generation` from `start` (the header too when `start` is
    /// 0); `seed` is the CRC of the frame before, which the next frame's
    /// checksum continues.
    Frames {
        generation: u64,
        start: u64,
        bytes: Vec<u8>,
        seed: Option<u32>,
    },
    /// The generation has ended there: go on from the next one's start.
    Next,
    /// Nothing further yet.
    Wait,
    /// The writer no longer has this position, or never had it.
    Gone,
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let mut out = [0u8; N];
    if text.len() != N * 2 {
        return None;
    }
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(text.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

/// The salt in a log header.
fn salt_of(header: &[u8]) -> Option<[u8; 8]> {
    header.get(8..16)?.try_into().ok()
}

impl Log {
    /// The log of the database at `path`, as the writer left it: its id,
    /// its generation and its kept generations from
    /// `app.db-replication/`, made the first time.
    pub(crate) fn open(path: &Path, keep: u64) -> io::Result<Log> {
        // As Turso names the files it opens.
        let path = &canonical(path);
        let name = |end: &str| {
            let mut p = path.as_os_str().to_owned();
            p.push(end);
            PathBuf::from(p)
        };
        // Turso puts `.db-log` in place of the name's extension: the log of
        // `data.sqlite` is `data.db-log`.
        let (live, dir) = (path.with_extension("db-log"), name("-replication"));
        fs::create_dir_all(&dir)?;
        let saved = fs::read_to_string(dir.join("writer")).unwrap_or_default();
        let field = |key: &str| {
            (saved.lines())
                .find_map(|l| l.strip_prefix(key)?.strip_prefix(' '))
                .map(str::trim)
        };
        let id = field("id").and_then(unhex::<16>);
        let generation = field("generation").and_then(|g| g.parse::<u64>().ok());
        let salt = field("salt").and_then(unhex::<8>);
        let mut kept = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let file = entry.file_name();
            let number = (file.to_str())
                .and_then(|f| f.strip_suffix(".log"))
                .and_then(|n| n.parse::<u64>().ok());
            if let Some(number) = number {
                kept.push((number, entry.metadata()?.len()));
            }
        }
        kept.sort();
        // What Turso finds in the log when it opens it: the frames up to
        // the first one cut short, as its recovery reads them.
        let bytes = fs::read(&live).unwrap_or_default();
        let mut end = 0u64;
        if bytes.len() as u64 >= HEADER {
            end = HEADER + whole_frames(&bytes[HEADER as usize..], usize::MAX) as u64;
        }
        let found = salt_of(&bytes);
        let (id, generation, foreign) = match (id, generation) {
            // This writer's own log, from where it stopped.
            (Some(id), Some(g)) if found.is_none() || found == salt => (id, g, false),
            // Another log: a new generation, whose start is a copy.
            (Some(id), Some(g)) => (id, g + 1, end > HEADER),
            _ => {
                let mut id = [0u8; 16];
                SystemRandom::new()
                    .fill(&mut id)
                    .map_err(|_| io::Error::other("no random numbers for the writer's id"))?;
                (id, 1, end > HEADER)
            }
        };
        let log = Log {
            database: path.to_path_buf(),
            live,
            dir,
            keep,
            id,
            state: Mutex::new(State {
                generation,
                written: end,
                ahead: BTreeMap::new(),
                durable: end,
                salt: if foreign { None } else { found },
                staged: None,
                kept: kept.into(),
                foreign,
            }),
            changed: Condvar::new(),
            cutting: RwLock::new(()),
            stopped: AtomicBool::new(false),
            saving: Mutex::new(()),
        };
        let salt = log.state().salt;
        log.save(generation, salt)?;
        Ok(log)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the log Turso opened is not this writer's, and must be
    /// folded into `app.db` (a checkpoint) before a replica is served.
    pub(crate) fn foreign(&self) -> bool {
        self.state().foreign
    }

    /// Writes `writer`: the id, the generation that runs and its salt.
    fn save(&self, generation: u64, salt: Option<[u8; 8]>) -> io::Result<()> {
        let salt = salt.map_or_else(|| "-".to_string(), |s| hex(&s));
        let text = format!(
            "id {}\ngeneration {generation}\nsalt {salt}\n",
            hex(&self.id)
        );
        let (path, next) = (self.dir.join("writer"), self.dir.join("writer.next"));
        let _saving = self.saving.lock().unwrap_or_else(|e| e.into_inner());
        fs::write(&next, text)?;
        fs::rename(next, path)
    }

    fn kept_path(&self, generation: u64) -> PathBuf {
        self.dir.join(format!("{generation:020}.log"))
    }

    /// Where the log is: the generation that runs and how far it is synced.
    pub(crate) fn position(&self) -> (u64, u64) {
        let state = self.state();
        (state.generation, state.durable)
    }

    /// A write of `len` bytes at `pos` is done.
    fn wrote(&self, pos: u64, len: u64) {
        let mut state = self.state();
        let end = pos + len;
        if pos <= state.written {
            state.written = state.written.max(end);
        } else {
            let slot = state.ahead.entry(pos).or_insert(end);
            *slot = (*slot).max(end);
        }
        while let Some((&start, &stop)) = state.ahead.first_key_value() {
            if start > state.written {
                break;
            }
            state.ahead.pop_first();
            state.written = state.written.max(stop);
        }
    }

    /// A sync is done that began when the log was written up to `upto`.
    fn synced(&self, upto: u64) {
        let save = {
            let mut state = self.state();
            if upto <= state.durable {
                return;
            }
            state.durable = upto;
            let mut save = None;
            if upto >= HEADER {
                if let Some(salt) = state.staged.take() {
                    state.salt = Some(salt);
                    save = Some((state.generation, salt));
                }
            }
            save
        };
        if let Some((generation, salt)) = save {
            // Read when the writer starts again, to know its own log.
            let _ = self.save(generation, Some(salt));
        }
        self.changed.notify_all();
    }

    /// A header is about to be written: one with a new salt starts a new
    /// generation, so the one that runs is cut first.
    fn header(&self, bytes: &[u8]) {
        let Some(salt) = salt_of(bytes) else {
            return;
        };
        let current = {
            let state = self.state();
            state.salt.or(state.staged)
        };
        if current.is_some_and(|c| c != salt) {
            self.cut(Some(salt));
        } else {
            self.state().staged = Some(salt);
        }
    }

    /// The log is about to be cut to `len` bytes.
    fn truncating(&self, len: u64) {
        if len <= HEADER {
            self.cut(None);
            return;
        }
        let mut state = self.state();
        state.written = state.written.min(len);
        state.durable = state.durable.min(len);
        state.ahead.retain(|_, end| *end <= len);
    }

    /// Ends the generation that runs: its synced frames are copied to its
    /// file, unless there are none, and the next one starts. Turso cuts
    /// the log after this returns.
    fn cut(&self, staged: Option<[u8; 8]>) {
        let _cutting = self.cutting.write().unwrap_or_else(|e| e.into_inner());
        let (generation, durable, foreign) = {
            let state = self.state();
            (state.generation, state.durable, state.foreign)
        };
        let mut kept = None;
        if durable > HEADER && !foreign {
            match self.keep_generation(generation, durable) {
                Ok(()) => kept = Some((generation, durable)),
                // A generation that cannot be kept is one a replica behind
                // it cannot have, and takes a copy instead.
                Err(e) => eprintln!("hex: cannot keep generation {generation} of the log: {e}"),
            }
        }
        let next = {
            let mut state = self.state();
            if durable > HEADER {
                state.generation += 1;
            }
            state.written = 0;
            state.ahead.clear();
            state.durable = 0;
            state.salt = None;
            state.staged = staged;
            state.foreign = false;
            if let Some(file) = kept {
                state.kept.push_back(file);
            }
            let mut total: u64 = state.kept.iter().map(|(_, size)| size).sum();
            let mut dropped = Vec::new();
            while total > self.keep {
                let Some((old, size)) = state.kept.pop_front() else {
                    break;
                };
                total -= size;
                dropped.push(old);
            }
            for old in dropped {
                let _ = fs::remove_file(self.kept_path(old));
            }
            state.generation
        };
        let _ = self.save(next, None);
        self.changed.notify_all();
    }

    fn keep_generation(&self, generation: u64, len: u64) -> io::Result<()> {
        let mut bytes = vec![0u8; len as usize];
        fs::File::open(&self.live)?.read_exact_at(&mut bytes, 0)?;
        let (path, next) = (
            self.kept_path(generation),
            self.dir.join(format!("{generation:020}.next")),
        );
        let mut file = fs::File::create(&next)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(next, path)
    }

    /// The frames of the log from `(generation, offset)`, up to about
    /// [`CHUNK`] bytes; an offset inside the header is the start.
    pub(crate) fn read(&self, generation: u64, offset: u64) -> io::Result<Piece> {
        let _reading = self.cutting.read().unwrap_or_else(|e| e.into_inner());
        let (current, durable, kept) = {
            let state = self.state();
            let kept = state.kept.iter().any(|(g, _)| *g == generation);
            (state.generation, state.durable, kept)
        };
        let start = if offset <= HEADER { 0 } else { offset };
        let (file, end) = if generation == current {
            if durable <= HEADER || start >= durable {
                return Ok(Piece::Wait);
            }
            (fs::File::open(&self.live)?, durable)
        } else if generation < current && kept {
            let file = match fs::File::open(self.kept_path(generation)) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Piece::Gone),
                Err(e) => return Err(e),
            };
            let len = file.metadata()?.len();
            if start >= len {
                return Ok(Piece::Next);
            }
            (file, len)
        } else {
            return Ok(Piece::Gone);
        };
        let want = (end - start).min((CHUNK + CHUNK / 2) as u64) as usize;
        let mut bytes = vec![0u8; want];
        file.read_exact_at(&mut bytes, start)?;
        let body = if start == 0 { HEADER as usize } else { 0 };
        let whole = whole_frames(&bytes[body..], CHUNK);
        if whole == 0 {
            // Within the synced part every frame is whole: this one is
            // larger than was read.
            let len = frame_len_from_file(&file, start + body as u64)?;
            bytes.resize(body + len, 0);
            file.read_exact_at(&mut bytes, start)?;
        } else {
            bytes.truncate(body + whole);
        }
        let seed = if start == 0 {
            None
        } else {
            let mut trailer = [0u8; 4];
            file.read_exact_at(&mut trailer, start - TRAILER as u64)?;
            Some(u32::from_le_bytes(trailer))
        };
        Ok(Piece::Frames {
            generation,
            start,
            bytes,
            seed,
        })
    }

    /// Waits until the log is synced further than `(generation, offset)`,
    /// or cut, or `limit` passes.
    pub(crate) fn wait(&self, generation: u64, offset: u64, limit: Duration) {
        let state = self.state();
        let _ = self.changed.wait_timeout_while(state, limit, |s| {
            s.generation == generation
                && s.durable <= offset.max(HEADER)
                && !self.stopped.load(Ordering::SeqCst)
        });
    }

    /// The database as it was when the generation that runs began: the
    /// generation, `app.db` and `app.db-wal`. The caller holds a
    /// transaction open, which keeps any checkpoint from changing them.
    pub(crate) fn copy(&self) -> io::Result<(u64, Option<fs::File>, Option<fs::File>)> {
        let generation = self.state().generation;
        let open = |path: &Path| match fs::File::open(path) {
            Ok(file) => Ok(Some(file)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        };
        let mut wal = self.database.as_os_str().to_owned();
        wal.push("-wal");
        Ok((generation, open(&self.database)?, open(Path::new(&wal))?))
    }

    pub(crate) fn live_path(&self) -> &Path {
        &self.live
    }
}

/// `path` with its folder made absolute and without links, as Turso opens
/// the files of a database; the file itself may not be there yet.
fn canonical(path: &Path) -> PathBuf {
    let folder = match path.parent() {
        Some(p) if p.as_os_str().is_empty() => Path::new("."),
        Some(p) => p,
        None => return path.to_path_buf(),
    };
    match (fs::canonicalize(folder), path.file_name()) {
        (Ok(folder), Some(name)) => folder.join(name),
        _ => path.to_path_buf(),
    }
}

/// The length of the frame at `at` in `file`, for a frame larger than
/// was read at once.
fn frame_len_from_file(file: &fs::File, at: u64) -> io::Result<usize> {
    let mut head = [0u8; EXT_HEADER];
    file.read_exact_at(&mut head, at)?;
    let magic = u32_at(&head, 0);
    let header = match magic {
        Some(EXT_FRAME_MAGIC) => EXT_HEADER,
        _ => TX_HEADER,
    };
    let payload = u64_at(&head, 4).unwrap_or(0) as usize;
    let extension = match magic {
        Some(EXT_FRAME_MAGIC) => u64_at(&head, 24).unwrap_or(0) as usize,
        _ => 0,
    };
    Ok(header + extension + payload + TRAILER)
}

/// The log file, through which the writes and syncs of the log are seen.
struct LogFile {
    inner: Arc<dyn File>,
    log: Arc<Log>,
}

/// A completion that tells `then` how its operation went, and then the
/// caller's own completion.
fn forward(outer: &Completion, then: impl Fn(i32) + Send + Sync + 'static) -> Completion {
    let outer = outer.clone();
    Completion::new_write(move |result| match result {
        Ok(n) => {
            then(n);
            outer.complete(n);
        }
        Err(e) => outer.error(e),
    })
}

fn forward_sync(outer: &Completion, then: impl Fn() + Send + Sync + 'static) -> Completion {
    let outer = outer.clone();
    Completion::new_sync(move |result| match result {
        Ok(n) => {
            then();
            outer.complete(n);
        }
        Err(e) => outer.error(e),
    })
}

fn forward_trunc(outer: &Completion) -> Completion {
    let outer = outer.clone();
    Completion::new_trunc(move |result| match result {
        Ok(n) => outer.complete(n),
        Err(e) => outer.error(e),
    })
}

impl File for LogFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }

    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }

    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.pread(pos, c)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        if pos == 0 {
            self.log.header(buffer.as_slice());
        }
        let log = self.log.clone();
        let inner = forward(&c, move |n| log.wrote(pos, n.max(0) as u64));
        drop(self.inner.pwrite(pos, buffer, inner)?);
        Ok(c)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        if pos == 0 {
            if let Some(first) = buffers.first() {
                self.log.header(first.as_slice());
            }
        }
        let log = self.log.clone();
        let inner = forward(&c, move |n| log.wrote(pos, n.max(0) as u64));
        drop(self.inner.pwritev(pos, buffers, inner)?);
        Ok(c)
    }

    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        // What is written when the sync begins is what it makes safe.
        let upto = self.log.state().written;
        let log = self.log.clone();
        let inner = forward_sync(&c, move || log.synced(upto));
        drop(self.inner.sync(inner, sync_type)?);
        Ok(c)
    }

    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }

    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.log.truncating(len);
        drop(self.inner.truncate(len, forward_trunc(&c))?);
        Ok(c)
    }
}

/// The platform's io, with the log file seen through [`LogFile`].
pub(crate) struct WriterIo {
    pub(crate) inner: Arc<dyn IO>,
    pub(crate) log: Arc<Log>,
}

impl Clock for WriterIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for WriterIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let file = self.inner.open_file(path, flags, direct)?;
        if canonical(Path::new(path)) == self.log.live_path() {
            return Ok(Arc::new(LogFile {
                inner: file,
                log: self.log.clone(),
            }));
        }
        Ok(file)
    }

    fn open_shared_wal_file(&self, path: &str) -> turso_core::Result<Arc<dyn File>> {
        self.inner.open_shared_wal_file(path)
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }

    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }

    fn cancel(&self, c: &[Completion]) -> turso_core::Result<()> {
        self.inner.cancel(c)
    }

    fn drain_completions(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }

    fn wait_for_completion(&self, c: Completion) -> turso_core::Result<()> {
        self.inner.wait_for_completion(c)
    }

    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }

    fn get_memory_io(&self) -> Arc<MemoryIO> {
        self.inner.get_memory_io()
    }

    fn register_fixed_buffer(
        &self,
        ptr: std::ptr::NonNull<u8>,
        len: usize,
    ) -> turso_core::Result<u32> {
        self.inner.register_fixed_buffer(ptr, len)
    }

    fn yield_now(&self) {
        self.inner.yield_now()
    }

    fn sleep(&self, duration: Duration) {
        self.inner.sleep(duration)
    }

    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }
}

// The wire.

/// The greeting each side sends first, with [`VERSION`] and a nonce.
pub(crate) const GREETING: &[u8; 8] = b"HEXTURSO";
/// The version of the wire, and so of what crosses it: Turso's log, whose
/// format the writer and its replicas share only when built with the same
/// version of Hex.
pub(crate) const VERSION: u32 = 2;
/// The largest message a side reads, other than a copy's pieces.
const MOST: u32 = 64 << 20;

/// The messages after the greeting, by their tag.
#[derive(Debug, PartialEq)]
pub(crate) enum Message {
    /// Replica: its proof of the token (32 bytes).
    Proof(Vec<u8>),
    /// Writer: the token was proved; its own proof, and its id.
    Accepted {
        proof: Vec<u8>,
        writer: [u8; 16],
    },
    /// Writer: why it ends the connection.
    Refused(String),
    /// Replica: where it is, if anywhere.
    From(Option<([u8; 16], u64, u64)>),
    /// Replica, in place of `From`: where the writer is, answered with
    /// one `At`, which ends the connection.
    Where,
    /// Writer: a copy of the database at the start of `generation`, its
    /// `app.db` and `app.db-wal`, follows in [`Message::Piece`]s.
    Copy {
        generation: u64,
        database: u64,
        wal: u64,
    },
    Piece(Vec<u8>),
    /// Writer: frames of the log (see [`Piece::Frames`]).
    Frames {
        generation: u64,
        start: u64,
        seed: Option<u32>,
        bytes: Vec<u8>,
    },
    /// Writer: the replica has been sent the whole log up to here, which
    /// is where the writer is, or was a moment ago.
    At {
        generation: u64,
        offset: u64,
    },
}

impl Message {
    fn encode(&self) -> (u8, Vec<u8>) {
        let mut out = Vec::new();
        let tag = match self {
            Message::Proof(proof) => {
                out.extend_from_slice(proof);
                b'p'
            }
            Message::Accepted { proof, writer } => {
                out.extend_from_slice(proof);
                out.extend_from_slice(writer);
                b'a'
            }
            Message::Refused(why) => {
                out.extend_from_slice(why.as_bytes());
                b'r'
            }
            Message::From(at) => {
                if let Some((writer, generation, offset)) = at {
                    out.extend_from_slice(writer);
                    out.extend_from_slice(&generation.to_le_bytes());
                    out.extend_from_slice(&offset.to_le_bytes());
                }
                b'f'
            }
            Message::Where => b'q',
            Message::Copy {
                generation,
                database,
                wal,
            } => {
                for n in [generation, database, wal] {
                    out.extend_from_slice(&n.to_le_bytes());
                }
                b'c'
            }
            Message::Piece(bytes) => {
                out.extend_from_slice(bytes);
                b'd'
            }
            Message::Frames {
                generation,
                start,
                seed,
                bytes,
            } => {
                out.extend_from_slice(&generation.to_le_bytes());
                out.extend_from_slice(&start.to_le_bytes());
                out.push(seed.is_some() as u8);
                out.extend_from_slice(&seed.unwrap_or(0).to_le_bytes());
                out.extend_from_slice(bytes);
                b'l'
            }
            Message::At { generation, offset } => {
                out.extend_from_slice(&generation.to_le_bytes());
                out.extend_from_slice(&offset.to_le_bytes());
                b'w'
            }
        };
        (tag, out)
    }

    fn decode(tag: u8, body: Vec<u8>) -> io::Result<Message> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "a message cut short");
        let n = |at: usize| u64_at(&body, at).ok_or_else(bad);
        let id = |at: usize| -> io::Result<[u8; 16]> {
            body.get(at..at + 16)
                .and_then(|b| b.try_into().ok())
                .ok_or_else(bad)
        };
        Ok(match tag {
            b'p' if body.len() == 32 => Message::Proof(body),
            b'a' if body.len() == 48 => Message::Accepted {
                proof: body[..32].to_vec(),
                writer: id(32)?,
            },
            b'r' => Message::Refused(String::from_utf8_lossy(&body).into_owned()),
            b'f' if body.is_empty() => Message::From(None),
            b'f' if body.len() == 32 => Message::From(Some((id(0)?, n(16)?, n(24)?))),
            b'q' if body.is_empty() => Message::Where,
            b'c' if body.len() == 24 => Message::Copy {
                generation: n(0)?,
                database: n(8)?,
                wal: n(16)?,
            },
            b'd' => Message::Piece(body),
            b'l' if body.len() >= 21 => Message::Frames {
                generation: n(0)?,
                start: n(8)?,
                seed: (body[16] == 1).then(|| u32_at(&body, 17).unwrap_or(0)),
                bytes: body[21..].to_vec(),
            },
            b'w' if body.len() == 16 => Message::At {
                generation: n(0)?,
                offset: n(8)?,
            },
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("an unknown message ({tag})"),
                ))
            }
        })
    }
}

pub(crate) fn send(to: &mut dyn Write, message: &Message) -> io::Result<()> {
    let (tag, body) = message.encode();
    let len = u32::try_from(body.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a message too large"))?;
    let mut whole = Vec::with_capacity(5 + body.len());
    whole.push(tag);
    whole.extend_from_slice(&len.to_le_bytes());
    whole.extend_from_slice(&body);
    to.write_all(&whole)?;
    to.flush()
}

pub(crate) fn receive(from: &mut dyn Read) -> io::Result<Message> {
    let mut head = [0u8; 5];
    from.read_exact(&mut head)?;
    let len = u32::from_le_bytes(head[1..].try_into().expect("four bytes"));
    if len > MOST {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a message of {len} bytes"),
        ));
    }
    let mut body = vec![0u8; len as usize];
    from.read_exact(&mut body)?;
    Message::decode(head[0], body)
}

/// The greeting: [`GREETING`], [`VERSION`] and a fresh nonce.
pub(crate) fn greet(to: &mut dyn Write) -> io::Result<[u8; 32]> {
    let mut nonce = [0u8; 32];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| io::Error::other("no random numbers"))?;
    // At once: over TLS each write would be a record of its own.
    let mut greeting = GREETING.to_vec();
    greeting.extend_from_slice(&VERSION.to_le_bytes());
    greeting.extend_from_slice(&nonce);
    to.write_all(&greeting)?;
    to.flush()?;
    Ok(nonce)
}

/// The other side's greeting: its nonce, or why it cannot be read.
pub(crate) fn greeted(from: &mut dyn Read) -> io::Result<[u8; 32]> {
    let mut got = [0u8; 44];
    from.read_exact(&mut got)?;
    if &got[..8] != GREETING {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the other side is not a Turso replication of Hex",
        ));
    }
    let version = u32::from_le_bytes(got[8..12].try_into().expect("four bytes"));
    if version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the other side speaks version {version} of the replication, and this one \
                 {VERSION}: build both with the same version of Hex"
            ),
        ));
    }
    Ok(got[12..].try_into().expect("32 bytes"))
}

/// The proof of `token` by `side` ("replica" or "writer") over both
/// nonces, the writer's first.
pub(crate) fn proof(token: &str, side: &str, writer: &[u8; 32], replica: &[u8; 32]) -> Vec<u8> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, token.as_bytes());
    let mut context = hmac::Context::with_key(&key);
    context.update(b"hex turso replication ");
    context.update(side.as_bytes());
    context.update(writer);
    context.update(replica);
    context.sign().as_ref().to_vec()
}

/// Whether `given` is the proof of `token` by `side`, compared in constant
/// time.
pub(crate) fn proves(
    token: &str,
    side: &str,
    writer: &[u8; 32],
    replica: &[u8; 32],
    given: &[u8],
) -> bool {
    let key = hmac::Key::new(hmac::HMAC_SHA256, token.as_bytes());
    let mut message = b"hex turso replication ".to_vec();
    message.extend_from_slice(side.as_bytes());
    message.extend_from_slice(writer);
    message.extend_from_slice(replica);
    hmac::verify(&key, &message, given).is_ok()
}

/// A connection, plain or TLS.
pub(crate) trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

/// What a writer needs to serve: its log, its token, TLS if any, and a
/// way to hold off checkpoints while it copies the database.
pub(crate) struct Serving {
    pub(crate) log: Arc<Log>,
    pub(crate) token: String,
    pub(crate) tls: Option<Arc<ServerConfig>>,
    /// Opens a transaction that holds off checkpoints, and closes it when
    /// dropped.
    pub(crate) hold: Box<dyn Fn() -> io::Result<Box<dyn Send>> + Send + Sync>,
    /// The replicas connected, by a number of their connection's: their
    /// address, and how far they have been sent the log.
    pub(crate) replicas: Mutex<BTreeMap<u64, Sent>>,
}

/// A replica's address, and how far it has been sent the log.
pub(crate) type Sent = (SocketAddr, Option<(u64, u64)>);

/// An offset in a generation as positions compare it: one inside the
/// header is the generation's start.
pub(crate) fn settled(offset: u64) -> u64 {
    if offset <= HEADER {
        0
    } else {
        offset
    }
}

impl Serving {
    pub(crate) fn new(
        log: Arc<Log>,
        token: String,
        tls: Option<Arc<ServerConfig>>,
        hold: Box<dyn Fn() -> io::Result<Box<dyn Send>> + Send + Sync>,
    ) -> Serving {
        Serving {
            log,
            token,
            tls,
            hold,
            replicas: Mutex::new(BTreeMap::new()),
        }
    }

    /// The replicas connected, and how far each has been sent the log.
    pub(crate) fn replicas(&self) -> Vec<Sent> {
        let replicas = self.replicas.lock().unwrap_or_else(|e| e.into_inner());
        replicas.values().copied().collect()
    }

    fn note(&self, number: u64, at: Option<(u64, u64)>) {
        let mut replicas = self.replicas.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = replicas.get_mut(&number) {
            entry.1 = at.map(|(g, o)| (g, settled(o)));
        }
    }
}

/// A replica's entry in [`Serving::replicas`], removed when its connection
/// ends.
struct Connected<'a> {
    serving: &'a Serving,
    number: u64,
}

impl Drop for Connected<'_> {
    fn drop(&mut self) {
        let mut replicas = (self.serving.replicas.lock()).unwrap_or_else(|e| e.into_inner());
        replicas.remove(&self.number);
    }
}

/// Numbers the connections of replicas.
static CONNECTIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Listens on `listen`, at once, so that an address in use is the
/// caller's error; the replicas are served once [`serve`] runs.
pub(crate) fn listen(listen: &str) -> io::Result<TcpListener> {
    TcpListener::bind(listen)
}

/// Accepts replicas on `listener` until the writer stops, each on a
/// thread of its own.
pub(crate) fn serve(listener: TcpListener, serving: Arc<Serving>) -> io::Result<SocketAddr> {
    let at = listener.local_addr()?;
    std::thread::Builder::new()
        .name("hex-turso-writer".into())
        .spawn(move || {
            for stream in listener.incoming() {
                if serving.log.stopped.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(stream) = stream else { continue };
                let serving = serving.clone();
                let _ = std::thread::Builder::new()
                    .name("hex-turso-replica".into())
                    .spawn(move || {
                        if let Err(e) = serve_one(stream, &serving) {
                            let gone = matches!(
                                e.kind(),
                                io::ErrorKind::BrokenPipe
                                    | io::ErrorKind::ConnectionReset
                                    | io::ErrorKind::UnexpectedEof
                            );
                            if !gone && !serving.log.stopped.load(Ordering::SeqCst) {
                                eprintln!("hex: a replica's connection failed: {e}");
                            }
                        }
                    });
            }
        })?;
    Ok(at)
}

/// Ends the thread that accepts, which is woken by a connection of its
/// own, and waits up to 5 s for the replicas to be sent what is left of
/// the log.
pub(crate) fn stop(log: &Log, at: SocketAddr, serving: Option<&Serving>) {
    log.stopped.store(true, Ordering::SeqCst);
    log.changed.notify_all();
    let _ = TcpStream::connect_timeout(&at, Duration::from_secs(1));
    let Some(serving) = serving else { return };
    let start = std::time::Instant::now();
    while !serving.replicas().is_empty() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn serve_one(tcp: TcpStream, serving: &Serving) -> io::Result<()> {
    tcp.set_nodelay(true)?;
    let peer = tcp.peer_addr()?;
    // The greeting and the proof come at once, or not at all.
    tcp.set_read_timeout(Some(Duration::from_secs(10)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(30)))?;
    let mut stream: Box<dyn Stream> = match &serving.tls {
        Some(config) => {
            let connection = rustls::ServerConnection::new(config.clone())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            Box::new(rustls::StreamOwned::new(connection, tcp.try_clone()?))
        }
        None => Box::new(tcp.try_clone()?),
    };
    let ours = greet(&mut stream)?;
    let theirs = greeted(&mut stream)?;
    let Message::Proof(given) = receive(&mut stream)? else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a replica sent something before its proof",
        ));
    };
    if !proves(&serving.token, "replica", &ours, &theirs, &given) {
        let why = "the replica's token is not the writer's".to_string();
        let _ = send(&mut stream, &Message::Refused(why.clone()));
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, why));
    }
    let log = &serving.log;
    send(
        &mut stream,
        &Message::Accepted {
            proof: proof(&serving.token, "writer", &ours, &theirs),
            writer: log.id,
        },
    )?;
    let from = match receive(&mut stream)? {
        Message::From(from) => from,
        Message::Where => {
            let (generation, offset) = log.position();
            let offset = settled(offset);
            return send(&mut stream, &Message::At { generation, offset });
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a replica did not say where it is",
            ))
        }
    };
    tcp.set_read_timeout(None)?;
    let mut at = match from {
        Some((writer, generation, offset)) if writer == log.id => Some((generation, offset)),
        _ => None,
    };
    let number = CONNECTIONS.fetch_add(1, Ordering::SeqCst);
    (serving.replicas.lock().unwrap_or_else(|e| e.into_inner())).insert(number, (peer, at));
    let _connected = Connected { serving, number };
    // The last place the replica was told it has everything up to.
    let mut told: Option<(u64, u64)> = None;
    loop {
        if log.stopped.load(Ordering::SeqCst) {
            // Stopped: what is left of the log goes first.
            if let Some((generation, offset)) = at {
                return send_rest(&mut stream, log, generation, offset);
            }
            return Ok(());
        }
        let Some((generation, offset)) = at else {
            at = Some(send_copy(&mut stream, serving)?);
            serving.note(number, at);
            continue;
        };
        match log.read(generation, offset)? {
            Piece::Frames {
                generation,
                start,
                bytes,
                seed,
            } => {
                let end = start + bytes.len() as u64;
                send(
                    &mut stream,
                    &Message::Frames {
                        generation,
                        start,
                        seed,
                        bytes,
                    },
                )?;
                at = Some((generation, end));
                serving.note(number, at);
            }
            // A generation ended: the replica has it all, and is told at
            // once, so that it is as far as the writer.
            Piece::Next => {
                at = Some((generation + 1, 0));
                serving.note(number, at);
                send(
                    &mut stream,
                    &Message::At {
                        generation: generation + 1,
                        offset: 0,
                    },
                )?;
            }
            Piece::Wait => {
                // Caught up: said at once, not at the next beat, so that a
                // replica is ready even while the writer is busy.
                let here = (generation, settled(offset));
                if told != Some(here) {
                    send(
                        &mut stream,
                        &Message::At {
                            generation,
                            offset: here.1,
                        },
                    )?;
                    told = Some(here);
                }
                log.wait(generation, offset, BEAT);
                if matches!(log.read(generation, offset)?, Piece::Wait) {
                    // Everything up to here was sent: the replica is as
                    // far as the writer was when it read.
                    let offset = settled(offset);
                    send(&mut stream, &Message::At { generation, offset })?;
                }
            }
            // Behind what the writer keeps, when it connects or while it
            // follows: a copy.
            Piece::Gone => at = None,
        }
    }
}

/// Sends the log from `(generation, offset)` to where it is synced, and
/// where that is, when the writer stops.
fn send_rest(
    stream: &mut Box<dyn Stream>,
    log: &Log,
    mut generation: u64,
    mut offset: u64,
) -> io::Result<()> {
    loop {
        match log.read(generation, offset)? {
            Piece::Frames {
                generation: g,
                start,
                bytes,
                seed,
            } => {
                offset = start + bytes.len() as u64;
                generation = g;
                send(
                    stream,
                    &Message::Frames {
                        generation,
                        start,
                        seed,
                        bytes,
                    },
                )?;
            }
            Piece::Next => (generation, offset) = (generation + 1, 0),
            Piece::Wait => {
                let offset = settled(offset);
                return send(stream, &Message::At { generation, offset });
            }
            Piece::Gone => return Ok(()),
        }
    }
}

/// Sends a copy of the database, inside a transaction that holds off
/// checkpoints, and returns where the replica goes on from.
fn send_copy(stream: &mut Box<dyn Stream>, serving: &Serving) -> io::Result<(u64, u64)> {
    // Held until the copy is sent: the files do not change meanwhile.
    let held = (serving.hold)()?;
    let (generation, database, wal) = serving.log.copy()?;
    let len = |file: &Option<fs::File>| -> io::Result<u64> {
        file.as_ref().map_or(Ok(0), |f| Ok(f.metadata()?.len()))
    };
    let (database_len, wal_len) = (len(&database)?, len(&wal)?);
    send(
        stream,
        &Message::Copy {
            generation,
            database: database_len,
            wal: wal_len,
        },
    )?;
    for (file, len) in [(database, database_len), (wal, wal_len)] {
        let Some(file) = file else { continue };
        let mut at = 0;
        while at < len {
            let mut piece = vec![0u8; (len - at).min(CHUNK as u64) as usize];
            file.read_exact_at(&mut piece, at)?;
            at += piece.len() as u64;
            send(stream, &Message::Piece(piece))?;
        }
    }
    drop(held);
    Ok((generation, 0))
}

#[cfg(test)]
mod writer;

#[cfg(test)]
mod wire {
    use super::*;

    #[test]
    fn messages_cross_as_they_are() {
        let all = [
            Message::Proof(vec![7; 32]),
            Message::Accepted {
                proof: vec![1; 32],
                writer: [2; 16],
            },
            Message::Refused("no".into()),
            Message::From(None),
            Message::From(Some(([3; 16], 4, 5))),
            Message::Where,
            Message::Copy {
                generation: 6,
                database: 7,
                wal: 8,
            },
            Message::Piece(vec![9; 3]),
            Message::Frames {
                generation: 10,
                start: 11,
                seed: Some(12),
                bytes: vec![13; 4],
            },
            Message::Frames {
                generation: 1,
                start: 0,
                seed: None,
                bytes: vec![],
            },
            Message::At {
                generation: 14,
                offset: 15,
            },
        ];
        for message in all {
            let mut wire = Vec::new();
            send(&mut wire, &message).unwrap();
            assert_eq!(receive(&mut wire.as_slice()).unwrap(), message);
        }
    }

    #[test]
    fn a_proof_needs_the_token() {
        let (w, r) = ([1u8; 32], [2u8; 32]);
        let p = proof("secret", "replica", &w, &r);
        assert!(proves("secret", "replica", &w, &r, &p));
        assert!(!proves("other", "replica", &w, &r, &p));
        assert!(!proves("secret", "writer", &w, &r, &p));
        assert!(!proves("secret", "replica", &r, &w, &p));
    }

    fn frame(payload: usize, ext: bool) -> Vec<u8> {
        let mut f = Vec::new();
        let magic = if ext { EXT_FRAME_MAGIC } else { FRAME_MAGIC };
        f.extend_from_slice(&magic.to_le_bytes());
        f.extend_from_slice(&(payload as u64).to_le_bytes());
        f.extend_from_slice(&[0u8; 12]);
        if ext {
            f.extend_from_slice(&3u64.to_le_bytes());
            f.extend_from_slice(&[0u8; 8]);
            f.extend_from_slice(&[0u8; 3]);
        }
        f.extend(std::iter::repeat_n(0xAB, payload));
        f.extend_from_slice(&[0u8; 4]);
        f.extend_from_slice(&END_MAGIC.to_le_bytes());
        f
    }

    #[test]
    fn frames_are_sent_whole() {
        let (a, b, c) = (frame(10, false), frame(20, true), frame(5, false));
        assert_eq!(frame_len(&a), Some(a.len()));
        assert_eq!(frame_len(&b), Some(b.len()));
        let all = [a.clone(), b.clone(), c.clone()].concat();
        assert_eq!(whole_frames(&all, usize::MAX), all.len());
        assert_eq!(whole_frames(&all, a.len() + b.len()), a.len() + b.len());
        // The first frame goes whole even past the limit.
        assert_eq!(whole_frames(&all, 1), a.len());
        // A frame cut short is not whole.
        assert_eq!(
            whole_frames(&all[..all.len() - 1], usize::MAX),
            a.len() + b.len()
        );
        assert_eq!(frame_len(&[0u8; 40]), None);
    }
}
