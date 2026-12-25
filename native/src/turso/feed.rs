//! The replica's side of a folder of databases: one connection to the
//! writer, over which it follows those of its databases that are in use.
//!
//! - **Threads.** One reads the connection, and makes it again when it is
//!   lost; one writes it; and a few work ([`Feed::work`]): they take copies
//!   and apply the log. How many databases there are changes nothing about
//!   that. The reader never waits for the others: what it reads goes to the
//!   [`Tail`] of its database, which holds no more than the writer's window.
//! - **A tail** is a database that is followed. What came for it is dealt
//!   with in order, by one worker at a time, and tails take turns, a message
//!   each. All that changes how a tail follows (its first request, a new
//!   connection, another try after a failure) goes through the same line,
//!   as [`Item::Join`]: so a request always says where the database is once
//!   everything before it is applied.
//! - **Streams** are numbered anew for each request, and never twice. What
//!   comes for a number the tail no longer has is dropped.
//! - **Removals.** The writer says which databases it removed by the ids of
//!   their logs, to a replica that names those it has as it connects, and
//!   later as it happens. Only a database with that very id is deleted. A
//!   writer that has none of the name ([`Message::Unknown`]) deletes nothing.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::{self, Read, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use super::hub::WINDOW;
use super::link::Wire;
use super::replica::{
    apply, not_there_yet, put_copy, read_place, Follow, Reach, CHECK, LONGEST, QUIET, SHORTEST,
    SILENT,
};
use super::replication::{receive_on, send_on, settled, Message, Place};
use super::{open_followed, Opened};

/// How long `use` waits for a database to be as far as its writer, before it
/// gives what is here.
const CATCH_UP: Duration = if cfg!(test) {
    Duration::from_secs(3)
} else {
    Duration::from_secs(10)
};
/// How long `use` waits for a database that is not here while the writer is
/// away, or its copy fails.
const AWAY: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(5)
};
/// When a removal that waits for those who have the database is tried again.
const AGAIN: Duration = Duration::from_millis(50);
/// As many names as a message of them holds.
const NAMES: usize = 1000;

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(|e| e.into_inner())
}

/// The folder, as its feed sees it.
pub(crate) trait Folder: Send + Sync {
    /// The databases that have a file.
    fn names(&self) -> Vec<String>;
    /// `name` has one now.
    fn arrived(&self, name: &str);
    /// The writer removed the database `name` whose log had the id `id`: its
    /// file is deleted if it is that one. Whether that is done; if not, it is
    /// asked again.
    fn buried(&self, name: &str, id: [u8; 16]) -> bool;
}

pub(crate) struct Feed {
    reach: Reach,
    folder: Box<dyn Folder>,
    state: Mutex<State>,
    /// Told when `state` changes.
    changed: Condvar,
    jobs: Mutex<Jobs>,
    /// Told when there is a job.
    work: Condvar,
    /// When bytes last came from the writer.
    heard: Mutex<Instant>,
    stopped: AtomicBool,
}

#[derive(Default)]
struct State {
    /// The connection; none while the writer is away.
    wire: Option<Arc<Wire>>,
    /// Since when it is.
    away: Option<Instant>,
    /// Why the last try to connect failed, when trying longer is no use.
    refused: Option<String>,
    /// Asks the reader to try again now.
    retry: bool,
    nudged: Option<Instant>,
    /// What is to be sent.
    out: VecDeque<(u32, Message)>,
    tails: HashMap<String, Arc<Tail>>,
    /// The tails by the streams of this connection.
    streams: HashMap<u32, Arc<Tail>>,
    /// The questions under way, and their answers.
    asked: HashMap<u32, Option<Option<Place>>>,
    /// The last number given to a stream or a question.
    number: u32,
}

impl State {
    fn number(&mut self) -> u32 {
        self.number = self.number.wrapping_add(1).max(1);
        self.number
    }
}

#[derive(Default)]
struct Jobs {
    now: VecDeque<Job>,
    later: Vec<(Instant, Job)>,
}

enum Job {
    /// The tail has something in its line.
    Tail(Arc<Tail>),
    /// The tail asks to be followed again.
    Join(Arc<Tail>),
    Buried(String, [u8; 16]),
}

/// A database that is followed.
pub(crate) struct Tail {
    name: String,
    path: PathBuf,
    pub(crate) follow: Arc<Follow>,
    line: Mutex<Line>,
    /// Held by the worker that deals with the tail.
    work: Mutex<Work>,
    /// The database, once there is one here.
    opened: Mutex<Option<Arc<Opened>>>,
    /// What is here is of another database of the name: the writer removed
    /// it, and made this one.
    stale: AtomicBool,
    /// The writer has none of the name.
    unknown: AtomicBool,
    /// Why it cannot be followed at present.
    fails: Mutex<Option<String>>,
}

#[derive(Default)]
struct Line {
    items: VecDeque<Item>,
    /// Whether a worker has it, or a job says that one should.
    queued: bool,
}

enum Item {
    Came(u32, Message),
    Join,
}

struct Work {
    /// The number of the tail's last request.
    stream: u32,
    /// Bytes dealt with that the writer was not told of.
    took: u64,
    copy: Option<Taking>,
    /// How long to wait after the next failure.
    wait: Duration,
}

/// A copy under way.
struct Taking {
    place: Place,
    /// The files not yet whole, and what each lacks.
    files: VecDeque<(fs::File, u64)>,
}

/// What a caller of `use` gets of a tail.
pub(crate) enum Has {
    /// The database, to be lent.
    Database(Arc<Opened>),
    /// Not yet.
    Wait,
    /// The writer has no such database.
    Unknown,
    /// Why there is none.
    Nothing(String),
}

impl Feed {
    /// Connects to the writer for `folder`, on threads of its own.
    pub(crate) fn start(reach: Reach, folder: Box<dyn Folder>) -> io::Result<Arc<Feed>> {
        let feed = Arc::new(Feed {
            reach,
            folder,
            state: Mutex::new(State {
                away: Some(Instant::now()),
                ..State::default()
            }),
            changed: Condvar::new(),
            jobs: Mutex::default(),
            work: Condvar::new(),
            heard: Mutex::new(Instant::now()),
            stopped: AtomicBool::new(false),
        });
        let spawn = |name: &str, run: fn(&Arc<Feed>)| {
            let feed = feed.clone();
            (std::thread::Builder::new().name(name.into())).spawn(move || run(&feed))
        };
        let workers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(2, 8));
        let started = (spawn("hex-turso-read", Feed::read_all))
            .and_then(|_| spawn("hex-turso-ask", |feed| feed.write_all()))
            .and_then(|_| {
                (0..workers).try_for_each(|_| spawn("hex-turso-work", |f| f.work()).map(drop))
            });
        if started.is_err() {
            feed.stop();
        }
        started.map(|()| feed)
    }

    pub(crate) fn writer(&self) -> &str {
        &self.reach.writer
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    pub(crate) fn last_heard(&self) -> Instant {
        *lock(&self.heard)
    }

    /// Waits for the first connection, until `until`: whether there is one,
    /// or why there will be none.
    pub(crate) fn wait_connected(&self, until: Instant) -> Result<bool, String> {
        let mut state = self.state();
        loop {
            if state.wire.is_some() {
                return Ok(true);
            }
            if let Some(why) = &state.refused {
                return Err(why.clone());
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(false);
            }
            state = (self.changed.wait_timeout(state, left))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Ends the connection and the threads.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(wire) = &self.state().wire {
            wire.end();
        }
        self.changed.notify_all();
        // Under its lock, so that no worker is about to wait.
        let _jobs = lock(&self.jobs);
        self.work.notify_all();
    }

    // The connection.

    /// The thread that reads.
    fn read_all(self: &Arc<Feed>) {
        let mut wait = SHORTEST;
        while !self.is_stopped() {
            match self.connect() {
                Ok(wire) => {
                    let began = Instant::now();
                    let _ = self.read(&wire);
                    wire.end();
                    self.lost();
                    if began.elapsed() > LONGEST {
                        wait = SHORTEST;
                    }
                }
                Err(e) => {
                    let mut state = self.state();
                    let why = (!not_there_yet(&e)).then(|| e.to_string());
                    if why.is_some() && state.refused != why && !self.is_stopped() {
                        eprintln!(
                            "hex: the replica cannot follow the writer at {}: {e}",
                            self.writer()
                        );
                    }
                    state.refused = why;
                    drop(state);
                    self.changed.notify_all();
                }
            }
            let state = self.state();
            let mut state = (self.changed)
                .wait_timeout_while(state, wait, |state| !state.retry && !self.is_stopped())
                .unwrap_or_else(|e| e.into_inner())
                .0;
            state.retry = false;
            wait = (wait * 2).min(LONGEST);
        }
    }

    fn connect(self: &Arc<Feed>) -> io::Result<Arc<Wire>> {
        let tcp = self
            .reach
            .dial(Duration::from_secs(5), SILENT, Duration::from_secs(30))?;
        let wire = Arc::new(Wire::made(tcp, self.reach.tls.as_ref())?);
        self.reach.introduce(&*wire)?;
        // A writer of one database has one with no name.
        send_on(
            &mut &*wire,
            0,
            &Message::Where {
                name: String::new(),
            },
        )?;
        let alone = loop {
            match receive_on(&mut &*wire)?.1 {
                Message::Answer(at) => break at.is_some(),
                Message::Beat => {}
                other => return Err(bad(&format!("the writer answered with {other:?}"))),
            }
        };
        if alone {
            return Err(bad(
                "it serves one database (`Turso.connect`), and `Turso.Databases` follows the \
                 writer of a folder",
            ));
        }
        let names = self.folder.names();
        *lock(&self.heard) = Instant::now();
        let mut state = self.state();
        if self.is_stopped() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        state.out.clear();
        // Sent also when there are none: from now on it is told of removals.
        if names.is_empty() {
            state.out.push_back((0, Message::Have(Vec::new())));
        }
        for names in names.chunks(NAMES) {
            state.out.push_back((0, Message::Have(names.to_vec())));
        }
        state.wire = Some(wire.clone());
        (state.away, state.refused) = (None, None);
        let tails: Vec<_> = state.tails.values().cloned().collect();
        drop(state);
        self.changed.notify_all();
        for tail in tails {
            self.put(&tail, Item::Join);
        }
        Ok(wire)
    }

    fn read(&self, wire: &Wire) -> io::Result<()> {
        /// Notes when bytes come, also those of a large message on a slow
        /// connection.
        struct Hearing<'a>(&'a Wire, &'a Mutex<Instant>);
        impl Read for Hearing<'_> {
            fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
                let mut wire = self.0;
                let got = wire.read(into)?;
                *lock(self.1) = Instant::now();
                Ok(got)
            }
        }
        let mut from = Hearing(wire, &self.heard);
        loop {
            let (stream, message) = receive_on(&mut from)?;
            match message {
                Message::Beat => {}
                Message::Refused(why) => {
                    return Err(io::Error::new(io::ErrorKind::PermissionDenied, why))
                }
                Message::Buried(all) => {
                    for (name, id) in all {
                        self.job(Job::Buried(name, id));
                    }
                }
                message => {
                    let mut state = self.state();
                    if let Some(answer) = state.asked.get_mut(&stream) {
                        match message {
                            Message::Answer(at) => *answer = Some(at),
                            _ => drop(state.asked.remove(&stream)),
                        }
                        drop(state);
                        self.changed.notify_all();
                        continue;
                    }
                    let ends = matches!(
                        message,
                        Message::Unknown | Message::Removed | Message::Lost(_)
                    );
                    let tail = match ends {
                        true => state.streams.remove(&stream),
                        false => state.streams.get(&stream).cloned(),
                    };
                    // Under the lock: after a tail left a stream, nothing of
                    // it goes to its line.
                    if let Some(tail) = tail {
                        self.put(&tail, Item::Came(stream, message));
                    }
                }
            }
        }
    }

    /// The connection is lost. What came on it is still dealt with: a writer
    /// that stops sends everything first.
    fn lost(&self) {
        let mut state = self.state();
        state.wire = None;
        state.away = Some(Instant::now());
        state.streams.clear();
        state.out.clear();
        state.asked.clear();
        let tails: Vec<_> = state.tails.values().cloned().collect();
        drop(state);
        self.changed.notify_all();
        for tail in tails {
            tail.follow.lost();
        }
    }

    /// The thread that writes.
    fn write_all(&self) {
        loop {
            let (wire, out) = {
                let mut state = self.state();
                loop {
                    if self.is_stopped() {
                        return;
                    }
                    match &state.wire {
                        Some(wire) if !state.out.is_empty() => {
                            break (wire.clone(), std::mem::take(&mut state.out));
                        }
                        _ => {}
                    }
                    state = (self.changed.wait(state)).unwrap_or_else(|e| e.into_inner());
                }
            };
            for (stream, message) in out {
                if send_on(&mut &*wire, stream, &message).is_err() {
                    // The reader sees it end, and makes another.
                    wire.end();
                    break;
                }
            }
        }
    }

    /// Asks the writer where the database `name` is there; `None` when it has
    /// none. A connection on which nothing at all comes meanwhile is dead, as
    /// after a suspend, and is made anew.
    pub(crate) fn ask(&self, name: &str) -> io::Result<Option<Place>> {
        let began = Instant::now();
        let mut state = self.state();
        if state.wire.is_none() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        let number = state.number();
        state.asked.insert(number, None);
        state
            .out
            .push_back((number, Message::Where { name: name.into() }));
        self.changed.notify_all();
        loop {
            match state.asked.get(&number) {
                // The connection was lost, or the writer cannot tell.
                None => return Err(io::ErrorKind::NotConnected.into()),
                Some(Some(at)) => {
                    let at = *at;
                    state.asked.remove(&number);
                    return Ok(at);
                }
                Some(None) => {}
            }
            let left = CHECK.saturating_sub(began.elapsed());
            if left.is_zero() {
                state.asked.remove(&number);
                if self.last_heard() < began {
                    if let Some(wire) = &state.wire {
                        wire.end();
                    }
                    state.retry = true;
                }
                return Err(io::ErrorKind::TimedOut.into());
            }
            state = (self.changed.wait_timeout(state, left))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Called while someone waits for a position: a connection the writer is
    /// silent on is made anew, and a writer that is away is tried now.
    pub(crate) fn nudge(&self) {
        if self.last_heard().elapsed() < QUIET {
            return;
        }
        let mut state = self.state();
        if (state.nudged).is_some_and(|t| t.elapsed() < Duration::from_millis(500)) {
            return;
        }
        state.nudged = Some(Instant::now());
        state.retry = true;
        if let Some(wire) = &state.wire {
            wire.end();
        }
        drop(state);
        self.changed.notify_all();
    }

    // The work.

    fn job(&self, job: Job) {
        lock(&self.jobs).now.push_back(job);
        self.work.notify_one();
    }

    fn later(&self, wait: Duration, job: Job) {
        lock(&self.jobs).later.push((Instant::now() + wait, job));
        // One that waits may have to wait less.
        self.work.notify_one();
    }

    /// Puts `item` at the end of the tail's line.
    fn put(&self, tail: &Arc<Tail>, item: Item) {
        let mut line = lock(&tail.line);
        line.items.push_back(item);
        if !std::mem::replace(&mut line.queued, true) {
            drop(line);
            self.job(Job::Tail(tail.clone()));
        }
    }

    /// A thread that works.
    fn work(self: &Arc<Feed>) {
        while let Some(job) = self.next_job() {
            match job {
                Job::Join(tail) => self.put(&tail, Item::Join),
                Job::Buried(name, id) => {
                    let done = catch_unwind(AssertUnwindSafe(|| self.folder.buried(&name, id)));
                    if let Ok(false) = done {
                        self.later(AGAIN, Job::Buried(name, id));
                    }
                }
                Job::Tail(tail) => {
                    let item = lock(&tail.line).items.pop_front();
                    if let Some(item) = item {
                        self.deal(&tail, item);
                    }
                    let mut line = lock(&tail.line);
                    line.queued = !line.items.is_empty();
                    if line.queued {
                        drop(line);
                        // After those that wait already.
                        self.job(Job::Tail(tail));
                    }
                }
            }
        }
    }

    /// Waits for the next job; none once the feed stops.
    fn next_job(&self) -> Option<Job> {
        let mut jobs = lock(&self.jobs);
        loop {
            if self.is_stopped() {
                // They hold tails, which hold databases.
                *jobs = Jobs::default();
                return None;
            }
            let now = Instant::now();
            if let Some(due) = jobs.later.iter().position(|(at, _)| *at <= now) {
                return Some(jobs.later.swap_remove(due).1);
            }
            if let Some(job) = jobs.now.pop_front() {
                return Some(job);
            }
            let next = jobs.later.iter().map(|(at, _)| *at).min();
            jobs = match next {
                None => (self.work.wait(jobs)).unwrap_or_else(|e| e.into_inner()),
                Some(at) => {
                    (self
                        .work
                        .wait_timeout(jobs, at.saturating_duration_since(now)))
                    .unwrap_or_else(|e| e.into_inner())
                    .0
                }
            };
        }
    }

    fn deal(self: &Arc<Feed>, tail: &Arc<Tail>, item: Item) {
        let mut work = lock(&tail.work);
        if tail.is_closed() {
            return;
        }
        let dealt = catch_unwind(AssertUnwindSafe(|| match item {
            Item::Join => {
                self.join(tail, &mut work);
                Ok(())
            }
            Item::Came(stream, message) if stream == work.stream => {
                self.came(tail, &mut work, message)
            }
            Item::Came(..) => Ok(()),
        }));
        let failed = match dealt {
            Ok(Ok(())) => return,
            Ok(Err(why)) => why,
            Err(_) => "applying it panicked".into(),
        };
        if tail.is_closed() || self.is_stopped() {
            return;
        }
        eprintln!(
            "hex: the replica of {} cannot follow \"{}\": {failed}; trying again",
            self.writer(),
            tail.name
        );
        *lock(&tail.fails) = Some(failed);
        self.leave(tail, &mut work);
        self.later(work.wait, Job::Join(tail.clone()));
        work.wait = (work.wait * 2).min(LONGEST);
    }

    /// Asks the writer for the tail's database, from where it is now.
    fn join(&self, tail: &Arc<Tail>, work: &mut Work) {
        self.leave(tail, work);
        let at = tail.follow.state().at;
        let mut state = self.state();
        // Without a connection: the next one asks.
        if state.wire.is_none() {
            return;
        }
        let stream = state.number();
        work.stream = stream;
        state.streams.insert(stream, tail.clone());
        let name = tail.name.clone();
        state.out.push_back((stream, Message::Follow { name, at }));
        tail.follow.heard(None);
        self.changed.notify_all();
    }

    /// The tail has no stream any more, and is not followed.
    fn leave(&self, tail: &Tail, work: &mut Work) {
        work.took = 0;
        if work.copy.take().is_some() {
            tail.discard();
        }
        let mut state = self.state();
        if state.streams.remove(&work.stream).is_some() {
            state.out.push_back((work.stream, Message::Unfollow));
            self.changed.notify_all();
        }
        drop(state);
        // Of no stream.
        work.stream = 0;
        tail.follow.lost();
    }

    /// Notes what the writer said of the tail, unless the connection it said
    /// it on is lost.
    fn told(&self, tail: &Tail, work: &Work, at: Option<(u64, u64)>) {
        let state = self.state();
        if state.streams.contains_key(&work.stream) {
            tail.follow.heard(at);
        }
    }

    /// `bytes` of the tail's stream are dealt with.
    fn took(&self, work: &mut Work, bytes: usize) {
        work.took += bytes as u64;
        // Not for each commit.
        if work.took >= WINDOW / 4 {
            let mut state = self.state();
            if state.streams.contains_key(&work.stream) {
                state.out.push_back((work.stream, Message::Took(work.took)));
                self.changed.notify_all();
            }
            work.took = 0;
        }
    }

    fn came(&self, tail: &Arc<Tail>, work: &mut Work, message: Message) -> Result<(), String> {
        let follow = &tail.follow;
        match message {
            Message::Copy {
                writer,
                generation,
                database,
                wal,
            } => {
                let other = follow.state().at.is_some_and(|(id, _, _)| id != writer);
                tail.stale.store(other, Ordering::SeqCst);
                follow.state().ready = false;
                let files = tail.begin(database, wal).map_err(|e| e.to_string())?;
                work.copy = Some(Taking {
                    place: (writer, generation, 0),
                    files,
                });
                self.copied(tail, work)
            }
            Message::Piece(piece) => {
                let Some((file, lacks)) = work.copy.as_mut().and_then(|c| c.files.front_mut())
                else {
                    return Err("a piece came of no copy".into());
                };
                let Some(rest) = lacks.checked_sub(piece.len() as u64) else {
                    return Err("a piece is larger than its file".into());
                };
                file.write_all(&piece).map_err(|e| e.to_string())?;
                *lacks = rest;
                self.took(work, piece.len());
                self.copied(tail, work)
            }
            Message::Frames {
                generation,
                start,
                seed,
                bytes,
            } => {
                let opened = lock(&tail.opened).clone();
                let Some(opened) = opened.filter(|_| work.copy.is_none()) else {
                    return Err("frames came before a copy".into());
                };
                apply(follow, &opened.database(), generation, start, seed, &bytes)?;
                self.took(work, bytes.len());
                self.told(tail, work, None);
                Ok(())
            }
            Message::At { generation, offset } => {
                work.wait = SHORTEST;
                *lock(&tail.fails) = None;
                tail.unknown.store(false, Ordering::SeqCst);
                follow.state().stopped_because = None;
                self.told(tail, work, Some((generation, settled(offset))));
                Ok(())
            }
            Message::Unknown => {
                self.leave(tail, work);
                tail.unknown.store(true, Ordering::SeqCst);
                if follow.state().at.is_some() {
                    follow.state().stopped_because = Some(format!(
                        "the writer at {} has no database \"{}\"",
                        self.writer(),
                        tail.name
                    ));
                    self.later(LONGEST, Job::Join(tail.clone()));
                }
                Ok(())
            }
            Message::Removed => {
                self.leave(tail, work);
                if let Some((id, _, _)) = follow.state().at {
                    // Not here: it closes this tail.
                    self.job(Job::Buried(tail.name.clone(), id));
                }
                Ok(())
            }
            Message::Lost(why) => Err(why),
            other => Err(format!("the writer sent {other:?}")),
        }
    }

    /// Opens the copy once all of it is here.
    fn copied(&self, tail: &Tail, work: &mut Work) -> Result<(), String> {
        let Some(copy) = &mut work.copy else {
            return Ok(());
        };
        while let Some((file, 0)) = copy.files.front() {
            file.sync_all().map_err(|e| e.to_string())?;
            copy.files.pop_front();
        }
        if !copy.files.is_empty() {
            return Ok(());
        }
        let place = copy.place;
        work.copy = None;
        put_copy(&tail.path).map_err(|e| e.to_string())?;
        let text = tail.path.display().to_string();
        let database = open_followed(&text, Some(place)).map_err(|f| f.message)?;
        {
            // The database first, then the place: whoever waited for a place
            // reads it.
            let mut opened = lock(&tail.opened);
            match &*opened {
                Some(opened) => opened.replace(database),
                None => *opened = Some(Arc::new(Opened::new(database))),
            }
        }
        tail.follow.renewed();
        {
            let mut state = tail.follow.state();
            state.at = Some(place);
            // Of the database before.
            state.writer_at = None;
        }
        tail.stale.store(false, Ordering::SeqCst);
        tail.unknown.store(false, Ordering::SeqCst);
        self.folder.arrived(&tail.name);
        self.told(tail, work, None);
        Ok(())
    }

    // The tails.

    /// Follows the database `name`, whose file is `path`: from where that is,
    /// if it is there.
    pub(crate) fn follow(self: &Arc<Feed>, name: &str, path: &Path) -> Result<Arc<Tail>, String> {
        let follow = Follow::within(self, name);
        let mut opened = None;
        if fs::metadata(path).is_ok_and(|m| m.len() > 0) {
            let text = path.display().to_string();
            let database = open_followed(&text, None).map_err(|f| f.message)?;
            let at = read_place(&database).map_err(|e| e.to_string())?;
            // One without a place is no copy, or one cut short.
            if at.is_some() {
                follow.state().at = at;
                opened = Some(Arc::new(Opened::new(database)));
            }
        }
        let tail = Arc::new(Tail {
            name: name.into(),
            path: path.into(),
            follow: Arc::new(follow),
            line: Mutex::default(),
            work: Mutex::new(Work {
                stream: 0,
                took: 0,
                copy: None,
                wait: SHORTEST,
            }),
            opened: Mutex::new(opened),
            stale: AtomicBool::new(false),
            unknown: AtomicBool::new(false),
            fails: Mutex::new(None),
        });
        self.state().tails.insert(name.into(), tail.clone());
        self.put(&tail, Item::Join);
        Ok(tail)
    }

    /// Follows the tail no more, once whoever deals with it is done; its file
    /// stays.
    pub(crate) fn unfollow(&self, tail: &Arc<Tail>) {
        tail.follow.stop();
        let mut work = lock(&tail.work);
        self.leave(tail, &mut work);
        let mut state = self.state();
        if (state.tails.get(&tail.name)).is_some_and(|t| Arc::ptr_eq(t, tail)) {
            state.tails.remove(&tail.name);
        }
        drop(state);
        lock(&tail.line).items.clear();
        *lock(&tail.opened) = None;
        // Its connection.
        tail.follow.renewed();
    }

    /// What `use` gets of a tail it has waited for since `since`.
    pub(crate) fn has(&self, tail: &Tail, since: Instant) -> Has {
        let away = self.state().away;
        let waited = since.elapsed();
        let unknown = tail.unknown.load(Ordering::SeqCst);
        if let (Some(opened), false) = (&*lock(&tail.opened), tail.stale.load(Ordering::SeqCst)) {
            let ready = tail.follow.state().ready;
            if ready || unknown || away.is_some() || waited >= CATCH_UP {
                return Has::Database(opened.clone());
            }
            return Has::Wait;
        }
        if unknown {
            return Has::Unknown;
        }
        if waited >= AWAY {
            if away.is_some_and(|t| t.elapsed() >= AWAY) {
                return Has::Nothing(format!("the writer at {} cannot be reached", self.writer()));
            }
            if let Some(why) = &*lock(&tail.fails) {
                return Has::Nothing(why.clone());
            }
        }
        Has::Wait
    }
}

fn bad(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

impl Tail {
    fn is_closed(&self) -> bool {
        self.follow.stopped.load(Ordering::SeqCst)
    }

    /// The id of the log of what is here.
    pub(crate) fn id(&self) -> Option<[u8; 16]> {
        self.follow.state().at.map(|(id, _, _)| id)
    }

    /// The files a copy is taken into, `app.db`'s and `app.db-wal`'s.
    fn copies(&self) -> [PathBuf; 2] {
        [".copy", "-wal.copy"].map(|end| {
            let mut p = self.path.as_os_str().to_owned();
            p.push(end);
            PathBuf::from(p)
        })
    }

    fn begin(&self, database: u64, wal: u64) -> io::Result<VecDeque<(fs::File, u64)>> {
        if let Some(folder) = self.path.parent() {
            fs::create_dir_all(folder)?;
        }
        (self.copies().iter().zip([database, wal]))
            .map(|(path, len)| Ok((fs::File::create(path)?, len)))
            .collect()
    }

    /// Deletes a copy cut short.
    fn discard(&self) {
        for path in self.copies() {
            let _ = fs::remove_file(path);
        }
    }
}

/// The id of the log the copy at `path` is of, if it is a copy.
pub(crate) fn copy_of(path: &Path) -> Option<[u8; 16]> {
    let database = super::open_database(&path.display().to_string(), false, None).ok()?;
    let (id, _, _) = read_place(&database).ok()??;
    Some(id)
}

#[cfg(test)]
mod tests;
