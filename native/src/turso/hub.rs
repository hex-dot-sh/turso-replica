//! The writer's side of a replication: one port, and one connection for
//! each replica, over which it follows any number of databases.
//!
//! - **Threads.** One accepts connections. Each connection has two: one
//!   reads what the replica asks, the other sends. How many databases there
//!   are changes nothing about that.
//! - **Streams.** A replica gives each database it follows a number, its
//!   stream. The sender alone knows how far a stream is ([`Following`]);
//!   what others tell it (that a log grew, that the replica dealt with what
//!   it got) goes through [`State`].
//! - **Turns.** A database that commits puts its streams in the queue of
//!   their connections, once however much it commits. The sender takes the
//!   next stream, sends one message of it, and puts it at the end again if
//!   there is more. A stream with [`WINDOW`] bytes the replica has not dealt
//!   with waits until it has. So neither a large copy nor a replica slow at
//!   one database holds up the others.
//! - **Logs without an engine.** A stream needs only the [`Log`] of its
//!   database. The engine is opened for a copy alone, which is read inside a
//!   transaction, and by at most [`COPIES`] streams of a connection at once.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use rustls::ServerConfig;

use super::link::Wire;
use super::replication::{
    greet, greeted, proof, proves, receive, receive_on, send, send_on, settled, Log, Message,
    Piece, Place, CHUNK,
};

/// The bytes of a stream that may be under way: sent, and not yet dealt
/// with by the replica. A replica far away gets this much each round trip,
/// and what another stream is sent arrives after it.
pub(crate) const WINDOW: u64 = 1 << 20;
/// The same, and what a message holds at most, when its connection has one
/// stream, with nobody to wait for it.
const WINDOW_ALONE: u64 = 4 << 20;
const ALONE: usize = 1 << 20;
/// How long a connection is silent at most, so that a replica knows the
/// writer is there.
const BEAT: Duration = Duration::from_secs(1);
/// Copies a connection sends at once: each keeps an engine open.
const COPIES: usize = 4;
/// How long the replica may take nothing of a copy, whose transaction holds
/// off the checkpoints of the database, before the writer gives it up.
const STALLED: Duration = Duration::from_secs(60);
/// When a database that cannot be had now is tried again.
const LATER: Duration = Duration::from_millis(50);
/// How long a writer that stops takes at most to send what is left.
const REST: Duration = Duration::from_secs(5);

/// What a name is on this writer.
pub(crate) enum Found {
    Here(Arc<Log>),
    /// There is none.
    Unknown,
    /// The one the replica has was removed.
    Removed,
    /// It cannot be told now: try again.
    Later,
}

/// The databases a hub serves.
pub(crate) trait Source: Send + Sync {
    /// The log of the database `name`, of which the replica has the one
    /// whose log has the id `has`.
    fn find(&self, name: &str, has: Option<[u8; 16]>) -> io::Result<Found>;
    /// Opens a transaction that holds off the checkpoints of `name` until
    /// it is dropped; `None` when that cannot be now.
    fn hold(&self, name: &str) -> io::Result<Option<Box<dyn Send>>>;
    /// Those databases removed that had one of `names`, by the ids of their
    /// logs.
    fn buried(&self, names: &[String]) -> Vec<(String, [u8; 16])>;
}

/// A writer's port, and the replicas connected to it.
pub(crate) struct Hub {
    /// Told to each replica: the id of the only log, or of the folder.
    id: [u8; 16],
    token: String,
    tls: Option<Arc<ServerConfig>>,
    source: Box<dyn Source>,
    at: SocketAddr,
    links: Mutex<HashMap<u64, Arc<Link>>>,
    stopped: AtomicBool,
}

/// A replica's connection, as others than its sender see it.
pub(crate) struct Link {
    peer: SocketAddr,
    wire: Wire,
    state: Mutex<State>,
    /// Told when there is something to do.
    woken: Condvar,
}

#[derive(Default)]
struct State {
    streams: HashMap<u32, Seen>,
    /// The streams that may have something to send, each once.
    queue: VecDeque<u32>,
    orders: VecDeque<Order>,
    /// The replica has a folder of its own, and is told of what is removed.
    folder: bool,
    /// The writer stops: what is left is sent, and then nothing more.
    finishing: bool,
    /// All that was left is sent.
    finished: bool,
    /// The connection has ended.
    over: bool,
}

#[derive(Default)]
struct Seen {
    name: String,
    queued: bool,
    /// Sent and not dealt with.
    under_way: u64,
    /// Whether it waits for that to be less.
    full: bool,
    sent: Option<(u64, u64)>,
}

/// What a replica asked for.
enum Order {
    Follow(u32, String, Option<Place>),
    Unfollow(u32),
    Where(u32, String),
    Have(Vec<String>),
    Bury(String, [u8; 16]),
}

/// A replica's address, and how far it has been sent a log.
pub(crate) type Sent = (SocketAddr, Option<(u64, u64)>);

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(|e| e.into_inner())
}

/// Listens on `listen`, at once, so that an address in use is the caller's
/// error; replicas are served from [`Hub::serve`] on.
pub(crate) fn listen(listen: &str) -> io::Result<TcpListener> {
    TcpListener::bind(listen)
}

impl Hub {
    /// A hub for the replicas that connect to `listener` and prove `token`.
    pub(crate) fn new(
        listener: &TcpListener,
        id: [u8; 16],
        token: String,
        tls: Option<Arc<ServerConfig>>,
        source: Box<dyn Source>,
    ) -> io::Result<Arc<Hub>> {
        Ok(Arc::new(Hub {
            id,
            token,
            tls,
            source,
            at: listener.local_addr()?,
            links: Mutex::default(),
            stopped: AtomicBool::new(false),
        }))
    }

    /// Serves them, until [`Hub::stop`].
    pub(crate) fn serve(self: &Arc<Hub>, listener: TcpListener) -> io::Result<()> {
        let hub = self.clone();
        std::thread::Builder::new()
            .name("hex-turso-writer".into())
            .spawn(move || hub.accept(&listener))?;
        Ok(())
    }

    pub(crate) fn at(&self) -> SocketAddr {
        self.at
    }

    fn accept(self: &Arc<Hub>, listener: &TcpListener) {
        let mut number = 0;
        for tcp in listener.incoming() {
            if self.stopped.load(Ordering::SeqCst) {
                return;
            }
            let Ok(tcp) = tcp else {
                // Such as too many open files: not again at once.
                std::thread::sleep(Duration::from_millis(10));
                continue;
            };
            number += 1;
            let hub = self.clone();
            let _ = std::thread::Builder::new()
                .name("hex-turso-replica".into())
                .spawn(move || {
                    let ended = hub.connection(tcp, number);
                    lock(&hub.links).remove(&number);
                    if let Err(e) = ended {
                        let gone = matches!(
                            e.kind(),
                            io::ErrorKind::BrokenPipe
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::UnexpectedEof
                        );
                        if !gone && !hub.stopped.load(Ordering::SeqCst) {
                            eprintln!("hex: a replica's connection failed: {e}");
                        }
                    }
                });
        }
    }

    /// How many replicas are connected.
    pub(crate) fn connected(&self) -> usize {
        lock(&self.links).len()
    }

    /// The replicas that follow `name`, and how far each has been sent it.
    pub(crate) fn replicas(&self, name: &str) -> Vec<Sent> {
        let links: Vec<_> = lock(&self.links).values().cloned().collect();
        let mut sent = Vec::new();
        for link in links {
            let state = link.state();
            for stream in state.streams.values().filter(|s| s.name == name) {
                sent.push((link.peer, stream.sent.map(|(g, o)| (g, settled(o)))));
            }
        }
        sent
    }

    /// The database `name`, whose log had the id `id`, was removed: told to
    /// the replicas that may have it, also when they do not follow it now.
    pub(crate) fn bury(&self, name: &str, id: [u8; 16]) {
        for link in lock(&self.links).values() {
            let mut state = link.state();
            if state.folder {
                state.orders.push_back(Order::Bury(name.into(), id));
                link.woken.notify_all();
            }
        }
    }

    /// Takes no more replicas, and gives those there are what is left of the
    /// logs, for up to [`REST`].
    pub(crate) fn stop(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        // Wakes the thread that accepts.
        let _ = TcpStream::connect_timeout(&self.at, Duration::from_secs(1));
        let links = || -> Vec<Arc<Link>> { lock(&self.links).values().cloned().collect() };
        for link in links() {
            link.finish();
        }
        let start = Instant::now();
        let mut sent = None;
        loop {
            let links = links();
            // One that connected meanwhile.
            links.iter().for_each(|link| link.finish());
            if links.is_empty() || start.elapsed() >= REST {
                break;
            }
            if links.iter().all(|link| link.state().finished) {
                // The replicas end the connections once they have it all. A
                // connection ended here before that could lose what is under
                // way.
                let sent = sent.get_or_insert_with(Instant::now);
                if sent.elapsed() >= Duration::from_secs(1) {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        for link in links() {
            link.end();
        }
        // They let go of what they hold.
        let start = Instant::now();
        while !links().is_empty() && start.elapsed() < Duration::from_secs(1) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Serves one replica: this thread reads what it asks.
    fn connection(self: &Arc<Hub>, tcp: TcpStream, number: u64) -> io::Result<()> {
        tcp.set_nodelay(true)?;
        let peer = tcp.peer_addr()?;
        // The greeting and the proof come at once, or not at all.
        tcp.set_read_timeout(Some(Duration::from_secs(10)))?;
        tcp.set_write_timeout(Some(Duration::from_secs(30)))?;
        let wire = Wire::accepted(tcp, self.tls.as_ref())?;
        self.introduce(&wire)?;
        wire.patience(None)?;
        let link = Arc::new(Link {
            peer,
            wire,
            state: Mutex::default(),
            woken: Condvar::new(),
        });
        lock(&self.links).insert(number, link.clone());
        if self.stopped.load(Ordering::SeqCst) {
            link.finish();
        }
        let (hub, sending) = (self.clone(), link.clone());
        let sender = std::thread::Builder::new()
            .name("hex-turso-send".into())
            .spawn(move || {
                let sent = Sender::new(&hub, &sending).run();
                match sent {
                    // The replica reads to the end, and ends the connection.
                    Ok(()) => sending.wire.written(),
                    Err(_) => sending.end(),
                }
                sending.state().finished = true;
                sent
            })?;
        let read = link.read();
        link.end();
        let sent = (sender.join()).unwrap_or_else(|_| Err(io::Error::other("its sender failed")));
        sent.and(read)
    }

    /// The greeting and the proofs.
    fn introduce(&self, wire: &Wire) -> io::Result<()> {
        let mut wire = wire;
        let ours = greet(&mut wire)?;
        let theirs = greeted(&mut wire)?;
        let Message::Proof(given) = receive(&mut wire)? else {
            return Err(unexpected("a replica sent something before its proof"));
        };
        if !proves(&self.token, "replica", &ours, &theirs, &given) {
            let why = "the replica's token is not the writer's".to_string();
            let _ = send(&mut wire, &Message::Refused(why.clone()));
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, why));
        }
        send(
            &mut wire,
            &Message::Accepted {
                proof: proof(&self.token, "writer", &ours, &theirs),
                writer: self.id,
            },
        )
    }
}

fn unexpected(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

impl Link {
    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// Gives `stream` a turn: its log changed.
    pub(crate) fn wake(&self, stream: u32) {
        if self.state().queue(stream) {
            self.woken.notify_all();
        }
    }

    fn finish(&self) {
        let mut state = self.state();
        if !state.finishing {
            state.finishing = true;
            let all: Vec<u32> = state.streams.keys().copied().collect();
            for stream in all {
                state.queue(stream);
            }
            drop(state);
            self.woken.notify_all();
        }
    }

    fn end(&self) {
        self.state().over = true;
        self.woken.notify_all();
        self.wire.end();
    }

    fn read(&self) -> io::Result<()> {
        loop {
            let (stream, message) = match receive_on(&mut &self.wire) {
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                got => got?,
            };
            let mut state = self.state();
            match message {
                Message::Follow { name, at } => {
                    if state.streams.contains_key(&stream) {
                        return Err(unexpected("a replica used the number of a stream twice"));
                    }
                    let seen = Seen {
                        name: name.clone(),
                        ..Seen::default()
                    };
                    state.streams.insert(stream, seen);
                    state.orders.push_back(Order::Follow(stream, name, at));
                }
                Message::Unfollow => {
                    state.streams.remove(&stream);
                    state.orders.push_back(Order::Unfollow(stream));
                }
                Message::Where { name } => state.orders.push_back(Order::Where(stream, name)),
                Message::Have(names) => {
                    state.folder = true;
                    state.orders.push_back(Order::Have(names));
                }
                Message::Took(bytes) => {
                    let window = state.window();
                    let Some(seen) = state.streams.get_mut(&stream) else {
                        continue;
                    };
                    seen.under_way = seen.under_way.saturating_sub(bytes);
                    if !seen.full || seen.under_way >= window {
                        continue;
                    }
                    seen.full = false;
                    state.queue(stream);
                }
                other => {
                    return Err(unexpected(&format!("a replica sent {other:?}")));
                }
            }
            drop(state);
            self.woken.notify_all();
        }
    }
}

impl State {
    fn window(&self) -> u64 {
        if self.streams.len() == 1 {
            WINDOW_ALONE
        } else {
            WINDOW
        }
    }

    /// Whether `stream` was put in the queue, where it was not yet.
    fn queue(&mut self, stream: u32) -> bool {
        match self.streams.get_mut(&stream) {
            Some(seen) if !seen.queued => {
                seen.queued = true;
                self.queue.push_back(stream);
                true
            }
            _ => false,
        }
    }
}

/// A stream, as its sender knows it.
struct Following {
    name: String,
    /// Where the replica said it is, until the log is found.
    from: Option<Place>,
    log: Option<Arc<Log>>,
    /// How far it has been sent the log; nowhere when it needs a copy.
    at: Option<(u64, u64)>,
    /// The last place it was told it has everything up to.
    told: Option<(u64, u64)>,
    copy: Option<Copy>,
}

/// A copy under way.
struct Copy {
    generation: u64,
    /// The rest of the files: each with what was sent of it and its length.
    files: VecDeque<(fs::File, u64, u64)>,
    /// When the replica last took some of it.
    moved: Instant,
    held: Arc<Held>,
}

/// What holds off the checkpoints of a database while it is copied, so that
/// its files do not change. A removal takes it away ([`Log::leaves`]), without
/// waiting for a sender that waits for its replica; the copy then starts anew.
pub(crate) struct Held(Mutex<Option<Box<dyn Send>>>);

impl Held {
    pub(crate) fn let_go(&self) {
        // Dropped with the lock free.
        let held = lock(&self.0).take();
        drop(held);
    }
}

/// What a stream does after its turn.
enum After {
    /// It has more to send.
    More,
    /// It waits until its log changes.
    Still,
    /// It waits for the replica to deal with what it got.
    Full,
    /// It waits a moment.
    Later,
    /// It waits for another copy to end.
    Queue,
    /// It has ended.
    Ended,
}

/// Why a turn failed: the connection did, or this database alone.
enum Failed {
    Wire(io::Error),
    Database(io::Error),
}

struct Sender<'a> {
    hub: &'a Hub,
    link: &'a Arc<Link>,
    streams: HashMap<u32, Following>,
    /// The streams that are sent a copy, and those that wait to be.
    copying: HashSet<u32>,
    waiting: VecDeque<u32>,
    /// Streams to try again, and when.
    later: VecDeque<(Instant, u32)>,
    /// Questions to try again.
    asked: VecDeque<(Instant, Order)>,
    /// When something was last sent.
    spoke: Instant,
    finishing: bool,
}

enum Work {
    Order(Order),
    /// A stream, and whether it may send.
    Turn(u32, bool),
    Beat,
    Done,
}

impl<'a> Sender<'a> {
    fn new(hub: &'a Hub, link: &'a Arc<Link>) -> Sender<'a> {
        Sender {
            hub,
            link,
            streams: HashMap::new(),
            copying: HashSet::new(),
            waiting: VecDeque::new(),
            later: VecDeque::new(),
            asked: VecDeque::new(),
            spoke: Instant::now(),
            finishing: false,
        }
    }

    fn run(&mut self) -> io::Result<()> {
        loop {
            match self.next() {
                Work::Done => return Ok(()),
                Work::Beat => {
                    self.say(0, &Message::Beat)?;
                    self.give_up_stalled()?;
                }
                Work::Order(order) => self.order(order)?,
                Work::Turn(stream, may) => self.turn(stream, may)?,
            }
        }
    }

    /// Waits for the next thing to do.
    fn next(&mut self) -> Work {
        let mut state = self.link.state();
        loop {
            if state.over {
                return Work::Done;
            }
            self.finishing = state.finishing;
            let now = Instant::now();
            if now.duration_since(self.spoke) >= BEAT {
                return Work::Beat;
            }
            while self.later.front().is_some_and(|(at, _)| *at <= now) {
                let (_, stream) = self.later.pop_front().expect("the front");
                state.queue(stream);
            }
            if self.asked.front().is_some_and(|(at, _)| *at <= now) {
                return Work::Order(self.asked.pop_front().expect("the front").1);
            }
            if let Some(order) = state.orders.pop_front() {
                return Work::Order(order);
            }
            if let Some(stream) = state.queue.pop_front() {
                let window = state.window();
                let Some(seen) = state.streams.get_mut(&stream) else {
                    continue;
                };
                seen.queued = false;
                return Work::Turn(stream, seen.under_way < window);
            }
            if state.finishing && self.streams.is_empty() {
                return Work::Done;
            }
            let mut until = self.spoke + BEAT;
            for at in [
                self.later.front().map(|l| l.0),
                self.asked.front().map(|a| a.0),
            ] {
                until = at.map_or(until, |at| until.min(at));
            }
            let wait = until.saturating_duration_since(now);
            state = (self.link.woken.wait_timeout(state, wait))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    fn say(&mut self, stream: u32, message: &Message) -> io::Result<()> {
        send_on(&mut &self.link.wire, stream, message)?;
        self.spoke = Instant::now();
        Ok(())
    }

    fn order(&mut self, order: Order) -> io::Result<()> {
        match order {
            Order::Follow(stream, name, from) => {
                let following = Following {
                    name,
                    from,
                    log: None,
                    at: None,
                    told: None,
                    copy: None,
                };
                self.streams.insert(stream, following);
                self.link.state().queue(stream);
            }
            Order::Unfollow(stream) => self.forget(stream),
            Order::Have(names) => {
                let buried = self.hub.source.buried(&names);
                if !buried.is_empty() {
                    self.say(0, &Message::Buried(buried))?;
                }
            }
            Order::Bury(name, id) => self.say(0, &Message::Buried(vec![(name, id)]))?,
            Order::Where(ask, name) => {
                let at = match self.hub.source.find(&name, None) {
                    Ok(Found::Here(log)) => {
                        let (generation, offset) = log.position();
                        Some((log.id, generation, settled(offset)))
                    }
                    Ok(Found::Later) => {
                        let again = Order::Where(ask, name);
                        self.asked.push_back((Instant::now() + LATER, again));
                        return Ok(());
                    }
                    Ok(Found::Unknown | Found::Removed) => None,
                    Err(e) => return self.say(ask, &Message::Lost(e.to_string())),
                };
                self.say(ask, &Message::Answer(at))?;
            }
        }
        Ok(())
    }

    /// The writer ends the stream.
    fn over_with(&mut self, stream: u32) {
        self.forget(stream);
        self.link.state().streams.remove(&stream);
    }

    /// The stream is no more for the sender.
    fn forget(&mut self, stream: u32) {
        if let Some(following) = self.streams.remove(&stream) {
            if let Some(log) = &following.log {
                log.unwatch(self.link, stream);
            }
        }
        self.waiting.retain(|s| *s != stream);
        self.copied(stream);
    }

    /// The stream is sent no copy any more: another may be.
    fn copied(&mut self, stream: u32) {
        if self.copying.remove(&stream) {
            if let Some(next) = self.waiting.pop_front() {
                self.link.state().queue(next);
            }
        }
    }

    /// Ends the copies the replica takes nothing of.
    fn give_up_stalled(&mut self) -> io::Result<()> {
        let stalled: Vec<u32> = (self.copying.iter().copied())
            .filter(|s| {
                let copy = self.streams.get(s).and_then(|f| f.copy.as_ref());
                copy.is_some_and(|c| c.moved.elapsed() >= STALLED)
            })
            .collect();
        for stream in stalled {
            let why = format!("nothing of the copy was taken for {} s", STALLED.as_secs());
            self.say(stream, &Message::Lost(why))?;
            self.over_with(stream);
        }
        Ok(())
    }

    fn turn(&mut self, stream: u32, may: bool) -> io::Result<()> {
        let after = match self.step(stream, may) {
            Ok(after) => after,
            Err(Failed::Wire(e)) => return Err(e),
            Err(Failed::Database(_)) if self.is_leaving(stream) => After::Later,
            Err(Failed::Database(e)) => {
                if let Some(following) = self.streams.get(&stream) {
                    let name = match following.name.as_str() {
                        "" => String::new(),
                        name => format!(" \"{name}\""),
                    };
                    eprintln!("hex: the writer cannot send its database{name}: {e}");
                }
                self.say(stream, &Message::Lost(e.to_string()))?;
                After::Ended
            }
        };
        if let Some(following) = self.streams.get(&stream) {
            let mut state = self.link.state();
            if let Some(seen) = state.streams.get_mut(&stream) {
                seen.sent = following.at;
            }
        }
        match after {
            After::More => {
                self.link.state().queue(stream);
            }
            // Nothing is left of it.
            After::Still if self.finishing => self.over_with(stream),
            After::Still => {}
            After::Full => {
                let mut state = self.link.state();
                let window = state.window();
                if let Some(seen) = state.streams.get_mut(&stream) {
                    // Dealt with since this turn began, or from now on.
                    seen.full = seen.under_way >= window;
                    if !seen.full {
                        state.queue(stream);
                    }
                }
            }
            // Once each, though its log may wake it meanwhile.
            After::Later => {
                if !self.later.iter().any(|(_, s)| *s == stream) {
                    self.later.push_back((Instant::now() + LATER, stream));
                }
            }
            After::Queue => {
                if !self.waiting.contains(&stream) {
                    self.waiting.push_back(stream);
                }
            }
            After::Ended => self.over_with(stream),
        }
        Ok(())
    }

    /// Whether the files of the stream's database are being deleted.
    fn is_leaving(&self, stream: u32) -> bool {
        let log = self.streams.get(&stream).and_then(|f| f.log.as_ref());
        log.is_some_and(|log| log.leaving() || log.removed())
    }

    /// Sends the next message of a stream, if there is one.
    fn step(&mut self, stream: u32, may: bool) -> Result<After, Failed> {
        let Some(mut following) = self.streams.remove(&stream) else {
            return Ok(After::Ended);
        };
        let after = self.advance(stream, &mut following, may);
        self.streams.insert(stream, following);
        after
    }

    fn advance(
        &mut self,
        stream: u32,
        following: &mut Following,
        may: bool,
    ) -> Result<After, Failed> {
        let Some(log) = following.log.clone() else {
            if self.finishing {
                return Ok(After::Ended);
            }
            let has = following.from.map(|(writer, _, _)| writer);
            let found = self.hub.source.find(&following.name, has);
            return match found.map_err(Failed::Database)? {
                Found::Here(log) => {
                    // Watched before it is read, so that nothing is missed.
                    log.watch(self.link, stream);
                    following.at = match following.from {
                        Some((writer, g, o)) if writer == log.id => Some((g, o)),
                        _ => None,
                    };
                    following.log = Some(log);
                    Ok(After::More)
                }
                Found::Later => Ok(After::Later),
                Found::Unknown => self.over(stream, &Message::Unknown),
                Found::Removed => self.over(stream, &Message::Removed),
            };
        };
        if log.removed() {
            return self.over(stream, &Message::Removed);
        }
        if log.leaving() {
            // Its files may be deleted next: nothing of it is held, and a
            // copy starts anew should it stay after all.
            following.copy = None;
            self.copied(stream);
            return if self.finishing {
                Ok(After::Ended)
            } else {
                Ok(After::Later)
            };
        }
        let Some((generation, offset)) = following.at else {
            if self.finishing {
                return Ok(After::Ended);
            }
            return self.copy(stream, following, &log, may);
        };
        if !may {
            return Ok(After::Full);
        }
        // Nobody waits for the only stream.
        let most = if self.streams.is_empty() {
            ALONE
        } else {
            CHUNK
        };
        let piece = log.read_up_to(generation, offset, most);
        match piece.map_err(Failed::Database)? {
            Piece::Frames {
                generation,
                start,
                bytes,
                seed,
            } => {
                let end = start + bytes.len() as u64;
                self.count(stream, bytes.len());
                let frames = Message::Frames {
                    generation,
                    start,
                    seed,
                    bytes,
                };
                self.say(stream, &frames).map_err(Failed::Wire)?;
                following.at = Some((generation, end));
                Ok(After::More)
            }
            // A generation ended: the replica has it all, and is told at
            // once, so that it is as far as the writer.
            Piece::Next => {
                let next = (generation + 1, 0);
                following.at = Some(next);
                self.tell(stream, following, next)?;
                Ok(After::More)
            }
            Piece::Wait => {
                let here = (generation, settled(offset));
                if following.told != Some(here) {
                    self.tell(stream, following, here)?;
                }
                Ok(After::Still)
            }
            // Behind what the writer keeps: a copy.
            Piece::Gone => {
                following.at = None;
                Ok(After::More)
            }
        }
    }

    fn over(&mut self, stream: u32, why: &Message) -> Result<After, Failed> {
        self.say(stream, why).map_err(Failed::Wire)?;
        Ok(After::Ended)
    }

    /// Tells the replica it has been sent everything up to `at`.
    fn tell(
        &mut self,
        stream: u32,
        following: &mut Following,
        at: (u64, u64),
    ) -> Result<(), Failed> {
        following.told = Some(at);
        let (generation, offset) = at;
        (self.say(stream, &Message::At { generation, offset })).map_err(Failed::Wire)
    }

    /// `bytes` of the stream are about to be under way.
    fn count(&self, stream: u32, bytes: usize) {
        if let Some(seen) = self.link.state().streams.get_mut(&stream) {
            seen.under_way += bytes as u64;
        }
    }

    /// Sends the next piece of a copy, or its beginning.
    fn copy(
        &mut self,
        stream: u32,
        following: &mut Following,
        log: &Log,
        may: bool,
    ) -> Result<After, Failed> {
        if !may {
            return Ok(After::Full);
        }
        let Some(copy) = &mut following.copy else {
            if self.copying.len() >= COPIES && !self.copying.contains(&stream) {
                return Ok(After::Queue);
            }
            // Held until the copy is sent: the files do not change meanwhile.
            let held = self.hub.source.hold(&following.name);
            let Some(held) = held.map_err(Failed::Database)? else {
                return Ok(After::Later);
            };
            let held = Arc::new(Held(Mutex::new(Some(held))));
            log.copied_under(&held);
            if log.leaving() {
                // It began before that was known.
                return Ok(After::More);
            }
            let (generation, database, wal) = log.copy().map_err(Failed::Database)?;
            let len = |file: &Option<fs::File>| -> Result<u64, Failed> {
                let Some(file) = file else { return Ok(0) };
                Ok(file.metadata().map_err(Failed::Database)?.len())
            };
            let (database_len, wal_len) = (len(&database)?, len(&wal)?);
            let files = (database.map(|f| (f, 0, database_len)).into_iter())
                .chain(wal.map(|f| (f, 0, wal_len)));
            following.copy = Some(Copy {
                generation,
                files: files.collect(),
                moved: Instant::now(),
                held,
            });
            following.told = None;
            self.copying.insert(stream);
            let copy = Message::Copy {
                writer: log.id,
                generation,
                database: database_len,
                wal: wal_len,
            };
            self.say(stream, &copy).map_err(Failed::Wire)?;
            return Ok(After::More);
        };
        while copy.files.front().is_some_and(|(_, at, len)| at >= len) {
            copy.files.pop_front();
        }
        let Some((file, at, len)) = copy.files.front_mut() else {
            following.at = Some((copy.generation, 0));
            following.copy = None;
            self.copied(stream);
            return Ok(After::More);
        };
        let mut piece = vec![0u8; (*len - *at).min(CHUNK as u64) as usize];
        {
            let held = lock(&copy.held.0);
            if held.is_none() {
                drop(held);
                following.copy = None;
                return Ok(After::More);
            }
            file.read_exact_at(&mut piece, *at)
                .map_err(Failed::Database)?;
        }
        *at += piece.len() as u64;
        copy.moved = Instant::now();
        self.count(stream, piece.len());
        (self.say(stream, &Message::Piece(piece))).map_err(Failed::Wire)?;
        Ok(After::More)
    }
}

impl Drop for Sender<'_> {
    fn drop(&mut self) {
        for (stream, following) in &self.streams {
            if let Some(log) = &following.log {
                log.unwatch(self.link, *stream);
            }
        }
    }
}

/// The streams that follow a log, told when it changes.
#[derive(Default)]
pub(crate) struct Watchers(Mutex<Vec<(Weak<Link>, u32)>>);

impl Watchers {
    pub(crate) fn add(&self, link: &Arc<Link>, stream: u32) {
        lock(&self.0).push((Arc::downgrade(link), stream));
    }

    pub(crate) fn remove(&self, link: &Arc<Link>, stream: u32) {
        let link = Arc::downgrade(link);
        lock(&self.0).retain(|(l, s)| !(l.ptr_eq(&link) && *s == stream));
    }

    pub(crate) fn wake(&self) {
        for (link, stream) in lock(&self.0).iter() {
            if let Some(link) = link.upgrade() {
                link.wake(*stream);
            }
        }
    }
}

#[cfg(test)]
mod tests;
