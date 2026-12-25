//! Tests of a folder of databases served to replicas over one port. The
//! replica here is the tests': it keeps what each stream is sent, a copy and
//! the log from its start, which together are the files of a database.

use std::path::{Path, PathBuf};

use super::super::databases::*;
use super::super::replication::Stream;
use super::super::{turso_close, turso_execute, turso_execute_multiple, Database};
use super::*;
use crate::values::{Failure, Value};

const KEY: &str = include_str!("../../../tests/tls/server-key.pem");
const CERT: &str = include_str!("../../../tests/tls/server.pem");
const CA: &str = include_str!("../../../tests/tls/ca.pem");

fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hex-hub-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn got<T>(r: Result<T, Failure>) -> T {
    r.unwrap_or_else(|f| panic!("{}", f.message))
}

fn open_with(dir: &Path, most: i64, idle_ms: i64, keep: i64, tls: i64) -> Databases {
    got(databases_open_writer(
        dir.display().to_string(),
        most,
        idle_ms,
        "127.0.0.1:0".into(),
        "secret".into(),
        keep,
        tls,
        CERT.into(),
        KEY.into(),
    ))
}

fn open(dir: &Path) -> Databases {
    open_with(dir, 100, 60_000, 64 << 20, 0)
}

fn lend(all: &Databases, name: &str, create: bool) -> Database {
    let start = Instant::now();
    loop {
        if let Some(db) = got(databases_lend(all, name.into(), create as i64)) {
            databases_prepared(&db);
            return db;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{name}: waited");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn ok(db: &Database, sql: &str) {
    got(turso_execute_multiple(db, sql.into()));
}

fn make(all: &Databases, name: &str) {
    ok(&lend(all, name, true), "create table t (x)");
}

fn add(all: &Databases, name: &str, row: &str) {
    ok(
        &lend(all, name, false),
        &format!("insert into t values ('{row}')"),
    );
}

fn rows(db: &Database) -> Vec<String> {
    let answer = got(turso_execute(
        db,
        "select x from t".into(),
        vec![],
        vec![],
        vec![],
    ));
    (answer.rows.into_iter())
        .map(|row| match &row[0] {
            Value::Text(t) => t.clone(),
            _ => "not a text".into(),
        })
        .collect()
}

/// A replica: one connection, and what came on each stream.
struct Replica {
    wire: Box<dyn Stream>,
    streams: HashMap<u32, Got>,
    /// Whether what comes is dealt with, except on the streams `slow`.
    slow: HashSet<u32>,
    beats: usize,
}

#[derive(Default, Clone)]
struct Got {
    writer: [u8; 16],
    copy: Vec<u8>,
    wal: u64,
    /// The log of the generation of the copy, from its start.
    log: Vec<u8>,
    at: Option<(u64, u64)>,
    copies: usize,
    ended: Option<Message>,
}

impl Replica {
    fn connect(all: &Databases) -> Replica {
        Replica::over(Box::new(tcp(all)))
    }

    fn over(mut wire: Box<dyn Stream>) -> Replica {
        let theirs = greeted(&mut wire).unwrap();
        let ours = greet(&mut wire).unwrap();
        let proof = proof("secret", "replica", &theirs, &ours);
        send(&mut wire, &Message::Proof(proof)).unwrap();
        assert!(matches!(
            receive(&mut wire).unwrap(),
            Message::Accepted { .. }
        ));
        Replica {
            wire,
            streams: HashMap::new(),
            slow: HashSet::new(),
            beats: 0,
        }
    }

    fn say(&mut self, stream: u32, message: Message) {
        send_on(&mut self.wire, stream, &message).unwrap();
    }

    fn follow(&mut self, stream: u32, name: &str, at: Option<Place>) {
        self.streams.insert(stream, Got::default());
        let name = name.into();
        self.say(stream, Message::Follow { name, at });
    }

    /// Takes the next message that is not a beat: its stream, and itself
    /// when it is none of a stream's data.
    fn take(&mut self) -> (u32, Message) {
        let start = Instant::now();
        loop {
            let (stream, message) = receive_on(&mut self.wire).unwrap();
            if message == Message::Beat {
                self.beats += 1;
                assert!(
                    start.elapsed() < Duration::from_secs(20),
                    "nothing but beats"
                );
                continue;
            }
            let Some(got) = self.streams.get_mut(&stream) else {
                return (stream, message);
            };
            let mut took = 0;
            match &message {
                Message::Copy {
                    writer,
                    database,
                    wal,
                    ..
                } => {
                    *got = Got {
                        writer: *writer,
                        copy: Vec::with_capacity(*database as usize),
                        wal: *wal,
                        copies: got.copies + 1,
                        ..Got::default()
                    }
                }
                Message::Piece(piece) => {
                    took = piece.len();
                    got.copy.extend(piece);
                }
                Message::Frames {
                    generation,
                    start,
                    bytes,
                    ..
                } => {
                    took = bytes.len();
                    if *start == 0 {
                        got.log.clear();
                    }
                    got.log.extend(bytes);
                    got.at = Some((*generation, start + bytes.len() as u64));
                }
                Message::At { generation, offset } => got.at = Some((*generation, *offset)),
                Message::Unknown | Message::Removed | Message::Lost(_) => {
                    got.ended = Some(message.clone())
                }
                other => panic!("{other:?}"),
            }
            if took > 0 && !self.slow.contains(&stream) {
                self.say(stream, Message::Took(took as u64));
            }
            return (stream, message);
        }
    }

    fn until(&mut self, what: &str, done: impl Fn(&Replica) -> bool) {
        self.within(Duration::from_secs(20), what, done);
    }

    fn within(&mut self, limit: Duration, what: &str, done: impl Fn(&Replica) -> bool) {
        let start = Instant::now();
        while !done(self) {
            assert!(start.elapsed() < limit, "{what}");
            self.take();
        }
    }

    /// Takes messages until `stream` was sent everything up to where the
    /// writer is.
    fn catch_up(&mut self, all: &Databases, stream: u32, name: &str) {
        let at = position(all, name);
        self.until(name, |r| r.streams[&stream].at == Some(at));
    }

    fn ask(&mut self, name: &str) -> Option<Place> {
        const ASK: u32 = 1 << 30;
        self.say(ASK, Message::Where { name: name.into() });
        loop {
            if let (ASK, message) = self.take() {
                match message {
                    Message::Answer(at) => return at,
                    other => panic!("{other:?}"),
                }
            }
        }
    }

    fn end_of(&mut self, stream: u32) -> Message {
        self.until("the end", |r| r.streams[&stream].ended.is_some());
        self.streams[&stream].ended.clone().unwrap()
    }

    /// The rows of the database `stream` was sent, opened from its copy and
    /// its log.
    fn rows(&self, dir: &Path, stream: u32) -> Vec<String> {
        let got = &self.streams[&stream];
        let path = dir.join(format!("replica-{stream}.db"));
        fs::write(&path, &got.copy[..got.copy.len() - got.wal as usize]).unwrap();
        fs::write(path.with_extension("db-log"), &got.log).unwrap();
        let db = super::super::turso_open(format!("file:{}", path.display()), 1);
        let db = db.unwrap_or_else(|f| panic!("{}", f.message));
        let rows = rows(&db);
        turso_close(&db);
        rows
    }
}

fn hub(all: &Databases) -> Arc<Hub> {
    all.group().hub.get().unwrap().0.clone()
}

fn tcp(all: &Databases) -> TcpStream {
    let tcp = TcpStream::connect(hub(all).at()).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    tcp
}

fn position(all: &Databases, name: &str) -> (u64, u64) {
    let log = all.group().log(name).unwrap().unwrap();
    let (generation, offset) = log.position();
    (generation, settled(offset))
}

fn opened(all: &Databases) -> (i64, i64) {
    let c = databases_count(all);
    (c.opened, c.used)
}

fn done(all: Databases, dir: &Path) {
    databases_close(&all);
    drop(all);
    fs::remove_dir_all(dir).unwrap();
}

fn remove(all: &Databases, name: &str) {
    let start = Instant::now();
    while got(databases_remove(all, name.into(), 0)) == 0 {
        assert!(start.elapsed() < Duration::from_secs(10), "{name} stays");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn one_connection_follows_many_databases() {
    let dir = folder("many");
    let all = open(&dir);
    let names: Vec<String> = (0..30).map(|i| format!("t{i}")).collect();
    for name in &names {
        make(&all, name);
        add(&all, name, name);
    }
    let mut replica = Replica::connect(&all);
    for (i, name) in names.iter().enumerate() {
        replica.follow(i as u32 + 1, name, None);
    }
    // More of them at once than copies are sent at once.
    assert!(names.len() > COPIES);
    replica.until("the copies", |r| r.streams.values().all(|g| g.at.is_some()));
    std::thread::scope(|s| {
        for name in &names {
            let all = &all;
            s.spawn(move || (0..5).for_each(|n| add(all, name, &format!("{name} {n}"))));
        }
    });
    for (i, name) in names.iter().enumerate() {
        let stream = i as u32 + 1;
        replica.catch_up(&all, stream, name);
        // Each in its own, in order, and none of another's.
        let mut want = vec![name.clone()];
        want.extend((0..5).map(|n| format!("{name} {n}")));
        assert_eq!(replica.rows(&dir, stream), want);
        assert_eq!(replica.streams[&stream].copies, 1);
    }
    assert_eq!(databases_count(&all).replicas, 1);
    assert_eq!(hub(&all).replicas("t3").len(), 1);
    // Followed no more, it is sent nothing more.
    replica.say(4, Message::Unfollow);
    let start = Instant::now();
    while !hub(&all).replicas("t3").is_empty() {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(1));
    }
    add(&all, "t3", "unseen");
    add(&all, "t4", "seen");
    // What was still under way first, such as where another one is.
    loop {
        match replica.take() {
            (4, Message::Frames { .. }) => panic!("followed on"),
            (5, Message::Frames { .. }) => break,
            _ => {}
        }
    }
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_replica_slow_at_one_database_gets_the_others() {
    let dir = folder("slow");
    let all = open(&dir);
    make(&all, "large");
    let large = lend(&all, "large", false);
    for _ in 0..24 {
        ok(&large, "insert into t values (randomblob(1000000))");
    }
    ok(&large, "PRAGMA wal_checkpoint(TRUNCATE)");
    drop(large);
    make(&all, "small");
    let mut replica = Replica::connect(&all);
    replica.slow.insert(1);
    replica.follow(1, "large", None);
    replica.follow(2, "small", None);
    replica.catch_up(&all, 2, "small");
    // The window of the large one fills, and it waits, with its engine held.
    replica.until("the window", |r| r.streams[&1].copy.len() as u64 >= WINDOW);
    assert_eq!(opened(&all).1, 1);
    for n in 0..20 {
        add(&all, "small", &format!("{n}"));
        let start = Instant::now();
        replica.catch_up(&all, 2, "small");
        assert!(start.elapsed() < Duration::from_secs(2));
    }
    let sent = replica.streams[&1].copy.len() as u64;
    assert!(sent < WINDOW + CHUNK as u64, "{sent}");
    // Dealt with, the rest comes, while the small one goes on.
    replica.slow.clear();
    replica.say(1, Message::Took(sent));
    replica.until("the other", |r| {
        r.streams[&1].copy.len() as u64 > 2 * WINDOW
    });
    add(&all, "small", "meanwhile");
    replica.catch_up(&all, 2, "small");
    assert!(replica.streams[&1].at.is_none(), "it waited for the copy");
    replica.catch_up(&all, 1, "large");
    assert_eq!(replica.rows(&dir, 1).len(), 24);
    assert_eq!(replica.rows(&dir, 2).len(), 21);
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_database_is_followed_with_its_engine_closed() {
    let dir = folder("idle");
    let all = open_with(&dir, 100, 1, 64 << 20, 0);
    make(&all, "a");
    add(&all, "a", "one");
    let closed = || {
        let start = Instant::now();
        while opened(&all).0 > 0 {
            assert!(start.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    closed();
    let mut replica = Replica::connect(&all);
    // Where it is takes no engine, and says the same as with one.
    let (id, generation, offset) = replica.ask("a").unwrap();
    assert_eq!(opened(&all).0, 0);
    assert_eq!((generation, offset), position(&all, "a"));
    // From a place it has, nor does following.
    replica.follow(1, "a", Some((id, generation, 0)));
    replica.catch_up(&all, 1, "a");
    assert_eq!(opened(&all).0, 0);
    assert_eq!(replica.streams[&1].copies, 0);
    // Opened again, it writes the log the stream follows.
    for n in 0..5 {
        add(&all, "a", &n.to_string());
        closed();
        replica.catch_up(&all, 1, "a");
    }
    assert_eq!(replica.ask("a").map(|(i, ..)| i), Some(id));
    assert_eq!(replica.ask("b"), None);
    // The log it was sent is the file.
    let live = fs::read(all.group().path("a").with_extension("db-log")).unwrap();
    assert_eq!(replica.streams[&1].log, live);
    // Nothing to say: a beat for the connection.
    let beats = replica.beats;
    std::thread::sleep(Duration::from_millis(2500));
    replica.ask("a");
    assert!(replica.beats >= beats + 2);
    drop(replica);
    done(all, &dir);
}

#[test]
fn only_a_database_that_was_removed_is_told_to_be() {
    let dir = folder("removed");
    let all = open(&dir);
    make(&all, "a");
    add(&all, "a", "old");
    let mut replica = Replica::connect(&all);
    replica.follow(1, "a", None);
    replica.catch_up(&all, 1, "a");
    let old = replica.streams[&1].writer;
    let at = Some((old, 1, 0));
    remove(&all, "a");
    assert_eq!(replica.end_of(1), Message::Removed);
    replica.follow(2, "a", at);
    assert_eq!(replica.end_of(2), Message::Removed);
    // Never there, or another's: nothing says it was removed.
    replica.follow(3, "a", Some(([9; 16], 1, 0)));
    assert_eq!(replica.end_of(3), Message::Unknown);
    replica.follow(4, "a", None);
    assert_eq!(replica.end_of(4), Message::Unknown);
    replica.follow(5, "../a", None);
    assert_eq!(replica.end_of(5), Message::Unknown);
    // Made again it is another database: a copy, not what is left of a log.
    make(&all, "a");
    add(&all, "a", "new");
    replica.follow(6, "a", at);
    replica.catch_up(&all, 6, "a");
    assert_ne!(replica.streams[&6].writer, old);
    assert_eq!(replica.streams[&6].copies, 1);
    assert_eq!(replica.rows(&dir, 6), ["new"]);
    drop(replica);
    databases_close(&all);
    drop(all);
    // Known after a restart as well, also when the last line was cut short.
    let mut noted = fs::OpenOptions::new()
        .append(true)
        .open(dir.join("removed"))
        .unwrap();
    io::Write::write_all(&mut noted, b"removed 0123").unwrap();
    let all = open(&dir);
    make(&all, "b");
    remove(&all, "b");
    remove(&all, "a");
    databases_close(&all);
    drop(all);
    let all = open(&dir);
    let mut replica = Replica::connect(&all);
    replica.follow(1, "a", at);
    assert_eq!(replica.end_of(1), Message::Removed);
    let text = fs::read_to_string(dir.join("removed")).unwrap();
    assert_eq!(text.lines().count(), 3, "{text}");
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_removal_cut_short_is_finished_at_the_start() {
    let dir = folder("finish");
    let all = open(&dir);
    for name in ["a", "b"] {
        make(&all, name);
        add(&all, name, name);
    }
    let path = all.group().path("a");
    let id = super::super::replication::id_of(&path).unwrap();
    // Noted, and the program ended before it deleted anything.
    all.group()
        .graves
        .lock()
        .unwrap()
        .note(false, id, "a")
        .unwrap();
    databases_close(&all);
    drop(all);
    // Also by a program that does not replicate the folder.
    let all = got(databases_open(dir.display().to_string(), 10, 60_000));
    assert_eq!(databases_names(&all, "".into(), 10), ["b"]);
    assert!(!path.exists());
    assert_eq!(rows(&lend(&all, "b", false)), ["b"]);
    done(all, &dir);
}

#[test]
fn a_database_is_removed_while_a_replica_takes_a_copy() {
    let dir = folder("leaving");
    let all = open(&dir);
    make(&all, "large");
    let large = lend(&all, "large", false);
    ok(&large, "insert into t values (randomblob(9000000))");
    ok(&large, "PRAGMA wal_checkpoint(TRUNCATE)");
    drop(large);
    let mut replica = Replica::connect(&all);
    replica.slow.insert(1);
    replica.follow(1, "large", None);
    replica.until("the window", |r| r.streams[&1].copy.len() as u64 >= WINDOW);
    assert_eq!(opened(&all).1, 1);
    // The program has it as well, and the removal is given up: the copy,
    // which nothing held meanwhile, starts anew.
    let large = lend(&all, "large", false);
    assert_eq!(got(databases_remove(&all, "large".into(), 0)), 0);
    got(databases_remove(&all, "large".into(), 1));
    drop(large);
    replica.say(1, Message::Took(WINDOW + CHUNK as u64));
    replica.until("another copy", |r| r.streams[&1].copies == 2);
    replica.until("the window", |r| {
        r.streams[&1].copy.len() as u64 >= WINDOW / 2
    });
    // Only the copy has it: it is not waited for.
    assert_eq!(got(databases_remove(&all, "large".into(), 0)), 1);
    assert_eq!(replica.end_of(1), Message::Removed);
    assert_eq!(opened(&all), (0, 0));
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_writer_that_stops_sends_what_is_left_of_every_database() {
    let dir = folder("stop");
    let all = open(&dir);
    let names: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
    names.iter().for_each(|name| make(&all, name));
    let mut replica = Replica::connect(&all);
    for (i, name) in names.iter().enumerate() {
        replica.follow(i as u32 + 1, name, None);
    }
    replica.until("the copies", |r| r.streams.values().all(|g| g.at.is_some()));
    for n in 0..20 {
        names
            .iter()
            .for_each(|name| add(&all, name, &n.to_string()));
    }
    let ends: Vec<_> = names.iter().map(|name| position(&all, name)).collect();
    // The replica reads on another thread, to the end of the connection.
    let reading = std::thread::spawn(move || {
        loop {
            let read = receive_on(&mut replica.wire);
            let Ok((stream, message)) = read else { break };
            if let Message::Frames {
                generation,
                start,
                bytes,
                ..
            } = message
            {
                let got = replica.streams.get_mut(&stream).unwrap();
                got.at = Some((generation, start + bytes.len() as u64));
            }
        }
        replica
    });
    let start = Instant::now();
    databases_close(&all);
    assert!(start.elapsed() < REST, "{:?}", start.elapsed());
    let replica = reading.join().unwrap();
    for (i, end) in ends.into_iter().enumerate() {
        assert_eq!(replica.streams[&(i as u32 + 1)].at, Some(end));
    }
    done(all, &dir);
}

#[test]
fn a_folder_written_without_replication_is_replicated() {
    let dir = folder("foreign");
    let all = got(databases_open(dir.display().to_string(), 10, 60_000));
    make(&all, "a");
    add(&all, "a", "before");
    databases_close(&all);
    drop(all);
    let all = open(&dir);
    let mut replica = Replica::connect(&all);
    let asked = replica.ask("a").unwrap();
    replica.follow(1, "a", None);
    replica.catch_up(&all, 1, "a");
    add(&all, "a", "after");
    replica.catch_up(&all, 1, "a");
    assert_eq!(asked.0, replica.streams[&1].writer);
    assert_eq!(replica.rows(&dir, 1), ["before", "after"]);
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_log_keeps_no_more_than_its_database_is_large() {
    let dir = folder("sized");
    let all = open(&dir);
    make(&all, "a");
    let db = lend(&all, "a", false);
    // Each generation about 150 kB of a row that changes; the database is
    // not larger than one of them.
    ok(&db, "insert into t values (1)");
    for _ in 0..12 {
        ok(&db, "update t set x = randomblob(150000)");
        ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    let kept = format!("{}-replication", all.group().path("a").display());
    let size: u64 = (fs::read_dir(kept).unwrap())
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum();
    let database = fs::metadata(all.group().path("a")).unwrap().len();
    assert!(size > 100_000, "{size}");
    assert!(
        size <= database.max(256 << 10) + 1000,
        "{size} of {database}"
    );
    drop(db);
    done(all, &dir);
}

#[test]
fn many_databases_go_over_tls_both_ways_at_once() {
    let dir = folder("tls");
    let all = open_with(&dir, 100, 60_000, 64 << 20, 1);
    let connect = || -> Box<dyn Stream> {
        let config = crate::tls::client_config(CA).unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let connection = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        Box::new(rustls::StreamOwned::new(connection, tcp(&all)))
    };
    let names: Vec<String> = (0..8).map(|i| format!("t{i}")).collect();
    for name in &names {
        make(&all, name);
        let db = lend(&all, name, false);
        ok(&db, "insert into t values (randomblob(1500000))");
        ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    let mut replica = Replica::over(connect());
    for (i, name) in names.iter().enumerate() {
        replica.follow(i as u32 + 1, name, None);
    }
    // Questions go one way while the copies come the other.
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut n = 0;
            while !stop.load(Ordering::SeqCst) {
                add(&all, &names[n % 8], &n.to_string());
                n += 1;
            }
        });
        for n in 0..300 {
            assert!(replica.ask(&names[n % 8]).is_some());
        }
        stop.store(true, Ordering::SeqCst);
    });
    for (i, name) in names.iter().enumerate() {
        let stream = i as u32 + 1;
        replica.catch_up(&all, stream, name);
        assert_eq!(
            replica.rows(&dir, stream),
            rows(&lend(&all, name, false)),
            "{name}"
        );
    }
    drop(replica);
    done(all, &dir);
}

#[test]
fn a_replica_of_one_database_is_told_that_it_is_a_folder() {
    let dir = folder("wrong");
    let all = open(&dir);
    let at = hub(&all).at().to_string();
    let replica = super::super::turso_open_replica(
        format!("file:{}", dir.join("r.db").display()),
        at,
        "secret".into(),
        0,
        "".into(),
        "".into(),
    );
    let why = replica.err().map(|f| f.message).unwrap_or_default();
    assert!(why.contains("the databases of a folder"), "{why}");
    done(all, &dir);
}

#[test]
fn a_replica_that_breaks_the_protocol_loses_its_connection() {
    let dir = folder("broken");
    let all = open(&dir);
    make(&all, "a");
    let mut other = Replica::connect(&all);
    other.follow(1, "a", None);
    let mut replica = Replica::connect(&all);
    replica.follow(1, "a", None);
    replica.follow(1, "a", None);
    let start = Instant::now();
    while receive_on(&mut replica.wire).is_ok() {
        assert!(start.elapsed() < Duration::from_secs(10));
    }
    // Which the others do not notice.
    add(&all, "a", "x");
    other.catch_up(&all, 1, "a");
    let start = Instant::now();
    while databases_count(&all).replicas != 1 {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(1));
    }
    drop((other, replica));
    done(all, &dir);
}

/// How long a commit takes to reach a replica when a thousand databases are
/// written at once and two replicas follow them all, what that takes of
/// threads and memory, and what a large copy does to the others. A minute:
/// `cargo test --release -- --ignored --nocapture a_thousand_databases`.
#[test]
#[ignore = "takes a minute, and measures"]
fn a_thousand_databases_reach_two_replicas() {
    let number =
        |name: &str, or: usize| (std::env::var(name).ok()).map_or(or, |n| n.parse().unwrap());
    let (there, active) = (number("THERE", 5000), number("ACTIVE", 1000));
    let dir = folder("thousand");
    let all = open_with(&dir, active as i64 + 8, 600_000, 64 << 20, 0);
    let name = |i: usize| format!("t{i}");
    let began = Instant::now();
    std::thread::scope(|s| {
        for task in 0..8 {
            let all = &all;
            s.spawn(move || (task..there).step_by(8).for_each(|i| make(all, &name(i))));
        }
    });
    make(&all, "large");
    let large = lend(&all, "large", false);
    for _ in 0..number("LARGE_MB", 200) / 10 {
        ok(&large, "insert into t values (randomblob(10000000))");
    }
    ok(&large, "PRAGMA wal_checkpoint(TRUNCATE)");
    drop(large);
    // When a replica had how much of a database, in the order it came.
    type Took = HashMap<u32, Vec<((u64, u64), Instant)>>;
    let read = |mut replica: Replica, until: Arc<AtomicBool>| -> (Took, Replica) {
        let mut took = Took::new();
        while !until.load(Ordering::SeqCst) {
            let (stream, message) = replica.take();
            if let Message::Frames {
                generation,
                start,
                bytes,
                ..
            } = message
            {
                let end = (generation, start + bytes.len() as u64);
                (took.entry(stream).or_default()).push((end, Instant::now()));
            }
        }
        (took, replica)
    };
    println!("{there} databases made: {:?}", began.elapsed());
    let mut replicas = [Replica::connect(&all), Replica::connect(&all)];
    let start = Instant::now();
    for replica in &mut replicas {
        for i in 0..active {
            replica.follow(i as u32, &name(i), None);
        }
        replica.within(Duration::from_secs(300), "the copies", |r| {
            r.streams.values().all(|g| g.at.is_some())
        });
    }
    println!(
        "{active} copies to each of 2 replicas: {:?}",
        start.elapsed()
    );
    let of = |field: &str| -> String {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("ps")
            .args(["-o", field, "-p", &pid])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().into()
    };
    for round in ["alone", "beside a large copy"] {
        if round != "alone" {
            replicas
                .iter_mut()
                .for_each(|r| r.follow(1 << 20, "large", None));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let [a, b] = replicas;
        let mut wrote: Vec<(u32, (u64, u64), Instant)> = Vec::new();
        let (a, b) = std::thread::scope(|s| {
            let readers = [a, b].map(|r| {
                let stop = stop.clone();
                s.spawn(move || read(r, stop))
            });
            let writers: Vec<_> = (0..4)
                .map(|task| {
                    let all = &all;
                    s.spawn(move || {
                        let mut wrote = Vec::new();
                        let start = Instant::now();
                        let mut i = task;
                        while start.elapsed() < Duration::from_secs(8) {
                            add(all, &name(i), "a row of the tenant");
                            let end = position(all, &name(i));
                            wrote.push((i as u32, end, Instant::now()));
                            std::thread::sleep(Duration::from_millis(3));
                            i = (i + 4) % active;
                        }
                        wrote
                    })
                })
                .collect();
            wrote.extend(writers.into_iter().flat_map(|w| w.join().unwrap()));
            // Beats end the wait of a reader's last message.
            std::thread::sleep(Duration::from_millis(500));
            stop.store(true, Ordering::SeqCst);
            for i in 0..active {
                add(&all, &name(i), "the last");
            }
            let [a, b] = readers;
            (a.join().unwrap(), b.join().unwrap())
        });
        let mut late: Vec<Duration> = Vec::new();
        let commits = wrote.len();
        for (stream, end, at) in wrote {
            for took in [&a.0, &b.0] {
                // Several commits come in one message when they wait.
                let took = took.get(&stream).map_or(&[][..], Vec::as_slice);
                let first = took.partition_point(|(had, _)| *had < end);
                if let Some((_, had)) = took.get(first) {
                    late.push(had.saturating_duration_since(at));
                }
            }
        }
        late.sort();
        let at = |p: usize| late[late.len() * p / 1000];
        println!(
            "{round}: {commits} commits, {} seen; after the commit p50 {:?}, p99 {:?}, p99.9 {:?}, \
             most {:?}",
            late.len(),
            at(500),
            at(990),
            at(999),
            late[late.len() - 1]
        );
        assert_eq!(late.len(), commits * 2);
        replicas = [a.1, b.1];
        println!("memory {} kB", of("rss="));
    }
    if cfg!(target_os = "linux") {
        let threads = |what: &str| {
            (fs::read_dir("/proc/self/task").unwrap())
                .filter(|t| {
                    let name = t.as_ref().unwrap().path().join("comm");
                    fs::read_to_string(name).is_ok_and(|n| n.starts_with(what))
                })
                .count()
        };
        println!("threads of the writer: {}", threads("hex-turso"));
        assert_eq!(threads("hex-turso"), 6);
    }
    drop(replicas);
    let start = Instant::now();
    databases_close(&all);
    println!("closed in {:?}", start.elapsed());
    done(all, &dir);
}
