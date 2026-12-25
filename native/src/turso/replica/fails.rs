//! Tests of positions, status and failures: `waitFor` after a write,
//! a writer that goes away and comes back, one killed with `kill -9` in a
//! process of its own, a replica behind what its writer keeps or just woken, another
//! writer at the same address, and frames that are cut short or wrong.

use std::net::TcpListener;
use std::path::Path;
use std::time::{Duration, Instant};

use super::follows::{
    address, caught_up, close, folder, many, ok, replica, replica_of, rows, show, writer,
};
use crate::turso::replication::{Log, Piece};
use crate::turso::{
    turso_begin, turso_execute, turso_finish, turso_open_writer, turso_tx_execute, Database,
    Transaction,
};
use crate::values::{Answer, Failure, Value};

/// A port no one listens at, now.
pub(in crate::turso) fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The writer of `path` at `listen`, tried again while the port is still
/// held by the writer before it.
fn writer_at(path: &Path, listen: &str, keep: i64) -> Database {
    let start = Instant::now();
    loop {
        let url = format!("file:{}", path.display());
        match turso_open_writer(url, listen.into(), "secret".into(), keep) {
            Ok(db) => return db,
            Err(f) if start.elapsed() < Duration::from_secs(10) => {
                let _ = f;
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(f) => panic!("{}", f.message),
        }
    }
}

fn run(db: &Database, sql: &str, args: Vec<Value>) -> Result<Answer, Failure> {
    turso_execute(db, sql.into(), args, vec![], vec![])
}

fn got(db: &Database, sql: &str) -> Answer {
    run(db, sql, vec![]).unwrap_or_else(|f| panic!("{sql}: {}", f.message))
}

pub(in crate::turso) fn position(db: &Database) -> String {
    let answer = got(db, "PRAGMA hex_position");
    let row = &answer.rows[0];
    match row.as_slice() {
        [Value::Text(id), Value::Int(g), Value::Int(o)] => format!("{id}.{g}.{o}"),
        other => panic!("{}", other.len()),
    }
}

pub(in crate::turso) fn wait_for(db: &Database, at: &str, ms: i64) -> Result<Answer, Failure> {
    run(
        db,
        "PRAGMA hex_wait_for",
        vec![Value::Text(at.into()), Value::Int(ms)],
    )
}

/// One column of the status row, by name, as `show` writes it: text in
/// quotes, `null`, or a number.
pub(in crate::turso) fn status(db: &Database, column: &str) -> String {
    let answer = got(db, "PRAGMA hex_replication");
    let at = answer.columns.iter().position(|c| c == column).unwrap();
    show(&answer.rows[0][at])
}

pub(in crate::turso) fn waits_until(what: &str, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_replica_waits_for_a_position_of_its_writer() {
    let dir = folder("position");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let r = replica(&dir.join("replica.db"), &w);
    for i in 0..50 {
        ok(&w, &format!("insert into t values ({i})"));
        // Read after write: the replica waits for the writer's position.
        let at = position(&w);
        wait_for(&r, &at, 5000).unwrap_or_else(|f| panic!("{}", f.message));
        assert_eq!(
            rows(&r, "select count(*) from t"),
            format!("[[\"{}\"]]", i + 1)
        );
    }
    // Through a checkpoint the writer's position is the next generation's
    // start, which the replica reaches without a write.
    ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    let at = position(&w);
    assert!(at.ends_with(".0"), "{at}");
    let start = Instant::now();
    wait_for(&r, &at, 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "{:?}",
        start.elapsed()
    );
    // Further than the writer is: the time runs out.
    let (id, rest) = at.split_once('.').unwrap();
    let (g, _) = rest.split_once('.').unwrap();
    let ahead = format!("{id}.{g}.999999");
    let late = wait_for(&r, &ahead, 200).err().unwrap();
    assert!(late.message.contains("within 200 ms"), "{}", late.message);
    // Another writer's position, on the replica and on the writer.
    let other = format!("{}.1.100", "0".repeat(32));
    let f = wait_for(&r, &other, 200).err().unwrap();
    assert!(f.message.contains("another writer's"), "{}", f.message);
    let f = wait_for(&w, &other, 200).err().unwrap();
    assert!(f.message.contains("another writer's"), "{}", f.message);
    // On the writer, its own returns at once; text that is no position is
    // an error.
    wait_for(&w, &ahead, 0).unwrap_or_else(|f| panic!("{}", f.message));
    assert!(wait_for(&r, "a cookie", 10).is_err());
    // The status of both sides.
    assert_eq!(status(&w, "role"), "\"writer\"");
    assert_eq!(status(&r, "role"), "\"replica\"");
    assert_eq!(status(&r, "connected"), "1");
    assert_eq!(status(&r, "address"), format!("{:?}", address(&w)));
    assert!(status(&r, "heard_ms").parse::<i64>().unwrap() < 5000);
    let replicas = got(&w, "PRAGMA hex_replicas");
    assert_eq!(replicas.rows.len(), 1);
    close(r);
    waits_until("the replica's connection ends", || {
        got(&w, "PRAGMA hex_replicas").rows.is_empty()
    });
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_goes_on_when_its_writer_comes_back() {
    let dir = folder("back");
    let listen = format!("127.0.0.1:{}", free_port());
    let path = dir.join("app.db");
    let w = writer_at(&path, &listen, 64 << 20);
    ok(&w, "create table t (x)");
    ok(&w, "insert into t values (1)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    close(w);
    waits_until("the replica sees the writer gone", || {
        status(&r, "connected") == "0"
    });
    // Reads go on from what it has.
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"1\"]]");
    std::thread::sleep(Duration::from_millis(500));
    let w = writer_at(&path, &listen, 64 << 20);
    ok(&w, "insert into t values (2)");
    wait_for(&r, &position(&w), 15000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select sum(x) from t"), "[[\"3\"]]");
    assert_eq!(status(&r, "connected"), "1");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_behind_what_its_writer_keeps_takes_a_copy() {
    let dir = folder("behind");
    let listen = format!("127.0.0.1:{}", free_port());
    let path = dir.join("app.db");
    // The writer keeps no generation once it has ended.
    let w = writer_at(&path, &listen, 0);
    ok(&w, "create table t (x)");
    ok(&w, "insert into t values (1)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    close(w);
    // Meanwhile the writer writes at another address, and checkpoints.
    let elsewhere = format!("127.0.0.1:{}", free_port());
    let w = writer_at(&path, &elsewhere, 0);
    ok(&w, "insert into t values (2)");
    ok(&w, "create table u (y)");
    ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&w, "insert into t values (3)");
    close(w);
    // A transaction of the program's that reads before the copy and after.
    let before = turso_begin(&r).unwrap_or_else(|f| panic!("{}", f.message));
    let count = |tx: &Transaction| {
        let sql = "select count(*) from t".into();
        let answer = turso_tx_execute(tx, sql, vec![], vec![], vec![])
            .unwrap_or_else(|f| panic!("{}", f.message));
        show(&answer.rows[0][0])
    };
    assert_eq!(count(&before), "1");
    // Back at its address: the replica's place is gone, and it takes a copy
    // without the program starting again.
    let w = writer_at(&path, &listen, 0);
    wait_for(&r, &position(&w), 15000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select sum(x) from t"), "[[\"6\"]]");
    assert_eq!(rows(&r, "select count(*) from u"), "[[\"0\"]]");
    assert_eq!(status(&r, "stopped"), "null");
    waits_until("ready again", || status(&r, "ready") == "1");
    // The transaction goes on with the database it began in.
    assert_eq!(count(&before), "1");
    turso_finish(&before, 1).unwrap_or_else(|f| panic!("{}", f.message));
    // It follows on from the copy, still refuses writes, and leaves no
    // file of the copy's behind.
    ok(&w, "insert into t values (4)");
    ok(&w, "insert into u values (5)");
    wait_for(&r, &position(&w), 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(
        rows(&r, "select sum(x), (select y from u) from t"),
        "[[\"10\", \"5\"]]"
    );
    let refused = run(&r, "insert into t values (0)", vec![]).err().unwrap();
    assert_eq!(refused.code, "SQLITE_READONLY");
    assert!(!dir.join("replica.db.copy").exists());
    assert!(!dir.join("replica.db-wal.copy").exists());
    close(r);
    // Its place is in the new file: started again, it goes on from there.
    ok(&w, "insert into t values (6)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    assert_eq!(rows(&r, "select sum(x) from t"), "[[\"16\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reads_go_on_while_a_replica_takes_copies() {
    // Readers on every side while the replica falls behind again and again:
    // none fails, and each sees whole transactions of one database.
    let dir = folder("copies");
    let listen = format!("127.0.0.1:{}", free_port());
    let path = dir.join("app.db");
    let first = writer_at(&path, &listen, 0);
    ok(&first, "create table t (x)");
    ok(&first, "insert into t values (0), (0)");
    let r = replica(&dir.join("replica.db"), &first);
    caught_up(&r, &first);
    let mut w = Some(first);
    let started = Instant::now();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::SeqCst)
                    && started.elapsed() < Duration::from_secs(90)
                {
                    let n = got(&r, "select count(*) from t");
                    let Value::Int(n) = n.rows[0][0] else {
                        panic!("no count")
                    };
                    assert!(n % 2 == 0, "half a transaction: {n}");
                }
            });
        }
        for round in 1..=4 {
            if let Some(w) = w.take() {
                close(w);
            }
            let elsewhere = format!("127.0.0.1:{}", free_port());
            let hidden = writer_at(&path, &elsewhere, 0);
            ok(&hidden, "insert into t values (1), (1)");
            ok(&hidden, "PRAGMA wal_checkpoint(TRUNCATE)");
            ok(&hidden, "insert into t values (2), (2)");
            close(hidden);
            let back = writer_at(&path, &listen, 0);
            let caught = wait_for(&r, &position(&back), 15000);
            w = Some(back);
            if caught.is_err() || round == 4 {
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            caught.unwrap_or_else(|f| panic!("{}", f.message));
            assert_eq!(
                rows(&r, "select count(*) from t"),
                format!("[[\"{}\"]]", 2 + 4 * round)
            );
        }
    });
    close(r);
    if let Some(w) = w.take() {
        close(w);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_just_woken_is_not_ready_until_it_is_as_far() {
    // A machine woken from a suspend: the old connection says nothing, and
    // by the replica's clock the writer spoke a moment ago.
    let dir = folder("woken");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let relay = Relay::to(address(&w));
    let r =
        replica_of(&dir.join("replica.db"), &relay.at).unwrap_or_else(|f| panic!("{}", f.message));
    caught_up(&r, &w);
    assert_eq!(status(&r, "ready"), "1");
    relay.freeze();
    ok(&w, "insert into t values (1)");
    let start = Instant::now();
    let ready = status(&r, "ready");
    let count = rows(&r, "select count(*) from t");
    assert!(
        ready == "0" || count == "[[\"1\"]]",
        "ready with {count} of 1 row"
    );
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    waits_until("ready again", || status(&r, "ready") == "1");
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"1\"]]");
    // Writes that go on do not make a replica that keeps up unready.
    for i in 0..50 {
        ok(&w, &format!("insert into t values ({i})"));
        assert_eq!(status(&r, "ready"), "1", "after {i}");
    }
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_takes_nothing_from_another_writer() {
    let dir = folder("another");
    let listen = format!("127.0.0.1:{}", free_port());
    let first = writer_at(&dir.join("first.db"), &listen, 64 << 20);
    ok(&first, "create table t (x)");
    ok(&first, "insert into t values ('first')");
    let path = dir.join("replica.db");
    let r = replica(&path, &first);
    caught_up(&r, &first);
    close(first);
    // Another writer, with a file of its own, at the same address.
    let second = writer_at(&dir.join("second.db"), &listen, 64 << 20);
    ok(&second, "create table t (x)");
    ok(&second, "insert into t values ('second')");
    waits_until("the replica stops", || status(&r, "stopped") != "null");
    let why = status(&r, "stopped");
    assert!(why.contains("another writer"), "{why}");
    assert_eq!(rows(&r, "select x from t"), "[[\"\\\"first\\\"\"]]");
    close(r);
    // Started again, it takes a copy of the new writer.
    let r = replica_of(&path, &listen).unwrap_or_else(|f| panic!("{}", f.message));
    caught_up(&r, &second);
    assert_eq!(rows(&r, "select x from t"), "[[\"\\\"second\\\"\"]]");
    close(r);
    close(second);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn frames_cut_short_or_wrong_are_not_applied() {
    let dir = folder("frames");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    let follow = r.shared.follow.clone().unwrap();
    let log: std::sync::Arc<Log> = w.shared.writer.as_ref().unwrap().log.clone();
    // Stop the replica's own thread, and apply by hand.
    follow.stop();
    let before = follow.state().at.unwrap();
    ok(&w, "insert into t values (1)");
    let (generation, offset) = (before.1, before.2);
    let Piece::Frames {
        generation,
        start,
        bytes,
        seed,
    } = log.read(generation, offset).unwrap()
    else {
        panic!("no frames");
    };
    let database = r.shared.opened.database();
    let apply = |bytes: &[u8]| super::apply(&follow, &database, generation, start, seed, bytes);
    // A byte changed in the row: the checksum is wrong.
    let mut wrong = bytes.clone();
    let middle = wrong.len() / 2;
    wrong[middle] ^= 0xff;
    assert!(apply(&wrong).is_err());
    // Cut short.
    assert!(apply(&bytes[..bytes.len() - 3]).is_err());
    assert_eq!(follow.state().at, Some(before));
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"0\"]]");
    // Whole and right, from the same place.
    apply(&bytes).unwrap();
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"1\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The writer of `a_writer_killed_goes_on`, in a process of its own: this
/// test binary run again with `HEX_TURSO_KILLED` set to its file and
/// `HEX_TURSO_LISTEN` to its address. It writes transactions of three rows
/// from where the file is, until killed or told to stop.
#[test]
fn killed_writer_process() {
    let (Ok(path), Ok(listen)) = (
        std::env::var("HEX_TURSO_KILLED"),
        std::env::var("HEX_TURSO_LISTEN"),
    ) else {
        return;
    };
    let path = Path::new(&path);
    let db = writer_at(path, &listen, 64 << 20);
    ok(
        &db,
        "create table if not exists t (id integer primary key, n integer)",
    );
    let next = got(&db, "select coalesce(max(id) + 1, 0) from t");
    let Value::Int(mut id) = next.rows[0][0] else {
        unreachable!()
    };
    println!("writing from {id}");
    let stop = path.with_file_name("stop");
    let started = Instant::now();
    while !stop.exists() && started.elapsed() < Duration::from_secs(30) {
        many(
            &db,
            &format!(
                "BEGIN; insert into t values ({a}, {a}); insert into t values ({b}, {b}); \
                 insert into t values ({c}, {c}); COMMIT",
                a = id,
                b = id + 1,
                c = id + 2
            ),
        );
        id += 3;
        if id % 150 == 0 {
            ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    std::fs::write(
        path.with_file_name("done"),
        format!("{} {id}", position(&db)),
    )
    .unwrap();
    std::thread::sleep(Duration::from_secs(60));
}

#[test]
fn a_writer_killed_goes_on() {
    // The writer is killed (`kill -9`) while it writes, and started
    // again on its file; the replica, in this process, reconnects and ends
    // with every row the writer has, none twice.
    if std::env::var("HEX_TURSO_KILLED").is_ok() {
        return;
    }
    let dir = folder("killed");
    let path = dir.join("app.db");
    let listen = format!("127.0.0.1:{}", free_port());
    let spawn = || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "turso::replica::fails::killed_writer_process",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("HEX_TURSO_KILLED", &path)
            .env("HEX_TURSO_LISTEN", &listen)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let mut child = spawn();
    // The replica starts once the writer listens.
    let start = Instant::now();
    let r = loop {
        match replica_of(&dir.join("replica.db"), &listen) {
            Ok(r) => break r,
            Err(f) if start.elapsed() < Duration::from_secs(20) => {
                let _ = f;
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(f) => panic!("{}", f.message),
        }
    };
    for round in 0..2 {
        std::thread::sleep(Duration::from_millis(600));
        // `kill -9`: no stop, no last frames sent.
        child.kill().unwrap();
        child.wait().unwrap();
        std::thread::sleep(Duration::from_millis(200 * (round + 1)));
        child = spawn();
    }
    std::thread::sleep(Duration::from_millis(600));
    std::fs::write(dir.join("stop"), "").unwrap();
    let done = loop {
        if let Ok(done) = std::fs::read_to_string(dir.join("done")) {
            if !done.is_empty() {
                break done;
            }
        }
        assert!(child.try_wait().unwrap().is_none(), "the writer ended");
        std::thread::sleep(Duration::from_millis(20));
    };
    let (at, count) = done.trim().split_once(' ').unwrap();
    let count: i64 = count.parse().unwrap();
    wait_for(&r, at, 20000).unwrap_or_else(|f| panic!("{}", f.message));
    let _ = child.kill();
    let _ = child.wait();
    let sum = count * (count - 1) / 2;
    assert_eq!(
        rows(&r, "select count(*), sum(id), sum(n) from t"),
        format!("[[\"{count}\", \"{sum}\", \"{sum}\"]]")
    );
    close(r);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_writer_that_stops_sends_what_is_left() {
    // A writer stopped on purpose (`Sql.close`) sends its
    // replicas the rest of its log before it goes.
    let dir = folder("rest");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    for i in 0..300 {
        ok(&w, &format!("insert into t values ({i})"));
    }
    let last = position(&w);
    close(w);
    // The writer is gone; what it had is here.
    wait_for(&r, &last, 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"300\"]]");
    close(r);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A relay between replicas and a writer whose connections can be frozen:
/// nothing more goes either way on them, and none of them ends, as with a
/// machine suspended and woken. New connections go through.
pub(in crate::turso) struct Relay {
    pub(in crate::turso) at: String,
    accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    frozen: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Relay {
    pub(in crate::turso) fn to(writer: String) -> Relay {
        use std::io::{Read, Write};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        let frozen = Arc::new(AtomicUsize::new(0));
        let (count, ice) = (accepted.clone(), frozen.clone());
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                let Ok(server) = std::net::TcpStream::connect(&writer) else {
                    continue;
                };
                for (mut from, mut to) in [
                    (client.try_clone().unwrap(), server.try_clone().unwrap()),
                    (server, client),
                ] {
                    let ice = ice.clone();
                    std::thread::spawn(move || {
                        let mut buffer = [0u8; 65536];
                        loop {
                            // Connection n is frozen once n <= frozen.
                            while n <= ice.load(Ordering::SeqCst) {
                                std::thread::sleep(Duration::from_millis(20));
                            }
                            match from.read(&mut buffer) {
                                Ok(0) | Err(_) => break,
                                Ok(k) => {
                                    if n <= ice.load(Ordering::SeqCst) {
                                        continue; // read while frozen: lost
                                    }
                                    if to.write_all(&buffer[..k]).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        let _ = to.shutdown(std::net::Shutdown::Write);
                    });
                }
            }
        });
        Relay {
            at,
            accepted,
            frozen,
        }
    }

    /// Freezes the connections made so far.
    pub(in crate::turso) fn freeze(&self) {
        use std::sync::atomic::Ordering;
        self.frozen
            .store(self.accepted.load(Ordering::SeqCst), Ordering::SeqCst);
    }

    pub(in crate::turso) fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[test]
fn a_replica_with_a_stalled_connection_gets_a_new_one() {
    let dir = folder("stalled");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let relay = Relay::to(address(&w));
    let r =
        replica_of(&dir.join("replica.db"), &relay.at).unwrap_or_else(|f| panic!("{}", f.message));
    caught_up(&r, &w);
    // Woken from a suspend: the connection is there and says nothing.
    // `waitFor` does not wait for it to time out.
    relay.freeze();
    ok(&w, "insert into t values (1)");
    let start = Instant::now();
    wait_for(&r, &position(&w), 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"1\"]]");
    assert_eq!(relay.accepted(), 2);
    // With no one waiting, the replica gives the connection up itself.
    relay.freeze();
    let start = Instant::now();
    waits_until("a new connection", || relay.accepted() == 3);
    assert!(
        start.elapsed() < Duration::from_secs(6),
        "{:?}",
        start.elapsed()
    );
    ok(&w, "insert into t values (2)");
    wait_for(&r, &position(&w), 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"2\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_with_no_copy_waits_for_its_writer_to_start() {
    let dir = folder("late");
    let listen = format!("127.0.0.1:{}", free_port());
    let path = dir.join("app.db");
    let (at, file) = (listen.clone(), path.clone());
    // The writer starts (or wakes) a little after the replica.
    let later = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        let w = writer_at(&file, &at, 64 << 20);
        ok(&w, "create table t (x)");
        ok(&w, "insert into t values ('early')");
        w
    });
    let r =
        replica_of(&dir.join("replica.db"), &listen).unwrap_or_else(|f| panic!("{}", f.message));
    let w = later.join().unwrap();
    caught_up(&r, &w);
    assert_eq!(rows(&r, "select x from t"), "[[\"\\\"early\\\"\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_is_ready_once_it_is_as_far_as_its_writer() {
    let dir = folder("ready");
    let listen = format!("127.0.0.1:{}", free_port());
    let path = dir.join("app.db");
    let w = writer_at(&path, &listen, 64 << 20);
    ok(&w, "create table t (x)");
    assert_eq!(status(&w, "ready"), "1");
    let r = replica(&dir.join("replica.db"), &w);
    assert_eq!(status(&r, "ready"), "1");
    close(r);
    // Behind by many transactions: `connect` returns once it has them all,
    // with no `waitFor`.
    // Some 3 MB: several messages of frames, not one.
    for i in 0..300 {
        ok(
            &w,
            &format!("insert into t values ({i} || zeroblob(10000))"),
        );
    }
    let r = replica(&dir.join("replica.db"), &w);
    assert_eq!(status(&r, "ready"), "1");
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"300\"]]");
    // The writer gone: not ready, and reads go on.
    close(w);
    waits_until("not ready", || status(&r, "ready") == "0");
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"300\"]]");
    close(r);
    // Opened while the writer is away: `connect` waits for it a while, then
    // serves what it has, not ready.
    let start = Instant::now();
    let r =
        replica_of(&dir.join("replica.db"), &listen).unwrap_or_else(|f| panic!("{}", f.message));
    assert!(
        start.elapsed() >= crate::turso::replica::FIRST_REACH,
        "{:?}",
        start.elapsed()
    );
    assert_eq!(status(&r, "ready"), "0");
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"300\"]]");
    // The writer back: ready again.
    let w = writer_at(&path, &listen, 64 << 20);
    ok(&w, "insert into t values (300)");
    waits_until("ready again", || status(&r, "ready") == "1");
    wait_for(&r, &position(&w), 5000).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"301\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}
