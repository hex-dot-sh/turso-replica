//! Tests of the replica: a writer and its replicas in one process,
//! each database through the functions `Turso.connect` calls.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::turso::{
    turso_begin, turso_close, turso_execute, turso_execute_multiple, turso_finish,
    turso_open_replica, turso_open_writer, turso_tx_execute, turso_wait_migrations, Database,
};
use crate::values::{Failure, Value};

pub(super) fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hex-replica-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(super) fn writer(path: &Path) -> Database {
    turso_open_writer(
        format!("file:{}", path.display()),
        "127.0.0.1:0".into(),
        "secret".into(),
        64 << 20,
    )
    .unwrap_or_else(|f| panic!("{}", f.message))
}

pub(super) fn address(db: &Database) -> String {
    let writer = db.shared.writer.as_ref().unwrap();
    writer.hub.as_ref().unwrap().at().to_string()
}

pub(super) fn replica_of(path: &Path, writer: &str) -> Result<Database, Failure> {
    turso_open_replica(
        format!("file:{}", path.display()),
        writer.into(),
        "secret".into(),
        0,
        String::new(),
        String::new(),
    )
}

pub(super) fn replica(path: &Path, writer: &Database) -> Database {
    replica_of(path, &address(writer)).unwrap_or_else(|f| panic!("{}", f.message))
}

pub(super) fn many(db: &Database, sql: &str) {
    turso_execute_multiple(db, sql.into()).unwrap_or_else(|f| panic!("{sql}: {}", f.message));
}

pub(super) fn ok(db: &Database, sql: &str) {
    turso_execute(db, sql.into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{sql}: {}", f.message));
}

pub(super) fn rows(db: &Database, sql: &str) -> String {
    let answer = turso_execute(db, sql.into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{sql}: {}", f.message));
    format!(
        "{:?}",
        answer
            .rows
            .iter()
            .map(|r| r.iter().map(show).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    )
}

pub(super) fn show(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Int(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Text(t) => format!("{t:?}"),
        Value::Blob(b) => format!("{:?}", b.as_slice()),
    }
}

/// Waits until the replica has applied all the writer has synced.
pub(super) fn caught_up(replica: &Database, writer: &Database) {
    let follow = replica.shared.follow.as_ref().unwrap();
    let log = writer.shared.writer.as_ref().unwrap().log.clone();
    let start = Instant::now();
    loop {
        let (g, o) = log.position();
        let at = follow.state().at;
        if let Some((_, gen, off)) = at {
            let header = super::HEADER;
            if (gen, off.max(header)) >= (g, o.max(header)) {
                return;
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "behind at {at:?}, writer at {:?}",
            (g, o)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(super) fn close(db: Database) {
    turso_close(&db);
    drop(db);
}

const TABLES: &str = "select name, sql from sqlite_schema where name not like 'sqlite_%' \
                      and name not like '__turso%' and name != 'hex_replication' order by name";

#[test]
fn rows_written_on_the_writer_are_read_on_the_replica() {
    let dir = folder("rows");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (id integer primary key, body text)");
    ok(&w, "insert into t values (1, 'one')");
    // A replica with no file starts from a copy, inside `connect`.
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    assert_eq!(rows(&r, "select * from t"), rows(&w, "select * from t"));
    // Then it follows: rows, a transaction of several, DDL.
    ok(&w, "insert into t values (2, 'two')");
    many(
        &w,
        "BEGIN; insert into t values (3, 'three'); update t set body = 'uno' where id = 1; COMMIT",
    );
    ok(&w, "create index t_body on t (body)");
    ok(&w, "alter table t add column n integer");
    ok(&w, "create table u (k text primary key, v blob)");
    ok(&w, "insert into u values ('a', x'00ff')");
    ok(&w, "delete from t where id = 2");
    caught_up(&r, &w);
    for sql in ["select * from t order by id", "select * from u", TABLES] {
        assert_eq!(rows(&r, sql), rows(&w, sql), "{sql}");
    }
    // Through a checkpoint of the writer's.
    ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&w, "insert into t values (4, 'four', 4)");
    caught_up(&r, &w);
    assert_eq!(
        rows(&r, "select * from t order by id"),
        rows(&w, "select * from t order by id")
    );
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_write_on_a_replica_is_refused() {
    let dir = folder("refused");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    let at = address(&w);
    fn refused<T>(result: Result<T, Failure>, at: &str) {
        let f = result.err().expect("refused");
        assert_eq!(f.code, "SQLITE_READONLY", "{}", f.message);
        assert!(f.message.contains(at), "{}", f.message);
    }
    refused(
        turso_execute(
            &r,
            "insert into t values (1)".into(),
            vec![],
            vec![],
            vec![],
        ),
        &at,
    );
    refused(turso_execute_multiple(&r, "create table v (y)".into()), &at);
    // A transaction reads, and is refused a write.
    let tx = turso_begin(&r).unwrap_or_else(|f| panic!("{}", f.message));
    turso_tx_execute(&tx, "select count(*) from t".into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{}", f.message));
    refused(
        turso_tx_execute(
            &tx,
            "insert into t values (1)".into(),
            vec![],
            vec![],
            vec![],
        ),
        &at,
    );
    let _ = turso_finish(&tx, 0);
    // Nothing of it reached the file; the writer's rows still do.
    ok(&w, "insert into t values (2)");
    caught_up(&r, &w);
    assert_eq!(rows(&r, "select x from t"), "[[\"2\"]]");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_goes_on_from_its_place() {
    let dir = folder("place");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (x)");
    for i in 0..10 {
        ok(&w, &format!("insert into t values ({i})"));
    }
    let path = dir.join("replica.db");
    let r = replica(&path, &w);
    caught_up(&r, &w);
    let place = r.shared.follow.as_ref().unwrap().state().at.unwrap();
    close(r);
    // Written while the replica is stopped, and across a checkpoint.
    ok(&w, "insert into t values (10)");
    ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&w, "insert into t values (11)");
    let r = replica(&path, &w);
    // It read its place from its file, and was sent frames, not a copy:
    // the generation it was in is kept by the writer.
    caught_up(&r, &w);
    assert_eq!(
        rows(&r, "select count(*), sum(x) from t"),
        "[[\"12\", \"66\"]]"
    );
    assert!(r.shared.follow.as_ref().unwrap().state().at.unwrap().1 > place.1);
    close(r);
    // A writer that is away: the replica opens from what it has, answers
    // reads, and follows once the writer is back.
    let at = address(&w);
    close(w);
    std::thread::sleep(Duration::from_millis(50));
    let r = replica_of(&path, &at).unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(rows(&r, "select count(*) from t"), "[[\"12\"]]");
    close(r);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_new_replica_of_a_full_writer_takes_a_copy() {
    let dir = folder("copy");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (id integer primary key, body text)");
    let body = "x".repeat(500);
    for chunk in 0..40 {
        let mut sql = String::from("BEGIN;");
        for i in 0..100 {
            sql += &format!("insert into t values ({}, '{body}');", chunk * 100 + i);
        }
        sql += "COMMIT";
        many(&w, &sql);
    }
    ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&w, "insert into t values (-1, 'after')");
    let r = replica(&dir.join("replica.db"), &w);
    caught_up(&r, &w);
    let sql = "select count(*), sum(id), sum(length(body)) from t";
    assert_eq!(rows(&r, sql), rows(&w, sql));
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reads_go_on_while_the_replica_applies() {
    let dir = folder("reads");
    let w = Arc::new(writer(&dir.join("app.db")));
    ok(&w, "create table t (id integer primary key, n integer)");
    let r = Arc::new(replica(&dir.join("replica.db"), &w));
    caught_up(&r, &w);
    let writing = {
        let w = w.clone();
        std::thread::spawn(move || {
            for i in 0..2000 {
                ok(&w, &format!("insert into t values ({i}, {i})"));
            }
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let r = r.clone();
            std::thread::spawn(move || {
                let mut last = 0;
                for _ in 0..300 {
                    let answer =
                        turso_execute(&r, "select count(*) from t".into(), vec![], vec![], vec![])
                            .unwrap_or_else(|f| panic!("a read failed: {}", f.message));
                    let Value::Int(n) = answer.rows[0][0] else {
                        panic!()
                    };
                    // Whole transactions, in order: the count never goes back.
                    assert!(n >= last, "{n} after {last}");
                    last = n;
                }
            })
        })
        .collect();
    writing.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    caught_up(&r, &w);
    assert_eq!(
        rows(&r, "select count(*), sum(n) from t"),
        rows(&w, "select count(*), sum(n) from t")
    );
    turso_close(&r);
    turso_close(&w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn migrations_reach_a_replica_through_the_log() {
    let dir = folder("migrations");
    let w = writer(&dir.join("app.db"));
    let r = replica(&dir.join("replica.db"), &w);
    let names = || vec!["0001_init".to_string(), "0002_more".to_string()];
    // The writer migrates while the replica waits.
    let waiting = {
        let r = Arc::new(r);
        let waiter = r.clone();
        let handle =
            std::thread::spawn(move || turso_wait_migrations(&waiter, "app/main".into(), names()));
        std::thread::sleep(Duration::from_millis(100));
        ok(&w, "create table if not exists \"hex_migrations\" (\"schema\" text not null, \"name\" text not null, \"applied_at\" text, primary key (\"schema\", \"name\"))");
        many(&w, "BEGIN; create table a (x); insert into hex_migrations (schema, name) values ('app/main', '0001_init'); COMMIT");
        many(&w, "BEGIN; alter table a add column y; insert into hex_migrations (schema, name) values ('app/main', '0002_more'); COMMIT");
        let waited = handle.join().unwrap();
        assert!(waited.is_ok(), "{:?}", waited.err().map(|f| f.message));
        r
    };
    assert_eq!(rows(&waiting, TABLES), rows(&w, TABLES));
    // One that never comes: an error naming the writer, after 5 s.
    let start = Instant::now();
    let missing = turso_wait_migrations(&waiting, "app/main".into(), vec!["0003_never".into()])
        .err()
        .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(5));
    assert_eq!(missing.code, "HEX_MIGRATION");
    assert!(
        missing.message.contains("`0003_never`"),
        "{}",
        missing.message
    );
    assert!(
        missing.message.contains(&address(&w)),
        "{}",
        missing.message
    );
    turso_close(&waiting);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_needs_its_writer_and_the_token() {
    let dir = folder("needs");
    let w = writer(&dir.join("app.db"));
    let wrong = turso_open_replica(
        format!("file:{}", dir.join("a.db").display()),
        address(&w),
        "guess".into(),
        0,
        String::new(),
        String::new(),
    );
    let f = wrong.err().unwrap();
    assert!(f.message.contains("token"), "{}", f.message);
    let at = address(&w);
    close(w);
    std::thread::sleep(Duration::from_millis(50));
    // No file, and no writer to copy from.
    let f = replica_of(&dir.join("b.db"), &at).err().unwrap();
    assert!(
        f.message.contains("no copy of the database yet"),
        "{}",
        f.message
    );
    let f = turso_open_replica(
        "sqlite::memory:".into(),
        at,
        "secret".into(),
        0,
        String::new(),
        String::new(),
    )
    .err()
    .unwrap();
    assert!(f.message.contains("cannot be replicated"), "{}", f.message);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_replica_follows_over_tls() {
    let dir = folder("tls");
    let key = include_str!("../../../tests/tls/server-key.pem");
    let cert = include_str!("../../../tests/tls/server.pem");
    let ca = include_str!("../../../tests/tls/ca.pem");
    let w = crate::turso::turso_open_writer_tls(
        format!("file:{}", dir.join("app.db").display()),
        "127.0.0.1:0".into(),
        "secret".into(),
        0,
        cert.into(),
        key.into(),
    )
    .unwrap_or_else(|f| panic!("{}", f.message));
    ok(&w, "create table t (x)");
    ok(&w, "insert into t values ('over tls')");
    let open = |name: &str, ca: &str, servername: &str| {
        turso_open_replica(
            format!("file:{}", dir.join(name).display()),
            address(&w),
            "secret".into(),
            1,
            ca.into(),
            servername.into(),
        )
    };
    let r = open("a.db", ca, "localhost").unwrap_or_else(|f| panic!("{}", f.message));
    caught_up(&r, &w);
    assert_eq!(rows(&r, "select x from t"), "[[\"\\\"over tls\\\"\"]]");
    close(r);
    // A name the certificate is not for, or authorities that did not sign
    // it: the replica, with no copy yet, cannot start.
    for (name, ca, servername) in [("b.db", ca, "db.example"), ("c.db", "", "localhost")] {
        let f = open(name, ca, servername).err().unwrap();
        assert!(
            f.message.contains("cannot reach its writer"),
            "{}",
            f.message
        );
    }
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn files_of_any_name_are_replicated() {
    // Turso names its log after the file without its extension: the log of
    // `data.sqlite` is `data.db-log`.
    for (from, to) in [
        ("data.sqlite", "copy.sqlite3"),
        ("plain", "other"),
        ("a.b.c", "d.e.f"),
    ] {
        let dir = folder(&format!("named-{from}"));
        let path = dir.join(from);
        let w = writer(&path);
        ok(&w, "create table t (x)");
        ok(&w, "insert into t values (1)");
        let r = replica(&dir.join(to), &w);
        ok(&w, "insert into t values (2)");
        ok(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
        ok(&w, "insert into t values (3)");
        let read = || rows(&r, "select sum(x) from t");
        let start = Instant::now();
        while read() != "[[\"6\"]]" {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{from}: the replica reads {}",
                read()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        close(r);
        close(w);
        // Started again, the writer goes on with its own log.
        let w = writer(&path);
        ok(&w, "insert into t values (4)");
        let r = replica(&dir.join(to), &w);
        caught_up(&r, &w);
        assert_eq!(rows(&r, "select sum(x) from t"), "[[\"10\"]]", "{from}");
        close(r);
        close(w);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Memory of a replica that applies one commit after another: it does so
/// for months. A minute or less:
/// `cargo test --release -- --ignored --nocapture memory_stays_while`.
#[test]
#[ignore = "measures"]
fn memory_stays_while_a_replica_applies() {
    let dir = folder("months");
    let w = writer(&dir.join("app.db"));
    ok(&w, "create table t (id integer primary key, x)");
    ok(&w, "insert into t values (1, 0)");
    let r = replica(&dir.join("replica.db"), &w);
    let memory = || -> i64 {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
    };
    let number = std::env::var("COMMITS").map_or(20_000, |n| n.parse().unwrap());
    let mut at = Vec::new();
    for round in 0..6 {
        let start = Instant::now();
        for n in 0..number {
            ok(&w, &format!("update t set x = {n} where id = 1"));
            // Applied by itself, not with the next.
            let log = &w.shared.writer.as_ref().unwrap().log;
            let follow = r.shared.follow.as_ref().unwrap();
            let (generation, offset) = log.position();
            let end = (generation, crate::turso::replication::settled(offset));
            let since = Instant::now();
            while follow.position().map(|(_, g, o)| (g, o)) < Some(end) {
                assert!(since.elapsed() < Duration::from_secs(20), "behind {end:?}");
                std::thread::sleep(Duration::from_micros(100));
            }
        }
        at.push(memory());
        println!("round {round}: {} kB, {:?}", at[round], start.elapsed());
    }
    // Some megabytes come and go, the writer's among them. A connection for
    // each message, as there was once, left 50 MB in these 60,000 commits.
    assert!(at[5] - at[2] < 15_000, "{at:?} kB");
    close(r);
    close(w);
    let _ = std::fs::remove_dir_all(&dir);
}
