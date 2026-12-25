//! Tests of a folder that is a replica of another: a writer's folder and
//! its replicas', through the functions `Turso.Databases` calls.

use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;

use super::super::databases::*;
use super::super::replica::fails::{free_port, position, status, wait_for, waits_until, Relay};
use super::super::{turso_execute, turso_execute_multiple, turso_open_writer, Database};
use super::*;
use crate::values::{Failure, Value};

const KEY: &str = include_str!("../../../tests/tls/server-key.pem");
const CERT: &str = include_str!("../../../tests/tls/server.pem");
const CA: &str = include_str!("../../../tests/tls/ca.pem");

/// A folder for the writer's (`w`) and the replica's (`r`).
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hex-feed-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn got<T>(r: Result<T, Failure>) -> T {
    r.unwrap_or_else(|f| panic!("{}", f.message))
}

fn why<T>(r: Result<T, Failure>) -> String {
    r.err().map_or("no error".into(), |f| f.message)
}

fn text(path: PathBuf) -> String {
    path.display().to_string()
}

fn writer_with(dir: &Path, listen: &str, keep: i64, tls: i64) -> Databases {
    let start = Instant::now();
    loop {
        let opened = databases_open_writer(
            text(dir.join("w")),
            100,
            60_000,
            listen.into(),
            "secret".into(),
            keep,
            tls,
            CERT.into(),
            KEY.into(),
        );
        match opened {
            Ok(all) => return all,
            // The port is still the last one's.
            Err(_) if start.elapsed() < Duration::from_secs(10) => {
                std::thread::sleep(Duration::from_millis(20))
            }
            Err(f) => panic!("{}", f.message),
        }
    }
}

fn writer(dir: &Path) -> Databases {
    writer_with(dir, "127.0.0.1:0", 64 << 20, 0)
}

fn at(all: &Databases) -> String {
    all.group().hub.get().unwrap().0.at().to_string()
}

fn replica_with(
    dir: &Path,
    writer: &str,
    token: &str,
    most: i64,
    idle_ms: i64,
    tls: i64,
) -> Result<Databases, Failure> {
    databases_open_replica(
        text(dir.join("r")),
        most,
        idle_ms,
        writer.into(),
        token.into(),
        tls,
        CA.into(),
        "localhost".into(),
    )
}

fn replica(dir: &Path, writer: &str) -> Databases {
    got(replica_with(dir, writer, "secret", 100, 60_000, 0))
}

fn try_lend(all: &Databases, name: &str, create: bool) -> Result<Database, Failure> {
    let start = Instant::now();
    loop {
        if let Some(db) = databases_lend(all, name.into(), create as i64)? {
            databases_prepared(&db);
            return Ok(db);
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{name}: waited");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn lend(all: &Databases, name: &str) -> Database {
    got(try_lend(all, name, false))
}

fn ok(db: &Database, sql: &str) {
    got(turso_execute_multiple(db, sql.into()));
}

fn make(all: &Databases, name: &str) {
    ok(&got(try_lend(all, name, true)), "create table t (x)");
    add(all, name, name);
}

fn add(all: &Databases, name: &str, row: &str) {
    ok(&lend(all, name), &format!("insert into t values ('{row}')"));
}

fn rows(db: &Database) -> Vec<String> {
    let sql = "select x from t".into();
    let answer = got(turso_execute(db, sql, vec![], vec![], vec![]));
    (answer.rows.into_iter())
        .map(|row| match &row[0] {
            Value::Text(t) => t.clone(),
            _ => "not a text".into(),
        })
        .collect()
}

/// The rows of `name` on the replica once it has all the writer has now.
fn seen(w: &Databases, r: &Databases, name: &str) -> Vec<String> {
    let at = position(&lend(w, name));
    let db = lend(r, name);
    got(wait_for(&db, &at, 10_000));
    rows(&db)
}

fn remove(all: &Databases, name: &str) {
    let start = Instant::now();
    while got(databases_remove(all, name.into(), 0)) == 0 {
        assert!(start.elapsed() < Duration::from_secs(10), "{name} stays");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn names(all: &Databases) -> Vec<String> {
    databases_names(all, "".into(), 1000)
}

fn followed(w: &Databases, name: &str) -> usize {
    w.group().hub.get().unwrap().0.replicas(name).len()
}

fn done(all: impl IntoIterator<Item = Databases>, dir: &Path) {
    for all in all {
        databases_close(&all);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_follows_the_databases_it_uses() {
    let dir = folder("uses");
    let w = writer(&dir);
    let all: Vec<String> = (0..20).map(|i| format!("t{i}")).collect();
    all.iter().for_each(|name| make(&w, name));
    let r = replica(&dir, &at(&w));
    assert_eq!(names(&r), [""; 0]);
    for name in &all[..6] {
        // As far as the writer from its first use on.
        let db = lend(&r, name);
        assert_eq!(rows(&db), [name.as_str()]);
        assert_eq!(status(&db, "ready"), "1");
        assert_eq!(position(&db), position(&lend(&w, name)));
    }
    assert_eq!(names(&r), all[..6]);
    // Written to all at once: each has its own, in order.
    std::thread::scope(|s| {
        for name in &all {
            let w = &w;
            s.spawn(move || (0..10).for_each(|n| add(w, name, &format!("{name} {n}"))));
        }
    });
    for name in &all[..6] {
        let mut want = vec![name.clone()];
        want.extend((0..10).map(|n| format!("{name} {n}")));
        assert_eq!(seen(&w, &r, name), want);
    }
    // Asked of the writer, and not made here by asking.
    assert_eq!(databases_has(&r, "t0".into()), 1);
    assert_eq!(databases_has(&r, "t19".into()), 1);
    assert_eq!(databases_has(&r, "nobody".into()), 0);
    assert_eq!(databases_has(&r, "../t0".into()), 0);
    let none = why(try_lend(&r, "nobody", false));
    assert!(
        none.contains("no database \"nobody\" on the writer"),
        "{none}"
    );
    assert_eq!(names(&r).len(), 6);
    assert_eq!(databases_count(&r).opened, 6);
    assert_eq!(databases_count(&r).connected, 1);
    // One made after the replica connected.
    make(&w, "new");
    assert_eq!(rows(&lend(&r, "new")), ["new"]);
    // All of it is the writer's to change.
    let refused = turso_execute_multiple(&lend(&r, "t0"), "insert into t values (1)".into());
    assert!(why(refused).contains("writes go to its writer"));
    assert!(why(try_lend(&r, "mine", true)).contains("made on their writer"));
    assert!(why(databases_remove(&r, "t0".into(), 0)).contains("removed on their writer"));
    done([r, w], &dir);
}

#[test]
fn a_still_database_is_followed_no_more_and_goes_on_from_where_it_was() {
    let dir = folder("still");
    let w = writer(&dir);
    make(&w, "a");
    let r = got(replica_with(&dir, &at(&w), "secret", 100, 50, 0));
    assert_eq!(rows(&lend(&r, "a")), ["a"]);
    waits_until("it is closed", || databases_count(&r).opened == 0);
    waits_until("it is followed no more", || followed(&w, "a") == 0);
    assert_eq!(names(&r), ["a"]);
    let file = r.group().path("a");
    let before = fs::metadata(&file).unwrap().ino();
    add(&w, "a", "meanwhile");
    // As far as the writer though no one asked to wait, and with no copy.
    assert_eq!(rows(&lend(&r, "a")), ["a", "meanwhile"]);
    assert_eq!(fs::metadata(&file).unwrap().ino(), before);
    // In use, it stays.
    let db = lend(&r, "a");
    std::thread::sleep(Duration::from_millis(200));
    add(&w, "a", "more");
    got(wait_for(&db, &position(&lend(&w, "a")), 5000));
    assert_eq!(rows(&db).len(), 3);
    drop(db);
    done([r, w], &dir);
}

#[test]
fn a_replica_behind_what_the_writer_keeps_takes_a_copy() {
    let dir = folder("behind");
    let w = writer_with(&dir, "127.0.0.1:0", 0, 0);
    make(&w, "a");
    let r = got(replica_with(&dir, &at(&w), "secret", 100, 50, 0));
    lend(&r, "a");
    waits_until("it is followed no more", || followed(&w, "a") == 0);
    let file = r.group().path("a");
    let before = fs::metadata(&file).unwrap().ino();
    for n in 0..3 {
        add(&w, "a", &n.to_string());
        ok(&lend(&w, "a"), "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    assert_eq!(rows(&lend(&r, "a")), ["a", "0", "1", "2"]);
    assert_ne!(fs::metadata(&file).unwrap().ino(), before);
    done([r, w], &dir);
}

#[test]
fn a_removed_database_goes_from_the_replica_and_no_other_does() {
    let dir = folder("gone");
    let listen = format!("127.0.0.1:{}", free_port());
    let w = writer_with(&dir, &listen, 64 << 20, 0);
    for name in ["used", "still", "away", "again", "stays"] {
        make(&w, name);
    }
    let r = got(replica_with(&dir, &listen, "secret", 100, 50, 0));
    for name in names(&w) {
        assert_eq!(rows(&lend(&r, &name)), [name]);
    }
    waits_until("all are closed", || databases_count(&r).opened == 0);
    // In use here: it goes when it is given back, and nobody new gets it.
    let used = lend(&r, "used");
    remove(&w, "used");
    waits_until("it is leaving", || databases_has(&r, "used".into()) == 0);
    assert!(why(try_lend(&r, "used", false)).contains("being removed"));
    assert_eq!(rows(&used), ["used"]);
    drop(used);
    // Not followed at the time.
    remove(&w, "still");
    waits_until("both are gone", || names(&r) == ["again", "away", "stays"]);
    assert!(!r.group().path("still").exists());
    // While the replica is away, and one of them made again.
    databases_close(&r);
    remove(&w, "away");
    remove(&w, "again");
    make(&w, "again");
    add(&w, "again", "new");
    let mut r = got(replica_with(&dir, &listen, "secret", 100, 60_000, 0));
    waits_until("they are gone", || !names(&r).contains(&"away".into()));
    assert_eq!(rows(&lend(&r, "again")), ["again", "new"]);
    assert_eq!(names(&r), ["again", "stays"]);
    // Removed and made again while it is followed.
    let held = lend(&r, "again");
    remove(&w, "again");
    make(&w, "again");
    drop(held);
    waits_until("the new one", || {
        try_lend(&r, "again", false).is_ok_and(|db| rows(&db) == ["again"])
    });
    // The same while the replica is away, and asked for at once when it is
    // back: the old one is never in the way.
    for n in 0..8 {
        databases_close(&r);
        remove(&w, "again");
        make(&w, "again");
        add(&w, "again", &n.to_string());
        r = got(replica_with(&dir, &listen, "secret", 100, 60_000, 0));
        assert_eq!(rows(&lend(&r, "again")), ["again", &n.to_string()]);
    }
    // A writer that starts with an empty disk removed nothing.
    databases_close(&w);
    fs::remove_dir_all(dir.join("w")).unwrap();
    let w = writer_with(&dir, &listen, 64 << 20, 0);
    waits_until("it is connected", || databases_count(&r).connected == 1);
    let db = lend(&r, "stays");
    assert_eq!(rows(&db), ["stays"]);
    waits_until("it is told", || {
        status(&db, "stopped").contains("has no database")
    });
    assert_eq!(status(&db, "ready"), "0");
    assert_eq!(names(&r), ["again", "stays"]);
    drop(db);
    done([r, w], &dir);
}

#[test]
fn a_replica_answers_while_its_writer_is_away() {
    let dir = folder("away");
    let listen = format!("127.0.0.1:{}", free_port());
    let w = writer_with(&dir, &listen, 64 << 20, 0);
    make(&w, "a");
    make(&w, "b");
    let r = replica(&dir, &listen);
    let a = lend(&r, "a");
    assert_eq!(rows(&a), ["a"]);
    // A writer that stops sends what is left first.
    let last = {
        for n in 0..50 {
            add(&w, "a", &n.to_string());
        }
        position(&lend(&w, "a"))
    };
    databases_close(&w);
    got(wait_for(&a, &last, 5000));
    assert_eq!(rows(&a).len(), 51);
    waits_until("not ready", || status(&a, "ready") == "0");
    assert_eq!(databases_count(&r).connected, 0);
    drop(a);
    databases_close(&r);
    // What a program that ended during a copy leaves.
    let half = r.group().path("b").with_extension("db.copy");
    fs::create_dir_all(half.parent().unwrap()).unwrap();
    fs::write(&half, "half").unwrap();
    // Started without it: `connect` waits a while, and then `use` does not.
    let r = replica(&dir, &listen);
    assert!(!half.exists());
    let start = Instant::now();
    let a = lend(&r, "a");
    assert_eq!(rows(&a).len(), 51);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    let none = why(try_lend(&r, "b", false));
    assert!(none.contains("\"b\" is not on this replica yet"), "{none}");
    assert_eq!(databases_has(&r, "b".into()), 0);
    // It comes back: all go on, over the new connection.
    let w = writer_with(&dir, &listen, 64 << 20, 0);
    add(&w, "a", "back");
    waits_until("ready again", || status(&a, "ready") == "1");
    assert_eq!(seen(&w, &r, "a").len(), 52);
    assert_eq!(rows(&lend(&r, "b")), ["b"]);
    drop(a);
    done([r, w], &dir);
}

#[test]
fn a_dead_connection_is_made_anew_when_someone_asks() {
    let dir = folder("frozen");
    let w = writer(&dir);
    make(&w, "a");
    let relay = Relay::to(at(&w));
    let r = replica(&dir, &relay.at);
    let db = lend(&r, "a");
    assert_eq!(status(&db, "ready"), "1");
    // As a machine woken from a suspend: the connection is there, and
    // nothing comes. The replica does not say it is ready.
    relay.freeze();
    add(&w, "a", "meanwhile");
    let start = Instant::now();
    assert_eq!(status(&db, "ready"), "0");
    waits_until("ready again", || status(&db, "ready") == "1");
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(rows(&db), ["a", "meanwhile"]);
    assert_eq!(relay.accepted(), 2);
    drop(db);
    done([r, w], &dir);
}

#[test]
fn a_folder_is_followed_over_tls() {
    let dir = folder("tls");
    let w = writer_with(&dir, "127.0.0.1:0", 64 << 20, 1);
    let all: Vec<String> = (0..8).map(|i| format!("t{i}")).collect();
    all.iter().for_each(|name| make(&w, name));
    let large = "x".repeat(3 << 20);
    add(&w, "t0", &large);
    let r = got(replica_with(&dir, &at(&w), "secret", 100, 60_000, 1));
    std::thread::scope(|s| {
        for name in &all {
            let (w, r) = (&w, &r);
            s.spawn(move || {
                for n in 0..20 {
                    add(w, name, &format!("{name} {n}"));
                    let has = seen(w, r, name);
                    assert_eq!(has.last().unwrap(), &format!("{name} {n}"));
                }
            });
        }
    });
    assert_eq!(rows(&lend(&r, "t0"))[1].len(), large.len());
    // One without TLS cannot, and says so at once.
    let plain = databases_open_replica(
        text(dir.join("p")),
        10,
        1000,
        at(&w),
        "secret".into(),
        0,
        "".into(),
        "".into(),
    );
    assert!(why(plain).contains("cannot follow the writer"));
    done([r, w], &dir);
}

#[test]
fn a_replica_says_why_it_cannot_follow() {
    let dir = folder("why");
    let w = writer(&dir);
    make(&w, "a");
    let refused = why(replica_with(&dir, &at(&w), "wrong", 10, 1000, 0));
    assert!(refused.contains("token is not the writer's"), "{refused}");
    // Let go of again.
    let r = replica(&dir, &at(&w));
    lend(&r, "a");
    databases_close(&r);
    // Nobody there, and nothing here.
    let nobody = format!("127.0.0.1:{}", free_port());
    let empty = databases_open_replica(
        text(dir.join("e")),
        10,
        1000,
        nobody.clone(),
        "secret".into(),
        0,
        "".into(),
        "".into(),
    );
    assert!(why(empty).contains("there is no database here yet"));
    // A writer of one database.
    let one = got(turso_open_writer(
        format!("file:{}", text(dir.join("one.db"))),
        "127.0.0.1:0".into(),
        "secret".into(),
        0,
    ));
    let address = one.shared.writer.as_ref().unwrap().hub.as_ref().unwrap();
    let single = why(replica_with(
        &dir,
        &address.at().to_string(),
        "secret",
        10,
        1000,
        0,
    ));
    assert!(single.contains("it serves one database"), "{single}");
    super::super::turso_close(&one);
    // A folder with databases of its own, which a replica would replace:
    // the writer's, and one that was a replica's and is written to since.
    databases_close(&w);
    let own = |folder: &str| {
        why(databases_open_replica(
            text(dir.join(folder)),
            10,
            1000,
            nobody.clone(),
            "secret".into(),
            0,
            "".into(),
            "".into(),
        ))
    };
    assert!(own("w").contains("has databases of its own"));
    databases_close(&got(databases_open(text(dir.join("r")), 10, 1000)));
    assert!(own("r").contains("has databases of its own"));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn few_open_at_once_serve_many_that_are_written() {
    let dir = folder("few");
    let w = writer(&dir);
    let all: Vec<String> = (0..24).map(|i| format!("t{i}")).collect();
    all.iter().for_each(|name| make(&w, name));
    let r = got(replica_with(&dir, &at(&w), "secret", 5, 60_000, 0));
    std::thread::scope(|s| {
        let (w, r, all) = (&w, &r, &all);
        let writers: Vec<_> = (0..2)
            .map(|task| {
                s.spawn(move || {
                    for n in 0..240 {
                        add(w, &all[(task * 12 + n) % 24], &all[(task * 12 + n) % 24]);
                    }
                })
            })
            .collect();
        for task in 0..8 {
            s.spawn(move || {
                let mut had = [0; 24];
                for n in 0..40 {
                    let i = (task * 5 + n * 7) % 24;
                    let has = rows(&lend(r, &all[i]));
                    // No rows of another's, and never fewer than before.
                    assert!(has.iter().all(|row| *row == all[i]));
                    assert!(has.len() >= had[i], "{} after {}", has.len(), had[i]);
                    had[i] = has.len();
                    assert!(databases_count(r).opened <= 5);
                }
            });
        }
        writers.into_iter().for_each(|w| w.join().unwrap());
    });
    for name in &all {
        assert_eq!(seen(&w, &r, name).len(), 21);
    }
    done([r, w], &dir);
}

/// The writer of `a_writer_killed_loses_no_tenant_a_row`, in a process of its
/// own: it writes to its databases, two rows at once, and notes each write
/// once it is done, until it is killed.
#[test]
fn killed_folder_process() {
    let (Ok(dir), Ok(listen)) = (
        std::env::var("HEX_FOLDER_KILLED"),
        std::env::var("HEX_FOLDER_LISTEN"),
    ) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let w = writer_with(&dir, &listen, 64 << 20, 0);
    let tenants = tenants();
    for i in 0..tenants {
        if databases_has(&w, format!("t{i}")) == 0 {
            make(&w, &format!("t{i}"));
        }
    }
    fs::write(dir.join("started"), "").unwrap();
    std::thread::scope(|s| {
        for task in 0..4 {
            let (w, dir) = (&w, &dir);
            s.spawn(move || {
                let mut noted = (fs::OpenOptions::new().create(true).append(true))
                    .open(dir.join(format!("noted{task}")))
                    .unwrap();
                for n in 0.. {
                    let i = (task + n * 4) % tenants;
                    if dir.join("stop").exists() {
                        return;
                    }
                    let row = format!("t{i}/{}/{task}/{n}", std::process::id());
                    ok(
                        &lend(w, &format!("t{i}")),
                        &format!(
                            "BEGIN; insert into t values ('{row}'); \
                             insert into t values ('{row}'); COMMIT"
                        ),
                    );
                    if n % 50 == 0 {
                        ok(
                            &lend(w, &format!("t{i}")),
                            "PRAGMA wal_checkpoint(TRUNCATE)",
                        );
                    }
                    noted.write_all(format!("{row}\n").as_bytes()).unwrap();
                }
            });
        }
    });
    fs::write(dir.join("done"), "").unwrap();
    std::thread::sleep(Duration::from_secs(60));
}

fn tenants() -> usize {
    (std::env::var("TENANTS").ok()).map_or(40, |n| n.parse().unwrap())
}

#[test]
fn a_writer_killed_loses_no_tenant_a_row() {
    if std::env::var("HEX_FOLDER_KILLED").is_ok() {
        return;
    }
    let dir = folder("killed");
    let listen = format!("127.0.0.1:{}", free_port());
    let spawn = || {
        let _ = fs::remove_file(dir.join("started"));
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "turso::feed::tests::killed_folder_process"])
            .args(["--nocapture", "--test-threads=1"])
            .env("HEX_FOLDER_KILLED", &dir)
            .env("HEX_FOLDER_LISTEN", &listen)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !dir.join("started").exists() {
            assert!(start.elapsed() < Duration::from_secs(60), "it starts");
            std::thread::sleep(Duration::from_millis(5));
        }
        child
    };
    let mut child = spawn();
    let r = got(replica_with(&dir, &listen, "secret", 2000, 60_000, 0));
    let name = |i: usize| format!("t{i}");
    let dbs: Vec<_> = (0..tenants()).map(|i| lend(&r, &name(i))).collect();
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(500));
        child.kill().unwrap();
        child.wait().unwrap();
        child = spawn();
    }
    std::thread::sleep(Duration::from_millis(300));
    fs::write(dir.join("stop"), "").unwrap();
    waits_until("it stops", || dir.join("done").exists());
    let mut noted = HashSet::new();
    for task in 0..4 {
        let text = fs::read_to_string(dir.join(format!("noted{task}"))).unwrap();
        noted.extend(text.lines().map(str::to_string));
    }
    assert!(noted.len() > 100, "{}", noted.len());
    let mut has = HashSet::new();
    for (i, db) in dbs.iter().enumerate() {
        waits_until("ready", || status(db, "ready") == "1");
        let rows = rows(db);
        // Each transaction whole, once, and none of another tenant's.
        assert_eq!(rows[0], name(i));
        assert!(rows[1..].iter().all(|r| r.starts_with(&format!("t{i}/"))));
        assert!(rows[1..]
            .chunks(2)
            .all(|two| two.len() == 2 && two[0] == two[1]));
        let once: HashSet<_> = rows[1..].iter().cloned().collect();
        assert_eq!(once.len() * 2, rows.len() - 1);
        has.extend(once);
    }
    // All the writer said it had written.
    let lost: Vec<_> = noted.difference(&has).collect();
    assert!(lost.is_empty(), "{lost:?}");
    let _ = child.kill();
    let _ = child.wait();
    drop(dbs);
    done([r], &dir);
}

/// A replica of a folder with `THERE` databases that uses `ACTIVE` of them:
/// how long the first use of each takes, and how long until a commit is read,
/// also beside a copy of `LARGE_MB`. A minute:
/// `cargo test --release -- --ignored --nocapture a_thousand_tenants`.
#[test]
#[ignore = "takes a minute, and measures"]
fn a_thousand_tenants_are_read_on_a_replica() {
    let number =
        |name: &str, or: usize| (std::env::var(name).ok()).map_or(or, |n| n.parse().unwrap());
    let (there, active) = (number("THERE", 3000), number("ACTIVE", 1000));
    let dir = folder("thousand");
    let w = got(databases_open_writer(
        text(dir.join("w")),
        active as i64 + 8,
        600_000,
        "127.0.0.1:0".into(),
        "secret".into(),
        64 << 20,
        0,
        "".into(),
        "".into(),
    ));
    let name = |i: usize| format!("t{i}");
    let began = Instant::now();
    std::thread::scope(|s| {
        for task in 0..8 {
            let w = &w;
            s.spawn(move || (task..there).step_by(8).for_each(|i| make(w, &name(i))));
        }
    });
    make(&w, "large");
    for _ in 0..number("LARGE_MB", 200) / 10 {
        ok(
            &lend(&w, "large"),
            "insert into t values (randomblob(10000000))",
        );
    }
    ok(&lend(&w, "large"), "PRAGMA wal_checkpoint(TRUNCATE)");
    println!("{there} databases made: {:?}", began.elapsed());
    let told = |what: &str, mut all: Vec<Duration>| {
        all.sort();
        let at = |p: usize| all[(all.len() * p / 1000).min(all.len() - 1)];
        println!(
            "{what}: {} times, p50 {:?}, p99 {:?}, most {:?}",
            all.len(),
            at(500),
            at(990),
            at(1000)
        );
    };
    let r = got(replica_with(&dir, &at(&w), "secret", 2000, 600_000, 0));
    // Each task has its tenants, and does `one` for them until it is done.
    let tasks = |many: usize, one: &(dyn Fn(usize, usize) -> Option<Duration> + Sync)| {
        std::thread::scope(|s| {
            let all: Vec<_> = (0..many)
                .map(|task| s.spawn(move || (0..).map_while(|n| one(task, n)).collect::<Vec<_>>()))
                .collect();
            (all.into_iter().flat_map(|t| t.join().unwrap())).collect::<Vec<_>>()
        })
    };
    let began = Instant::now();
    let first = tasks(8, &|task, n| {
        let i = task + n * 8;
        let start = Instant::now();
        (i < active).then(|| {
            assert_eq!(rows(&lend(&r, &name(i))), [name(i)]);
            start.elapsed()
        })
    });
    told("first use", first);
    println!("{active} followed: {:?}", began.elapsed());
    for beside in ["alone", "beside a large copy"] {
        let ended = AtomicBool::new(false);
        std::thread::scope(|s| {
            if beside != "alone" {
                let (r, ended) = (&r, &ended);
                s.spawn(move || {
                    let start = Instant::now();
                    assert!(!rows(&lend(r, "large")).is_empty());
                    println!("the large copy: {:?}", start.elapsed());
                    ended.store(true, Ordering::SeqCst);
                });
            }
            let began = Instant::now();
            let late = tasks(4, &|task, n| {
                let i = (task + n * 4) % active;
                let long = began.elapsed() < Duration::from_secs(8);
                if ended.load(Ordering::SeqCst) || !long {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(3));
                add(&w, &name(i), "a row");
                let at = position(&lend(&w, &name(i)));
                let db = lend(&r, &name(i));
                let start = Instant::now();
                got(wait_for(&db, &at, 10_000));
                Some(start.elapsed())
            });
            told(&format!("from commit to read, {beside}"), late);
        });
    }
    let pid = std::process::id().to_string();
    let out = (std::process::Command::new("ps").args(["-o", "rss=", "-p", &pid]))
        .output()
        .unwrap();
    println!(
        "memory of both: {} kB",
        String::from_utf8_lossy(&out.stdout).trim()
    );
    if cfg!(target_os = "linux") {
        let of = |names: &[&str]| {
            (fs::read_dir("/proc/self/task").unwrap())
                .filter(|t| {
                    let name = t.as_ref().unwrap().path().join("comm");
                    fs::read_to_string(name).is_ok_and(|n| names.contains(&n.trim()))
                })
                .count()
        };
        // A thread's name is cut to fifteen letters there.
        let writer = of(&["hex-turso-write", "hex-turso-repli", "hex-turso-send"]);
        let replica = of(&["hex-turso-read", "hex-turso-ask", "hex-turso-work"]);
        println!("threads: {writer} of the writer, {replica} of the replica");
        assert!(writer == 3 && replica <= 10);
    }
    done([r, w], &dir);
}
