use super::super::{turso_begin, turso_close, turso_execute, turso_execute_multiple};
use super::*;

fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hex-many-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn open(dir: &Path, most: i64, idle_ms: i64) -> Databases {
    databases_open(dir.display().to_string(), most, idle_ms)
        .unwrap_or_else(|f| panic!("{}", f.message))
}

/// Lends as the Hex side does: asks again while it has to wait.
fn lend(all: &Databases, name: &str, create: bool) -> Result<Database, Failure> {
    let start = Instant::now();
    loop {
        if let Some(db) = databases_lend(all, name.into(), create as i64)? {
            if databases_prepares(&db) == 1 {
                databases_prepared(&db);
            }
            return Ok(db);
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{name}: waited");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn get(all: &Databases, name: &str) -> Database {
    lend(all, name, false).unwrap_or_else(|f| panic!("{}", f.message))
}

fn make(all: &Databases, name: &str) -> Database {
    let db = lend(all, name, true).unwrap_or_else(|f| panic!("{}", f.message));
    ok(&db, "create table t (x)");
    db
}

fn ok(db: &Database, sql: &str) {
    turso_execute_multiple(db, sql.into()).unwrap_or_else(|f| panic!("{sql}: {}", f.message));
}

fn count(db: &Database) -> i64 {
    let answer = turso_execute(db, "select count(*) from t".into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{}", f.message));
    match answer.rows[0][0] {
        crate::values::Value::Int(n) => n,
        _ => panic!("no count"),
    }
}

fn why<T>(r: Result<T, Failure>) -> String {
    r.err().map(|f| f.message).unwrap_or_default()
}

fn counts(all: &Databases) -> (i64, i64, i64) {
    let c = databases_count(all);
    (c.databases, c.opened, c.used)
}

#[test]
fn each_name_is_a_database_of_its_own() {
    let dir = folder("own");
    let all = open(&dir, 10, 60_000);
    for name in ["acme", "bo", "0-9_x"] {
        let db = make(&all, name);
        ok(&db, &format!("insert into t values ('{name}')"));
    }
    ok(&get(&all, "acme"), "insert into t values ('again')");
    assert_eq!(count(&get(&all, "acme")), 2);
    assert_eq!(count(&get(&all, "bo")), 1);
    assert_eq!(
        databases_names(&all, "".into(), 10),
        ["0-9_x", "acme", "bo"]
    );
    assert_eq!(databases_names(&all, "0-9_x".into(), 1), ["acme"]);
    // Neither made by its use, nor made twice.
    assert!(why(lend(&all, "cy", false)).contains("there is no database \"cy\""));
    assert!(why(lend(&all, "bo", true)).contains("there is a database \"bo\" already"));
    // Closed, and opened again by "another program".
    databases_close(&all);
    assert!(why(lend(&all, "bo", false)).contains("closed"));
    let all = open(&dir, 10, 60_000);
    assert_eq!(counts(&all), (3, 0, 0));
    assert_eq!(count(&get(&all, "acme")), 2);
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_name_is_never_a_path() {
    let dir = folder("names");
    let all = open(&dir, 10, 60_000);
    let long = "a".repeat(65);
    for name in [
        "", "..", "a/b", "../x", "A", "a.b", "-a", "_a", "a b", "a\0", "é", &long,
    ] {
        assert!(
            why(lend(&all, name, true)).contains("is not a name"),
            "{name:?}"
        );
    }
    assert_eq!(counts(&all), (0, 0, 0));
    make(&all, &"a".repeat(64));
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_still_database_closes_and_one_in_use_does_not() {
    let dir = folder("still");
    let all = open(&dir, 10, 50);
    let held = make(&all, "held");
    // Its transaction alone holds a database as well.
    let tx = turso_begin(&make(&all, "tx")).unwrap_or_else(|f| panic!("{}", f.message));
    drop(make(&all, "still"));
    // Asking to close one that is lent does not close it.
    turso_close(&held);
    let start = Instant::now();
    while counts(&all) != (3, 2, 2) {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{:?}",
            counts(&all)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(200));
    ok(&held, "insert into t values (1)");
    assert_eq!(counts(&all), (3, 2, 2));
    drop(tx);
    drop(held);
    assert_eq!(count(&get(&all, "held")), 1);
    assert_eq!(count(&get(&all, "still")), 0);
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn no_more_are_open_than_asked_for() {
    let dir = folder("most");
    let all = open(&dir, 2, 60_000);
    drop(make(&all, "a"));
    std::thread::sleep(Duration::from_millis(5));
    drop(make(&all, "b"));
    // The one still the longest makes room.
    let c = make(&all, "c");
    assert_eq!(counts(&all), (3, 2, 1));
    let b = get(&all, "b");
    assert_eq!(counts(&all), (3, 2, 2));
    // With both in use a third waits.
    let waits = databases_lend(&all, "a".into(), 0).unwrap_or_else(|f| panic!("{}", f.message));
    assert!(waits.is_none());
    drop(b);
    assert_eq!(count(&get(&all, "a")), 0);
    drop(c);
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn one_lending_prepares_and_the_others_wait() {
    let dir = folder("prepare");
    let all = open(&dir, 10, 60_000);
    let take = |create| {
        databases_lend(&all, "a".into(), create).unwrap_or_else(|f| panic!("{}", f.message))
    };
    let first = take(1).unwrap();
    assert_eq!(databases_prepares(&first), 1);
    assert!(take(0).is_none());
    // It ends without having prepared: the next one does.
    drop(first);
    let second = take(0).unwrap();
    assert_eq!(databases_prepares(&second), 1);
    databases_prepared(&second);
    let third = take(0).unwrap();
    assert_eq!(databases_prepares(&third), 0);
    assert_eq!(databases_prepares(&second), 0);
    drop((second, third));
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_database_removed_leaves_nothing_to_the_next_of_its_name() {
    let dir = folder("remove");
    let all = open(&dir, 10, 60_000);
    let db = make(&all, "a");
    ok(&db, "insert into t values (1)");
    let remove = |stay| databases_remove(&all, "a".into(), stay);
    // In use: it waits, and is lent to nobody new, until it is given up.
    assert_eq!(remove(0).ok(), Some(0));
    assert!(why(lend(&all, "a", false)).contains("is being removed"));
    assert_eq!(remove(1).ok(), Some(0));
    assert_eq!(count(&get(&all, "a")), 1);
    drop(db);
    assert_eq!(remove(0).ok(), Some(1));
    assert!(why(remove(0)).contains("there is no database"));
    assert!(why(lend(&all, "a", false)).contains("there is no database"));
    let path = all.group.path("a");
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 0);
    // A program that ended in the middle of a removal, or a crash: the log
    // and the WAL of the old one are still there.
    drop(make(&all, "a"));
    ok(&get(&all, "a"), "insert into t values ('old')");
    databases_close(&all);
    drop(all);
    fs::remove_file(&path).unwrap();
    assert!(path.with_extension("db-log").exists());
    let all = open(&dir, 10, 60_000);
    assert_eq!(counts(&all), (0, 0, 0));
    assert_eq!(count(&make(&all, "a")), 0);
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn one_program_at_a_time_opens_a_folder() {
    let dir = folder("lock");
    let all = open(&dir, 10, 60_000);
    let again = || databases_open(dir.display().to_string(), 10, 60_000);
    assert!(why(again()).contains("open already"));
    let db = make(&all, "a");
    databases_close(&all);
    // Until the last database in use is given back.
    assert!(why(again()).contains("open already"));
    ok(&db, "insert into t values (1)");
    drop(db);
    let next = again().unwrap_or_else(|f| panic!("{}", f.message));
    assert_eq!(count(&get(&next, "a")), 1);
    drop((all, next));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn more_open_files_than_the_system_gives_are_refused() {
    let dir = folder("files");
    let why = why(databases_open(dir.display().to_string(), i64::MAX / 16, 1));
    assert!(
        why.contains("~maxOpen") && why.contains("open files"),
        "{why}"
    );
}

/// A temporary database in a file is noted by turso 0.8.4 for as long as the
/// program runs, one for each connection that writes.
#[test]
fn a_connection_keeps_its_temporary_database_in_memory() {
    let dir = folder("temp");
    let all = open(&dir, 10, 60_000);
    let db = make(&all, "a");
    let answer = turso_execute(&db, "pragma temp_store".into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{}", f.message));
    assert!(matches!(answer.rows[0][0], crate::values::Value::Int(2)));
    drop((db, all));
    fs::remove_dir_all(&dir).unwrap();
}

/// Eight tasks write to forty databases of which at most ten are open:
/// each write is in its own database, once, whoever closed it in between.
#[test]
fn writes_find_their_database_while_others_open_and_close() {
    let dir = folder("churn");
    let all = open(&dir, 10, 1);
    for i in 0..40 {
        make(&all, &format!("t{i}"));
    }
    std::thread::scope(|s| {
        for task in 0..8 {
            let all = &all;
            s.spawn(move || {
                for n in 0..100 {
                    let i = (task * 7 + n * 13) % 40;
                    let db = get(all, &format!("t{i}"));
                    ok(&db, &format!("insert into t values ({i})"));
                }
            });
        }
    });
    let mut rows = 0;
    for i in 0..40 {
        let db = get(&all, &format!("t{i}"));
        let sql = format!("select count(*) from t where x <> {i}");
        let strays = turso_execute(&db, sql, vec![], vec![], vec![])
            .unwrap_or_else(|f| panic!("{}", f.message));
        assert!(matches!(strays.rows[0][0], crate::values::Value::Int(0)));
        rows += count(&db);
    }
    assert_eq!(rows, 800);
    assert!(counts(&all).1 <= 10);
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}

/// Memory while databases open, write and close 100,000 times: a program
/// does so for months. Some minutes:
/// `cargo test --release -- --ignored --nocapture hundred_thousand`.
#[test]
#[ignore = "takes minutes"]
fn memory_stays_after_a_hundred_thousand_opens() {
    let dir = folder("months");
    let all = open(&dir, 8, 60_000);
    for i in 0..64 {
        make(&all, &format!("t{i}"));
    }
    let memory = || -> i64 {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
    };
    let mut at = Vec::new();
    let start = Instant::now();
    for round in 1..=10 {
        std::thread::scope(|s| {
            for task in 0..8 {
                let all = &all;
                // Each task goes round eight databases of its own, and
                // eight are open in all: nearly every one is opened anew.
                s.spawn(move || {
                    for n in 0..1250 {
                        let db = get(all, &format!("t{}", task * 8 + n % 8));
                        ok(&db, "begin immediate; commit");
                    }
                });
            }
        });
        at.push(memory());
        let rate = f64::from(round * 10_000) / start.elapsed().as_secs_f64();
        println!(
            "{} opens: {} kB, {rate:.0} a second",
            round * 10_000,
            memory()
        );
    }
    assert!(at[9] - at[1] < 8_000, "{at:?} kB");
    drop(all);
    fs::remove_dir_all(&dir).unwrap();
}
