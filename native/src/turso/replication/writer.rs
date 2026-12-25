//! Tests of the writer: its log, its generations, its connection,
//! and what a replica does with what it sends, through Turso's own
//! decoder and replay session, as a replica does. The replica here is
//! the test's: it keeps its file and applies each message as it comes.

use std::collections::BTreeMap;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use genawaiter::GeneratorState;
use turso_sync_engine::database_sync_operations::{
    apply_logical_transactions_file_without_commit_excluding_client_txns_with_table_map_and_stats as apply_file,
    decode_raw_mvcc_logical_log_to_file,
};
use turso_sync_engine::database_tape::{DatabaseReplaySessionOpts, DatabaseTape, DatabaseTapeOpts};
use turso_sync_engine::server_proto::{
    MvccLogicalLogMetadataProto, MvccLogicalLogRangeProto, PullUpdatesApplyMode,
    PullUpdatesProtocol, PullUpdatesRespProtoBody, PullUpdatesStreamKind,
};
use turso_sync_engine::types::{Coro, DatabaseTapeOperation};

use super::*;
use crate::turso::{
    hold, open_database, run, turso_close, turso_execute, turso_execute_multiple,
    turso_open_writer, Connection, Database, Params,
};
use crate::values::Value;

/// A folder of the test's own, empty.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hex-turso-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn writer(path: &Path, token: &str, keep: i64) -> Database {
    let url = format!("file:{}", path.display());
    turso_open_writer(url, "127.0.0.1:0".into(), token.into(), keep)
        .unwrap_or_else(|f| panic!("{}", f.message))
}

fn ok(db: &Database, sql: &str) {
    turso_execute(db, sql.into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{sql}: {}", f.message));
}

/// Rows as text, to compare them.
fn show(rows: &[Vec<Value>]) -> String {
    let one = |v: &Value| match v {
        Value::Null => "Null".to_string(),
        Value::Int(n) => format!("Int({n})"),
        Value::Float(f) => format!("Float({f})"),
        Value::Text(t) => format!("Text({t:?})"),
        Value::Blob(b) => format!("Blob({:?})", b.as_slice()),
    };
    let rows: Vec<String> = (rows.iter())
        .map(|r| format!("[{}]", r.iter().map(one).collect::<Vec<_>>().join(", ")))
        .collect();
    format!("[{}]", rows.join(", "))
}

/// Statements separated by `;`, as one call.
fn many(db: &Database, sql: &str) {
    turso_execute_multiple(db, sql.into()).unwrap_or_else(|f| panic!("{sql}: {}", f.message));
}

fn rows(db: &Database, sql: &str) -> String {
    let answer = turso_execute(db, sql.into(), vec![], vec![], vec![])
        .unwrap_or_else(|f| panic!("{sql}: {}", f.message));
    show(&answer.rows)
}

fn log_of(db: &Database) -> Arc<Log> {
    db.shared.writer.as_ref().unwrap().log.clone()
}

fn address(db: &Database) -> SocketAddr {
    db.shared
        .writer
        .as_ref()
        .unwrap()
        .hub
        .as_ref()
        .unwrap()
        .at()
}

/// Every piece of the log from `(generation, offset)` to its synced end,
/// across generations.
fn read_all(log: &Log, mut generation: u64, mut offset: u64) -> Vec<(u64, u64, Vec<u8>)> {
    let mut pieces = Vec::new();
    loop {
        match log.read(generation, offset).unwrap() {
            Piece::Frames {
                generation: g,
                start,
                bytes,
                ..
            } => {
                offset = start + bytes.len() as u64;
                pieces.push((g, start, bytes));
            }
            Piece::Next => (generation, offset) = (generation + 1, 0),
            Piece::Wait => return pieces,
            Piece::Gone => panic!("generation {generation} is gone"),
        }
    }
}

#[test]
fn the_log_is_read_in_order_and_kept_at_a_checkpoint() {
    let dir = folder("log");
    let path = dir.join("app.db");
    let db = writer(&path, "secret", 64 << 20);
    let log = log_of(&db);
    ok(&db, "create table t (id integer primary key, body text)");
    let mut last = log.position();
    for i in 0..20 {
        ok(&db, &format!("insert into t values ({i}, 'row {i}')"));
        // Each commit is synced before it returns, and moves the position.
        let now = log.position();
        assert_eq!(now.0, last.0);
        assert!(now.1 > last.1, "{now:?} after {last:?}");
        last = now;
    }
    let (generation, end) = log.position();
    assert_eq!(generation, 1);
    // What is read is the file as Turso wrote it, in order, whole frames.
    let live = fs::read(format!("{}-log", path.display())).unwrap();
    let pieces = read_all(&log, 1, 0);
    let read: Vec<u8> = pieces.iter().flat_map(|(_, _, b)| b.clone()).collect();
    assert_eq!(read, live[..end as usize]);
    // From a frame's end, the next piece starts there, with the CRC of the
    // frame before as its seed.
    let middle = pieces[0].2.len() as u64;
    if middle < end {
        match log.read(1, middle).unwrap() {
            Piece::Frames { start, seed, .. } => {
                assert_eq!(start, middle);
                let trailer = &live[middle as usize - 8..middle as usize - 4];
                assert_eq!(seed, Some(u32::from_le_bytes(trailer.try_into().unwrap())));
            }
            other => panic!("{other:?}"),
        }
    }
    // A checkpoint ends the generation: it is kept as a file, and the next
    // one starts empty.
    ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    assert_eq!(log.position(), (2, 0));
    let kept = fs::read(dir.join("app.db-replication/00000000000000000001.log")).unwrap();
    assert_eq!(kept, live[..end as usize]);
    assert!(matches!(log.read(1, end).unwrap(), Piece::Next));
    assert!(matches!(log.read(2, 0).unwrap(), Piece::Wait));
    ok(&db, "insert into t values (100, 'after')");
    let (generation, after) = log.position();
    assert_eq!(generation, 2);
    assert!(after > HEADER);
    // Read from the start of the first generation, the second follows.
    let all = read_all(&log, 1, 0);
    assert_eq!(all.first().map(|p| p.0), Some(1));
    assert_eq!(all.last().map(|p| (p.0, p.1)), Some((2, 0)));
    // Past what is synced is nothing yet; another writer's generation, or
    // a later one, is not this log's.
    assert!(matches!(log.read(2, after).unwrap(), Piece::Wait));
    assert!(matches!(log.read(9, 0).unwrap(), Piece::Gone));
    turso_close(&db);
    drop(db);
    // Started again, the writer knows its log and goes on with it.
    let db = writer(&path, "secret", 64 << 20);
    let log = log_of(&db);
    assert_eq!(log.position(), (2, after));
    ok(&db, "insert into t values (101, 'again')");
    assert_eq!(log.position().0, 2);
    assert!(log.position().1 > after);
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn generations_past_keep_are_removed() {
    let dir = folder("keep");
    let path = dir.join("app.db");
    // Keeps nothing: each ended generation is removed at once.
    let db = writer(&path, "secret", 0);
    let log = log_of(&db);
    ok(&db, "create table t (x)");
    ok(&db, "insert into t values (1)");
    ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    assert_eq!(log.position(), (2, 0));
    assert!(!dir
        .join("app.db-replication/00000000000000000001.log")
        .exists());
    assert!(matches!(log.read(1, 0).unwrap(), Piece::Gone));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_transaction_holds_off_checkpoints() {
    // The copy a replica is sent is read inside a transaction, which keeps
    // a checkpoint from changing `app.db` and cutting the log meanwhile.
    let dir = folder("hold");
    let path = dir.join("app.db");
    let db = writer(&path, "secret", 64 << 20);
    let log = log_of(&db);
    ok(&db, "create table t (x)");
    ok(&db, "insert into t values (1)");
    let before = log.position();
    let held = hold(&db.shared.opened.database()).unwrap();
    let checkpoint = turso_execute(
        &db,
        "PRAGMA wal_checkpoint(TRUNCATE)".into(),
        vec![],
        vec![],
        vec![],
    );
    assert!(
        checkpoint.is_err() || log.position() == before,
        "{:?}",
        log.position()
    );
    assert_eq!(log.position(), before);
    drop(held);
    ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    assert_eq!(log.position(), (before.0 + 1, 0));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

/// A replica's side of the connection.
struct Follower {
    stream: Box<dyn Stream>,
    writer: [u8; 16],
}

fn follow(at: SocketAddr, token: &str, from: Option<([u8; 16], u64, u64)>) -> io::Result<Follower> {
    let stream = TcpStream::connect(at)?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    follow_over(Box::new(stream), token, from)
}

fn follow_over(
    mut stream: Box<dyn Stream>,
    token: &str,
    from: Option<([u8; 16], u64, u64)>,
) -> io::Result<Follower> {
    let theirs = greeted(&mut stream)?;
    let ours = greet(&mut stream)?;
    send(
        &mut stream,
        &Message::Proof(proof(token, "replica", &theirs, &ours)),
    )?;
    match receive(&mut stream)? {
        Message::Accepted { proof, writer } => {
            assert!(proves(token, "writer", &theirs, &ours, &proof));
            let follow = Message::Follow {
                name: String::new(),
                at: from,
            };
            send_on(&mut stream, 1, &follow)?;
            Ok(Follower { stream, writer })
        }
        Message::Refused(why) => Err(io::Error::new(io::ErrorKind::PermissionDenied, why)),
        other => panic!("{other:?}"),
    }
}

/// The next message that is not a beat, dealt with at once.
fn take_next(follower: &mut Follower) -> Message {
    loop {
        let message = receive(&mut follower.stream).unwrap();
        match &message {
            Message::Beat => continue,
            Message::Frames { bytes, .. } | Message::Piece(bytes) => {
                let took = Message::Took(bytes.len() as u64);
                // The writer may have ended.
                let _ = send_on(&mut follower.stream, 1, &took);
            }
            _ => {}
        }
        return message;
    }
}

/// Runs a coroutine of `turso_sync_engine`, as its own tests do: its io is
/// stepped each time it yields.
fn drive<T>(
    io: &Arc<dyn IO>,
    work: impl AsyncFnOnce(&Coro<()>) -> turso_sync_engine::Result<T>,
) -> turso_sync_engine::Result<T> {
    let mut generator = genawaiter::sync::Gen::new(|co| async move {
        let coro: Coro<()> = co.into();
        work(&coro).await
    });
    loop {
        match generator.resume_with(Ok(())) {
            GeneratorState::Yielded(_) => io.step()?,
            GeneratorState::Complete(result) => return result,
        }
    }
}

/// The test's replica: a file of its own, and where it is in the writer's
/// log.
struct Replica {
    path: PathBuf,
    database: Option<Arc<turso_core::Database>>,
    tables: BTreeMap<u64, String>,
    at: Option<([u8; 16], u64, u64)>,
    /// Where the writer last said it was.
    told: Option<(u64, u64)>,
}

impl Replica {
    fn new(path: PathBuf) -> Replica {
        Replica {
            path,
            database: None,
            tables: BTreeMap::new(),
            at: None,
            told: None,
        }
    }

    /// Takes the next message: a copy, frames, or where the writer is.
    fn take(&mut self, follower: &mut Follower) -> Message {
        let message = take_next(follower);
        match &message {
            Message::Copy {
                writer: _,
                generation,
                database,
                wal,
            } => {
                let mut read = |len: u64| {
                    let mut bytes = Vec::new();
                    while (bytes.len() as u64) < len {
                        let Message::Piece(piece) = take_next(follower) else {
                            panic!("a copy cut short");
                        };
                        bytes.extend(piece);
                    }
                    bytes
                };
                let (db, wal) = (read(*database), read(*wal));
                self.database = None;
                let name = |end: &str| format!("{}{end}", self.path.display());
                fs::write(&self.path, db).unwrap();
                fs::write(name("-wal"), wal).unwrap();
                let _ = fs::remove_file(name("-log"));
                let opened = open_database(self.path.to_str().unwrap(), false, None).unwrap();
                let connection = opened.connect().unwrap();
                connection.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
                self.database = Some(opened);
                self.at = Some((follower.writer, *generation, 0));
            }
            Message::Frames {
                generation,
                start,
                seed,
                bytes,
            } => {
                self.apply(*generation, *start, *seed, bytes);
                self.at = Some((follower.writer, *generation, start + bytes.len() as u64));
            }
            Message::At { generation, offset } => self.told = Some((*generation, *offset)),
            _ => {}
        }
        message
    }

    /// Applies frames as a replica does: decoded to a file of
    /// transactions, which a replay session applies and commits.
    fn apply(&mut self, generation: u64, start: u64, seed: Option<u32>, bytes: &[u8]) {
        let database = self.database.clone().expect("a copy first");
        let io = database.io.clone();
        let header = PullUpdatesRespProtoBody {
            server_revision: String::new(),
            db_size: 0,
            raw_encoding: None,
            zstd_encoding: None,
            stream_kind: PullUpdatesStreamKind::MvccLogicalLog as i32,
            apply_mode: PullUpdatesApplyMode::Incremental as i32,
            mvcc_log: Some(MvccLogicalLogMetadataProto {
                format: "lml3".into(),
                checkpoint_transition: false,
                ranges: vec![MvccLogicalLogRangeProto {
                    generation,
                    start_offset: start,
                    end_offset: start + bytes.len() as u64,
                    starts_with_header: start == 0,
                    crc_seed: seed.map(|s| s.to_le_bytes().to_vec()),
                }],
            }),
            protocol: PullUpdatesProtocol::MvccLogical as i32,
        };
        let txns_path = format!("{}-txns", self.path.display());
        let txns = io.open_file(&txns_path, OpenFlags::Create, false).unwrap();
        let tape = DatabaseTape::new_with_opts(
            database.clone(),
            DatabaseTapeOpts {
                cdc_table: None,
                cdc_mode: Some("off".into()),
                disable_auto_checkpoint: false,
            },
        );
        let tables = &mut self.tables;
        drive(&io, async |coro| {
            decode_raw_mvcc_logical_log_to_file(coro, &txns, bytes, &header).await?;
            let opts = DatabaseReplaySessionOpts {
                use_implicit_rowid: true,
            };
            let mut replay = tape.start_replay_session(coro, opts).await?;
            apply_file(coro, &mut replay, &txns, "hex: no client", tables).await?;
            replay.replay(coro, DatabaseTapeOperation::Commit).await
        })
        .unwrap_or_else(|e| panic!("applying {generation}:{start}: {e}"));
    }

    fn rows(&self, sql: &str) -> String {
        let database = self.database.clone().unwrap();
        let mut connection = Connection {
            inner: database.connect().unwrap(),
            of: 0,
            prepared: Default::default(),
        };
        let answer = run(&mut connection, sql, Params::Positional(vec![]))
            .unwrap_or_else(|f| panic!("{sql}: {}", f.message));
        show(&answer.rows)
    }

    /// Takes messages until the replica is where `log` is.
    fn catch_up(&mut self, follower: &mut Follower, log: &Log) {
        let start = Instant::now();
        loop {
            let (g, o) = log.position();
            if let Some((_, gen, off)) = self.at {
                if (gen, off.max(HEADER)) >= (g, o.max(HEADER)) && self.database.is_some() {
                    return;
                }
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "behind: {:?}",
                self.at
            );
            self.take(follower);
        }
    }
}

const TABLES: &str = "select name, sql from sqlite_schema where name not like 'sqlite_%' \
                      and name not like '__turso%' order by name";

#[test]
fn a_replica_applies_the_log_through_turso_0_8_4() {
    // A lock: the frames the writer sends are Turso 0.8.4's
    // portable log ("lml3", header version 3), and the decoder and replay
    // session of `turso_sync_engine` 0.8.4 apply them. An update of either
    // crate that changes them fails here.
    let dir = folder("lock");
    let path = dir.join("app.db");
    let db = writer(&path, "secret", 64 << 20);
    let log = log_of(&db);
    ok(
        &db,
        "create table t (id integer primary key, body text, n integer)",
    );
    ok(&db, "insert into t values (1, 'one', 1)");
    // The header: magic, version 3 (portable), the size.
    let live = fs::read(format!("{}-log", path.display())).unwrap();
    assert_eq!(live[4], 3, "the log's version");
    assert_eq!(u16::from_le_bytes([live[6], live[7]]), HEADER as u16);
    assert!(frame_len(&live[HEADER as usize..]).is_some());
    assert_eq!(u32_at(&live, HEADER as usize), Some(EXT_FRAME_MAGIC));

    let mut follower = follow(address(&db), "secret", None).unwrap();
    let mut replica = Replica::new(dir.join("replica.db"));
    replica.catch_up(&mut follower, &log);
    assert_eq!(
        replica.rows("select * from t"),
        rows(&db, "select * from t")
    );

    // Writes of every kind, and a transaction of several, as they come.
    ok(&db, "create index t_n on t (n)");
    ok(&db, "alter table t add column extra text");
    many(&db, "BEGIN; insert into t values (2, 'two', 2, 'x'); insert into t values (3, 'three', 3, null); COMMIT");
    ok(&db, "update t set body = 'uno' where id = 1");
    ok(&db, "delete from t where id = 2");
    ok(&db, "create table u (k text primary key, v blob)");
    ok(&db, "insert into u values ('a', x'00ff')");
    replica.catch_up(&mut follower, &log);
    assert_eq!(
        replica.rows("select * from t order by id"),
        rows(&db, "select * from t order by id")
    );
    assert_eq!(
        replica.rows("select * from u"),
        rows(&db, "select * from u")
    );
    assert_eq!(replica.rows(TABLES), rows(&db, TABLES));

    // Through a checkpoint: the next generation starts with its header.
    ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&db, "insert into t values (4, 'four', 4, 'y')");
    replica.catch_up(&mut follower, &log);
    assert_eq!(replica.at.map(|a| a.1), Some(2));
    assert_eq!(
        replica.rows("select * from t order by id"),
        rows(&db, "select * from t order by id")
    );

    // Connected again from where it is, it goes on from there.
    drop(follower);
    ok(&db, "insert into t values (5, 'five', 5, 'z')");
    let mut follower = follow(address(&db), "secret", replica.at).unwrap();
    let (_, was, offset) = replica.at.unwrap();
    match replica.take(&mut follower) {
        Message::Frames {
            generation, start, ..
        } => assert_eq!((generation, start), (was, offset)),
        other => panic!("{other:?}"),
    }
    replica.catch_up(&mut follower, &log);
    assert_eq!(
        replica.rows("select * from t order by id"),
        rows(&db, "select * from t order by id")
    );

    // A new replica of a writer that has checkpointed starts from a copy.
    ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
    ok(&db, "insert into t values (6, 'six', 6, null)");
    let mut fresh = Replica::new(dir.join("fresh.db"));
    let mut second = follow(address(&db), "secret", None).unwrap();
    assert!(matches!(
        fresh.take(&mut second),
        Message::Copy { generation: 3, .. }
    ));
    fresh.catch_up(&mut second, &log);
    assert_eq!(
        fresh.rows("select * from t order by id"),
        rows(&db, "select * from t order by id")
    );
    assert_eq!(fresh.rows(TABLES), rows(&db, TABLES));

    // When the writer has nothing new, it says where it is.
    match fresh.take(&mut second) {
        Message::At { generation, offset } => assert_eq!((generation, offset), log.position()),
        other => panic!("{other:?}"),
    }
    drop((follower, second, replica, fresh));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_wrong_token_is_refused() {
    let dir = folder("token");
    let db = writer(&dir.join("app.db"), "secret", 64 << 20);
    let refused = follow(address(&db), "guess", None).err().unwrap();
    assert_eq!(refused.kind(), io::ErrorKind::PermissionDenied);
    assert!(refused.to_string().contains("token"), "{refused}");
    // A writer that cannot prove the token is not followed either.
    assert!(!proves("secret", "writer", &[0; 32], &[0; 32], &[0; 32]));
    // Something that is not a replica is dropped.
    let mut stranger = TcpStream::connect(address(&db)).unwrap();
    stranger
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    use std::io::Write as _;
    stranger
        .write_all(b"GET / HTTP/1.1\r\nHost: example.com\r\nAccept: */*\r\n\r\n")
        .unwrap();
    let mut rest = Vec::new();
    let _ = std::io::Read::read_to_end(&mut stranger, &mut rest);
    assert!(rest.starts_with(GREETING), "{rest:?}");
    assert_eq!(rest.len(), 44);
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn replicas_connect_with_tls() {
    let dir = folder("tls");
    let path = dir.join("app.db");
    let key = include_str!("../../../tests/tls/server-key.pem");
    let cert = include_str!("../../../tests/tls/server.pem");
    let ca = include_str!("../../../tests/tls/ca.pem");
    let url = format!("file:{}", path.display());
    let db = crate::turso::turso_open_writer_tls(
        url,
        "127.0.0.1:0".into(),
        "secret".into(),
        0,
        cert.into(),
        key.into(),
    )
    .unwrap_or_else(|f| panic!("{}", f.message));
    ok(&db, "create table t (x)");
    ok(&db, "insert into t values ('over tls')");
    let tls = |at: SocketAddr| -> Box<dyn Stream> {
        let config = crate::tls::client_config(ca).unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let connection = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let tcp = TcpStream::connect(at).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Box::new(rustls::StreamOwned::new(connection, tcp))
    };
    let mut follower = follow_over(tls(address(&db)), "secret", None).unwrap();
    let mut replica = Replica::new(dir.join("replica.db"));
    replica.catch_up(&mut follower, &log_of(&db));
    assert_eq!(replica.rows("select x from t"), "[[Text(\"over tls\")]]");
    // The token is still proved inside TLS.
    let refused = follow_over(tls(address(&db)), "guess", None).err().unwrap();
    assert_eq!(refused.kind(), io::ErrorKind::PermissionDenied);
    // Without TLS no greeting comes: the writer waits for a TLS hello.
    let mut plain = TcpStream::connect(address(&db)).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    assert!(greeted(&mut plain).is_err());
    drop((follower, replica));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_writer_refuses_what_it_cannot_serve() {
    let dir = folder("refuse");
    let url = |name: &str| format!("file:{}", dir.join(name).display());
    let message = |r: Result<Database, crate::values::Failure>| {
        r.err().map(|f| f.message).unwrap_or_default()
    };
    let empty = turso_open_writer(url("a.db"), "127.0.0.1:0".into(), "".into(), 0);
    assert!(message(empty).contains("token of a replication is empty"));
    let memory = turso_open_writer(
        "sqlite::memory:".into(),
        "127.0.0.1:0".into(),
        "t".into(),
        0,
    );
    assert!(message(memory).contains("cannot be replicated"));
    let bad = turso_open_writer(url("b.db"), "not an address".into(), "t".into(), 0);
    assert!(message(bad).contains("cannot listen at not an address"));
    let db = writer(&dir.join("c.db"), "t", 0);
    let taken = address(&db).to_string();
    let twice = turso_open_writer(url("d.db"), taken.clone(), "t".into(), 0);
    assert!(message(twice).contains(&format!("cannot listen at {taken}")));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_log_without_replication_is_folded_in_first() {
    // A file written without replication has frames that name no tables:
    // the writer checkpoints them into `app.db` before it serves, so a
    // replica's copy holds them.
    let dir = folder("foreign");
    let path = dir.join("app.db");
    let plain = crate::turso::turso_open(format!("file:{}", path.display()), 1)
        .unwrap_or_else(|f| panic!("{}", f.message));
    ok(&plain, "create table t (x)");
    ok(&plain, "insert into t values (1), (2)");
    turso_close(&plain);
    drop(plain);
    assert!(
        fs::metadata(format!("{}-log", path.display()))
            .unwrap()
            .len()
            > HEADER
    );
    let db = writer(&path, "secret", 64 << 20);
    let log = log_of(&db);
    assert!(!log.foreign());
    let mut follower = follow(address(&db), "secret", None).unwrap();
    let mut replica = Replica::new(dir.join("replica.db"));
    assert!(matches!(replica.take(&mut follower), Message::Copy { .. }));
    ok(&db, "insert into t values (3)");
    replica.catch_up(&mut follower, &log);
    assert_eq!(
        replica.rows("select x from t order by x"),
        "[[Int(1)], [Int(2)], [Int(3)]]"
    );
    drop((follower, replica));
    turso_close(&db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

/// The writer of `two_processes`, in a process of its own: this test
/// binary, run again with `HEX_TURSO_WRITER` set to its file.
#[test]
fn writer_process() {
    let Ok(path) = std::env::var("HEX_TURSO_WRITER") else {
        return;
    };
    let db = writer(Path::new(&path), "secret", 64 << 20);
    println!("listening {}", address(&db));
    ok(
        &db,
        "create table if not exists t (id integer primary key, n integer)",
    );
    // Writes in transactions of three rows until told to stop: when the
    // file `stop` appears beside the database.
    let stop = Path::new(&path).with_file_name("stop");
    let mut i = 0;
    // Past the first checkpoint in any case: on a slow disk that takes longer
    // than the test follows. Not longer than 30 s, should the test that
    // waits for it fail.
    let started = Instant::now();
    while (i < 60 || !stop.exists()) && started.elapsed() < Duration::from_secs(30) {
        many(
            &db,
            &format!(
                "BEGIN; insert into t values ({a}, {a}); insert into t values ({b}, {b}); \
                 insert into t values ({c}, {c}); COMMIT",
                a = i * 3,
                b = i * 3 + 1,
                c = i * 3 + 2
            ),
        );
        if i % 50 == 49 {
            ok(&db, "PRAGMA wal_checkpoint(TRUNCATE)");
        }
        i += 1;
        std::thread::sleep(Duration::from_millis(2));
    }
    let (generation, offset) = log_of(&db).position();
    fs::write(
        Path::new(&path).with_file_name("done"),
        format!("{generation} {offset} {}", i * 3),
    )
    .unwrap();
    // Serves until the test has caught up and ends this process.
    std::thread::sleep(Duration::from_secs(60));
}

#[test]
fn two_processes() {
    // The writer in another process, with its own file; this one follows
    // it, while it writes and checkpoints.
    if std::env::var("HEX_TURSO_WRITER").is_ok() {
        return;
    }
    let dir = folder("processes");
    let path = dir.join("writer.db");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "turso::replication::writer::writer_process",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HEX_TURSO_WRITER", &path)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = io::BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    let at: SocketAddr = loop {
        line.clear();
        assert!(
            io::BufRead::read_line(&mut out, &mut line).unwrap() > 0,
            "the writer ended"
        );
        // After the harness's `test ... ` on the same line.
        if let Some((_, at)) = line.trim().split_once("listening ") {
            break at.parse().unwrap();
        }
    };
    let mut replica = Replica::new(dir.join("replica.db"));
    let mut follower = follow(at, "secret", None).unwrap();
    // Follows for a while, then reconnects from where it is.
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(700) {
        replica.take(&mut follower);
    }
    drop(follower);
    let mut follower = follow(at, "secret", replica.at).unwrap();
    while start.elapsed() < Duration::from_millis(1500) {
        replica.take(&mut follower);
    }
    fs::write(dir.join("stop"), "").unwrap();
    let done = loop {
        if let Ok(done) = fs::read_to_string(dir.join("done")) {
            break done;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let numbers: Vec<u64> = done.split(' ').map(|n| n.parse().unwrap()).collect();
    let (generation, offset, count) = (numbers[0], numbers[1], numbers[2]);
    assert!(generation >= 2, "the writer checkpointed: {generation}");
    // Up to where the writer ended: it says where it is once it has
    // nothing more to send. (When it stopped right after a checkpoint,
    // its last generation has no frames, and the replica is at the end of
    // the one before.)
    let deadline = Instant::now();
    while replica.told != Some((generation, offset)) {
        assert!(
            deadline.elapsed() < Duration::from_secs(30),
            "{:?}",
            replica.at
        );
        replica.take(&mut follower);
    }
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        replica.rows("select count(*), sum(id), sum(n) from t"),
        format!(
            "[[Int({count}), Int({}), Int({})]]",
            count * (count - 1) / 2,
            count * (count - 1) / 2
        )
    );
    drop((follower, replica));
    let _ = fs::remove_dir_all(&dir);
}
