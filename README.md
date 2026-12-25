# turso

[Turso](https://github.com/tursodatabase/turso), SQLite written again in Rust, for [Hex](https://hex.sh): transactions that write at the same time, and replicas that answer reads from their own file. Experimental, as Turso is in beta.

```rescript
@deriving(Query.Table)
@name("users")
type user = {@primary @autoIncrement id: int, name: string}

let schema = Sqlite.schema("main", [users])

pub let main = (_args: array<string>): result<unit, Sql.sqlError> => {
  let db = Turso.connect("file:app.db")?
  db->Query.migrate(schema)?
  let _ = db->Query.run(Query.insert(users, {name: "Ana"}))?
  Console.log(db->Query.all(users)?)
  Ok()
}
```

## Install

```sh
hex add github.com/hex-dot-sh/turso-replica
```

The engine is built from source by `hex build`, so it needs [Rust](https://rustup.rs) and a C compiler; the first build takes a few minutes.

## The database

`Turso.t` is `Sqlite.t`: `Sql` and `Query` take it as any SQLite database, and a schema is written with `Sqlite.schema`. The URLs are SQLite's: `sqlite:app.db`, `file:app.db`, or `sqlite::memory:`.

- **MVCC mode** (the default). Transactions run at once. Two that change the same row conflict: the one that finds it fails with `Sql.Database` of code `SQLITE_BUSY_SNAPSHOT`. `Sql.isConflict` tells it, and `Sql.transaction(~retries=n)` runs the function again. The `sqlite3` tool cannot read a file in this mode.
- **WAL mode**, with `Turso.connect(url, ~mvcc=false)`. One transaction writes at a time, the others wait, and `sqlite3` reads the file. Opening a file in the other mode changes it and keeps its rows.
- **One program at a time opens a file.** Another gets a `Sql.Connection` error. The tasks of one program share it.
- **Migrations.** `hex db generate` writes them, and `Query.migrate` runs them when the program starts. `hex db migrate` and `hex db push` open a file with SQLite, not with Turso, so do not use them on a file in MVCC mode.

## Many databases

One database for each tenant, as many as the disk holds: a folder of files, each opened when it is used and closed when it has been still for a while.

```rescript
let tenants = Turso.Databases.connect(
  "data/tenants",
  ~prepare=db => db->Query.migrate(Tenant.schema),
)?

tenants->Turso.Databases.create("acme")?
let projects = tenants->Turso.Databases.use("acme", db =>
  db->Query.all(Tenant.projects)
)?
```

- **`use`** gives the function the database, which stays open while it runs. A name with no database is an error, never a new file; `has` tells beforehand.
- **`~prepare`** runs on each database at its first use after the program starts. After a deploy that changes the schema, `prepareAll` does the rest in the background, and returns those it failed on.
- **`~maxOpen`** (1000) databases are open at once, and one still for `~idleMs` (5 minutes) is closed. An open one takes about 0.3 MB; opening one again takes a few milliseconds.
- **Replication** is the folder's: see "A replica of a folder" below.
- **A whole program** is in [`examples/tenants`](examples/tenants): a tenant for each subdomain, a master database, and replicas.
- **No transaction covers two databases.** Create a tenant's database before its row in a database of all tenants, and remove the row first.

## Replication

One program writes, and others follow it. Each has its own file, so a replica answers a read with no network in between.

```rescript
let role =
  if Env.get("PRIMARY") == Some("1") {
    Turso.Writer({listen: "0.0.0.0:7000", token})
  } else {
    Turso.Replica({writer: "10.0.0.1:7000", token})
  }
let db = Turso.connect("file:app.db", ~replication=role)?
```

- **The writer** sends a transaction after it is safe in its own file, and does not wait for replicas. A commit that no replica has yet is lost if the writer's file is. It keeps up to `keep` bytes (64 MB) of the log it sent, in `app.db-replication/`, for replicas that come back.
- **A replica** applies whole transactions in the writer's order. A new one first takes a copy of the database, inside `connect`, which returns once the replica is as far as its writer. One that falls further behind than the writer keeps, as on a machine suspended for long, takes a new copy while it runs, and answers from the old rows until then. While the writer is away it answers from what it has and tries again.
- **A write on a replica** fails with `SQLITE_READONLY`, and the message names the writer. Sending the request on is up to the program.
- **`token`** is a secret both sides are given. It is proved without being sent.
- **TLS.** The writer takes `tls: {cert, key}` as PEM texts, and a replica `tls: {ca?, servername?}`. Without it rows cross the network as they are: use that on a private network only.
- **Reading your own write.** `Turso.position(db)` on the writer says how far it is, `Turso.Position.toString` puts it in a cookie or a header, and `Turso.waitFor(db, position, ~ms=5000)` on a replica waits until it is that far.
- **Health.** `Turso.replication(db)` gives the role, whether a replica is connected and ready, how long ago it heard the writer, and why it stopped if it did. `ready` is asked of the writer each time, so it is right on a machine just woken from a suspend; it takes up to a second when the replica is behind.
- **Migrations** run on the writer. `Query.migrate` on a replica waits for them.
- **Another writer** is made by hand: stop the writer, start a replica as `Turso.Writer`, and start the others with its address. Nothing stops two writers from running at once.
- The writer and its replicas must be built with the same version of this package.

### A replica of a folder

`Turso.Databases.connect` takes the same `~replication`. All databases of the folder go over one port and one connection for each replica.

```rescript
let tenants = Turso.Databases.connect(
  "data/tenants",
  ~replication=Turso.Replica({writer: "10.0.0.1:7400", token}),
  ~prepare=db => db->Query.migrate(Tenant.schema),
)?
```

- **It has the databases it uses**, not all of them, so it is no backup. The first `use` of one waits for its copy. It then follows the writer until it has been still for `~idleMs`. Its file stays, and the next `use` goes on from there.
- **`use` gives a database as far as the writer's.** When the writer does not answer it gives what is here, and `Turso.replication(db)` says it is not `ready`. A health check of the program answers with `Turso.Databases.status(tenants).connected`.
- **`create`, `remove` and writes** are the writer's to do, and an error on a replica. What the writer removes is deleted on the replicas as well, also on one that was away at the time. A writer that starts with an empty disk deletes nothing.
- **`has`** asks the writer about a name the replica does not have. `names` lists those that are here.
- **It needs a folder of its own.** One with other databases in it is refused, since the replica would replace them.
- **Deploy** a change of the schema to the writer first, run `prepareAll` there, and then deploy the replicas.

## Development

```sh
tests/run.sh       # each program in tests/, then the crate's tests
bench/write.sh     # writes per second beside SQLite
```

## License

MIT or Apache-2.0, at your choice: see `LICENSE-MIT` and `LICENSE-APACHE`.
