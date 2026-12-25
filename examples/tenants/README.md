# A database for each tenant

`acme.example.com` and `bo.example.com` are served by one program, and each has a database of its own. No query says `where tenant_id = ...`, since there is nothing else in the file. The same program runs as the writer or as one of its replicas.

- `src/tables.hex`: the master database, with a row for each tenant, and the database of a tenant.
- `src/config.hex`: the settings, and which side of the replication this server is.
- `src/app.hex`: the routes. `inTenant` picks the database from the subdomain.

## Run it

```sh
hex build
export TOKEN=both-sides-know ADMIN_TOKEN=admins-secret

PORT=8080 DATA=data-writer ./tenants
PORT=8081 DATA=data-replica WRITER=127.0.0.1 ./tenants   # in another terminal
```

```sh
curl -H "Authorization: Bearer admins-secret" -d "Acme Ltd" localhost:8080/tenants/acme
curl -H "Host: acme.example.com" -d "hello" localhost:8080/notes
curl -H "Host: acme.example.com" localhost:8081/notes   # read on the replica
```

After a change to a table, `hex db generate` writes the migration. Deploy the writer first, then the replicas.

## What it shows

- **A tenant is made** by creating its database and then its row in the master, and removed the other way round. No transaction covers both.
- **Writes go to the writer.** A replica answers them with 503. With `PRIMARY_REGION` set it adds `fly-replay`, with which Fly.io sends the request to that region instead.
- **A user reads their own writes.** A write answers with a cookie that says how far the writer was, and a replica waits for that, for up to a second.
- **`/health`** is 503 on a replica whose writer does not answer.

## Before you use it for real

- Nothing here says who a user is. Check that they belong to the tenant of the subdomain, in `inTenant`.
- Whoever has `TOKEN` can read every tenant. Keep the replication ports (7400 and 7401) on a private network, or give both sides `tls`.
- A replica has only the tenants used on it, so it is no backup.
