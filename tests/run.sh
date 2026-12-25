#!/usr/bin/env bash
# Builds each program in tests/ on this package, runs it, and compares what
# it prints with expected.txt. Then the package's own examples and the tests
# of the crate.
#
#   tests/run.sh             # with `hex` on the PATH, or HEX=/path/to/hex
#   tests/run.sh --release   # optimized builds
#
# A `hex` built from its source has no `hex-ffi` beside it: give
# HEX_FFI_DIR=<hex>/crates/hex-ffi.
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
hex=${HEX:-hex}
work=$(mktemp -d)
failed=0
trap 'rm -rf "$work"' EXIT
export HEX_LEAK_CHECK=1

ok() { printf 'ok    %s\n' "$1"; }
bad() { printf 'FAIL  %s\n' "$1"; failed=1; }
# same NAME EXPECTED ACTUAL
same() {
    if diff -u "$2" "$3" >"$work/diff"; then ok "$1"; else bad "$1"; cat "$work/diff"; fi
}
build() { (cd "$here/$1" && "$hex" build "${@:2}") >"$work/$1.build" 2>&1; }
# mode FILE: byte 18 of the header, 255 in MVCC mode and 2 in WAL mode.
mode() { od -An -tu1 -j18 -N1 "$1" | tr -d ' '; }

programs=(driver tasks writer query replicated clients databases)
# The first build compiles the crate; the others then only link it.
build driver "$@" || { cat "$work/driver.build"; exit 1; }
for name in "${programs[@]:1}"; do build "$name" "$@" & done
wait
for name in "${programs[@]}"; do
    grep -q '^error' "$work/$name.build" && { bad "build $name"; cat "$work/$name.build"; exit 1; }
done

for wal in 0 1; do
    WAL=$wal TEST_DB="file:$work/hits$wal.db" "$here/driver/driver" >"$work/out" 2>&1
    same "driver, WAL=$wal" "$here/driver/expected.txt" "$work/out"
done
[[ $(mode "$work/hits0.db") == 255 && $(mode "$work/hits1.db") == 2 ]] \
    && ok "a file keeps its mode" || bad "a file keeps its mode"

"$here/tasks/tasks" "$work" >"$work/out" 2>&1
same "transactions at once" "$here/tasks/expected.txt" "$work/out"

tls=$here/../native/tests/tls
"$here/writer/writer" "$work" "$tls/server.pem" "$tls/server-key.pem" "$tls/ca.pem" >"$work/raw" 2>&1
sed "s|$work|DIR|g" "$work/raw" >"$work/out"
same "a writer, plain and over TLS" "$here/writer/expected.txt" "$work/out"

"$here/query/query" >"$work/out" 2>&1
same "Query gives what it gives on SQLite" "$here/query/expected.txt" "$work/out"

mkdir "$work/data"
"$here/replicated/replicated" "$work/data" >"$work/out" 2>&1
same "a replica follows its writer" "$here/replicated/expected.txt" "$work/out"

"$here/databases/databases" "$work/tenants" >"$work/out" 2>&1
same "many databases in a folder" "$here/databases/expected.txt" "$work/out"

# examples/tenants: a writer and a replica, two programs. Prints the status
# and the body of each answer.
tenants() {
    local web=$((20000 + RANDOM % 20000)) token="Authorization: Bearer admins-secret"
    local jar=$work/jar
    export TOKEN=both-sides-know ADMIN_TOKEN=admins-secret PRIMARY_REGION=sin
    export REPLICATION_PORT=$((web + 10))
    ask() { printf '%s\n' "$1"; curl -s -m 10 -w '  %{http_code}\n' "${@:2}"; }
    of() { ask "$1" -H "Host: $2.example.com" "${@:3}"; }
    up() { for _ in $(seq 200); do curl -s -m 2 "$1/health" >/dev/null && return; sleep 0.05; done; echo "$1 is not up"; }
    local w=http://127.0.0.1:$web r=http://127.0.0.1:$((web + 1))
    PORT=$web DATA=$work/w "$here/../examples/tenants/tenants" >"$work/w.log" 2>&1 &
    local writer=$!
    up "$w"
    PORT=$((web + 1)) DATA=$work/r WRITER=127.0.0.1 "$here/../examples/tenants/tenants" >"$work/r.log" 2>&1 &
    local replica=$!
    up "$r"
    ask "no admin" -d "Acme Ltd" "$w/tenants/acme"
    ask "make acme" -H "$token" -d "Acme Ltd" "$w/tenants/acme"
    ask "make bo" -H "$token" -d "Bo's Shop" "$w/tenants/bo"
    ask "again" -H "$token" -d "Bo's Shop" "$w/tenants/bo"
    ask "a wrong name" -H "$token" -d "x" "$w/tenants/Bo.x"
    of "acme writes" acme -c "$jar" -d "of acme" "$w/notes"
    of "bo writes" bo -d "of bo" "$w/notes"
    # Its own write, though it asks the replica at once.
    of "acme reads on the replica" acme -b "$jar" "$r/notes"
    for i in 1 2 3; do
        curl -s -c "$jar" -H "Host: acme.example.com" -d "more $i" "$w/notes" >/dev/null
        curl -s -b "$jar" -H "Host: acme.example.com" "$r/notes" | grep -c "more $i"
    done
    of "bo has its own" bo "$w/notes"
    of "nobody" nobody "$r/notes"
    of "a write on the replica" acme -d "no" "$r/notes"
    curl -s -D - -o /dev/null -H "Host: acme.example.com" -d "no" "$r/notes" | grep -i fly-replay | tr -d '\r'
    ask "remove acme" -H "$token" -X DELETE "$w/tenants/acme"
    of "acme is gone" acme "$w/notes"
    for _ in $(seq 100); do [[ $(curl -s -o /dev/null -w '%{http_code}' -H "Host: acme.example.com" "$r/notes") == 404 ]] && break; sleep 0.05; done
    of "on the replica too" acme "$r/notes"
    ask "health" "$r/health"
    kill "$writer"; wait "$writer" 2>/dev/null
    ask "the writer is away" "$r/health"
    kill "$replica"; wait "$replica" 2>/dev/null
}
if (cd "$here/../examples/tenants" && "$hex" build "$@") >"$work/tenants.build" 2>&1; then
    (tenants) >"$work/out" 2>&1
    same "examples/tenants, a writer and a replica" "$here/tenants.expected.txt" "$work/out"
else
    bad "build examples/tenants"; cat "$work/tenants.build"
fi

# Six tasks that migrate one new database at once run each migration once.
printf 'migrated, migrated, migrated, migrated, migrated, migrated\nproject template\nran clients/tenant 0001_init\n' >"$work/want"
for at in memory "$work/data"; do
    "$here/clients/clients" tasks "$at" bo >"$work/out" 2>&1
    same "migrations from six tasks, ${at##*/}" "$work/want" "$work/out"
done
# One program at a time opens a file.
"$here/clients/clients" empty "$work/data" cy >/dev/null 2>&1
"$here/clients/clients" hold "sqlite:$work/data/cy.db" "$work/held" >/dev/null 2>&1 &
held=$!
for _ in $(seq 100); do [[ -e $work/held ]] && break; sleep 0.05; done
if "$here/clients/clients" migrate "sqlite:$work/data/cy.db" >"$work/out" 2>&1; then
    bad "a second program is refused the file"
elif grep -q 'another program has it open; Turso lets one program open a file at a time' "$work/out"; then
    ok "a second program is refused the file"
else
    bad "a second program is refused the file"; cat "$work/out"
fi
kill "$held"; wait "$held" 2>/dev/null

# `hex-ffi` comes with `hex`: beside its binary, or HEX_FFI_DIR.
bin=$(command -v "$hex")
ffi=${HEX_FFI_DIR:-$(cd "$(dirname "$(readlink -f "$bin")")" && pwd)/hex-ffi}
(cd "$here/../native" && cargo test --quiet --config "patch.crates-io.hex-ffi.path=\"$ffi\"") >"$work/out" 2>&1 \
    && ok "the crate: $(grep -Eo '[1-9][0-9]* passed' "$work/out" | head -1)" || { bad "the crate"; tail -40 "$work/out"; }
exit "$failed"
