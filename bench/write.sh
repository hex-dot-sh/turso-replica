#!/usr/bin/env bash
# Write benchmark: the A/B of `Sqlite` and `Turso` on one file,
# with no HTTP server and no Docker. WORKERS workers (8) each run write
# transactions for DURATION seconds: `insert` inserts one row per
# transaction, and `update` reads one of 10,000 rows and writes it back
# (running again on a conflict). `Sqlite` (its file in WAL mode) and
# `Turso` in WAL mode have one writer at a time; `Turso` in MVCC mode
# writes at once. Both engines keep `synchronous` at FULL. `turso-writer`
# is `Turso` in MVCC mode as the writer of a replication with no replica,
# for the A/B of what capturing its log costs; ENGINES picks the
# engines (`sqlite turso-wal turso` unless given).
#
#   bench/write.sh
#   DURATION=3 ROUNDS=3 WORKERS=8 bench/write.sh
#   ENGINES="turso turso-writer" bench/write.sh
#
# Prints transactions per second, CPU seconds and peak RSS per engine and
# test, the median of ROUNDS rounds.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
seconds=${DURATION:-3}
seconds=${seconds%s}
rounds=${ROUNDS:-3}
workers=${WORKERS:-8}
engines=${ENGINES:-sqlite turso-wal turso}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

(cd "$here/write" && "${HEX:-hex}" build --release >/dev/null)
binary=$here/write/bench-write

# One run: transactions, user and system seconds, peak RSS in bytes.
sample() {
    local engine=$1 test=$2
    rm -rf "$work"/run.db*
    local flag=-v
    [[ $(uname -s) == Darwin ]] && flag=-l
    DB_PATH="$work/run.db" /usr/bin/time "$flag" "$binary" "$engine" "$test" "$seconds" "$workers" \
        >"$work/out" 2>"$work/err" || { cat "$work/err" >&2; exit 1; }
    local n
    n=$(awk '/^[0-9]+$/ { n = $1 } END { print n + 0 }' "$work/out")
    if [[ $(uname -s) == Darwin ]]; then
        awk -v n="$n" '$2 == "real" { u = $3; s = $5 } /maximum resident set size/ { m = $1 }
            END { printf "%d %.3f %.3f %d\n", n, u, s, m }' "$work/err"
    else
        awk -v n="$n" '/User time/ { u = $NF } /System time/ { s = $NF } /Maximum resident/ { m = $NF * 1024 }
            END { printf "%d %.3f %.3f %d\n", n, u, s, m }' "$work/err"
    fi
}

printf '%-12s %-7s %12s %8s %8s %8s\n' engine test "txn/s" user sys "RSS MB"
for test in insert update; do
    for engine in $engines; do
        rm -f "$work/samples"
        for _ in $(seq 1 "$rounds"); do
            sample "$engine" "$test" >>"$work/samples"
        done
        sort -n "$work/samples" | awk -v r="$rounds" -v s="$seconds" -v e="$engine" -v t="$test" '
            NR == int((r + 1) / 2) {
                printf "%-12s %-7s %12.0f %8.2f %8.2f %8.1f\n", e, t, $1 / s, $2, $3, $4 / 1048576
            }'
    done
done
