#!/usr/bin/env bash
# Correctness proof against local Postgres and NATS. Give it a saved copy:
#   scripts/proof.sh CAPTURE_DIR
# It plants changes in copies, runs them once cleanly, then again in a second
# database with the recorder killed mid batch and everything sent twice.
# Needs DB_BASE (postgres://user:pass@host:port), NATS_URL and PGCONTAINER.
set -euo pipefail
cd "$(dirname "$0")/.."
from=$1
work=$(mktemp -d)
recorder=
trap '[ -n "$recorder" ] && kill "$recorder" 2>/dev/null || true' EXIT
go build -o bin/ ./cmd/watcher ./cmd/recorder ./cmd/plant
./bin/plant -from "$from" -out "$work" -limit 10000
sql() { docker exec -i "$PGCONTAINER" psql -q -U postgres -v ON_ERROR_STOP=1 -c "$1"; }
scans=("$work/scan1" "$work/scan2" "$work/scan3")
# records applied by scans that have not reached their end marker
midway() { docker exec "$PGCONTAINER" psql -At -U postgres -d killed -c "SELECT coalesce(sum(seen),0) FROM scans WHERE NOT done" 2>/dev/null || echo 0; }

# The queue holds only a few scans' worth, so the recorder runs while the
# watcher sends, as it does in service.
record() { ./bin/recorder -db "$DB_BASE/$1" 2>/dev/null & recorder=$!; }
finish() { # database: wait for the sender, empty the queue, stop the recorder
  wait "$sender"
  ./bin/recorder -drain -db "$DB_BASE/$1"
  kill "$recorder"
  wait "$recorder" 2>/dev/null || true
}
send() { ./bin/watcher -replay "$1" & sender=$!; }

sql "DROP DATABASE IF EXISTS clean" ; sql "CREATE DATABASE clean"
for dir in "${scans[@]}"; do
  send "$dir"
  record clean
  finish clean
done
./bin/recorder -db "$DB_BASE/clean" -dump "$work/clean.jsonl"
./bin/recorder -db "$DB_BASE/clean" -report results/planted-report.json
./bin/recorder -db "$DB_BASE/clean" -verify
./bin/plant -score "$work/plant.json" -events "$work/clean.jsonl" | tee results/correctness.json
sql "DROP DATABASE clean"

sql "DROP DATABASE IF EXISTS killed" ; sql "CREATE DATABASE killed"
kills=0
killed_at=()
for round in 1 2 3; do
  for dir in "${scans[@]}"; do
    send "$dir"
    record killed
    if [ "$round" = 1 ]; then
      n=0
      for _ in $(seq 600); do
        n=$(midway)
        [ "${n:-0}" -gt 0 ] && break
        sleep 0.1
      done
      kill -9 "$recorder"
      wait "$recorder" 2>/dev/null || true
      if [ "${n:-0}" -gt 0 ]; then kills=$((kills + 1)); killed_at+=("$n"); fi
      record killed
    fi
    finish killed
  done
done
./bin/recorder -db "$DB_BASE/killed" -dump "$work/killed.jsonl"
sql "DROP DATABASE killed"
same=false
cmp -s "$work/clean.jsonl" "$work/killed.jsonl" && same=true
at=$(IFS=,; echo "${killed_at[*]}")
printf '{"recorder_kills_mid_scan": %d, "records_applied_when_killed": [%s], "extra_full_replays": 2, "events_clean": %d, "events_after_kills_and_replays": %d, "identical": %s}\n' \
  "$kills" "$at" "$(wc -l < "$work/clean.jsonl")" "$(wc -l < "$work/killed.jsonl")" "$same" | tee results/replay.json
$same
