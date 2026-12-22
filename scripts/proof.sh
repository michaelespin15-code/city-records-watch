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
go build -o bin/ ./cmd/watcher ./cmd/recorder ./cmd/plant
./bin/plant -from "$from" -out "$work"
sql() { docker exec -i "$PGCONTAINER" psql -q -U postgres -v ON_ERROR_STOP=1 -c "$1"; }
send() { for dir in "$from" "$work/scan2" "$work/scan3"; do ./bin/watcher -replay "$dir"; done; }

sql "DROP DATABASE IF EXISTS clean" ; sql "CREATE DATABASE clean"
for dir in "$from" "$work/scan2" "$work/scan3"; do
  ./bin/watcher -replay "$dir"
  ./bin/recorder -drain -db "$DB_BASE/clean"
done
./bin/recorder -db "$DB_BASE/clean" -dump "$work/clean.jsonl"
./bin/recorder -db "$DB_BASE/clean" -report results/planted-report.json
./bin/recorder -db "$DB_BASE/clean" -verify
./bin/plant -score "$work/plant.json" -events "$work/clean.jsonl" | tee results/correctness.json
sql "DROP DATABASE clean"

sql "DROP DATABASE IF EXISTS killed" ; sql "CREATE DATABASE killed"
kills=0
for round in 1 2 3; do
  for dir in "$from" "$work/scan2" "$work/scan3"; do
    ./bin/watcher -replay "$dir" &
    sender=$!
    if [ "$round" = 1 ]; then
      ./bin/recorder -db "$DB_BASE/killed" 2>/dev/null &
      recorder=$!
      sleep 7
      kill -9 $recorder && kills=$((kills + 1))
      wait $recorder 2>/dev/null || true
    fi
    ./bin/recorder -drain -db "$DB_BASE/killed" &
    drain=$!
    wait $sender
    wait $drain
    ./bin/recorder -drain -db "$DB_BASE/killed"
  done
done
./bin/recorder -db "$DB_BASE/killed" -dump "$work/killed.jsonl"
sql "DROP DATABASE killed"
same=false
cmp -s "$work/clean.jsonl" "$work/killed.jsonl" && same=true
printf '{"recorder_kills": %d, "extra_full_replays": 2, "events_clean": %d, "events_after_kills_and_replays": %d, "identical": %s}\n' \
  "$kills" "$(wc -l < "$work/clean.jsonl")" "$(wc -l < "$work/killed.jsonl")" "$same" | tee results/replay.json
$same
