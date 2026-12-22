#!/usr/bin/env bash
# Rebuild one dataset's change log from saved copies, oldest first, in an
# empty database, and write the counts.
#   scripts/window.sh dob-violations ../captures/t0 ../captures/t1
# A new copy: bin/watcher -dataset dob-violations -save ../captures/t2 -nats ''
# Needs DB_BASE, NATS_URL and PGCONTAINER.
set -euo pipefail
cd "$(dirname "$0")/.."
dataset=$1
shift
go build -o bin/ ./cmd/watcher ./cmd/recorder
sql() { docker exec "$PGCONTAINER" psql -q -U postgres -v ON_ERROR_STOP=1 -c "$1"; }
sql "DROP DATABASE IF EXISTS copies"
sql "CREATE DATABASE copies"
for dir in "$@"; do
  ./bin/watcher -dataset "$dataset" -replay "$dir"
  ./bin/recorder -drain -db "$DB_BASE/copies"
done
./bin/recorder -db "$DB_BASE/copies" -verify
./bin/recorder -db "$DB_BASE/copies" -report "results/${dataset%%-*}-window.json"
sql "DROP DATABASE copies"
