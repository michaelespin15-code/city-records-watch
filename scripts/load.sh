#!/usr/bin/env bash
# Three load runs without the two list indexes, then three with them. Needs DATABASE_URL, psql and go.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/api ./cmd/loadgen ./cmd/recorder
./bin/api -listen 127.0.0.1:8080 2>bin/api.log & api=$!
trap 'kill $api' EXIT
for _ in $(seq 50); do curl -sf http://127.0.0.1:8080/readyz >/dev/null && break; sleep 0.2; done
psql "$DATABASE_URL" -q -v ON_ERROR_STOP=1 -f scripts/seed.sql
echo "machine: $(nproc) cores, $(awk '/MemTotal/ {printf "%.0f GB", $2/1048576}' /proc/meminfo)"
paths='/v1/changes?limit=100,/v1/changes?dataset=restaurant-inspections&limit=100,/v1/changes?kind=reappeared,/v1/records/dob-violations/777/history,/v1/datasets'
explain() {
  for where in "kind = 'reappeared'" "dataset = 'restaurant-inspections'" "dataset = 'dob-violations' AND key = '777'"; do
    echo "plan: $where"
    psql "$DATABASE_URL" -At -c "EXPLAIN (ANALYZE, COSTS OFF) SELECT * FROM events WHERE id > 0 AND $where ORDER BY id LIMIT 101" |
      grep -E 'Scan|Sort|Rows Removed|Execution'
  done
}
measure() {
  echo "== $1"
  explain
  echo "plan the server may reuse for any kind:"
  psql "$DATABASE_URL" -At -c "SET plan_cache_mode = force_generic_plan" \
    -c "PREPARE page(bigint, text) AS SELECT * FROM events WHERE id > \$1 AND kind = \$2 ORDER BY id LIMIT 101" \
    -c "EXPLAIN (ANALYZE, COSTS OFF) EXECUTE page(0, 'reappeared')" | grep -E 'Scan|Sort|Rows Removed|Execution'
  # each path on its own shows which one is slow
  for path in ${paths//,/ }; do
    echo "alone: $path $(./bin/loadgen -paths "$path" -workers 16 -duration 5s)"
  done
  for run in 1 2 3; do
    ./bin/loadgen -paths "$paths" -workers 16 -duration 30s
  done
}
psql "$DATABASE_URL" -q -c 'DROP INDEX IF EXISTS events_by_kind, events_by_dataset'
measure "without the indexes"
psql "$DATABASE_URL" -q -c 'CREATE INDEX events_by_kind ON events (kind, id)' -c 'CREATE INDEX events_by_dataset ON events (dataset, id)' -c 'ANALYZE events'
measure "with the indexes"
