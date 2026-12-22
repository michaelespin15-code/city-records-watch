#!/usr/bin/env bash
# Three load runs against a seeded database. Needs DATABASE_URL, psql and go.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/api ./cmd/loadgen ./cmd/recorder
./bin/api -listen 127.0.0.1:8080 2>bin/api.log & api=$!
trap 'kill $api' EXIT
for _ in $(seq 50); do curl -sf http://127.0.0.1:8080/readyz >/dev/null && break; sleep 0.2; done
psql "$DATABASE_URL" -q -v ON_ERROR_STOP=1 -f scripts/seed.sql
echo "machine: $(nproc) cores, $(awk '/MemTotal/ {printf "%.0f GB", $2/1048576}' /proc/meminfo)"
paths='/v1/changes?limit=100,/v1/changes?dataset=restaurant-inspections&limit=100,/v1/changes?kind=reappeared,/v1/records/dob-violations/777/history,/v1/datasets'
for run in 1 2 3; do
  ./bin/loadgen -paths "$paths" -workers 16 -duration 30s
done
curl -s http://127.0.0.1:8080/metrics | grep -E '_(sum|count)\{'
