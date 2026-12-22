# city-records-watch

What did New York City change in its public records after publishing them? NYC Open Data
shows only the current copy. This Go service logs field, old value, new value, first seen.

## Measured

**First window: 37 minutes on 2026-12-22, one daily refresh of DOB violations.** Staten
Island, 69,595 rows, copies taken at 18:08 and 18:45 UTC ([results/dob-window.json](results/dob-window.json)).

| Over that window | Count |
|---|---|
| Existing records the city marked as updated | 1 |
| Of those, changed in a kept field | 1 (4 fields: an active violation was dismissed) |
| Records changed without being marked | 0 |
| Records added / missing | 1 / not testable: missing needs two later complete copies |

One window is very thin. It says nothing about how often the city edits old records.
Restaurant inspections and HPD violations did not refresh between copies: no result yet.

**Correctness** (`scripts/proof.sh`, 10,000 records per dataset): 600 each of edits,
formatting changes, deletions and additions in shuffled copies: **2,400 found, 0 missed,
0 false alarms** ([file](results/correctness.json)). Then the recorder was killed mid scan 3
times and every copy sent twice more: the same 2,400 events ([file](results/replay.json)).

**Load, GitHub Actions, 2 cores, 8 GB**, 1,000,000 made up events and 200,000 records, 16
concurrent requests, load tool on the same machine, three 30 second runs:

| | requests/s | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|
| Index only | 72, 73, 71 | 246, 246, 265 | 591, 579, 572 | 827, 811, 832 |
| Index and plan fix | 2525, 2568, 2471 | 5.8, 5.7, 5.9 | 10.6, 10.3, 10.9 | 12.9, 12.3, 13.8 |

The bottleneck was one request, `?kind=` for a rare kind (12 to 15 requests/s on its own).
An index alone changed nothing: pgx prepares statements, and Postgres reused one general
plan that walked all 1,000,000 events. Forcing a plan per value *and* the index fixed it;
either one alone did not ([before](results/load-before-plan-fix.txt), [after](results/load-after-plan-fix.txt)).

**Rolling update in kind**, 8 clients on new connections ([log](results/rolling.txt)):
**0 failed of 136,008** with a 5 second drain delay; 54 of 257,185 failed without it. One run
of each, on separate machines; the run with the delay was slower (1,511 requests/s against 2,857).

## Shape
```
NYC Open Data --> watcher --> NATS JetStream --> recorder --> Postgres <-- api --> /v1, /metrics
   (1 req/s)     (groups by key)  (at least once)  (compare, log)            (2 replicas)
```

## Run (Go 1.27 and Docker)

```
docker compose up -d --build                     # API 8080, Prometheus 9090, Grafana 3000
go run ./cmd/watcher -dataset dob-violations -save captures/a
go test ./...                                    # set TEST_DATABASE_URL for storage tests
```

`GET /v1/datasets`, `/v1/changes?dataset=&kind=&field=&limit=&cursor=`,
`/v1/records/{dataset}/{id}/history`, `/healthz`, `/readyz`, `/metrics`.

## How it decides

- **Missing** needs two scans in a row where rows read equal the city's count before and
  after, the data version did not move, and every key reached the recorder.
- **Replays** are harmless: a record remembers the last scan that saw it, and a unique key
  on events refuses a second copy.
- **Kinds**, first rule that fits: formatting only (spacing, case, date layout, trailing
  zeros); reopened (closed to open); date moved (one date to another); routine progress
  (a progress field on a record not closed); correction to an old record (a filled value
  overwritten, on a closed record or one over a year old); unknown.
- **Restaurant rows** have no identifier. The key is business, date, violation code and
  inspection type. Rows sharing a key are reported as counts, never as field edits.
- **Seals**: each day's events are hashed together with the previous day's hash, and
  `recorder -verify` recomputes them. This catches an edit made to the events table alone,
  and a broken log is never sealed again, so a later scan cannot hide it. Someone who can
  write the database can rewrite the seals too; only a hash kept elsewhere would show that.
- **Privacy**: columns are an explicit list. No owner, respondent, officer, business name,
  phone or apartment columns. Free text is stored as a short digest.

## Limits

- Slices: DOB and HPD are Staten Island only, chosen for size before any result.
- A change that is made and undone between two copies is never seen.
- The kinds are rules on field values, not the agency's reason. In the first window the
  dismissal also added a `*` to the violation number, which the rules labelled a correction.
- One recorder at a time, to keep order. The chart's Postgres and NATS are for testing.
- The city replaces an edited DOB row (new internal id and creation time), so
  `:created_at` cannot separate new records from edited ones there.

Prior work: [datanews/catalog](https://github.com/datanews/catalog) keeps copies of Socrata data on S3.
