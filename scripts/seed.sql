-- Made up rows for load testing only: 200,000 records and 1,000,000 events.
-- "reappeared" is rare on purpose, as such a kind is in real life.
INSERT INTO records (dataset, key, rows, last_scan)
SELECT 'dob-violations', g::text, jsonb_build_array(jsonb_build_object('isn_dob_bis_viol', g::text)), 's'
FROM generate_series(1, 200000) g;
INSERT INTO events (dataset, key, scan, field, old, new, kind, seen_at)
SELECT CASE WHEN g % 10 = 0 THEN 'restaurant-inspections' ELSE 'dob-violations' END,
  (g % 200000 + 1)::text, 's' || (g / 200000), 'violation_category', 'a', 'b',
  CASE WHEN g % 50000 = 0 THEN 'reappeared' WHEN g % 3 = 0 THEN 'unknown' ELSE 'routine progress' END,
  '2026-12-01T00:00:00Z'
FROM generate_series(1, 1000000) g;
ANALYZE;
