// Package store keeps the last known copy of each record and the append only
// log of changes in Postgres.
package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

//go:embed schema.sql
var schema string

type Store struct{ DB *pgxpool.Pool }

func Open(ctx context.Context, url string) (*Store, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	// pgx prepares statements. After a few runs Postgres may then reuse one
	// general plan, which walks the whole log to find a rare kind of change.
	config.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_custom_plan"
	db, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	return &Store{DB: db}, nil
}

// Migrate waits up to a minute for the database, so a service started
// alongside it does not crash and back off.
func (s *Store) Migrate(ctx context.Context) error {
	deadline := time.Now().Add(time.Minute)
	for {
		_, err := s.DB.Exec(ctx, schema)
		if err == nil || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// scanContext is what a scan is compared against.
type scanContext struct {
	first    bool
	previous time.Time // start of the last complete scan
	seen     time.Time
}

func context_(ctx context.Context, tx pgx.Tx, meta capture.Meta) (scanContext, error) {
	out := scanContext{}
	var err error
	if out.seen, err = time.Parse(time.RFC3339, meta.Started); err != nil {
		return out, fmt.Errorf("scan start %q: %w", meta.Started, err)
	}
	var previous string
	err = tx.QueryRow(ctx, `SELECT scan FROM scans WHERE dataset=$1 AND scan<$2 AND done AND complete
		ORDER BY scan DESC LIMIT 1`, meta.Dataset, meta.Started).Scan(&previous)
	if errors.Is(err, pgx.ErrNoRows) {
		out.first = true
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out.previous, err = time.Parse(time.RFC3339, previous)
	return out, err
}

func openScan(ctx context.Context, tx pgx.Tx, meta capture.Meta) error {
	body, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO scans (dataset, scan, meta) VALUES ($1,$2,$3)
		ON CONFLICT DO NOTHING`, meta.Dataset, meta.Started, body)
	return err
}

func load(ctx context.Context, tx pgx.Tx, query string, args ...any) (map[string]*track.State, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*track.State{}
	for rows.Next() {
		var st track.State
		var body []byte
		if err := rows.Scan(&st.Key, &body, &st.LastScan, &st.Missed); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &st.Rows); err != nil {
			return nil, err
		}
		out[st.Key] = &st
	}
	return out, rows.Err()
}

func save(ctx context.Context, tx pgx.Tx, name string, states []track.State) error {
	keys := make([]string, len(states))
	bodies := make([]string, len(states))
	scans := make([]string, len(states))
	missed := make([]int32, len(states))
	for i, st := range states {
		body, err := json.Marshal(st.Rows)
		if err != nil {
			return err
		}
		keys[i], bodies[i], scans[i], missed[i] = st.Key, string(body), st.LastScan, int32(st.Missed)
	}
	_, err := tx.Exec(ctx, `INSERT INTO records (dataset, key, rows, last_scan, missed)
		SELECT $1, k, r::jsonb, s, m FROM unnest($2::text[], $3::text[], $4::text[], $5::int[]) AS t(k,r,s,m)
		ON CONFLICT (dataset, key) DO UPDATE
		SET rows=excluded.rows, last_scan=excluded.last_scan, missed=excluded.missed`,
		name, keys, bodies, scans, missed)
	return err
}

func logChanges(ctx context.Context, tx pgx.Tx, meta capture.Meta, changes []track.Change) error {
	if len(changes) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, c := range changes {
		batch.Queue(`INSERT INTO events (dataset, key, scan, field, old, new, kind, seen_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$3) ON CONFLICT DO NOTHING`,
			meta.Dataset, c.Key, meta.Started, c.Column, c.Old, c.New, c.Kind)
	}
	return tx.SendBatch(ctx, batch).Close()
}

type tally struct{ seen, touched, changed, touchedChanged, added int }

func (t *tally) add(sc scanContext, rec capture.Record, changes []track.Change, known bool) {
	t.seen++
	if sc.first {
		return
	}
	if !known {
		t.added++
		return
	}
	updated, err := time.Parse(time.RFC3339, rec.Updated)
	touched := err == nil && updated.After(sc.previous)
	if touched {
		t.touched++
	}
	if len(changes) > 0 {
		t.changed++
		if touched {
			t.touchedChanged++
		}
	}
}

// ApplyBatch records one message of observations in one transaction.
func (s *Store) ApplyBatch(ctx context.Context, meta capture.Meta, records []capture.Record) error {
	d, err := dataset.ByName(meta.Dataset)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := openScan(ctx, tx, meta); err != nil {
			return err
		}
		sc, err := context_(ctx, tx, meta)
		if err != nil {
			return err
		}
		keys := make([]string, len(records))
		for i, r := range records {
			keys[i] = r.Key
		}
		known, err := load(ctx, tx, `SELECT key, rows, last_scan, missed FROM records
			WHERE dataset=$1 AND key = ANY($2) FOR UPDATE`, meta.Dataset, keys)
		if err != nil {
			return err
		}
		var states []track.State
		var changes []track.Change
		var counts tally
		for _, rec := range records {
			before := known[rec.Key]
			if before != nil && before.LastScan >= meta.Started {
				continue
			}
			next, found := track.Observe(d, meta.Started, sc.seen, before, rec, sc.first)
			states = append(states, next)
			changes = append(changes, found...)
			counts.add(sc, rec, found, before != nil)
		}
		if err := save(ctx, tx, meta.Dataset, states); err != nil {
			return err
		}
		if err := logChanges(ctx, tx, meta, changes); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE scans SET seen=seen+$3, touched=touched+$4, changed=changed+$5,
			touched_changed=touched_changed+$6, added=added+$7 WHERE dataset=$1 AND scan=$2`,
			meta.Dataset, meta.Started, counts.seen, counts.touched, counts.changed,
			counts.touchedChanged, counts.added)
		return err
	})
}

// FinishScan closes a scan. Records are counted as absent only when the scan
// read every row the city reported and every one of its keys was applied here.
func (s *Store) FinishScan(ctx context.Context, meta capture.Meta, keys int) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := openScan(ctx, tx, meta); err != nil {
			return err
		}
		var done bool
		var seen int
		if err := tx.QueryRow(ctx, `SELECT done, seen FROM scans WHERE dataset=$1 AND scan=$2 FOR UPDATE`,
			meta.Dataset, meta.Started).Scan(&done, &seen); err != nil {
			return err
		}
		if done {
			return nil
		}
		// Checked before this scan's own events join the sealed ones.
		broken := verify(ctx, tx)
		if broken != nil && !errors.Is(broken, errBroken) {
			return broken
		}
		complete := meta.Complete() && seen == keys
		missedOnce := 0
		if complete {
			absent, err := load(ctx, tx, `SELECT key, rows, last_scan, missed FROM records
				WHERE dataset=$1 AND last_scan<$2 ORDER BY key FOR UPDATE`, meta.Dataset, meta.Started)
			if err != nil {
				return err
			}
			if missedOnce, err = markAbsent(ctx, tx, meta, absent); err != nil {
				return err
			}
		}
		body, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE scans SET done=true, complete=$3, meta=$4, missed_once=$5
			WHERE dataset=$1 AND scan=$2`, meta.Dataset, meta.Started, complete, body, missedOnce); err != nil {
			return err
		}
		if broken != nil {
			// Sealing again would hide the edit, so the old seals stay.
			slog.Error("log not sealed", "error", broken)
			return nil
		}
		return reseal(ctx, tx)
	})
}

func markAbsent(ctx context.Context, tx pgx.Tx, meta capture.Meta, absent map[string]*track.State) (int, error) {
	var states []track.State
	var changes []track.Change
	once := 0
	for _, key := range sortedKeys(absent) {
		next, found := track.Miss(meta.Started, *absent[key])
		states = append(states, next)
		changes = append(changes, found...)
		if next.Missed == 1 {
			once++
		}
	}
	if err := save(ctx, tx, meta.Dataset, states); err != nil {
		return once, err
	}
	return once, logChanges(ctx, tx, meta, changes)
}
