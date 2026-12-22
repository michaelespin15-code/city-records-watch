package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

func sortedKeys(m map[string]*track.State) []string { return slices.Sorted(maps.Keys(m)) }

// Filter narrows a list of events. After is the last id of the previous page.
type Filter struct {
	Dataset, Kind, Field, Key string
	After                     int64
	Limit                     int
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func events(ctx context.Context, q querier, f Filter) ([]track.Event, error) {
	args := []any{f.After}
	where := []string{"id > $1"}
	for _, c := range []struct{ column, value string }{
		{"dataset", f.Dataset}, {"kind", f.Kind}, {"field", f.Field}, {"key", f.Key},
	} {
		if c.value != "" {
			args = append(args, c.value)
			where = append(where, fmt.Sprintf("%s = $%d", c.column, len(args)))
		}
	}
	query := "SELECT id, dataset, key, scan, field, old, new, kind, seen_at FROM events WHERE " +
		strings.Join(where, " AND ") + " ORDER BY id"
	if f.Limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", f.Limit)
	}
	return collect(ctx, q, query, args...)
}

// sealable is every event except those of a scan still being applied, by day.
func sealable(ctx context.Context, q querier) ([]track.Event, error) {
	return collect(ctx, q, `SELECT id, dataset, key, scan, field, old, new, kind, seen_at FROM events e
		WHERE NOT EXISTS (SELECT 1 FROM scans s WHERE s.dataset=e.dataset AND s.scan=e.scan AND NOT s.done)
		ORDER BY seen_at, id`)
}

func collect(ctx context.Context, q querier, query string, args ...any) ([]track.Event, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []track.Event{}
	for rows.Next() {
		var e track.Event
		if err := rows.Scan(&e.ID, &e.Dataset, &e.Key, &e.Scan, &e.Column, &e.Old, &e.New, &e.Kind, &e.SeenAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Events(ctx context.Context, f Filter) ([]track.Event, error) {
	return events(ctx, s.DB, f)
}

// History is every change to one record and its last known copy.
func (s *Store) History(ctx context.Context, name, key string) ([]capture.Row, []track.Event, error) {
	var body []byte
	err := s.DB.QueryRow(ctx, "SELECT rows FROM records WHERE dataset=$1 AND key=$2", name, key).Scan(&body)
	if err != nil {
		return nil, nil, err
	}
	var rows []capture.Row
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, nil, err
	}
	changes, err := s.Events(ctx, Filter{Dataset: name, Key: key})
	return rows, changes, err
}

type ScanReport struct {
	Dataset        string       `json:"dataset"`
	Meta           capture.Meta `json:"meta"`
	Done           bool         `json:"done"`
	Complete       bool         `json:"complete"`
	Records        int          `json:"records_seen"`
	Touched        int          `json:"records_marked_updated"`
	Changed        int          `json:"records_changed"`
	TouchedChanged int          `json:"records_marked_updated_and_changed"`
	Added          int          `json:"records_added"`
	MissedOnce     int          `json:"records_absent_once"`
}

func (s *Store) Scans(ctx context.Context) ([]ScanReport, error) {
	rows, err := s.DB.Query(ctx, `SELECT dataset, meta, done, complete, seen, touched, changed,
		touched_changed, added, missed_once FROM scans ORDER BY dataset, scan`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ScanReport{}
	for rows.Next() {
		var r ScanReport
		var body []byte
		if err := rows.Scan(&r.Dataset, &body, &r.Done, &r.Complete, &r.Records, &r.Touched,
			&r.Changed, &r.TouchedChanged, &r.Added, &r.MissedOnce); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &r.Meta); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Count is one line of a summary of the log.
type Count struct {
	Dataset string `json:"dataset"`
	Scan    string `json:"scan"`
	Kind    string `json:"kind"`
	Field   string `json:"field"`
	Events  int    `json:"events"`
}

func (s *Store) Summary(ctx context.Context) ([]Count, error) {
	rows, err := s.DB.Query(ctx, `SELECT dataset, scan, kind, field, count(*) FROM events
		GROUP BY 1,2,3,4 ORDER BY 1,2,3,4`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Count])
}

func reseal(ctx context.Context, tx pgx.Tx) error {
	all, err := sealable(ctx, tx)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM seals"); err != nil {
		return err
	}
	for _, seal := range track.Chain(all) {
		if _, err := tx.Exec(ctx, "INSERT INTO seals VALUES ($1,$2,$3)", seal.Day, seal.Events, seal.Hash); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Seals(ctx context.Context) ([]track.Seal, error) { return seals(ctx, s.DB) }

func seals(ctx context.Context, q querier) ([]track.Seal, error) {
	rows, err := q.Query(ctx, "SELECT day, events, hash FROM seals ORDER BY day")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[track.Seal])
}

var errBroken = errors.New("log does not match its seals")

// Verify recomputes the chain and names the first day that no longer matches.
func (s *Store) Verify(ctx context.Context) error { return verify(ctx, s.DB) }

func verify(ctx context.Context, q querier) error {
	stored, err := seals(ctx, q)
	if err != nil {
		return err
	}
	all, err := sealable(ctx, q)
	if err != nil {
		return err
	}
	computed := track.Chain(all)
	for i := range max(len(stored), len(computed)) {
		if i >= len(stored) || i >= len(computed) || stored[i] != computed[i] {
			day := append(stored, computed...)[i].Day
			return fmt.Errorf("%w from %s on", errBroken, day)
		}
	}
	return nil
}

func (s *Store) Ping(ctx context.Context) error { return s.DB.Ping(ctx) }
