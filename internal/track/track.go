// Package track decides what changed. It holds no I/O, so the rules that
// could make a false claim are testable on their own.
package track

import (
	"sort"
	"strconv"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

// ScansToMissing is how many complete scans in a row must lack a record.
const ScansToMissing = 2

// State is the last known copy of a record.
type State struct {
	Key      string
	Rows     []capture.Row
	LastScan string // scan id that last saw it; ids sort by start time
	Missed   int
}

type Change struct {
	Key    string
	Column string
	Old    string
	New    string
	Kind   string
}

// Observe compares a record seen in a scan with what was known. first is true
// on a dataset's first scan, when there is nothing to compare with. A record
// already seen by this scan or a later one is left alone, which makes a
// replayed message harmless.
func Observe(d dataset.Dataset, scan string, seen time.Time, known *State, rec capture.Record, first bool) (State, []Change) {
	next := State{Key: rec.Key, Rows: rec.Rows, LastScan: scan}
	if known == nil {
		if first {
			return next, nil
		}
		return next, []Change{{Key: rec.Key, New: count(rec.Rows), Kind: Added}}
	}
	if known.LastScan >= scan {
		return *known, nil
	}
	var changes []Change
	if known.Missed >= ScansToMissing {
		changes = append(changes, Change{Key: rec.Key, New: count(rec.Rows), Kind: Reappeared})
	}
	return next, append(changes, Compare(d, rec.Key, known.Rows, rec.Rows, seen)...)
}

// Compare reports field edits for a key with one row on each side. Rows that
// share a key cannot be told apart, so those are reported as counts only.
func Compare(d dataset.Dataset, key string, before, after []capture.Row, seen time.Time) []Change {
	if len(before) != 1 || len(after) != 1 {
		if same(before, after) {
			return nil
		}
		return []Change{{Key: key, Old: count(before), New: count(after), Kind: GroupChange}}
	}
	old, new := before[0], after[0]
	columns := map[string]bool{}
	for c := range old {
		columns[c] = true
	}
	for c := range new {
		columns[c] = true
	}
	names := make([]string, 0, len(columns))
	for c := range columns {
		names = append(names, c)
	}
	sort.Strings(names)
	var changes []Change
	for _, c := range names {
		if old[c] != new[c] {
			changes = append(changes, Change{Key: key, Column: c, Old: old[c], New: new[c],
				Kind: classify(d, old, c, old[c], new[c], seen)})
		}
	}
	return changes
}

// Miss is called for each known record that a COMPLETE scan did not contain.
// Callers must never call it for a partial, failed or incremental scan.
func Miss(scan string, known State) (State, []Change) {
	if known.LastScan >= scan || known.Missed >= ScansToMissing {
		return known, nil
	}
	known.Missed++
	if known.Missed < ScansToMissing {
		return known, nil
	}
	return known, []Change{{Key: known.Key, Old: count(known.Rows), Kind: Missing}}
}

func same(a, b []capture.Row) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]int{}
	for _, r := range a {
		seen[capture.Canonical(r)]++
	}
	for _, r := range b {
		seen[capture.Canonical(r)]--
	}
	for _, n := range seen {
		if n != 0 {
			return false
		}
	}
	return true
}

func count(rows []capture.Row) string { return strconv.Itoa(len(rows)) }
