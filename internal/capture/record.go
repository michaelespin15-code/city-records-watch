// Package capture turns raw city rows into records that are safe to store, and
// reads and writes saved copies of them.
package capture

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

// Row is one row as published, without the system columns.
type Row map[string]string

// Record is every row that shares one key in one dataset.
type Record struct {
	Key  string `json:"k"`
	Rows []Row  `json:"r"`
	// Updated is the newest :updated_at among the rows.
	Updated string `json:"u,omitempty"`
}

const digestPrefix = "sha256:"

func Digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return digestPrefix + hex.EncodeToString(sum[:])[:16]
}

// Clean checks a raw row against the column list and digests free text.
// It returns the row and the city's :updated_at.
func Clean(d dataset.Dataset, raw map[string]any) (Row, string, error) {
	row := Row{}
	updated := ""
	for column, value := range raw {
		text, isText := value.(string)
		if !isText {
			text = fmt.Sprint(value)
		}
		if strings.HasPrefix(column, ":") {
			if column == ":updated_at" {
				updated = text
			}
			continue
		}
		if !d.Allowed(column) {
			return nil, "", fmt.Errorf("%s: column %q is not on the kept list", d.Name, column)
		}
		if isDigested(d, column) && !strings.HasPrefix(text, digestPrefix) {
			text = Digest(text)
		}
		row[column] = text
	}
	return row, updated, nil
}

func isDigested(d dataset.Dataset, column string) bool {
	for _, c := range d.Digested {
		if c == column {
			return true
		}
	}
	return false
}

func Key(d dataset.Dataset, row Row) string {
	parts := make([]string, len(d.Key))
	for i, column := range d.Key {
		parts[i] = row[column]
	}
	return strings.Join(parts, "|")
}

// Canonical is a stable text form of a row.
func Canonical(row Row) string {
	b, _ := json.Marshal(row) // map keys are written sorted
	return string(b)
}

// Grouper collects rows by key so that row order in the source never matters.
type Grouper struct {
	d       dataset.Dataset
	records map[string]*Record
	Rows    int
}

func NewGrouper(d dataset.Dataset) *Grouper {
	return &Grouper{d: d, records: map[string]*Record{}}
}

func (g *Grouper) Add(raw map[string]any) error {
	row, updated, err := Clean(g.d, raw)
	if err != nil {
		return err
	}
	key := Key(g.d, row)
	rec := g.records[key]
	if rec == nil {
		rec = &Record{Key: key}
		g.records[key] = rec
	}
	rec.Rows = append(rec.Rows, row)
	rec.Updated = max(rec.Updated, updated)
	g.Rows++
	return nil
}

// Records returns the groups sorted by key, each with its rows sorted.
func (g *Grouper) Records() []Record {
	out := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		sort.Slice(rec.Rows, func(i, j int) bool { return Canonical(rec.Rows[i]) < Canonical(rec.Rows[j]) })
		out = append(out, *rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// Meta describes one scan of one dataset.
type Meta struct {
	Dataset        string `json:"dataset"`
	ID             string `json:"id"`
	Where          string `json:"where"`
	Mode           string `json:"mode,omitempty"`
	Started        string `json:"started"`
	Finished       string `json:"finished"`
	ReportedBefore int    `json:"rows_reported_before"`
	ReportedAfter  int    `json:"rows_reported_after"`
	RowsRead       int    `json:"rows_read"`
	// The portal's data version at both ends of the scan. A reload in the
	// middle moves rows around, so a scan across one is not complete.
	VersionBefore int64 `json:"version_before,omitempty"`
	VersionAfter  int64 `json:"version_after,omitempty"`
}

// Complete is the only condition under which a record may be called missing.
func (m Meta) Complete() bool {
	return m.Mode != "incremental" && m.Finished != "" &&
		m.RowsRead > 0 && m.RowsRead == m.ReportedBefore && m.RowsRead == m.ReportedAfter &&
		m.VersionBefore == m.VersionAfter
}

// ReadFile streams the rows of a saved copy (gzipped, one JSON row per line).
func ReadFile(path string, each func(map[string]any) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return ReadRows(zr, each)
}

// ReadRows fails on a cut-off file, so a truncated copy cannot pass as whole.
func ReadRows(r io.Reader, each func(map[string]any) error) error {
	lines := bufio.NewScanner(r)
	lines.Buffer(make([]byte, 1<<16), 1<<22)
	for lines.Scan() {
		var raw map[string]any
		if err := json.Unmarshal(lines.Bytes(), &raw); err != nil {
			return err
		}
		if err := each(raw); err != nil {
			return err
		}
	}
	return lines.Err()
}
