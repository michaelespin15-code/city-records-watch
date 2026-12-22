package store

import (
	"context"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

const name = "dob-violations"

// These need a real Postgres. CI provides one; locally set TEST_DATABASE_URL.
// Each test drops the tables, so never point it at data you want.
func open(t *testing.T) *Store {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.DB.Close)
	// Rebuilt each time, so the test runs against the schema in this tree.
	if _, err := s.DB.Exec(ctx, "DROP TABLE IF EXISTS records, events, scans, seals"); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func sample(t *testing.T) []capture.Record {
	d, _ := dataset.ByName(name)
	group := capture.NewGrouper(d)
	if err := capture.ReadFile("../../testdata/dob-violations.ndjson.gz", group.Add); err != nil {
		t.Fatal(err)
	}
	return group.Records()
}

type scan struct {
	meta    capture.Meta
	records []capture.Record
}

func scanOf(started string, records []capture.Record) scan {
	n := len(records)
	return scan{capture.Meta{Dataset: name, Started: started, Finished: started,
		ReportedBefore: n, ReportedAfter: n, RowsRead: n}, records}
}

func apply(t *testing.T, s *Store, sc scan) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < len(sc.records); i += 50 {
		if err := s.ApplyBatch(ctx, sc.meta, sc.records[i:min(i+50, len(sc.records))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.FinishScan(ctx, sc.meta, len(sc.records)); err != nil {
		t.Fatal(err)
	}
}

func log(t *testing.T, s *Store) []track.Event {
	events, err := s.Events(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range events {
		events[i].ID = 0
	}
	return events
}

// edited returns a copy with one field changed in the first record and the
// last record gone.
func edited(records []capture.Record) []capture.Record {
	out := append([]capture.Record{}, records[:len(records)-1]...)
	row := capture.Row{}
	for k, v := range out[0].Rows[0] {
		row[k] = v
	}
	row["violation_number"] += " changed"
	out[0].Rows = []capture.Row{row}
	return out
}

func TestReplayMakesNoSecondEvent(t *testing.T) {
	s := open(t)
	base := sample(t)
	scans := []scan{
		scanOf("2026-12-01T00:00:00Z", base),
		scanOf("2026-12-02T00:00:00Z", edited(base)),
		scanOf("2026-12-03T00:00:00Z", edited(base)),
	}
	for _, sc := range scans {
		apply(t, s, sc)
	}
	clean := log(t, s)
	if len(clean) != 2 || clean[0].Column != "violation_number" || clean[1].Kind != track.Missing {
		t.Fatalf("want one edit and one missing, got %+v", clean)
	}
	for range 2 {
		for _, sc := range scans {
			apply(t, s, sc)
		}
	}
	if got := log(t, s); !reflect.DeepEqual(got, clean) {
		t.Fatalf("replay changed the log: %+v", got)
	}
	if err := s.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAHalfReadScanRemovesNothing(t *testing.T) {
	s := open(t)
	base := sample(t)
	apply(t, s, scanOf("2026-12-01T00:00:00Z", base))
	half := scanOf("2026-12-02T00:00:00Z", base[:len(base)/2])
	// The city still reports every row.
	half.meta.ReportedBefore, half.meta.ReportedAfter = len(base), len(base)
	apply(t, s, half)
	lost := scanOf("2026-12-03T00:00:00Z", base)
	// The read was whole but half of it never reached the recorder.
	if err := s.ApplyBatch(context.Background(), lost.meta, base[:len(base)/2]); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishScan(context.Background(), lost.meta, len(base)); err != nil {
		t.Fatal(err)
	}
	var missed int
	if err := s.DB.QueryRow(context.Background(), "SELECT count(*) FROM records WHERE missed > 0").Scan(&missed); err != nil {
		t.Fatal(err)
	}
	if missed != 0 || len(log(t, s)) != 0 {
		t.Fatalf("%d records counted absent after partial scans", missed)
	}
}

func TestVerifyFindsAnEditedLog(t *testing.T) {
	s := open(t)
	base := sample(t)
	apply(t, s, scanOf("2026-12-01T00:00:00Z", base))
	apply(t, s, scanOf("2026-12-02T00:00:00Z", edited(base)))
	if _, err := s.DB.Exec(context.Background(), "UPDATE events SET old = 'other'"); err != nil {
		t.Fatal(err)
	}
	if s.Verify(context.Background()) == nil {
		t.Fatal("an edited event passed")
	}
}

// The database itself refuses a second copy of an event, whatever the code
// above it does.
func TestTheDatabaseKeyStopsADuplicate(t *testing.T) {
	s := open(t)
	meta := scanOf("2026-12-01T00:00:00Z", nil).meta
	change := []track.Change{{Key: "1", Column: "class", Old: "A", New: "B", Kind: track.Unknown}}
	for range 2 {
		err := pgx.BeginFunc(context.Background(), s.DB, func(tx pgx.Tx) error {
			return logChanges(context.Background(), tx, meta, change)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := log(t, s); len(got) != 1 {
		t.Fatalf("%d events for one change", len(got))
	}
}

// The next scan must not seal an edited log as if it were the original.
func TestALaterScanDoesNotHideAnEdit(t *testing.T) {
	s := open(t)
	base := sample(t)
	apply(t, s, scanOf("2026-12-01T00:00:00Z", base))
	apply(t, s, scanOf("2026-12-02T00:00:00Z", edited(base)))
	if _, err := s.DB.Exec(context.Background(), "UPDATE events SET old = 'other'"); err != nil {
		t.Fatal(err)
	}
	apply(t, s, scanOf("2026-12-03T00:00:00Z", base))
	if s.Verify(context.Background()) == nil {
		t.Fatal("an edited event passed after the next scan")
	}
}

func TestVerifyPassesInTheMiddleOfAScan(t *testing.T) {
	s := open(t)
	base := sample(t)
	apply(t, s, scanOf("2026-12-01T00:00:00Z", base))
	running := scanOf("2026-12-02T00:00:00Z", edited(base))
	if err := s.ApplyBatch(context.Background(), running.meta, running.records[:1]); err != nil {
		t.Fatal(err)
	}
	if len(log(t, s)) != 1 {
		t.Fatal("want one event waiting to be sealed")
	}
	if err := s.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Two datasets replayed one after the other bring back an earlier day.
func TestADayThatArrivesInTwoPartsIsSealedOnce(t *testing.T) {
	s := open(t)
	base := sample(t)
	other := func(started string, status string) scan {
		sc := scanOf(started, []capture.Record{{Key: "1", Rows: []capture.Row{{"violationstatus": status}}}})
		sc.meta.Dataset = "hpd-violations"
		return sc
	}
	apply(t, s, scanOf("2026-12-01T00:00:00Z", base))
	apply(t, s, scanOf("2026-12-02T00:00:00Z", edited(base)))
	apply(t, s, scanOf("2026-12-03T00:00:00Z", base))
	apply(t, s, other("2026-12-01T01:00:00Z", "Open"))
	apply(t, s, other("2026-12-02T01:00:00Z", "Close"))
	if err := s.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
}
