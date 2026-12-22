package track

import (
	"testing"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

var seen = time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

func hpd(t *testing.T) dataset.Dataset {
	d, err := dataset.ByName("hpd-violations")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func violation(extra ...string) capture.Row {
	row := capture.Row{"violationid": "1", "violationstatus": "Open", "currentstatus": "NOV SENT OUT",
		"inspectiondate": "2026-11-01T00:00:00.000", "newcorrectbydate": "2026-12-01T00:00:00.000", "class": "B"}
	for i := 0; i < len(extra); i += 2 {
		row[extra[i]] = extra[i+1]
	}
	return row
}

func TestEachKindHasItsRule(t *testing.T) {
	closed := []string{"violationstatus", "Close", "inspectiondate", "2018-01-05T00:00:00.000"}
	cases := []struct {
		name          string
		before, after capture.Row
		field, want   string
	}{
		{"open to closed", violation(), violation("violationstatus", "Close"), "violationstatus", Routine},
		{"closed to open", violation(closed...), violation("inspectiondate", "2018-01-05T00:00:00.000"), "violationstatus", Reopened},
		{"deadline moved", violation(), violation("newcorrectbydate", "2027-01-01T00:00:00.000"), "newcorrectbydate", DateMoved},
		{"class of a closed record", violation(closed...), violation(append(closed, "class", "C")...), "class", OldCorrection},
		{"class of a new open record", violation(), violation("class", "C"), "class", Unknown},
		{"spacing and case", violation(), violation("currentstatus", "Nov  sent out"), "currentstatus", FormattingOnly},
		{"first certification", violation(), violation("certifieddate", "2026-12-02T00:00:00.000"), "certifieddate", Routine},
		{"status filled on a closed record", violation(closed...), violation(append(closed, "certifieddate", "2026-12-02")...), "certifieddate", Unknown},
	}
	for _, c := range cases {
		changes := Compare(hpd(t), "1", []capture.Row{c.before}, []capture.Row{c.after}, seen)
		if len(changes) != 1 || changes[0].Column != c.field || changes[0].Kind != c.want {
			t.Errorf("%s: got %+v, want one %q change to %s", c.name, changes, c.want, c.field)
		}
	}
}

func record(rows ...capture.Row) capture.Record { return capture.Record{Key: "1", Rows: rows} }

func TestReplayedObservationChangesNothing(t *testing.T) {
	d := hpd(t)
	first, _ := Observe(d, "s1", seen, nil, record(violation()), true)
	second, changes := Observe(d, "s2", seen, &first, record(violation("class", "C")), false)
	if len(changes) != 1 {
		t.Fatalf("want one change, got %+v", changes)
	}
	again, changes := Observe(d, "s2", seen, &second, record(violation("class", "C")), false)
	older, late := Observe(d, "s1", seen, &again, record(violation()), false)
	if len(changes)+len(late) != 0 || older.Rows[0]["class"] != "C" {
		t.Fatalf("replay changed state: %+v %+v %+v", changes, late, older)
	}
}

func TestMissingNeedsTwoCompleteScans(t *testing.T) {
	known := State{Key: "1", Rows: []capture.Row{violation()}, LastScan: "s1"}
	once, changes := Miss("s2", known)
	if len(changes) != 0 || once.Missed != 1 {
		t.Fatalf("one scan must not call a record missing: %+v", changes)
	}
	replayed, _ := Miss("s1", once)
	if replayed.Missed != 1 {
		t.Fatal("an old scan counted as a second miss")
	}
	twice, changes := Miss("s3", once)
	if len(changes) != 1 || changes[0].Kind != Missing {
		t.Fatalf("want missing, got %+v", changes)
	}
	if _, more := Miss("s4", twice); len(more) != 0 {
		t.Fatal("missing was reported twice")
	}
	back, changes := Observe(hpd(t), "s5", seen, &twice, record(violation()), false)
	if len(changes) != 1 || changes[0].Kind != Reappeared || back.Missed != 0 {
		t.Fatalf("want reappeared, got %+v", changes)
	}
}

func TestSeenAgainResetsTheMissCount(t *testing.T) {
	known := State{Key: "1", Rows: []capture.Row{violation()}, LastScan: "s1", Missed: 1}
	next, _ := Observe(hpd(t), "s3", seen, &known, record(violation()), false)
	if next.Missed != 0 {
		t.Fatal("two misses with a sighting between them must not add up")
	}
}

func TestRowsSharingAKeyAreOnlyCounted(t *testing.T) {
	a, b := violation("class", "A"), violation("class", "B")
	d := hpd(t)
	if got := Compare(d, "1", []capture.Row{a, b}, []capture.Row{b, a}, seen); len(got) != 0 {
		t.Fatalf("order is not a change: %+v", got)
	}
	got := Compare(d, "1", []capture.Row{a, b}, []capture.Row{a, violation("class", "C")}, seen)
	if len(got) != 1 || got[0].Kind != GroupChange || got[0].Column != "" {
		t.Fatalf("shared key must not name a field: %+v", got)
	}
}

func TestSealsNoticeAnEdit(t *testing.T) {
	log := []Event{{Key: "1", Old: "a", SeenAt: "2026-12-22T00:00:00Z"}, {Key: "2", SeenAt: "2026-12-23T00:00:00Z"}}
	before := Chain(log)
	log[0].Old = "b"
	after := Chain(log)
	if before[0].Hash == after[0].Hash || before[1].Hash == after[1].Hash {
		t.Fatal("editing day one must change day one and every later day")
	}
}
