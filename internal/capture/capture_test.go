package capture

import (
	"bytes"
	"compress/gzip"
	"os"
	"strings"
	"testing"

	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

func dob(t *testing.T) dataset.Dataset {
	d, err := dataset.ByName("dob-violations")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestUnlistedColumnIsRefused(t *testing.T) {
	_, _, err := Clean(dob(t), map[string]any{"isn_dob_bis_viol": "1", "respondent_name": "x"})
	if err == nil || !strings.Contains(err.Error(), "respondent_name") {
		t.Fatalf("a new column got through: %v", err)
	}
}

func TestNoNameColumnIsOnAnyList(t *testing.T) {
	for _, d := range dataset.All {
		for _, c := range append(append([]string{}, d.Columns...), d.Digested...) {
			for _, bad := range []string{"owner", "respondent", "officer", "apartment", "story", "name", "phone", "dba", "tax_id"} {
				if strings.Contains(c, bad) {
					t.Errorf("%s keeps %s", d.Name, c)
				}
			}
		}
	}
}

func TestFreeTextIsStoredAsADigest(t *testing.T) {
	row, _, err := Clean(dob(t), map[string]any{"description": "APT 4B, call Pat"})
	if err != nil || strings.Contains(row["description"], "4B") || row["description"] != Digest("APT 4B, call Pat") {
		t.Fatalf("free text kept: %v %v", row, err)
	}
}

// Real rows from the first capture.
func TestSourceOrderDoesNotMatter(t *testing.T) {
	var raws []map[string]any
	f, err := os.Open("../../testdata/dob-violations.ndjson.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReadRows(zr, func(r map[string]any) error { raws = append(raws, r); return nil }); err != nil {
		t.Fatal(err)
	}
	forward, backward := NewGrouper(dob(t)), NewGrouper(dob(t))
	for i := range raws {
		if err := forward.Add(raws[i]); err != nil {
			t.Fatal(err)
		}
		if err := backward.Add(raws[len(raws)-1-i]); err != nil {
			t.Fatal(err)
		}
	}
	a, b := forward.Records(), backward.Records()
	if len(a) < 200 || len(a) != len(b) {
		t.Fatalf("sample sizes %d %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Key != b[i].Key || Canonical(a[i].Rows[0]) != Canonical(b[i].Rows[0]) {
			t.Fatalf("order changed record %d", i)
		}
	}
}

func TestCutOffCopyIsAnError(t *testing.T) {
	var whole bytes.Buffer
	zw := gzip.NewWriter(&whole)
	zw.Write([]byte(strings.Repeat(`{"isn_dob_bis_viol":"1"}`+"\n", 1000)))
	zw.Close()
	zr, err := gzip.NewReader(bytes.NewReader(whole.Bytes()[:whole.Len()-12]))
	if err != nil {
		t.Fatal(err)
	}
	if err := ReadRows(zr, func(map[string]any) error { return nil }); err == nil {
		t.Fatal("a truncated copy read as whole")
	}
}

func TestOnlyAFullCountIsComplete(t *testing.T) {
	good := Meta{Finished: "x", RowsRead: 10, ReportedBefore: 10, ReportedAfter: 10}
	if !good.Complete() {
		t.Fatal("a full scan must be complete")
	}
	short, grew, unfinished, partial, reloaded, empty := good, good, good, good, good, Meta{Finished: "x"}
	short.RowsRead = 9
	grew.ReportedAfter = 11
	unfinished.Finished = ""
	partial.Mode = "incremental"
	reloaded.VersionAfter = 5
	for name, m := range map[string]Meta{"short": short, "grew": grew, "unfinished": unfinished,
		"incremental": partial, "reloaded mid scan": reloaded, "empty": empty} {
		if m.Complete() {
			t.Errorf("%s scan counted as complete", name)
		}
	}
}
