package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/store"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

type fake struct {
	events []track.Event
	down   bool
}

func (f fake) Ping(context.Context) error {
	if f.down {
		return errors.New("down")
	}
	return nil
}

func (f fake) Events(_ context.Context, q store.Filter) ([]track.Event, error) {
	var out []track.Event
	for _, e := range f.events {
		if e.ID > q.After && len(out) < q.Limit {
			out = append(out, e)
		}
	}
	return out, nil
}

func (f fake) History(context.Context, string, string) ([]capture.Row, []track.Event, error) {
	return nil, nil, pgx.ErrNoRows
}

func (f fake) Scans(context.Context) ([]store.ScanReport, error) {
	return []store.ScanReport{
		{Dataset: "dob-violations", Done: true, Complete: true, Meta: capture.Meta{Started: "2026-12-01T00:00:00Z", RowsRead: 10, ReportedAfter: 10}},
		{Dataset: "dob-violations", Done: true, Meta: capture.Meta{Started: "2026-12-02T00:00:00Z", RowsRead: 5, ReportedAfter: 10}},
	}, nil
}

func get(t *testing.T, f fake, path string) (int, string) {
	t.Helper()
	w := httptest.NewRecorder()
	New(f, nil).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w.Code, w.Body.String()
}

func TestCursorWalksEveryChangeOnce(t *testing.T) {
	f := fake{events: []track.Event{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}}
	var ids []int64
	path := "/v1/changes?limit=2"
	for range 5 {
		code, body := get(t, f, path)
		var page struct {
			Changes []track.Event `json:"changes"`
			Next    string        `json:"next_cursor"`
		}
		if err := json.Unmarshal([]byte(body), &page); err != nil || code != 200 {
			t.Fatal(code, body, err)
		}
		for _, e := range page.Changes {
			ids = append(ids, e.ID)
		}
		if page.Next == "" {
			break
		}
		path = "/v1/changes?limit=2&cursor=" + page.Next
	}
	if len(ids) != 5 || ids[0] != 1 || ids[4] != 5 {
		t.Fatalf("got %v", ids)
	}
}

func TestStatusCodes(t *testing.T) {
	for path, want := range map[string]int{
		"/v1/changes?limit=0":                      400,
		"/v1/changes?limit=5000":                   400,
		"/v1/changes?cursor=***":                   400,
		"/v1/records/nothing/1/history":            400,
		"/v1/records/dob-violations/999/history":   404,
		"/healthz":                                 200,
		"/readyz":                                  200,
	} {
		if code, body := get(t, fake{}, path); code != want {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
	if code, _ := get(t, fake{down: true}, "/readyz"); code != 503 {
		t.Error("readyz must fail when the database is gone")
	}
}

// The failed second scan must not refresh the age and must show as incomplete.
func TestMetricsShowTheLastGoodScan(t *testing.T) {
	_, body := get(t, fake{}, "/metrics")
	if !strings.Contains(body, `cityrecords_scan_completeness_ratio{dataset="dob-violations"} 0.5`) {
		t.Fatal(body)
	}
	age := `cityrecords_last_good_scan_age_seconds{dataset="dob-violations"} `
	_, after, found := strings.Cut(body, age)
	if !found || len(strings.Fields(after)[0]) < 5 {
		t.Fatalf("age should count from the complete scan: %s", body)
	}
}
