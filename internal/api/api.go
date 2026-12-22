// Package api serves the change log over HTTP.
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
	"github.com/michaelespin15-code/city-records-watch/internal/store"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

const (
	requestTimeout = 5 * time.Second
	defaultPage    = 100
	maxPage        = 1000
)

// Reader is what the API needs from storage.
type Reader interface {
	Ping(context.Context) error
	Events(context.Context, store.Filter) ([]track.Event, error)
	History(context.Context, string, string) ([]capture.Row, []track.Event, error)
	Scans(context.Context) ([]store.ScanReport, error)
}

type Server struct {
	db  Reader
	lag func(context.Context) (uint64, error)
	lat *latency
}

func New(db Reader, lag func(context.Context) (uint64, error)) *Server {
	return &Server{db: db, lag: lag, lat: newLatency()}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for pattern, handle := range map[string]func(http.ResponseWriter, *http.Request) error{
		"GET /v1/datasets":                       s.datasets,
		"GET /v1/changes":                        s.changes,
		"GET /v1/records/{dataset}/{id}/history": s.history,
		"GET /healthz":                           s.healthz,
		"GET /readyz":                            s.readyz,
		"GET /metrics":                           s.metrics,
	} {
		mux.Handle(pattern, s.wrap(pattern, handle))
	}
	return http.TimeoutHandler(mux, requestTimeout+time.Second, `{"error":"timed out"}`)
}

type badRequest struct{ error }

func (s *Server) wrap(route string, handle func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		defer func() { s.lat.observe(route, time.Since(start)) }()
		err := handle(w, r.WithContext(ctx))
		if err == nil {
			return
		}
		var bad badRequest
		switch {
		case errors.As(err, &bad):
			reply(w, http.StatusBadRequest, map[string]string{"error": bad.Error()})
		case errors.Is(err, pgx.ErrNoRows):
			reply(w, http.StatusNotFound, map[string]string{"error": "no such record"})
		default:
			slog.Error("request failed", "route", route, "error", err)
			reply(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}
	})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("reply not sent", "error", err)
	}
}

func (s *Server) datasets(w http.ResponseWriter, r *http.Request) error {
	scans, err := s.db.Scans(r.Context())
	if err != nil {
		return err
	}
	type entry struct {
		Name     string `json:"name"`
		CityID   string `json:"city_id"`
		Slice    string `json:"slice,omitempty"`
		Scans    int    `json:"scans"`
		LastGood string `json:"last_complete_scan,omitempty"`
	}
	out := []entry{}
	for _, d := range dataset.All {
		e := entry{Name: d.Name, CityID: d.ID, Slice: d.Where}
		for _, sc := range scans {
			if sc.Dataset == d.Name {
				e.Scans++
				if sc.Complete {
					e.LastGood = sc.Meta.Started
				}
			}
		}
		out = append(out, e)
	}
	reply(w, http.StatusOK, map[string]any{"datasets": out})
	return nil
}

func cursor(id int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(id, 10)))
}

func parseFilter(r *http.Request) (store.Filter, error) {
	q := r.URL.Query()
	f := store.Filter{Dataset: q.Get("dataset"), Kind: q.Get("kind"), Field: q.Get("field"), Limit: defaultPage}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxPage {
			return f, badRequest{fmt.Errorf("limit must be 1 to %d", maxPage)}
		}
		f.Limit = n
	}
	if v := q.Get("cursor"); v != "" {
		raw, err := base64.RawURLEncoding.DecodeString(v)
		if err == nil {
			f.After, err = strconv.ParseInt(string(raw), 10, 64)
		}
		if err != nil {
			return f, badRequest{errors.New("bad cursor")}
		}
	}
	return f, nil
}

func (s *Server) changes(w http.ResponseWriter, r *http.Request) error {
	f, err := parseFilter(r)
	if err != nil {
		return err
	}
	want := f.Limit
	f.Limit++ // one extra shows whether there is another page
	events, err := s.db.Events(r.Context(), f)
	if err != nil {
		return err
	}
	body := map[string]any{}
	if len(events) > want {
		events = events[:want]
		body["next_cursor"] = cursor(events[want-1].ID)
	}
	body["changes"] = events
	reply(w, http.StatusOK, body)
	return nil
}

func (s *Server) history(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("dataset")
	if _, err := dataset.ByName(name); err != nil {
		return badRequest{err}
	}
	rows, events, err := s.db.History(r.Context(), name, r.PathValue("id"))
	if err != nil {
		return err
	}
	reply(w, http.StatusOK, map[string]any{"last_known": rows, "changes": events})
	return nil
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) error {
	reply(w, http.StatusOK, map[string]string{"status": "ok"})
	return nil
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) error {
	if err := s.db.Ping(r.Context()); err != nil {
		reply(w, http.StatusServiceUnavailable, map[string]string{"status": "database unreachable"})
		return nil
	}
	reply(w, http.StatusOK, map[string]string{"status": "ready"})
	return nil
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) error {
	scans, err := s.db.Scans(r.Context())
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	writeScanMetrics(w, scans, time.Now())
	if s.lag != nil {
		if n, err := s.lag(r.Context()); err == nil {
			fmt.Fprintf(w, "# TYPE cityrecords_consumer_lag gauge\ncityrecords_consumer_lag %d\n", n)
		}
	}
	s.lat.write(w)
	return nil
}

// writeScanMetrics expects scans in start order within each dataset.
func writeScanMetrics(w io.Writer, scans []store.ScanReport, now time.Time) {
	lastGood := map[string]time.Time{}
	completeness := map[string]float64{}
	for _, sc := range scans {
		if !sc.Done || sc.Meta.Mode == "incremental" {
			continue
		}
		if sc.Meta.ReportedAfter > 0 {
			completeness[sc.Dataset] = float64(sc.Meta.RowsRead) / float64(sc.Meta.ReportedAfter)
		}
		if t, err := time.Parse(time.RFC3339, sc.Meta.Started); err == nil && sc.Complete {
			lastGood[sc.Dataset] = t
		}
	}
	fmt.Fprintln(w, "# TYPE cityrecords_last_good_scan_age_seconds gauge")
	for _, d := range dataset.All {
		if t, ok := lastGood[d.Name]; ok {
			fmt.Fprintf(w, "cityrecords_last_good_scan_age_seconds{dataset=%q} %.0f\n", d.Name, now.Sub(t).Seconds())
		}
	}
	fmt.Fprintln(w, "# TYPE cityrecords_scan_completeness_ratio gauge")
	for _, d := range dataset.All {
		if v, ok := completeness[d.Name]; ok {
			fmt.Fprintf(w, "cityrecords_scan_completeness_ratio{dataset=%q} %g\n", d.Name, v)
		}
	}
}
