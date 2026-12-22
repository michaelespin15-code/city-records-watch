package api

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

var bounds = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}

// latency is a Prometheus histogram per route, written out as text so the
// service needs no metrics library.
type latency struct {
	mu     sync.Mutex
	routes map[string]*series
}

type series struct {
	buckets []uint64
	count   uint64
	sum     float64
}

func newLatency() *latency { return &latency{routes: map[string]*series{}} }

func (l *latency) observe(route string, d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.routes[route]
	if s == nil {
		s = &series{buckets: make([]uint64, len(bounds))}
		l.routes[route] = s
	}
	seconds := d.Seconds()
	s.count++
	s.sum += seconds
	for i, bound := range bounds {
		if seconds <= bound {
			s.buckets[i]++
		}
	}
}

func (l *latency) write(w io.Writer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	names := make([]string, 0, len(l.routes))
	for name := range l.routes {
		names = append(names, name)
	}
	sort.Strings(names)
	const metric = "cityrecords_request_seconds"
	fmt.Fprintf(w, "# TYPE %s histogram\n", metric)
	for _, name := range names {
		s := l.routes[name]
		for i, bound := range bounds {
			fmt.Fprintf(w, "%s_bucket{route=%q,le=\"%g\"} %d\n", metric, name, bound, s.buckets[i])
		}
		fmt.Fprintf(w, "%s_bucket{route=%q,le=\"+Inf\"} %d\n", metric, name, s.count)
		fmt.Fprintf(w, "%s_sum{route=%q} %g\n%s_count{route=%q} %d\n", metric, name, s.sum, metric, name, s.count)
	}
}
