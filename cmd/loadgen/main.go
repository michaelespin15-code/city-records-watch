// Command loadgen sends requests for a fixed time and reports rate, latency
// percentiles and failures.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

type Result struct {
	Seconds   float64 `json:"seconds"`
	Workers   int     `json:"workers"`
	Requests  int     `json:"requests"`
	Failed    int     `json:"failed"`
	PerSecond float64 `json:"requests_per_second"`
	P50       float64 `json:"p50_ms"`
	P95       float64 `json:"p95_ms"`
	P99       float64 `json:"p99_ms"`
}

func main() {
	base := flag.String("base", "http://127.0.0.1:8080", "API address")
	paths := flag.String("paths", "/v1/changes", "comma separated paths, used in turn")
	workers := flag.Int("workers", 16, "concurrent requests")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	fresh := flag.Bool("new-connections", false, "open a connection per request, so a removed pod is noticed")
	flag.Parse()
	result := run(*base, strings.Split(*paths, ","), *workers, *duration, *fresh)
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		slog.Error("report not written", "error", err)
		os.Exit(1)
	}
}

func run(base string, paths []string, workers int, duration time.Duration, fresh bool) Result {
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		MaxIdleConnsPerHost: workers, DisableKeepAlives: fresh}}
	var mu sync.Mutex
	var times []time.Duration
	failed := 0
	var group sync.WaitGroup
	start := time.Now()
	for w := range workers {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := w; time.Since(start) < duration; i++ {
				began := time.Now()
				err := get(client, base+paths[i%len(paths)])
				took := time.Since(began)
				mu.Lock()
				times = append(times, took)
				if err != nil {
					failed++
					if failed <= 5 {
						slog.Warn("request failed", "error", err)
					}
				}
				mu.Unlock()
			}
		}()
	}
	group.Wait()
	seconds := time.Since(start).Seconds()
	slices.Sort(times)
	return Result{Seconds: seconds, Workers: workers, Requests: len(times), Failed: failed,
		PerSecond: float64(len(times)) / seconds,
		P50:       percentile(times, 50), P95: percentile(times, 95), P99: percentile(times, 99)}
}

func get(client *http.Client, address string) error {
	res, err := client.Get(address)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

func percentile(sorted []time.Duration, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := min(len(sorted)*p/100, len(sorted)-1)
	return float64(sorted[i].Microseconds()) / 1000
}
