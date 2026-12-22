// Command watcher reads city datasets and publishes what it saw.
//
//	watcher -dataset dob-violations                 one full scan from the city
//	watcher -dataset hpd-violations -since TIME     only rows marked updated
//	watcher -replay DIR                             publish a saved copy
//	watcher ... -save DIR                           also keep a saved copy
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/michaelespin15-code/city-records-watch/internal/bus"
	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
	"github.com/michaelespin15-code/city-records-watch/internal/socrata"
)

func main() {
	name := flag.String("dataset", "", "dataset name, empty for all")
	since := flag.String("since", "", "incremental: only rows updated after this time")
	replay := flag.String("replay", "", "publish the saved copy in this folder")
	save := flag.String("save", "", "write a saved copy into this folder")
	natsURL := flag.String("nats", env("NATS_URL", "nats://127.0.0.1:4222"), "NATS address, empty to skip publishing")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *name, *since, *replay, *save, *natsURL); err != nil {
		slog.Error("watcher stopped", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}

func selected(name string) ([]dataset.Dataset, error) {
	if name == "" {
		return dataset.All, nil
	}
	d, err := dataset.ByName(name)
	return []dataset.Dataset{d}, err
}

func run(ctx context.Context, name, since, replay, save, natsURL string) error {
	sets, err := selected(name)
	if err != nil {
		return err
	}
	var queue *bus.Bus
	if natsURL != "" {
		if queue, err = bus.Open(ctx, natsURL); err != nil {
			return err
		}
		defer queue.Close()
	}
	client := socrata.New()
	for _, d := range sets {
		var meta capture.Meta
		var records []capture.Record
		if replay != "" {
			meta, records, err = capture.Load(replay, d)
		} else {
			meta, records, err = client.Scan(ctx, d, since)
		}
		// A failed scan publishes nothing, so it cannot remove anything.
		if err != nil {
			return err
		}
		if save != "" {
			if err := capture.Save(save, meta, records); err != nil {
				return err
			}
		}
		if queue != nil {
			if err := queue.PublishScan(ctx, meta, records); err != nil {
				return err
			}
		}
		slog.Info("scan", "dataset", d.Name, "rows", meta.RowsRead, "records", len(records),
			"complete", meta.Complete(), "started", meta.Started)
	}
	return nil
}
