// Command recorder turns observations into change events.
//
//	recorder            consume until stopped
//	recorder -drain     consume what is waiting, then exit
//	recorder -report F  write scan and change counts to F
//	recorder -verify    check the log against its daily seals
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/michaelespin15-code/city-records-watch/internal/bus"
	"github.com/michaelespin15-code/city-records-watch/internal/store"
)

func main() {
	drain := flag.Bool("drain", false, "exit when nothing is waiting")
	report := flag.String("report", "", "write counts to this file and exit")
	verify := flag.Bool("verify", false, "check the log and exit")
	dump := flag.String("dump", "", "write every event to this file, one per line, and exit")
	natsURL := flag.String("nats", env("NATS_URL", "nats://127.0.0.1:4222"), "NATS address")
	dbURL := flag.String("db", os.Getenv("DATABASE_URL"), "Postgres address")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *natsURL, *dbURL, *report, *dump, *verify, *drain); err != nil {
		slog.Error("recorder stopped", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func run(ctx context.Context, natsURL, dbURL, report, dump string, verify, drain bool) error {
	db, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer db.DB.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}
	if verify {
		return db.Verify(ctx)
	}
	if report != "" {
		return writeReport(ctx, db, report)
	}
	if dump != "" {
		return writeEvents(ctx, db, dump)
	}
	queue, err := bus.Open(ctx, natsURL)
	if err != nil {
		return err
	}
	defer queue.Close()
	return queue.Consume(ctx, drain, func(ctx context.Context, m bus.Message) error {
		if m.End {
			slog.Info("scan applied", "dataset", m.Meta.Dataset, "scan", m.Meta.Started)
			return db.FinishScan(ctx, m.Meta, m.Keys)
		}
		return db.ApplyBatch(ctx, m.Meta, m.Records)
	})
}

func writeReport(ctx context.Context, db *store.Store, path string) error {
	scans, err := db.Scans(ctx)
	if err != nil {
		return err
	}
	changes, err := db.Summary(ctx)
	if err != nil {
		return err
	}
	seals, err := db.Seals(ctx)
	if err != nil {
		return err
	}
	body, err := json.MarshalIndent(map[string]any{"scans": scans, "changes": changes, "seals": seals}, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(body, '\n'), 0o644)
}

// writeEvents leaves out the row id so two databases can be compared.
func writeEvents(ctx context.Context, db *store.Store, path string) error {
	events, err := db.Events(ctx, store.Filter{})
	if err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, e := range events {
		e.ID = 0
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return f.Close()
}
