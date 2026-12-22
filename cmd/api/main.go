// Command api serves the change log.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/api"
	"github.com/michaelespin15-code/city-records-watch/internal/bus"
	"github.com/michaelespin15-code/city-records-watch/internal/store"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "address to serve on")
	drain := flag.Duration("drain-delay", 0, "keep serving this long after being told to stop")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *listen, *drain); err != nil {
		slog.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, listen string, drain time.Duration) error {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	db, err := store.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.DB.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}
	var lag func(context.Context) (uint64, error)
	if url := os.Getenv("NATS_URL"); url != "" {
		queue, err := bus.Open(ctx, url)
		if err != nil {
			return err
		}
		defer queue.Close()
		lag = queue.Lag
	}
	server := &http.Server{
		Addr: listen, Handler: api.New(db, lag).Handler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	slog.Info("listening", "address", listen)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// In a cluster the pod is still receiving traffic for a moment after the
	// stop signal, until the service forgets it.
	time.Sleep(drain)
	closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(closing); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
