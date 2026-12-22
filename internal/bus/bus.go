// Package bus carries observations from the watcher to the recorder over NATS
// JetStream, which delivers each message at least once.
package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
)

const (
	streamName   = "ROWS"
	subject      = "rows.observed"
	consumerName = "recorder"
	batchSize    = 500
	// The stream is a buffer, not storage. A full one makes the watcher wait.
	maxBytes        = 64 << 20
	publishPatience = 10 * time.Minute
)

// Message is one batch of records, or the end of a scan.
type Message struct {
	Meta    capture.Meta     `json:"meta"`
	Records []capture.Record `json:"records,omitempty"`
	End     bool             `json:"end,omitempty"`
	Keys    int              `json:"keys,omitempty"`
}

type Bus struct {
	conn *nats.Conn
	js   jetstream.JetStream
}

func Open(ctx context.Context, url string) (*Bus, error) {
	conn, err := nats.Connect(url, nats.MaxReconnects(-1))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: streamName, Subjects: []string{subject}, Retention: jetstream.WorkQueuePolicy,
		MaxBytes: maxBytes, Discard: jetstream.DiscardNew,
	})
	return &Bus{conn: conn, js: js}, err
}

func (b *Bus) Close() { b.conn.Close() }

func (b *Bus) send(ctx context.Context, m Message) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	// A slow or full server is waited out. A publish that did arrive before
	// timing out is sent twice, which the recorder ignores.
	deadline := time.Now().Add(publishPatience)
	for {
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, err = b.js.Publish(attempt, subject, body)
		cancel()
		if err == nil || ctx.Err() != nil || !transient(err) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func transient(err error) bool {
	var api *jetstream.APIError
	// 10077 is the server saying the stream is full.
	full := errors.As(err, &api) && api.ErrorCode == 10077
	return full || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout)
}

// PublishScan sends a scan's records in batches and then its end marker. A
// scan that stopped early must not be passed here with a finished time.
func (b *Bus) PublishScan(ctx context.Context, meta capture.Meta, records []capture.Record) error {
	for start := 0; start < len(records); start += batchSize {
		end := min(start+batchSize, len(records))
		if err := b.send(ctx, Message{Meta: meta, Records: records[start:end]}); err != nil {
			return fmt.Errorf("publish %s batch at %d: %w", meta.Dataset, start, err)
		}
	}
	return b.send(ctx, Message{Meta: meta, End: true, Keys: len(records)})
}

func (b *Bus) consumer(ctx context.Context) (jetstream.Consumer, error) {
	return b.js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Durable: consumerName, AckPolicy: jetstream.AckExplicitPolicy,
		// One at a time keeps batches ahead of their end marker.
		MaxAckPending: 1, AckWait: 30 * time.Second,
	})
}

// Lag is the number of messages not yet acknowledged.
func (b *Bus) Lag(ctx context.Context) (uint64, error) {
	c, err := b.consumer(ctx)
	if err != nil {
		return 0, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.NumPending + uint64(info.NumAckPending), nil
}

// Consume hands each message to handle and acknowledges it only after handle
// succeeds. With drain set it returns once nothing is waiting.
func (b *Bus) Consume(ctx context.Context, drain bool, handle func(context.Context, Message) error) error {
	c, err := b.consumer(ctx)
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		msg, err := c.Next(jetstream.FetchMaxWait(2 * time.Second))
		if errors.Is(err, nats.ErrTimeout) {
			if drain {
				if lag, err := b.Lag(ctx); err != nil || lag == 0 {
					return err
				}
			}
			continue
		}
		if err != nil {
			return err
		}
		var m Message
		if err := json.Unmarshal(msg.Data(), &m); err != nil {
			return err
		}
		if err := handle(ctx, m); err != nil {
			_ = msg.Nak()
			return err
		}
		// An acknowledgement that gets lost only means the message comes again.
		if err := msg.DoubleAck(ctx); err != nil {
			slog.Warn("acknowledgement not confirmed", "error", err)
		}
	}
	return nil
}
