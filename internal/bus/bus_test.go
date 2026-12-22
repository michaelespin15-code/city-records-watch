package bus

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

func TestOnlyPassingTroubleIsRetried(t *testing.T) {
	for err, want := range map[error]bool{
		context.DeadlineExceeded:              true,
		&jetstream.APIError{ErrorCode: 10077}: true,
		&jetstream.APIError{ErrorCode: 10059}: false,
		errors.New("bad subject"):             false,
	} {
		if transient(err) != want {
			t.Errorf("%v: retry should be %v", err, want)
		}
	}
}
