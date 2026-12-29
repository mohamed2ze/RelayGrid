package outbox

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRelay_OptionsEdgeCasesAndCanceledRun(t *testing.T) {
	relay := NewRelayWithOptions(nil, nil, Options{
		PollInterval:   -1,
		BatchSize:      1001,
		ClaimLease:     -1,
		PublishTimeout: -1,
	}, nil, nil)
	if relay.opts.PollInterval != 250*time.Millisecond ||
		relay.opts.BatchSize != 100 ||
		relay.opts.ClaimLease != defaultClaimLease ||
		relay.opts.PublishTimeout != defaultPublishTimeout {
		t.Fatalf("expected invalid options replaced by defaults, got %+v", relay.opts)
	}
	if relay.logger == nil {
		t.Fatal("expected default logger")
	}

	longErr := errors.New(string(make([]byte, 600)))
	if len(longErr.Error()) < 600 {
		t.Fatal("test setup error")
	}
	if got := truncateErr(longErr); len(got) != 512 {
		t.Fatalf("expected truncated error length 512, got %d", len(got))
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Second) {
		t.Fatal("sleepCtx should return false for canceled context")
	}
	if !sleepCtx(context.Background(), time.Millisecond) {
		t.Fatal("sleepCtx should return true after timer")
	}

	// Run with an already-canceled context starts and shuts down the listener cleanly.
	if err := relay.Run(ctx); err != nil {
		t.Fatalf("Run on canceled context returned error: %v", err)
	}
}
