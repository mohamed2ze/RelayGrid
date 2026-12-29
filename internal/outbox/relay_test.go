package outbox

import (
	"testing"
	"time"
)

func TestOutboxBackoffAndDefaults(t *testing.T) {
	if got := outboxBackoff(0); got != outboxBackoffBase {
		t.Fatalf("attempt 0 backoff = %v, want %v", got, outboxBackoffBase)
	}
	if got := outboxBackoff(1); got != 2*outboxBackoffBase {
		t.Fatalf("attempt 1 backoff = %v", got)
	}
	if got := outboxBackoff(100); got != outboxBackoffMax {
		t.Fatalf("high attempt backoff = %v, want capped %v", got, outboxBackoffMax)
	}
	if got := truncateErr(nil); got != "" {
		t.Fatalf("expected empty truncation for nil err, got %q", got)
	}

	relay := NewRelayWithOptions(nil, nil, Options{}, nil, nil)
	if relay.opts.PollInterval != 250*time.Millisecond || relay.opts.BatchSize != 100 {
		t.Fatalf("unexpected default relay options: %+v", relay.opts)
	}
	if relay.opts.ClaimLease != defaultClaimLease || relay.opts.PublishTimeout != defaultPublishTimeout {
		t.Fatalf("unexpected default relay leases: %+v", relay.opts)
	}
}
