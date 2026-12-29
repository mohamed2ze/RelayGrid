package retention

import (
	"context"
	"testing"
	"time"
)

func TestNormalizeOptionsDefaultsAndClamp(t *testing.T) {
	opts := normalizeOptions(Options{})
	if opts.Interval != defaultInterval {
		t.Fatalf("expected default interval %v, got %v", defaultInterval, opts.Interval)
	}
	if opts.EventsAge != defaultEventsAge {
		t.Fatalf("expected default events age %v, got %v", defaultEventsAge, opts.EventsAge)
	}
	if opts.OutboxAge != defaultOutboxAge {
		t.Fatalf("expected default outbox age %v, got %v", defaultOutboxAge, opts.OutboxAge)
	}
	if opts.AttemptsAge != defaultAttemptsAge {
		t.Fatalf("expected default attempts age %v, got %v", defaultAttemptsAge, opts.AttemptsAge)
	}
	if opts.BatchSize != defaultBatchSize {
		t.Fatalf("expected default batch size %d, got %d", defaultBatchSize, opts.BatchSize)
	}
	if opts.MaxBatches != defaultMaxBatches {
		t.Fatalf("expected default max batches %d, got %d", defaultMaxBatches, opts.MaxBatches)
	}

	clamped := normalizeOptions(Options{BatchSize: maxBatchSize + 500})
	if clamped.BatchSize != maxBatchSize {
		t.Fatalf("expected clamped batch size %d, got %d", maxBatchSize, clamped.BatchSize)
	}
}

func TestResultTotal(t *testing.T) {
	res := Result{OutboxDeleted: 3, AttemptsDeleted: 7, EventsDeleted: 2}
	if got := res.Total(); got != 12 {
		t.Fatalf("expected total 12, got %d", got)
	}
}

func TestRunStopsOnContextCancel(t *testing.T) {
	p := NewPruner(nil, Options{Interval: time.Hour}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil error on cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not stop promptly on context cancel")
	}
}

func TestPruneOnceNilPoolErrors(t *testing.T) {
	p := NewPruner(nil, Options{}, nil, nil)
	if _, err := p.PruneOnce(context.Background(), time.Now()); err == nil {
		t.Fatal("expected error for nil pool")
	}
}
