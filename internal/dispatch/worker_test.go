package dispatch

import (
	"testing"
	"time"
)

func TestClampDurationAndDefaults(t *testing.T) {
	if got := clampDuration(10*time.Millisecond, 250*time.Millisecond, 30*time.Second); got != 250*time.Millisecond {
		t.Fatalf("clamp low = %v", got)
	}
	if got := clampDuration(45*time.Second, 250*time.Millisecond, 30*time.Second); got != 30*time.Second {
		t.Fatalf("clamp high = %v", got)
	}
	if got := clampDuration(2*time.Second, 250*time.Millisecond, 30*time.Second); got != 2*time.Second {
		t.Fatalf("clamp middle = %v", got)
	}
	if got := truncate("abcdef", 3); got != "abc" {
		t.Fatalf("truncate = %q", got)
	}

	w := NewWorker(nil, nil, nil, nil, nil, Options{})
	if w.opts.WorkerID != "worker-1" || w.opts.GlobalConc != 64 || w.opts.ShutdownGrace != 12*time.Second {
		t.Fatalf("unexpected default worker options: %+v", w.opts)
	}
	if w.opts.ClaimLease != defaultClaimLease {
		t.Fatalf("unexpected default claim lease: %v", w.opts.ClaimLease)
	}
}
