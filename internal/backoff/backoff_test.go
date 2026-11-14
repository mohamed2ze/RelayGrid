package backoff

import (
	"testing"
	"time"
)

func TestCompute_ExponentialWithFullJitter(t *testing.T) {
	base := 1 * time.Second
	maxD := 10 * time.Second

	if got := Compute(1, base, maxD, func() float64 { return 1.0 }); got != 1*time.Second {
		t.Fatalf("attempt 1 max jitter: got %v, want 1s", got)
	}
	if got := Compute(3, base, maxD, func() float64 { return 1.0 }); got != 4*time.Second {
		t.Fatalf("attempt 3 max jitter: got %v, want 4s", got)
	}
	if got := Compute(10, base, maxD, func() float64 { return 1.0 }); got != 10*time.Second {
		t.Fatalf("attempt 10 capped: got %v, want 10s", got)
	}
	if got := Compute(4, base, maxD, func() float64 { return 0.5 }); got != 4*time.Second {
		t.Fatalf("attempt 4 half jitter: got %v, want 4s", got)
	}
	if got := Compute(2, base, maxD, func() float64 { return 0.0 }); got != 50*time.Millisecond {
		t.Fatalf("zero jitter floor: got %v, want 50ms", got)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Unix(1733500000, 0).UTC()
	if d, ok := ParseRetryAfter("5", now, 60*time.Second); !ok || d != 5*time.Second {
		t.Fatalf("expected 5s, got %v (%v)", d, ok)
	}
	if d, ok := ParseRetryAfter("999", now, 60*time.Second); !ok || d != 60*time.Second {
		t.Fatalf("expected clamped 60s, got %v (%v)", d, ok)
	}
	if _, ok := ParseRetryAfter("0", now, 60*time.Second); ok {
		t.Fatal("expected 0 rejected")
	}
	if _, ok := ParseRetryAfter("not-a-date", now, 60*time.Second); ok {
		t.Fatal("expected invalid header rejected")
	}
	future := now.Add(7 * time.Second).Format(time.RFC1123)
	if d, ok := ParseRetryAfter(future, now, 60*time.Second); !ok || d != 7*time.Second {
		t.Fatalf("expected 7s from RFC1123 date, got %v (%v)", d, ok)
	}
}

func TestStatusHelpers(t *testing.T) {
	for _, code := range []int{200, 201, 204, 299} {
		if !IsSuccessStatus(code) {
			t.Errorf("expected %d success", code)
		}
	}
	for _, code := range []int{408, 429, 500, 502, 503, 504} {
		if !IsRetryableStatus(code) {
			t.Errorf("expected %d retryable", code)
		}
	}
	for _, code := range []int{400, 401, 403, 404, 410, 422} {
		if IsRetryableStatus(code) {
			t.Errorf("expected %d permanent (non-retryable)", code)
		}
	}
}
