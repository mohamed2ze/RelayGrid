package circuit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCoordinator_LocalFallbackDegradation(t *testing.T) {
	var mu sync.Mutex
	now := time.Unix(1733500000, 0).UTC()
	var transitions []string
	var degradedSeen bool

	coord := NewCoordinator(nil, Config{
		FailureThreshold: 5,
		FailureWindow:    60 * time.Second,
		Cooldown:         30 * time.Second,
		ExpectedWorkers:  2,
		ProbeLease:       15 * time.Second,
		OnDegraded:       func(d bool) { degradedSeen = d },
		OnTransition:     func(to string) { mu.Lock(); transitions = append(transitions, to); mu.Unlock() },
		Now:              func() time.Time { return now },
	})

	ep := uuid.New()
	ctx := context.Background()

	// Fallback caps max_rps=100 / expected_workers=2 = 50 -> clamped to 5 rps.
	allowed := 0
	for i := 0; i < 10; i++ {
		res := coord.AllowRate(ctx, ep, 100)
		if !res.Degraded {
			t.Fatal("expected degraded=true when redis is nil")
		}
		if res.Allowed {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("expected fallback rate cap of 5, got %d", allowed)
	}
	if !degradedSeen {
		t.Fatal("expected OnDegraded(true) callback")
	}

	// Circuit trips OPEN after 5 consecutive failures.
	for i := 0; i < 4; i++ {
		if st := coord.RecordFailure(ctx, ep); st != StateClosed {
			t.Fatalf("failure %d: expected CLOSED, got %s", i+1, st)
		}
	}
	if st := coord.RecordFailure(ctx, ep); st != StateOpen {
		t.Fatalf("failure 5: expected OPEN, got %s", st)
	}
	if res := coord.AllowCircuit(ctx, ep); res.Allowed || res.State != StateOpen {
		t.Fatalf("expected blocked while OPEN, got %+v", res)
	}

	// After cooldown, exactly 1 HALF_OPEN probe is permitted.
	now = now.Add(31 * time.Second)
	probe := coord.AllowCircuit(ctx, ep)
	if !probe.Allowed || !probe.IsProbe || probe.State != StateHalfOpen {
		t.Fatalf("expected first probe allowed in HALF_OPEN, got %+v", probe)
	}
	blocked := coord.AllowCircuit(ctx, ep)
	if blocked.Allowed || blocked.State != StateHalfOpen {
		t.Fatalf("expected second concurrent probe blocked, got %+v", blocked)
	}

	// Failed probe reopens circuit.
	if st := coord.RecordFailure(ctx, ep); st != StateOpen {
		t.Fatalf("expected failed probe to reopen circuit, got %s", st)
	}

	// Wait cooldown again, probe succeeds -> CLOSED.
	now = now.Add(31 * time.Second)
	if res := coord.AllowCircuit(ctx, ep); !res.Allowed || !res.IsProbe {
		t.Fatalf("expected probe after second cooldown, got %+v", res)
	}
	coord.RecordSuccess(ctx, ep)
	snap := coord.GetStatus(ctx, ep)
	if snap.State != StateClosed || snap.Failures != 0 {
		t.Fatalf("expected CLOSED with 0 failures, got %+v", snap)
	}
}
