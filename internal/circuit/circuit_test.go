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

func TestCoordinator_LocalGenerationFencing(t *testing.T) {
	now := time.Unix(1733500000, 0).UTC()
	coord := NewCoordinator(nil, Config{
		FailureThreshold: 2,
		FailureWindow:    60 * time.Second,
		Cooldown:         30 * time.Second,
		ProbeLease:       5 * time.Second,
		Now:              func() time.Time { return now },
	})
	ctx := context.Background()
	ep := uuid.New()

	// Capture a CLOSED admission before the circuit opens.
	staleClosed := coord.AllowCircuit(ctx, ep)
	if !staleClosed.Allowed || staleClosed.State != StateClosed {
		t.Fatalf("expected initial CLOSED admission, got %+v", staleClosed)
	}
	coord.RecordFailure(ctx, ep, staleClosed)
	coord.RecordFailure(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateOpen {
		t.Fatalf("expected OPEN after threshold, got %+v", snap)
	}

	// A success from an admission recorded before the trip must not close the OPEN circuit.
	coord.RecordSuccess(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateOpen {
		t.Fatalf("stale pre-OPEN success must not close circuit, got %+v", snap)
	}
	// Stale failures must not extend the cooldown/generation.
	coord.RecordFailure(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateOpen {
		t.Fatalf("expected OPEN after stale failure, got %+v", snap)
	}

	now = now.Add(31 * time.Second)
	probe := coord.AllowCircuit(ctx, ep)
	if !probe.Allowed || !probe.IsProbe || probe.State != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN probe, got %+v", probe)
	}
	if blocked := coord.AllowCircuit(ctx, ep); blocked.Allowed || blocked.State != StateHalfOpen {
		t.Fatalf("expected concurrent probe blocked, got %+v", blocked)
	}
	// Closed generation success/failure cannot settle the probe.
	coord.RecordSuccess(ctx, ep, staleClosed)
	coord.RecordFailure(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateHalfOpen {
		t.Fatalf("stale admission must not settle HALF_OPEN probe, got %+v", snap)
	}

	// Let the probe lease expire; a new probe is admitted with a newer generation.
	now = now.Add(6 * time.Second)
	probe2 := coord.AllowCircuit(ctx, ep)
	if !probe2.Allowed || !probe2.IsProbe || probe2.Generation <= probe.Generation {
		t.Fatalf("expected fresh probe generation after lease expiry, got %+v", probe2)
	}
	// Old probe outcome cannot close/reopen the new probe generation.
	coord.RecordSuccess(ctx, ep, probe)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateHalfOpen {
		t.Fatalf("stale probe success must not close circuit, got %+v", snap)
	}
	coord.RecordFailure(ctx, ep, probe)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateHalfOpen {
		t.Fatalf("stale probe failure must not reopen circuit, got %+v", snap)
	}

	// Releasing the active probe frees the slot without changing state.
	coord.ReleaseAdmission(ctx, ep, probe2)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateHalfOpen {
		t.Fatalf("release must leave circuit HALF_OPEN, got %+v", snap)
	}
	probe3 := coord.AllowCircuit(ctx, ep)
	if !probe3.Allowed || !probe3.IsProbe {
		t.Fatalf("expected new probe after release, got %+v", probe3)
	}
	coord.RecordNeutral(ctx, ep, probe3)
	if snap := coord.GetStatus(ctx, ep); snap.State != StateClosed || snap.Failures != 0 {
		t.Fatalf("expected neutral probe outcome to close circuit, got %+v", snap)
	}
}

func TestCoordinator_LocalConcurrencyOwnerAndResize(t *testing.T) {
	coord := NewCoordinator(nil, Config{Now: time.Now})
	ctx := context.Background()
	ep := uuid.New()

	lease1, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-1", time.Minute)
	if !ok || !lease1.Local {
		t.Fatalf("expected first local lease, got %+v", lease1)
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-1", time.Minute); ok {
		t.Fatal("duplicate owner token must not acquire a second slot")
	}
	lease2, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-2", time.Minute)
	if !ok {
		t.Fatal("expected second local lease")
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-3", time.Minute); ok {
		t.Fatal("expected third lease rejected at max_concurrency=2")
	}

	// Resizing applies on the next admission without corrupting active leases.
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 3, "owner-3", time.Minute); !ok {
		t.Fatal("expected resized max_concurrency=3 to allow third lease")
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 1, "owner-4", time.Minute); ok {
		t.Fatal("expected resized max_concurrency=1 to reject while 3 active")
	}

	// Duplicate/stale release for another owner must not free a slot: after
	// releasing lease2 once, owner-1 and owner-3 still occupy both slots at max=2.
	coord.ReleaseConcurrency(ctx, ConcurrencyLease{EndpointID: ep, Token: "unknown-owner", Local: true})
	coord.ReleaseConcurrency(ctx, lease2)
	coord.ReleaseConcurrency(ctx, lease2)
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-4", time.Minute); ok {
		t.Fatal("unexpected acquisition despite duplicate/stale releases")
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 3, "owner-4", time.Minute); !ok {
		t.Fatal("expected single release to free one slot at max=3")
	}

	// Empty token never acquires.
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 5, "", time.Minute); ok {
		t.Fatal("empty owner token must not acquire")
	}
}
