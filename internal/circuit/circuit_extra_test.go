package circuit

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestCoordinator_DegradedRedisHealthAndConversions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	noRedis := NewCoordinator(nil, Config{ExpectedWorkers: 2})
	if noRedis.Degraded() {
		t.Fatal("fresh coordinator should not report degraded before operations")
	}
	if err := noRedis.RedisHealth(ctx); err == nil {
		t.Fatal("expected RedisHealth error without redis client")
	}
	noRedis.AllowRate(ctx, uuid.New(), 10)
	if !noRedis.Degraded() {
		t.Fatal("expected degraded=true after fallback operation")
	}

	bad := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:1",
		MaxRetries:   -1,
		DialTimeout:  50 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
	})
	defer func() { _ = bad.Close() }()

	coord := NewCoordinator(bad, Config{
		FailureThreshold: 3,
		FailureWindow:    60 * time.Second,
		Cooldown:         30 * time.Second,
		ExpectedWorkers:  2,
	})
	if err := coord.RedisHealth(ctx); err == nil {
		t.Fatal("expected RedisHealth ping error for unreachable redis")
	}
	ep := uuid.New()
	rate := coord.AllowRate(ctx, ep, 10)
	if !rate.Allowed || !rate.Degraded {
		t.Fatalf("expected local fallback rate allowed, got %+v", rate)
	}
	if !coord.Degraded() {
		t.Fatal("expected coordinator degraded after failed redis rate op")
	}
	admission := coord.AllowCircuit(ctx, ep)
	if !admission.Allowed || !admission.Degraded || admission.State != StateClosed {
		t.Fatalf("expected degraded local CLOSED admission, got %+v", admission)
	}
	// Redis-backed outcome paths fall back locally when the script errors.
	coord.RecordSuccess(ctx, ep, admission)
	coord.RecordNeutral(ctx, ep, admission)
	coord.RecordFailure(ctx, ep, admission)
	lease, ok := coord.TryAcquireConcurrency(ctx, ep, 1, "tok-1", time.Minute)
	if !ok || !lease.Local {
		t.Fatalf("expected local fallback concurrency lease, got %+v ok=%v", lease, ok)
	}
	coord.ReleaseConcurrency(ctx, lease)
	// Releasing a non-local lease against a failing redis records degraded.
	coord.ReleaseConcurrency(ctx, ConcurrencyLease{EndpointID: ep, Token: "remote-tok"})
	if snap := coord.GetStatus(ctx, ep); snap.State == "" {
		t.Fatalf("expected non-empty status snapshot, got %+v", snap)
	}

	if got := asInt64(int64(7)); got != 7 {
		t.Fatalf("asInt64(int64)=%d", got)
	}
	if got := asInt64(8); got != 8 {
		t.Fatalf("asInt64(int)=%d", got)
	}
	if got := asInt64("9"); got != 9 {
		t.Fatalf("asInt64(string)=%d", got)
	}
	if got := asInt64([]byte("10")); got != 10 {
		t.Fatalf("asInt64([]byte)=%d", got)
	}
	if got := asInt64(3.5); got != 0 {
		t.Fatalf("asInt64(float)=%d, want 0", got)
	}
	if asString("closed") != "closed" || asString([]byte("open")) != "open" || asString(42) != "" {
		t.Fatal("unexpected asString conversion results")
	}
}
