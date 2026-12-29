package stream

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestHub_ClosedSubscribeAndFilterEdgeCases(t *testing.T) {
	hub := NewHub(nil)
	hub.Close()

	ch, cancel := hub.Subscribe(Filter{})
	cancel()
	if _, ok := <-ch; ok {
		t.Fatal("expected closed channel when subscribing to a closed hub")
	}
	if _, _, err := hub.SubscribeForCredential(Filter{}, "cred"); !errors.Is(err, ErrHubClosed) {
		t.Fatalf("expected ErrHubClosed, got %v", err)
	}

	tenant := uuid.New()
	ep := uuid.New()
	filter := Filter{TenantID: &tenant, EndpointID: &ep}
	if filter.Matches(DeliveryUpdate{TenantID: tenant.String(), EndpointID: uuid.NewString()}) {
		t.Fatal("endpoint mismatch should not match")
	}
	if !filter.Matches(DeliveryUpdate{TenantID: tenant.String(), EndpointID: ep.String()}) {
		t.Fatal("matching tenant+endpoint should match")
	}
	// Broadcast on a closed hub is a no-op.
	hub.Broadcast(DeliveryUpdate{DeliveryID: "ignored"})
}

func TestPublisher_NilAndRedisErrors(t *testing.T) {
	ctx := context.Background()
	update := DeliveryUpdate{DeliveryID: "d1", Status: "DELIVERED", TS: time.Now().UTC()}

	var nilPub *Publisher
	if err := nilPub.Publish(ctx, update); err != nil {
		t.Fatalf("nil publisher should be a no-op: %v", err)
	}
	if err := NewPublisher(nil).Publish(ctx, update); err != nil {
		t.Fatalf("publisher with nil redis should be a no-op: %v", err)
	}

	bad := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:1",
		MaxRetries:   -1,
		DialTimeout:  50 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
	})
	defer func() { _ = bad.Close() }()
	pubCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if err := NewPublisher(bad).Publish(pubCtx, update); err == nil {
		t.Fatal("expected publish error against unreachable redis")
	}
}

func TestHub_RunRedisListenerLifecycle(t *testing.T) {
	// Nil redis blocks until cancellation.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		NewHub(nil).RunRedisListener(ctx, nil)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunRedisListener did not stop with nil redis after cancellation")
	}

	// Unreachable redis exercises reconnect backoff and clean cancellation.
	bad := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:1",
		MaxRetries:   -1,
		DialTimeout:  50 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
	})
	defer func() { _ = bad.Close() }()
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(350 * time.Millisecond)
		cancel2()
	}()
	hub := NewHub(nil)
	start := time.Now()
	hub.RunRedisListener(ctx2, bad)
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("RunRedisListener took too long to stop: %v", elapsed)
	}
}
