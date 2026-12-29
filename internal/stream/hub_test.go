package stream

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestHub_FiltersAndBroadcasts(t *testing.T) {
	var counts []int
	hub := NewHub(func(n int) { counts = append(counts, n) })

	tenantA := uuid.New()
	tenantB := uuid.New()
	ep1 := uuid.New()

	chA, cancelA := hub.Subscribe(Filter{TenantID: &tenantA, EndpointID: &ep1})
	defer cancelA()
	chAll, cancelAll := hub.Subscribe(Filter{})
	defer cancelAll()

	hub.Broadcast(DeliveryUpdate{
		DeliveryID: "d1",
		TenantID:   tenantB.String(),
		EndpointID: ep1.String(),
		Status:     "DELIVERED",
		TS:         time.Now().UTC(),
	})
	hub.Broadcast(DeliveryUpdate{
		DeliveryID: "d2",
		TenantID:   tenantA.String(),
		EndpointID: ep1.String(),
		Status:     "DELIVERED",
		TS:         time.Now().UTC(),
	})

	select {
	case got := <-chA:
		if got.DeliveryID != "d2" {
			t.Fatalf("tenantA subscriber got wrong update: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for chA")
	}

	got1 := <-chAll
	got2 := <-chAll
	if got1.DeliveryID != "d1" || got2.DeliveryID != "d2" {
		t.Fatalf("expected d1 then d2 for admin subscriber, got %s, %s", got1.DeliveryID, got2.DeliveryID)
	}

	cancelA()
	cancelA() // idempotent
	if len(counts) < 3 {
		t.Fatalf("expected count callback updates, got %v", counts)
	}
}

func TestHub_SubscriberCapsAndShutdown(t *testing.T) {
	hub := newHub(nil, 3, 1)
	ch1, cancel1, err := hub.SubscribeForCredential(Filter{}, "cred-a")
	if err != nil {
		t.Fatalf("expected first credential subscription to succeed: %v", err)
	}
	if _, _, err := hub.SubscribeForCredential(Filter{}, "cred-a"); !errors.Is(err, ErrCredentialLimit) {
		t.Fatalf("expected per-credential limit, got %v", err)
	}
	_, cancelB, err := hub.SubscribeForCredential(Filter{}, "cred-b")
	if err != nil {
		t.Fatalf("expected second credential subscription: %v", err)
	}
	_, _, _ = hub.SubscribeForCredential(Filter{}, "cred-c")
	if _, _, err := hub.SubscribeForCredential(Filter{}, "cred-d"); !errors.Is(err, ErrSubscriberLimit) {
		t.Fatalf("expected global subscriber limit, got %v", err)
	}

	cancel1()
	cancelB()
	cancel1() // idempotent

	hub.Close()
	hub.Close()
	select {
	case _, ok := <-ch1:
		if ok {
			t.Fatal("expected closed channel after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for closed channel")
	}
	if _, _, err := hub.SubscribeForCredential(Filter{}, "cred-a"); !errors.Is(err, ErrHubClosed) {
		t.Fatalf("expected ErrHubClosed after shutdown, got %v", err)
	}
}
