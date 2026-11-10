package broker

import (
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

func TestSubjectForAndParseEnvelope(t *testing.T) {
	outboxID := uuid.New()
	eventID := uuid.New()
	tenantID := uuid.New()
	targetID := uuid.New()

	subject := SubjectFor(tenantID, "order.paid")
	want := "events." + tenantID.String() + ".order.paid"
	if subject != want {
		t.Fatalf("SubjectFor got %q, want %q", subject, want)
	}

	msg := nats.NewMsg(subject)
	msg.Header.Set(HeaderOutboxID, outboxID.String())
	msg.Header.Set(HeaderEventID, eventID.String())
	msg.Header.Set(HeaderTenantID, tenantID.String())
	msg.Header.Set(HeaderEventType, "order.paid")
	msg.Header.Set(HeaderTargetEndpoint, targetID.String())
	msg.Header.Set(HeaderTraceparent, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")

	env, err := ParseEnvelope(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if env.OutboxID != outboxID || env.EventID != eventID || env.TenantID != tenantID {
		t.Fatalf("ID mismatch: %+v", env)
	}
	if env.TargetEndpointID == nil || *env.TargetEndpointID != targetID {
		t.Fatalf("target endpoint mismatch: %+v", env.TargetEndpointID)
	}

	// Missing header fails cleanly.
	msg.Header.Del(HeaderEventType)
	if _, err := ParseEnvelope(msg); err == nil {
		t.Fatal("expected error for missing event type")
	}
}
