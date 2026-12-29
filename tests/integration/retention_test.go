//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/retention"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func TestIntegration_RetentionPruningPreservesActiveAndDLQ(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	oldTime := now.Add(-40 * 24 * time.Hour)
	recentTime := now.Add(-2 * time.Hour)

	tenantID := uuid.New()
	endpointID := uuid.New()
	if _, err := pool.Exec(ctx,
		`INSERT INTO tenants (id, name, status) VALUES ($1, $2, 'ACTIVE')`,
		tenantID, "retention-tenant-"+tenantID.String()[:8],
	); err != nil {
		t.Fatalf("insert tenant: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO endpoints (id, tenant_id, url, event_types, secret_ciphertext, secret_nonce, status)
		 VALUES ($1, $2, 'https://example.com/hook', ARRAY['order.*'], '\x01', '\x02', 'ACTIVE')`,
		endpointID, tenantID,
	); err != nil {
		t.Fatalf("insert endpoint: %v", err)
	}

	insertEvent := func(key string, createdAt time.Time) uuid.UUID {
		id := uuid.New()
		if _, err := pool.Exec(ctx,
			`INSERT INTO events (id, tenant_id, idempotency_key, event_type, payload, created_at)
			 VALUES ($1, $2, $3, 'order.paid', '{}'::jsonb, $4)`,
			id, tenantID, key, createdAt,
		); err != nil {
			t.Fatalf("insert event %s: %v", key, err)
		}
		return id
	}
	insertOutbox := func(eventID uuid.UUID, createdAt time.Time, publishedAt *time.Time) uuid.UUID {
		id := uuid.New()
		if _, err := pool.Exec(ctx,
			`INSERT INTO outbox_records (id, event_id, tenant_id, event_type, created_at, published_at)
			 VALUES ($1, $2, $3, 'order.paid', $4, $5)`,
			id, eventID, tenantID, createdAt, publishedAt,
		); err != nil {
			t.Fatalf("insert outbox: %v", err)
		}
		return id
	}
	insertDelivery := func(eventID uuid.UUID, status string, updatedAt time.Time) uuid.UUID {
		id := uuid.New()
		if _, err := pool.Exec(ctx,
			`INSERT INTO deliveries (id, event_id, endpoint_id, tenant_id, status, attempt_count, updated_at)
			 VALUES ($1, $2, $3, $4, $5, 1, $6)`,
			id, eventID, endpointID, tenantID, status, updatedAt,
		); err != nil {
			t.Fatalf("insert delivery %s: %v", status, err)
		}
		return id
	}
	insertAttempt := func(deliveryID uuid.UUID, attemptNum int, createdAt time.Time) uuid.UUID {
		id := uuid.New()
		if _, err := pool.Exec(ctx,
			`INSERT INTO delivery_attempts (id, delivery_id, attempt_number, worker_id, http_status, latency_ms, outcome, created_at)
			 VALUES ($1, $2, $3, 'w-1', 200, 12, 'SUCCEEDED', $4)`,
			id, deliveryID, attemptNum, createdAt,
		); err != nil {
			t.Fatalf("insert attempt: %v", err)
		}
		return id
	}

	oldPub := oldTime.Add(time.Minute)
	recentPub := recentTime

	// 1. Old completed event: outbox published, delivery DELIVERED -> event, outbox, and attempt should be pruned.
	completedOld := insertEvent("completed-old", oldTime)
	obCompletedOld := insertOutbox(completedOld, oldTime, &oldPub)
	delCompletedOld := insertDelivery(completedOld, "DELIVERED", oldTime)
	attCompletedOld := insertAttempt(delCompletedOld, 1, oldTime)

	// 2. Recent event with old-attempt edge: event kept, recent attempt kept.
	recentEvt := insertEvent("recent-evt", recentTime)
	obRecent := insertOutbox(recentEvt, recentTime, &recentPub)
	delRecent := insertDelivery(recentEvt, "DELIVERED", recentTime)
	attOldOnRecent := insertAttempt(delRecent, 1, oldTime)
	attNewOnRecent := insertAttempt(delRecent, 2, recentTime)

	// 3. Old event still in DLQ: event and its attempt must be preserved; old published outbox may be pruned.
	dlqOld := insertEvent("dlq-old", oldTime)
	obDLQOld := insertOutbox(dlqOld, oldTime, &oldPub)
	delDLQOld := insertDelivery(dlqOld, "DLQ", oldTime)
	attDLQOld := insertAttempt(delDLQOld, 1, oldTime)

	// 4. Old event with unpublished outbox: event and outbox must be preserved.
	unpubOld := insertEvent("unpub-old", oldTime)
	obUnpubOld := insertOutbox(unpubOld, oldTime, nil)

	// 5. Old event with PENDING delivery: event and attempt must be preserved.
	pendingOld := insertEvent("pending-old", oldTime)
	delPendingOld := insertDelivery(pendingOld, "PENDING", oldTime)
	attPendingOld := insertAttempt(delPendingOld, 1, oldTime)

	metrics := telemetry.NewMetricsFor("relay-worker")
	pruner := retention.NewPruner(pool, retention.Options{
		EventsAge:   30 * 24 * time.Hour,
		OutboxAge:   7 * 24 * time.Hour,
		AttemptsAge: 30 * 24 * time.Hour,
		BatchSize:   2,
		MaxBatches:  10,
	}, metrics, nil)

	res, err := pruner.PruneOnce(ctx, now)
	if err != nil {
		t.Fatalf("PruneOnce failed: %v", err)
	}
	if res.OutboxDeleted != 2 {
		t.Fatalf("expected 2 outbox rows deleted, got %d", res.OutboxDeleted)
	}
	if res.AttemptsDeleted != 2 {
		t.Fatalf("expected 2 delivery_attempts rows deleted, got %d", res.AttemptsDeleted)
	}
	if res.EventsDeleted != 1 {
		t.Fatalf("expected 1 event row deleted, got %d", res.EventsDeleted)
	}

	assertExists := func(table string, id uuid.UUID, want bool) {
		t.Helper()
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+table+` WHERE id = $1)`, id).Scan(&exists); err != nil {
			t.Fatalf("check %s %s: %v", table, id, err)
		}
		if exists != want {
			t.Errorf("%s %s exists=%v, want %v", table, id, exists, want)
		}
	}

	// Deleted rows
	assertExists("events", completedOld, false)
	assertExists("outbox_records", obCompletedOld, false)
	assertExists("outbox_records", obDLQOld, false)
	assertExists("delivery_attempts", attCompletedOld, false)
	assertExists("delivery_attempts", attOldOnRecent, false)

	// Preserved rows
	assertExists("events", recentEvt, true)
	assertExists("outbox_records", obRecent, true)
	assertExists("delivery_attempts", attNewOnRecent, true)

	assertExists("events", dlqOld, true)
	assertExists("delivery_attempts", attDLQOld, true)

	assertExists("events", unpubOld, true)
	assertExists("outbox_records", obUnpubOld, true)

	assertExists("events", pendingOld, true)
	assertExists("delivery_attempts", attPendingOld, true)
}
