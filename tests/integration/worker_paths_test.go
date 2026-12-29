//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/dispatch"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/outbox"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func TestIntegration_WorkerRetryDeferredAndDLQPaths(t *testing.T) {
	st := startStack(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	counts := map[string]int{}
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		counts[r.URL.Path]++
		n := counts[r.URL.Path]
		mu.Unlock()
		switch r.URL.Path {
		case "/retry-basic":
			if n == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "temporary outage")
				return
			}
		case "/retry-after":
			if n == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		case "/always-503":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "still down")
			return
		case "/ok":
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	tenant, err := st.control.CreateTenant(ctx, "worker-paths-tenant")
	if err != nil {
		t.Fatal(err)
	}
	epFor := func(path, eventType string, maxAttempts int) control.EndpointDTO {
		t.Helper()
		ep, err := st.control.CreateEndpoint(ctx, control.CreateEndpointInput{
			TenantID:       tenant.ID,
			URL:            sink.URL + path,
			EventTypes:     []string{eventType},
			MaxRPS:         50,
			MaxConcurrency: 10,
			MaxAttempts:    maxAttempts,
		})
		if err != nil {
			t.Fatalf("create endpoint %s: %v", path, err)
		}
		return ep
	}
	basicEp := epFor("/retry-basic", "order.retrybasic", 3)
	afterEp := epFor("/retry-after", "order.retryafter", 3)
	dlqEp := epFor("/always-503", "order.retrydlq", 2)
	deferEp := epFor("/ok", "order.deferred", 3)

	relay := outbox.NewRelayWithOptions(st.pool, st.nats, outbox.Options{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    50,
	}, nil, slog.Default())
	go func() { _ = relay.Run(ctx) }()

	httpClient := (ssrf.Guard{AllowPrivateSinks: true}).NewHTTPClient(2*time.Second, 5*time.Second)
	worker := dispatch.NewWorker(st.pool, st.nats, st.vault, st.coord, httpClient, dispatch.Options{
		WorkerID:        "worker-paths",
		RetryBaseDelay:  60 * time.Millisecond,
		RetryMaxDelay:   300 * time.Millisecond,
		FetchMaxWait:    100 * time.Millisecond,
		Metrics:         telemetry.NewMetrics(),
		StreamPublisher: stream.NewPublisher(st.redis),
	})
	go func() { _ = worker.Run(ctx) }()

	// Trip the shared Redis circuit for the deferred endpoint before publishing.
	for i := 0; i < 5; i++ {
		st.coord.RecordFailure(ctx, deferEp.ID)
	}

	publish := func(key, eventType string) {
		t.Helper()
		if _, err := st.ingest.Publish(ctx, ingest.Request{
			TenantID:       tenant.ID,
			IdempotencyKey: key,
			EventType:      eventType,
			Payload:        json.RawMessage(`{"n":1}`),
		}, "http"); err != nil {
			t.Fatalf("publish %s: %v", key, err)
		}
	}
	publish("retry-basic-1", "order.retrybasic")
	publish("retry-after-1", "order.retryafter")
	publish("retry-dlq-1", "order.retrydlq")
	publish("deferred-1", "order.deferred")

	eventually(t, 20*time.Second, func() bool {
		var matched int
		err := st.pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM deliveries
			WHERE tenant_id = $1 AND (
				(endpoint_id = $2 AND status = 'DELIVERED' AND attempt_count = 2) OR
				(endpoint_id = $3 AND status = 'DELIVERED' AND attempt_count = 2) OR
				(endpoint_id = $4 AND status = 'DLQ' AND attempt_count = 2) OR
				(endpoint_id = $5 AND status = 'DELIVERED' AND attempt_count = 2)
			)`, tenant.ID, basicEp.ID, afterEp.ID, dlqEp.ID, deferEp.ID).Scan(&matched)
		return err == nil && matched == 4
	}, "expected retry, retry-after, retryable-DLQ, and circuit-deferred deliveries to settle")

	outcomes := func(epID uuid.UUID) []string {
		t.Helper()
		rows, err := st.pool.Query(ctx, `
			SELECT da.outcome FROM delivery_attempts da
			JOIN deliveries d ON d.id = da.delivery_id
			WHERE d.endpoint_id = $1
			ORDER BY da.attempt_number, da.created_at`, epID)
		if err != nil {
			t.Fatalf("query attempts: %v", err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var outcome string
			if err := rows.Scan(&outcome); err != nil {
				t.Fatalf("scan outcome: %v", err)
			}
			out = append(out, outcome)
		}
		return out
	}
	checkOutcomes := func(name string, epID uuid.UUID, want ...string) {
		t.Helper()
		got := outcomes(epID)
		if len(got) != len(want) {
			t.Fatalf("%s outcomes = %v, want %v", name, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s outcomes = %v, want %v", name, got, want)
			}
		}
	}
	checkOutcomes("retry-basic", basicEp.ID, dispatch.OutcomeFailedRetryable, dispatch.OutcomeSucceeded)
	checkOutcomes("retry-after", afterEp.ID, dispatch.OutcomeFailedRetryable, dispatch.OutcomeSucceeded)
	checkOutcomes("retry-dlq", dlqEp.ID, dispatch.OutcomeFailedRetryable, dispatch.OutcomeFailedPermanent)
	checkOutcomes("deferred", deferEp.ID, dispatch.OutcomeCircuitOpen, dispatch.OutcomeSucceeded)

	mu.Lock()
	afterCalls := counts["/retry-after"]
	mu.Unlock()
	if afterCalls != 2 {
		t.Fatalf("expected 2 calls to Retry-After endpoint, got %d", afterCalls)
	}
}
