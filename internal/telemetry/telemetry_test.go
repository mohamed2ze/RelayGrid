package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestInitTracingAndTraceparentRoundTrip(t *testing.T) {
	ctx := context.Background()
	shutdown, err := InitTracing(ctx, "relay-test", "")
	if err != nil {
		t.Fatalf("InitTracing failed: %v", err)
	}
	defer func() {
		if err := shutdown(ctx); err != nil {
			t.Errorf("shutdown failed: %v", err)
		}
	}()

	tr := otel.Tracer("test")
	spanCtx, span := tr.Start(ctx, "root")
	defer span.End()

	traceID := TraceIDFromContext(spanCtx)
	if len(traceID) != 32 {
		t.Fatalf("expected 32-hex trace ID, got %q", traceID)
	}

	tp := InjectTraceparent(spanCtx)
	if !strings.Contains(tp, traceID) {
		t.Fatalf("expected traceparent %q to contain traceID %q", tp, traceID)
	}

	restored := ExtractTraceparent(context.Background(), tp)
	if got := TraceIDFromContext(restored); got != traceID {
		t.Fatalf("expected restored trace ID %q, got %q", traceID, got)
	}

	// Empty traceparent returns original context unchanged.
	if got := TraceIDFromContext(ExtractTraceparent(context.Background(), "")); got != "" {
		t.Fatalf("expected empty trace ID, got %q", got)
	}
}

func TestMetricsHandler(t *testing.T) {
	m := NewMetrics()
	m.IngestTotal.WithLabelValues("http", "accepted").Inc()
	m.OutboxPublished.Inc()
	m.DispatchTotal.WithLabelValues("SUCCEEDED").Inc()
	m.RedisDegraded.Set(1)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"relaygrid_ingest_events_total",
		"relaygrid_outbox_published_total",
		"relaygrid_dispatch_attempts_total",
		"relaygrid_redis_degraded 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected metric %q in output", want)
		}
	}
}

func TestMetricsFor_RoleScopedRegistry(t *testing.T) {
	apiMetrics := NewMetricsFor("relay-api")
	apiMetrics.IngestTotal.WithLabelValues("http", "accepted").Inc()
	apiMetrics.DispatchTotal.WithLabelValues("SUCCEEDED").Inc()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	apiMetrics.Handler().ServeHTTP(rec, req)
	apiBody := rec.Body.String()
	if !strings.Contains(apiBody, "relaygrid_ingest_events_total") {
		t.Fatal("expected API metrics to include ingest metrics")
	}
	if strings.Contains(apiBody, "relaygrid_dispatch_attempts_total") {
		t.Fatal("expected API metrics to omit worker dispatch metrics")
	}

	workerMetrics := NewMetricsFor("relay-worker")
	workerMetrics.OutboxPublished.Inc()
	workerMetrics.IngestTotal.WithLabelValues("http", "accepted").Inc()
	rec = httptest.NewRecorder()
	workerMetrics.Handler().ServeHTTP(rec, req)
	workerBody := rec.Body.String()
	if !strings.Contains(workerBody, "relaygrid_outbox_published_total") {
		t.Fatal("expected worker metrics to include outbox metrics")
	}
	if strings.Contains(workerBody, "relaygrid_ingest_events_total") {
		t.Fatal("expected worker metrics to omit API ingest metrics")
	}
}
