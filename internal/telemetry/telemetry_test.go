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
