package telemetry

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
)

// Metrics holds all RelayGrid Prometheus collectors with bounded label cardinality.
type Metrics struct {
	Registry *prometheus.Registry

	IngestTotal        *prometheus.CounterVec
	IngestDuration     *prometheus.HistogramVec
	OutboxPublished    prometheus.Counter
	OutboxPublishErrs  prometheus.Counter
	OutboxLagGauge     prometheus.Gauge
	DispatchTotal      *prometheus.CounterVec
	DispatchDuration   *prometheus.HistogramVec
	CircuitTransitions *prometheus.CounterVec
	DLQReplayed        prometheus.Counter
	RetentionDeleted   *prometheus.CounterVec
	RedisDegraded      prometheus.Gauge
	SSEClients         prometheus.Gauge
}

// NewMetrics creates and registers all RelayGrid metrics in an isolated Registry.
func NewMetrics() *Metrics {
	return NewMetricsFor("all")
}

// NewMetricsFor creates metrics for a specific service role. All collectors remain
// available on the returned struct, but only role-relevant collectors are exposed
// through the Registry so each /metrics endpoint stays truthful for that process.
func NewMetricsFor(service string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		IngestTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relaygrid_ingest_events_total",
			Help: "Total event ingestion requests by protocol and result.",
		}, []string{"protocol", "result"}),
		IngestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relaygrid_ingest_duration_seconds",
			Help:    "Event ingestion latency in seconds.",
			Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.015, 0.03, 0.05, 0.1, 0.25, 0.5, 1},
		}, []string{"protocol"}),
		OutboxPublished: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relaygrid_outbox_published_total",
			Help: "Total outbox records published to NATS JetStream.",
		}),
		OutboxPublishErrs: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relaygrid_outbox_publish_errors_total",
			Help: "Total errors encountered while publishing outbox records.",
		}),
		OutboxLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relaygrid_outbox_unpublished_records",
			Help: "Current number of unpublished outbox records.",
		}),
		DispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relaygrid_dispatch_attempts_total",
			Help: "Total webhook dispatch attempts by outcome.",
		}, []string{"outcome"}),
		DispatchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relaygrid_dispatch_duration_seconds",
			Help:    "End-to-end outbound webhook HTTP latency in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"outcome"}),
		CircuitTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relaygrid_circuit_transitions_total",
			Help: "Total circuit breaker state transitions.",
		}, []string{"to_state"}),
		DLQReplayed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relaygrid_dlq_replayed_total",
			Help: "Total DLQ deliveries requeued for replay.",
		}),
		RetentionDeleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relaygrid_retention_deleted_total",
			Help: "Total rows pruned by periodic retention cleanup by table.",
		}, []string{"table"}),
		RedisDegraded: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relaygrid_redis_degraded",
			Help: "1 when Redis coordination is degraded and local fallback is active, else 0.",
		}),
		SSEClients: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relaygrid_sse_clients",
			Help: "Number of currently connected SSE stream subscribers.",
		}),
	}

	register := func(collectorsToRegister ...prometheus.Collector) {
		reg.MustRegister(collectorsToRegister...)
	}
	switch service {
	case "relay-api":
		register(
			m.IngestTotal,
			m.IngestDuration,
			m.DLQReplayed,
			m.RedisDegraded,
			m.SSEClients,
		)
	case "relay-worker":
		register(
			m.OutboxPublished,
			m.OutboxPublishErrs,
			m.OutboxLagGauge,
			m.DispatchTotal,
			m.DispatchDuration,
			m.CircuitTransitions,
			m.RetentionDeleted,
			m.RedisDegraded,
		)
	default:
		register(
			m.IngestTotal,
			m.IngestDuration,
			m.OutboxPublished,
			m.OutboxPublishErrs,
			m.OutboxLagGauge,
			m.DispatchTotal,
			m.DispatchDuration,
			m.CircuitTransitions,
			m.DLQReplayed,
			m.RetentionDeleted,
			m.RedisDegraded,
			m.SSEClients,
		)
	}
	return m
}

// Handler returns the Prometheus scrape HTTP handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// InitTracing configures global OpenTelemetry W3C TraceContext propagation and,
// when endpoint is non-empty, exports spans via OTLP gRPC (insecure inside local Compose).
func InitTracing(ctx context.Context, serviceName, otlpEndpoint string) (shutdown func(context.Context) error, err error) {
	propagator := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
	otel.SetTextMapPropagator(propagator)

	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	)
	if err != nil {
		return nil, fmt.Errorf("create otel resource: %w", err)
	}

	var opts []sdktrace.TracerProviderOption
	opts = append(opts, sdktrace.WithResource(res))

	if otlpEndpoint != "" {
		exp, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(otlpEndpoint),
			otlptracegrpc.WithInsecure(),
			otlptracegrpc.WithTimeout(5*time.Second),
		)
		if err != nil {
			return nil, fmt.Errorf("create otlp trace exporter: %w", err)
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// InjectTraceparent serializes the active span context from ctx into a W3C traceparent string.
func InjectTraceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// ExtractTraceparent restores a W3C traceparent string into ctx as the parent span context.
func ExtractTraceparent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// TraceIDFromContext returns the hex trace ID string if valid.
func TraceIDFromContext(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		return sc.TraceID().String()
	}
	return ""
}
