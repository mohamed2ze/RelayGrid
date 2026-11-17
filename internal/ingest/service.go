package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/eventspec"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const OutboxNotifyChannel = "outbox_events"

var (
	ErrInvalidEventType   = errors.New("invalid event_type")
	ErrInvalidIdempotency = errors.New("invalid Idempotency-Key")
	ErrInvalidPayload     = errors.New("payload must be valid JSON")
	ErrPayloadTooLarge    = errors.New("payload exceeds 262144 bytes")
)

// Request carries a validated event ingestion command.
type Request struct {
	TenantID       uuid.UUID
	IdempotencyKey string
	EventType      string
	Payload        json.RawMessage
	Traceparent    string
}

// Result describes the persisted or deduplicated event.
type Result struct {
	EventID        uuid.UUID `json:"event_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Status         string    `json:"status"`
	Deduplicated   bool      `json:"deduplicated"`
	CreatedAt      time.Time `json:"created_at"`
}

// Service persists events and outbox records atomically in PostgreSQL.
// It intentionally holds no reference to NATS JetStream (zero dual-writes).
type Service struct {
	pool    *pgxpool.Pool
	metrics *telemetry.Metrics
	tracer  trace.Tracer
}

// NewService constructs an ingest Service.
func NewService(pool *pgxpool.Pool, metrics *telemetry.Metrics) *Service {
	return &Service{
		pool:    pool,
		metrics: metrics,
		tracer:  otel.Tracer("relaygrid/ingest"),
	}
}

// Publish validates and atomically writes events + outbox_records + pg_notify in one ACID tx.
func (s *Service) Publish(ctx context.Context, req Request, protocol string) (Result, error) {
	start := time.Now()
	ctx, span := s.tracer.Start(ctx, "ingest.Publish",
		trace.WithAttributes(
			attribute.String("relaygrid.protocol", protocol),
			attribute.String("relaygrid.event_type", req.EventType),
		),
	)
	defer span.End()

	if err := eventspec.ValidateEventType(req.EventType); err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrInvalidEventType, err)
	}
	if err := eventspec.ValidateIdempotencyKey(req.IdempotencyKey); err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrInvalidIdempotency, err)
	}
	if len(req.Payload) == 0 || !json.Valid(req.Payload) {
		return Result{}, ErrInvalidPayload
	}
	if len(req.Payload) > eventspec.MaxPayloadBytes {
		return Result{}, ErrPayloadTooLarge
	}

	tp := req.Traceparent
	if tp == "" {
		tp = telemetry.InjectTraceparent(ctx)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Result{}, fmt.Errorf("begin ingest tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	eventID, err := uuid.NewV7()
	if err != nil {
		return Result{}, fmt.Errorf("generate event uuid: %w", err)
	}

	inserted, err := q.InsertEvent(ctx, db.InsertEventParams{
		ID:             eventID,
		TenantID:       req.TenantID,
		IdempotencyKey: req.IdempotencyKey,
		EventType:      req.EventType,
		Payload:        req.Payload,
		TraceContext:   pgtype.Text{String: tp, Valid: tp != ""},
	})

	deduplicated := false
	var ev db.Event
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return Result{}, fmt.Errorf("insert event: %w", err)
		}
		deduplicated = true
		existing, selErr := q.GetEventByIdempotencyKey(ctx, db.GetEventByIdempotencyKeyParams{
			TenantID:       req.TenantID,
			IdempotencyKey: req.IdempotencyKey,
		})
		if selErr != nil {
			return Result{}, fmt.Errorf("fetch existing idempotent event: %w", selErr)
		}
		ev = existing
	} else {
		ev = inserted
		outboxID, err := uuid.NewV7()
		if err != nil {
			return Result{}, fmt.Errorf("generate outbox uuid: %w", err)
		}
		if _, err := q.InsertOutboxRecord(ctx, db.InsertOutboxRecordParams{
			ID:        outboxID,
			EventID:   ev.ID,
			TenantID:  req.TenantID,
			EventType: req.EventType,
		}); err != nil {
			return Result{}, fmt.Errorf("insert outbox record: %w", err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, OutboxNotifyChannel, outboxID.String()); err != nil {
			return Result{}, fmt.Errorf("emit outbox notify: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("commit ingest tx: %w", err)
	}

	if s.metrics != nil {
		outcome := "accepted"
		if deduplicated {
			outcome = "deduplicated"
		}
		s.metrics.IngestTotal.WithLabelValues(protocol, outcome).Inc()
		s.metrics.IngestDuration.WithLabelValues(protocol).Observe(time.Since(start).Seconds())
	}

	span.SetAttributes(attribute.Bool("relaygrid.deduplicated", deduplicated))
	return Result{
		EventID:        ev.ID,
		IdempotencyKey: ev.IdempotencyKey,
		Status:         "accepted",
		Deduplicated:   deduplicated,
		CreatedAt:      ev.CreatedAt.UTC(),
	}, nil
}
