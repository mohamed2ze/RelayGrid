package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Relay claims unpublished outbox rows via FOR UPDATE SKIP LOCKED on LISTEN/NOTIFY
// wakeups or fallback ticker intervals, and publishes them to NATS JetStream.
type Relay struct {
	pool         *pgxpool.Pool
	publisher    broker.Publisher
	pollInterval time.Duration
	batchSize    int32
	metrics      *telemetry.Metrics
	logger       *slog.Logger
	tracer       trace.Tracer
}

// NewRelay constructs an Outbox Relay.
func NewRelay(pool *pgxpool.Pool, publisher broker.Publisher, pollInterval time.Duration, batchSize int, metrics *telemetry.Metrics, logger *slog.Logger) *Relay {
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	if batchSize <= 0 || batchSize > 1000 {
		batchSize = 100
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		pool:         pool,
		publisher:    publisher,
		pollInterval: pollInterval,
		batchSize:    int32(batchSize),
		metrics:      metrics,
		logger:       logger,
		tracer:       otel.Tracer("relaygrid/outbox"),
	}
}

// Run starts the LISTEN/NOTIFY loop and fallback poll ticker until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	wakeCh := make(chan struct{}, 1)
	go r.listenLoop(ctx, wakeCh)

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	errBackoff := 200 * time.Millisecond
	for {
		n, err := r.ProcessBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.logger.Warn("outbox relay batch failed; will retry", "err", err, "backoff", errBackoff)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(errBackoff):
				if errBackoff < 5*time.Second {
					errBackoff *= 2
				}
				continue
			}
		}
		errBackoff = 200 * time.Millisecond
		// If batch was full, immediately drain next batch without waiting for tick.
		if n == int(r.batchSize) {
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-wakeCh:
		case <-ticker.C:
		}
	}
}

// ProcessBatch claims up to batchSize unpublished rows inside a transaction, publishes each
// to JetStream carrying Nats-Msg-Id = outbox_id, and marks published rows published_at = now().
func (r *Relay) ProcessBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin outbox tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	rows, err := q.ClaimUnpublishedOutbox(ctx, r.batchSize)
	if err != nil {
		return 0, fmt.Errorf("claim unpublished outbox: %w", err)
	}
	if len(rows) == 0 {
		if r.metrics != nil {
			r.metrics.OutboxLagGauge.Set(0)
		}
		return 0, tx.Commit(ctx)
	}

	publishedIDs := make([]uuid.UUID, 0, len(rows))
	for _, row := range rows {
		pubCtx := telemetry.ExtractTraceparent(ctx, row.TraceContext.String)
		pubCtx, span := r.tracer.Start(pubCtx, "outbox.Publish",
			trace.WithAttributes(
				attribute.String("relaygrid.outbox_id", row.ID.String()),
				attribute.String("relaygrid.event_id", row.EventID.String()),
				attribute.String("relaygrid.event_type", row.EventType),
			),
		)

		var target *uuid.UUID
		if row.TargetEndpointID.Valid {
			id := row.TargetEndpointID.UUID
			target = &id
		}
		env := broker.Envelope{
			OutboxID:         row.ID,
			EventID:          row.EventID,
			TenantID:         row.TenantID,
			EventType:        row.EventType,
			TargetEndpointID: target,
			Traceparent:      row.TraceContext.String,
		}

		pubErr := r.publisher.PublishOutbox(pubCtx, env)
		span.End()
		if pubErr != nil {
			if r.metrics != nil {
				r.metrics.OutboxPublishErrs.Inc()
			}
			// Commit whatever rows succeeded earlier in this batch so we don't roll back progress.
			if len(publishedIDs) > 0 {
				if err := q.MarkOutboxPublished(ctx, publishedIDs); err != nil {
					return 0, fmt.Errorf("mark partial outbox published: %w", err)
				}
				if err := tx.Commit(ctx); err != nil {
					return 0, fmt.Errorf("commit partial outbox batch: %w", err)
				}
				if r.metrics != nil {
					r.metrics.OutboxPublished.Add(float64(len(publishedIDs)))
				}
			}
			return len(publishedIDs), pubErr
		}
		publishedIDs = append(publishedIDs, row.ID)
	}

	if err := q.MarkOutboxPublished(ctx, publishedIDs); err != nil {
		return 0, fmt.Errorf("mark outbox published: %w", err)
	}
	if r.metrics != nil {
		if lag, err := q.CountUnpublishedOutbox(ctx); err == nil {
			r.metrics.OutboxLagGauge.Set(float64(lag))
		}
		r.metrics.OutboxPublished.Add(float64(len(publishedIDs)))
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit outbox batch: %w", err)
	}
	return len(publishedIDs), nil
}

func (r *Relay) listenLoop(ctx context.Context, wakeCh chan<- struct{}) {
	backoff := 250 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		conn, err := r.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Warn("outbox listen acquire failed", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 5*time.Second {
					backoff *= 2
				}
				continue
			}
		}

		if _, err := conn.Exec(ctx, "LISTEN "+ingest.OutboxNotifyChannel); err != nil {
			conn.Release()
			r.logger.Warn("outbox LISTEN command failed", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				continue
			}
		}
		backoff = 250 * time.Millisecond

		for {
			waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err := conn.Conn().WaitForNotification(waitCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					_, _ = conn.Exec(context.Background(), "UNLISTEN "+ingest.OutboxNotifyChannel)
					conn.Release()
					return
				}
				if waitErr := conn.Conn().Ping(ctx); waitErr != nil {
					conn.Release()
					break
				}
				// Idle timeout without notification — keep listening.
				continue
			}
			select {
			case wakeCh <- struct{}{}:
			default:
			}
		}
	}
}
