package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultClaimLease      = 30 * time.Second
	defaultPublishTimeout  = 5 * time.Second
	outboxBackoffBase      = 500 * time.Millisecond
	outboxBackoffMax       = 30 * time.Second
	persistTimeout         = 5 * time.Second
	listenerShutdownBudget = 2 * time.Second
)

// Options tunes outbox claim/publish behavior. Zero values use safe defaults.
type Options struct {
	PollInterval   time.Duration
	BatchSize      int
	ClaimLease     time.Duration
	PublishTimeout time.Duration
}

// Relay claims unpublished outbox rows with short-lived leases, publishes them
// outside the claim transaction to NATS JetStream, and conditionally marks them published.
type Relay struct {
	pool      *pgxpool.Pool
	publisher broker.Publisher
	opts      Options
	metrics   *telemetry.Metrics
	logger    *slog.Logger
	tracer    trace.Tracer
}

// NewRelay constructs an Outbox Relay with default lease/publish timeouts.
func NewRelay(pool *pgxpool.Pool, publisher broker.Publisher, pollInterval time.Duration, batchSize int, metrics *telemetry.Metrics, logger *slog.Logger) *Relay {
	return NewRelayWithOptions(pool, publisher, Options{
		PollInterval: pollInterval,
		BatchSize:    batchSize,
	}, metrics, logger)
}

// NewRelayWithOptions constructs an Outbox Relay with explicit tuning.
func NewRelayWithOptions(pool *pgxpool.Pool, publisher broker.Publisher, opts Options, metrics *telemetry.Metrics, logger *slog.Logger) *Relay {
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.BatchSize <= 0 || opts.BatchSize > 1000 {
		opts.BatchSize = 100
	}
	if opts.ClaimLease <= 0 {
		opts.ClaimLease = defaultClaimLease
	}
	if opts.PublishTimeout <= 0 {
		opts.PublishTimeout = defaultPublishTimeout
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		pool:      pool,
		publisher: publisher,
		opts:      opts,
		metrics:   metrics,
		logger:    logger,
		tracer:    otel.Tracer("relaygrid/outbox"),
	}
}

// Run starts the LISTEN/NOTIFY loop and fallback poll ticker until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	listenCtx, cancelListen := context.WithCancel(ctx)
	wakeCh := make(chan struct{}, 1)
	listenDone := make(chan struct{})
	go func() {
		defer close(listenDone)
		r.listenLoop(listenCtx, wakeCh)
	}()
	defer func() {
		cancelListen()
		select {
		case <-listenDone:
		case <-time.After(listenerShutdownBudget):
			r.logger.Warn("outbox listener did not stop within shutdown budget")
		}
	}()

	ticker := time.NewTicker(r.opts.PollInterval)
	defer ticker.Stop()

	errBackoff := 200 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return nil
		}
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
			}
			continue
		}
		errBackoff = 200 * time.Millisecond
		// If the batch was full, immediately try to claim the next batch.
		if n == r.opts.BatchSize {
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

// ProcessBatch claims up to batchSize rows in a short transaction, publishes each
// outside the data-row lock with a bounded timeout and Nats-Msg-Id dedup, then
// conditionally marks results using the claim token. Partial progress is preserved.
func (r *Relay) ProcessBatch(ctx context.Context) (int, error) {
	claimToken, err := uuid.NewV7()
	if err != nil {
		return 0, fmt.Errorf("generate outbox claim token: %w", err)
	}

	claimQ := db.New(r.pool)
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin outbox claim tx: %w", err)
	}
	rows, err := db.New(tx).ClaimUnpublishedOutbox(ctx, db.ClaimUnpublishedOutboxParams{
		Limit:        int32(r.opts.BatchSize),
		LeaseSeconds: r.opts.ClaimLease.Seconds(),
		ClaimToken:   claimToken,
	})
	if err != nil {
		_ = tx.Rollback(ctx)
		return 0, fmt.Errorf("claim unpublished outbox: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit outbox claim tx: %w", err)
	}
	if len(rows) == 0 {
		r.updateLag(ctx, claimQ)
		return 0, nil
	}

	var (
		publishedIDs []uuid.UUID
		failedRow    *db.ClaimUnpublishedOutboxRow
		failureDelay time.Duration
		processed    int
		firstErr     error
	)
	for i := range rows {
		if ctx.Err() != nil {
			firstErr = ctx.Err()
			break
		}
		row := rows[i]
		processed = i + 1

		rowCtx := telemetry.ExtractTraceparent(ctx, row.TraceContext.String)
		rowCtx, span := r.tracer.Start(rowCtx, "outbox.Publish",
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

		pubCtx, cancel := context.WithTimeout(rowCtx, r.opts.PublishTimeout)
		pubErr := r.publisher.PublishOutbox(pubCtx, env)
		cancel()
		span.End()

		if pubErr != nil {
			if r.metrics != nil {
				r.metrics.OutboxPublishErrs.Inc()
			}
			rowCopy := row
			failedRow = &rowCopy
			failureDelay = outboxBackoff(row.PublishAttempts)
			firstErr = fmt.Errorf("publish outbox %s: %w", row.ID, pubErr)
			break
		}
		publishedIDs = append(publishedIDs, row.ID)
	}

	// Persist progress using a detached bounded context so a shutdown signal does
	// not force already-published rows to wait for their lease to expire.
	persistCtx, cancelPersist := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancelPersist()

	persistTx, err := r.pool.BeginTx(persistCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return len(publishedIDs), fmt.Errorf("begin outbox mark tx: %w", err)
	}
	q := db.New(persistTx)

	if len(publishedIDs) > 0 {
		affected, markErr := q.MarkOutboxPublished(persistCtx, db.MarkOutboxPublishedParams{
			Ids:        publishedIDs,
			ClaimToken: claimToken,
		})
		if markErr != nil {
			_ = persistTx.Rollback(persistCtx)
			return 0, fmt.Errorf("mark outbox published: %w", markErr)
		}
		if r.metrics != nil {
			r.metrics.OutboxPublished.Add(float64(affected))
		}
	}
	if failedRow != nil {
		if _, markErr := q.MarkOutboxPublishFailed(persistCtx, db.MarkOutboxPublishFailedParams{
			ID:           failedRow.ID,
			ClaimToken:   claimToken,
			DelaySeconds: failureDelay.Seconds(),
			LastError:    pgtype.Text{String: truncateErr(firstErr), Valid: firstErr != nil},
		}); markErr != nil {
			_ = persistTx.Rollback(persistCtx)
			return 0, fmt.Errorf("mark outbox publish failed: %w", markErr)
		}
	}
	if processed < len(rows) {
		remaining := make([]uuid.UUID, 0, len(rows)-processed)
		for _, row := range rows[processed:] {
			remaining = append(remaining, row.ID)
		}
		if len(remaining) > 0 {
			if _, releaseErr := q.ReleaseOutboxClaims(persistCtx, db.ReleaseOutboxClaimsParams{
				Ids:        remaining,
				ClaimToken: claimToken,
			}); releaseErr != nil {
				_ = persistTx.Rollback(persistCtx)
				return 0, fmt.Errorf("release unprocessed outbox claims: %w", releaseErr)
			}
		}
	}
	if err := persistTx.Commit(persistCtx); err != nil {
		return 0, fmt.Errorf("commit outbox marks: %w", err)
	}
	r.updateLag(persistCtx, claimQ)

	if firstErr != nil {
		return len(publishedIDs), firstErr
	}
	return len(publishedIDs), nil
}

func (r *Relay) updateLag(ctx context.Context, q *db.Queries) {
	if r.metrics == nil {
		return
	}
	lagCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if lag, err := q.CountUnpublishedOutbox(lagCtx); err == nil {
		r.metrics.OutboxLagGauge.Set(float64(lag))
	}
}

func outboxBackoff(attempts int32) time.Duration {
	delay := outboxBackoffBase
	for i := int32(0); i < attempts; i++ {
		delay *= 2
		if delay >= outboxBackoffMax {
			return outboxBackoffMax
		}
	}
	return delay
}

func truncateErr(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if len(s) > 512 {
		return s[:512]
	}
	return s
}

func (r *Relay) listenLoop(ctx context.Context, wakeCh chan<- struct{}) {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		conn, err := r.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Warn("outbox listen acquire failed", "err", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
			continue
		}

		if _, err := conn.Exec(ctx, "LISTEN "+ingest.OutboxNotifyChannel); err != nil {
			conn.Release()
			if ctx.Err() != nil {
				return
			}
			r.logger.Warn("outbox LISTEN command failed", "err", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 250 * time.Millisecond

		for ctx.Err() == nil {
			waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err := conn.Conn().WaitForNotification(waitCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					releaseListenerConn(conn)
					return
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					pingCtx, cancelPing := context.WithTimeout(ctx, 2*time.Second)
					pingErr := conn.Conn().Ping(pingCtx)
					cancelPing()
					if pingErr != nil {
						conn.Release()
						break
					}
				}
				continue
			}
			select {
			case wakeCh <- struct{}{}:
			default:
			}
		}
	}
}

func releaseListenerConn(conn *pgxpool.Conn) {
	unlistenCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = conn.Exec(unlistenCtx, "UNLISTEN "+ingest.OutboxNotifyChannel)
	conn.Release()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
