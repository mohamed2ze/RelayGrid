package retention

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

const (
	defaultInterval    = 1 * time.Hour
	defaultEventsAge   = 30 * 24 * time.Hour
	defaultOutboxAge   = 7 * 24 * time.Hour
	defaultAttemptsAge = 30 * 24 * time.Hour
	defaultBatchSize   = 1000
	maxBatchSize       = 10000
	defaultMaxBatches  = 50
)

// Options controls periodic retention pruning. Zero values fall back to safe defaults.
type Options struct {
	Interval    time.Duration
	EventsAge   time.Duration
	OutboxAge   time.Duration
	AttemptsAge time.Duration
	BatchSize   int
	MaxBatches  int
}

// Result reports the number of rows deleted by a single pruning pass.
type Result struct {
	OutboxDeleted   int64
	AttemptsDeleted int64
	EventsDeleted   int64
}

// Total returns the total number of rows removed in the pass.
func (r Result) Total() int64 {
	return r.OutboxDeleted + r.AttemptsDeleted + r.EventsDeleted
}

// Pruner periodically deletes expired published outbox records, delivered
// attempt rows, and completed events in small SKIP LOCKED batches.
// Unpublished outbox rows and events with pending/retry/DLQ deliveries are preserved.
type Pruner struct {
	pool    *pgxpool.Pool
	queries *db.Queries
	opts    Options
	metrics *telemetry.Metrics
	logger  *slog.Logger
}

// NewPruner builds a Pruner backed by pool with normalized options.
func NewPruner(pool *pgxpool.Pool, opts Options, metrics *telemetry.Metrics, logger *slog.Logger) *Pruner {
	opts = normalizeOptions(opts)
	if logger == nil {
		logger = slog.Default()
	}
	var queries *db.Queries
	if pool != nil {
		queries = db.New(pool)
	}
	return &Pruner{
		pool:    pool,
		queries: queries,
		opts:    opts,
		metrics: metrics,
		logger:  logger,
	}
}

func normalizeOptions(opts Options) Options {
	if opts.Interval <= 0 {
		opts.Interval = defaultInterval
	}
	if opts.EventsAge <= 0 {
		opts.EventsAge = defaultEventsAge
	}
	if opts.OutboxAge <= 0 {
		opts.OutboxAge = defaultOutboxAge
	}
	if opts.AttemptsAge <= 0 {
		opts.AttemptsAge = defaultAttemptsAge
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	} else if opts.BatchSize > maxBatchSize {
		opts.BatchSize = maxBatchSize
	}
	if opts.MaxBatches <= 0 {
		opts.MaxBatches = defaultMaxBatches
	}
	return opts
}

// Run executes PruneOnce on each Interval tick until ctx is cancelled.
// Database errors are logged and retried on the next tick so a transient blip
// does not tear down the worker process.
func (p *Pruner) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			res, err := p.PruneOnce(ctx, now)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				p.logger.Warn("retention prune pass failed; will retry on next tick", "err", err)
				continue
			}
			if res.Total() > 0 {
				p.logger.Info("retention prune completed",
					"outbox_deleted", res.OutboxDeleted,
					"attempts_deleted", res.AttemptsDeleted,
					"events_deleted", res.EventsDeleted,
				)
			} else {
				p.logger.Debug("retention prune completed with no eligible rows")
			}
		}
	}
}

// PruneOnce deletes eligible rows older than the configured retention windows
// relative to now, bounded to BatchSize*MaxBatches rows per table.
func (p *Pruner) PruneOnce(ctx context.Context, now time.Time) (Result, error) {
	if p.queries == nil {
		return Result{}, fmt.Errorf("retention pruner has nil database pool")
	}
	var res Result

	outboxDeleted, err := p.pruneBatches(ctx, now.Add(-p.opts.OutboxAge), "outbox_records", func(c context.Context, cutoff time.Time, batch int32) (int64, error) {
		return p.queries.PrunePublishedOutbox(c, db.PrunePublishedOutboxParams{
			Cutoff:    cutoff,
			BatchSize: batch,
		})
	})
	res.OutboxDeleted = outboxDeleted
	if err != nil {
		return res, fmt.Errorf("prune outbox_records: %w", err)
	}

	attemptsDeleted, err := p.pruneBatches(ctx, now.Add(-p.opts.AttemptsAge), "delivery_attempts", func(c context.Context, cutoff time.Time, batch int32) (int64, error) {
		return p.queries.PruneDeliveredAttempts(c, db.PruneDeliveredAttemptsParams{
			Cutoff:    cutoff,
			BatchSize: batch,
		})
	})
	res.AttemptsDeleted = attemptsDeleted
	if err != nil {
		return res, fmt.Errorf("prune delivery_attempts: %w", err)
	}

	eventsDeleted, err := p.pruneBatches(ctx, now.Add(-p.opts.EventsAge), "events", func(c context.Context, cutoff time.Time, batch int32) (int64, error) {
		return p.queries.PruneCompletedEvents(c, db.PruneCompletedEventsParams{
			Cutoff:    cutoff,
			BatchSize: batch,
		})
	})
	res.EventsDeleted = eventsDeleted
	if err != nil {
		return res, fmt.Errorf("prune events: %w", err)
	}

	return res, nil
}

func (p *Pruner) pruneBatches(
	ctx context.Context,
	cutoff time.Time,
	table string,
	deleteFn func(context.Context, time.Time, int32) (int64, error),
) (int64, error) {
	ts := cutoff.UTC()
	batch := int32(p.opts.BatchSize) // #nosec G115 -- clamped to maxBatchSize (10000)
	var total int64

	for i := 0; i < p.opts.MaxBatches; i++ {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		deleted, err := deleteFn(ctx, ts, batch)
		if err != nil {
			return total, err
		}
		total += deleted
		if p.metrics != nil && deleted > 0 {
			p.metrics.RetentionDeleted.WithLabelValues(table).Add(float64(deleted))
		}
		if deleted < int64(batch) {
			break
		}
	}
	return total, nil
}
