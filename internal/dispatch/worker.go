package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/mohamed2ze/RelayGrid/internal/backoff"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/eventspec"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	OutcomeSucceeded       = "SUCCEEDED"
	OutcomeFailedRetryable = "FAILED_RETRYABLE"
	OutcomeFailedPermanent = "FAILED_PERMANENT"
	OutcomeRateLimited     = "RATE_LIMITED"
	OutcomeCircuitOpen     = "CIRCUIT_OPEN"
)

// Options tunes worker dispatch behavior.
type Options struct {
	WorkerID         string
	GlobalConc       int
	RetryBaseDelay   time.Duration
	RetryMaxDelay    time.Duration
	FetchBatchSize   int
	FetchMaxWait     time.Duration
	ShutdownGrace    time.Duration
	Now              func() time.Time
	RandFloat        func() float64
	StreamPublisher  *stream.Publisher
	Metrics          *telemetry.Metrics
	Logger           *slog.Logger
}

// Worker pulls event envelopes from NATS JetStream and dispatches signed HTTP webhooks.
type Worker struct {
	pool       *pgxpool.Pool
	queries    *db.Queries
	broker     *broker.Client
	vault      *crypto.Vault
	circuit    *circuit.Coordinator
	httpClient *http.Client
	opts       Options
	tracer     trace.Tracer

	semMu sync.Mutex
	epSem map[uuid.UUID]chan struct{}
}

// NewWorker creates a Worker pool instance.
func NewWorker(pool *pgxpool.Pool, b *broker.Client, vault *crypto.Vault, coord *circuit.Coordinator, httpClient *http.Client, opts Options) *Worker {
	if opts.WorkerID == "" {
		opts.WorkerID = "worker-1"
	}
	if opts.GlobalConc <= 0 {
		opts.GlobalConc = 64
	}
	if opts.RetryBaseDelay <= 0 {
		opts.RetryBaseDelay = time.Second
	}
	if opts.RetryMaxDelay <= 0 {
		opts.RetryMaxDelay = 60 * time.Second
	}
	if opts.FetchBatchSize <= 0 {
		opts.FetchBatchSize = 16
	}
	if opts.FetchMaxWait <= 0 {
		opts.FetchMaxWait = 500 * time.Millisecond
	}
	if opts.ShutdownGrace <= 0 {
		opts.ShutdownGrace = 12 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Worker{
		pool:       pool,
		queries:    db.New(pool),
		broker:     b,
		vault:      vault,
		circuit:    coord,
		httpClient: httpClient,
		opts:       opts,
		tracer:     otel.Tracer("relaygrid/worker"),
		epSem:      make(map[uuid.UUID]chan struct{}),
	}
}

// Run consumes JetStream messages until ctx is cancelled, then drains in-flight dispatches.
func (w *Worker) Run(ctx context.Context) error {
	sub, err := w.broker.PullSubscribe()
	if err != nil {
		return fmt.Errorf("pull subscribe: %w", err)
	}

	globalSem := make(chan struct{}, w.opts.GlobalConc)
	var wg sync.WaitGroup

	for ctx.Err() == nil {
		msgs, err := sub.Fetch(w.opts.FetchBatchSize, nats.MaxWait(w.opts.FetchMaxWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if ctx.Err() != nil {
				break
			}
			w.opts.Logger.Warn("jetstream fetch failed", "worker_id", w.opts.WorkerID, "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		for _, msg := range msgs {
			if ctx.Err() != nil {
				// Release unstarted messages immediately for another worker.
				_ = msg.Nak()
				continue
			}
			select {
			case globalSem <- struct{}{}:
			case <-ctx.Done():
				_ = msg.Nak()
				continue
			}
			wg.Add(1)
			go func(m *nats.Msg) {
				defer wg.Done()
				defer func() { <-globalSem }()
				w.HandleMessage(ctx, m)
			}(msg)
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(w.opts.ShutdownGrace):
		w.opts.Logger.Warn("worker shutdown grace elapsed with in-flight deliveries", "worker_id", w.opts.WorkerID)
	}
	return nil
}

// HandleMessage processes a single JetStream envelope, fanning out to matching active endpoints.
func (w *Worker) HandleMessage(ctx context.Context, msg *nats.Msg) {
	env, err := broker.ParseEnvelope(msg)
	if err != nil {
		w.opts.Logger.Error("invalid jetstream envelope; terminating", "err", err)
		_ = msg.Term()
		return
	}

	msgCtx := telemetry.ExtractTraceparent(ctx, env.Traceparent)
	msgCtx, span := w.tracer.Start(msgCtx, "worker.HandleMessage",
		trace.WithAttributes(
			attribute.String("relaygrid.worker_id", w.opts.WorkerID),
			attribute.String("relaygrid.event_id", env.EventID.String()),
			attribute.String("relaygrid.event_type", env.EventType),
		),
	)
	defer span.End()

	ev, err := w.queries.GetEventByID(msgCtx, env.EventID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_ = msg.Ack()
			return
		}
		_ = msg.NakWithDelay(2 * time.Second)
		return
	}

	endpoints, err := w.resolveEndpoints(msgCtx, env)
	if err != nil {
		w.opts.Logger.Warn("failed resolving endpoints", "err", err, "event_id", env.EventID)
		_ = msg.NakWithDelay(2 * time.Second)
		return
	}
	if len(endpoints) == 0 {
		_ = msg.Ack()
		return
	}

	type epOutcome struct {
		retryAfter time.Duration
		needsRetry bool
	}
	outcomes := make([]epOutcome, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Add(1)
		go func(idx int, endpoint db.Endpoint) {
			defer wg.Done()
			retry, delay := w.deliverToEndpoint(msgCtx, ev, endpoint)
			outcomes[idx] = epOutcome{needsRetry: retry, retryAfter: delay}
		}(i, ep)
	}
	wg.Wait()

	var minDelay time.Duration
	anyRetry := false
	for _, o := range outcomes {
		if o.needsRetry {
			anyRetry = true
			if minDelay == 0 || o.retryAfter < minDelay {
				minDelay = o.retryAfter
			}
		}
	}

	if !anyRetry {
		_ = msg.Ack()
		return
	}
	if minDelay < 50*time.Millisecond {
		minDelay = 50 * time.Millisecond
	}
	_ = msg.NakWithDelay(minDelay)
}

func (w *Worker) resolveEndpoints(ctx context.Context, env broker.Envelope) ([]db.Endpoint, error) {
	if env.TargetEndpointID != nil {
		ep, err := w.queries.GetEndpointWithSecretByID(ctx, *env.TargetEndpointID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, nil
			}
			return nil, err
		}
		if ep.Status != "ACTIVE" {
			return nil, nil
		}
		return []db.Endpoint{ep}, nil
	}
	all, err := w.queries.ListActiveEndpointsWithSecretByTenant(ctx, env.TenantID)
	if err != nil {
		return nil, err
	}
	matched := make([]db.Endpoint, 0, len(all))
	for _, ep := range all {
		if eventspec.MatchesAny(ep.EventTypes, env.EventType) {
			matched = append(matched, ep)
		}
	}
	return matched, nil
}

type webhookEnvelope struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt string          `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

func (w *Worker) deliverToEndpoint(ctx context.Context, ev db.Event, ep db.Endpoint) (needsRetry bool, retryAfter time.Duration) {
	deliveryID, err := uuid.NewV7()
	if err != nil {
		return true, time.Second
	}
	deliv, err := w.queries.EnsureDelivery(ctx, db.EnsureDeliveryParams{
		ID:         deliveryID,
		EventID:    ev.ID,
		EndpointID: ep.ID,
		TenantID:   ev.TenantID,
	})
	if err != nil {
		return true, time.Second
	}
	// Terminal states are never re-dispatched (guards against AckWait redelivery duplicates).
	if deliv.Status == "DELIVERED" || deliv.Status == "DLQ" {
		return false, 0
	}
	now := w.opts.Now()
	if deliv.NextAttemptAt != nil && now.Before(*deliv.NextAttemptAt) {
		return true, deliv.NextAttemptAt.Sub(now)
	}

	// Acquire per-endpoint concurrency slot.
	sem := w.endpointSemaphore(ep.ID, int(ep.MaxConcurrency))
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return true, 250 * time.Millisecond
	}

	// 1. Check distributed circuit breaker.
	cbRes := w.circuit.AllowCircuit(ctx, ep.ID)
	if !cbRes.Allowed {
		delay := cbRes.RetryAfter
		if delay < 250*time.Millisecond {
			delay = 250 * time.Millisecond
		}
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
		_ = w.recordDeferred(ctx, ev, ep, deliv.ID, OutcomeCircuitOpen, "circuit breaker "+cbRes.State, delay)
		return true, delay
	}

	// 2. Check distributed token-bucket rate limiter.
	rateRes := w.circuit.AllowRate(ctx, ep.ID, int(ep.MaxRps))
	if !rateRes.Allowed {
		delay := rateRes.RetryAfter
		if delay < 50*time.Millisecond {
			delay = 50 * time.Millisecond
		}
		_ = w.recordDeferred(ctx, ev, ep, deliv.ID, OutcomeRateLimited, "rate limit exceeded", delay)
		return true, delay
	}

	// 3. Decrypt signing secret in memory immediately before signing.
	secretBytes, err := w.vault.Decrypt(ep.SecretCiphertext, ep.SecretNonce, ep.ID[:])
	if err != nil {
		_ = w.recordPermanentFailure(ctx, ev, ep, deliv.ID, nil, 0, "failed to decrypt signing secret")
		return false, 0
	}
	bodyBytes, err := json.Marshal(webhookEnvelope{
		ID:        ev.ID.String(),
		Type:      ev.EventType,
		CreatedAt: ev.CreatedAt.UTC().Format(time.RFC3339Nano),
		Data:      json.RawMessage(ev.Payload),
	})
	if err != nil {
		_ = w.recordPermanentFailure(ctx, ev, ep, deliv.ID, nil, 0, "failed to marshal envelope")
		return false, 0
	}

	sendCtx, span := w.tracer.Start(ctx, "worker.DispatchHTTP",
		trace.WithAttributes(
			attribute.String("relaygrid.delivery_id", deliv.ID.String()),
			attribute.String("relaygrid.endpoint_id", ep.ID.String()),
			attribute.String("relaygrid.event_type", ev.EventType),
		),
	)
	defer span.End()

	sigHeader, unixTS := crypto.SignWebhook(string(secretBytes), w.opts.Now(), bodyBytes)
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, ep.Url, bytes.NewReader(bodyBytes))
	if err != nil {
		_ = w.recordPermanentFailure(sendCtx, ev, ep, deliv.ID, nil, 0, "invalid endpoint request URL")
		return false, 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "RelayGrid-Webhook/1.0")
	req.Header.Set("X-Relay-Event-Id", ev.ID.String())
	req.Header.Set("X-Relay-Delivery-Id", deliv.ID.String())
	req.Header.Set("X-Relay-Event-Type", ev.EventType)
	req.Header.Set("X-Relay-Timestamp", unixTS)
	req.Header.Set("X-Relay-Signature", sigHeader)
	otel.GetTextMapPropagator().Inject(sendCtx, propagation.HeaderCarrier(req.Header))

	attemptStart := w.opts.Now()
	resp, doErr := w.httpClient.Do(req)
	latencyMs := int(w.opts.Now().Sub(attemptStart).Milliseconds())
	if latencyMs < 0 {
		latencyMs = 0
	}

	if doErr != nil {
		// If worker context was cancelled mid-flight (e.g., SIGTERM), do not charge an attempt
		// or mutate circuit breaker state; let JetStream redeliver cleanly.
		if ctx.Err() != nil {
			return true, 250 * time.Millisecond
		}
		if errors.Is(doErr, ssrf.ErrBlockedAddress) {
			_ = w.recordPermanentFailure(sendCtx, ev, ep, deliv.ID, nil, latencyMs, "blocked by SSRF guard: "+truncate(doErr.Error(), 512))
			return false, 0
		}
		w.circuit.RecordFailure(sendCtx, ep.ID)
		span.SetAttributes(attribute.String("error.message", doErr.Error()))
		return w.handleRetryableFailure(sendCtx, ev, ep, deliv.ID, nil, latencyMs, truncate(doErr.Error(), 512), "")
	}
	defer func() { _ = resp.Body.Close() }()

	snippet, _ := ssrf.ReadSnippet(resp.Body)
	statusCode := resp.StatusCode
	span.SetAttributes(attribute.Int("http.response.status_code", statusCode))

	if backoff.IsSuccessStatus(statusCode) {
		w.circuit.RecordSuccess(sendCtx, ep.ID)
		_ = w.recordSuccess(sendCtx, ev, ep, deliv.ID, statusCode, latencyMs, snippet)
		return false, 0
	}

	if backoff.IsRetryableStatus(statusCode) {
		// 429 indicates throttling rather than server outage; record CB failure on 408/5xx.
		if statusCode == http.StatusRequestTimeout || statusCode >= 500 {
			w.circuit.RecordFailure(sendCtx, ep.ID)
		}
		return w.handleRetryableFailure(sendCtx, ev, ep, deliv.ID, &statusCode, latencyMs, snippet, resp.Header.Get("Retry-After"))
	}

	// Non-retryable 4xx (or redirect 3xx which is disabled) -> DLQ immediately.
	_ = w.recordPermanentFailure(sendCtx, ev, ep, deliv.ID, &statusCode, latencyMs, snippet)
	return false, 0
}

func (w *Worker) handleRetryableFailure(
	ctx context.Context,
	ev db.Event,
	ep db.Endpoint,
	deliveryID uuid.UUID,
	httpStatus *int,
	latencyMs int,
	snippet string,
	retryAfterHdr string,
) (needsRetry bool, delay time.Duration) {
	now := w.opts.Now()
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return true, w.opts.RetryBaseDelay
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := q.GetDeliveryForUpdate(ctx, deliveryID)
	if err != nil {
		return true, w.opts.RetryBaseDelay
	}
	if d.Status == "DELIVERED" || d.Status == "DLQ" {
		return false, 0
	}

	nextCount := int(d.AttemptCount) + 1
	attemptNum, _ := q.NextAttemptNumber(ctx, deliveryID)
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)

	newStatus := "RETRY_SCHEDULED"
	outcome := OutcomeFailedRetryable
	var nextAttemptAt *time.Time
	if nextCount >= int(ep.MaxAttempts) {
		newStatus = "DLQ"
		outcome = OutcomeFailedPermanent
		needsRetry = false
	} else {
		needsRetry = true
		if ra, ok := backoff.ParseRetryAfter(retryAfterHdr, now, w.opts.RetryMaxDelay); ok {
			delay = ra
		} else {
			delay = backoff.Compute(nextCount, w.opts.RetryBaseDelay, w.opts.RetryMaxDelay, w.opts.RandFloat)
		}
		t := now.Add(delay).UTC()
		nextAttemptAt = &t
	}

	errSummary := fmt.Sprintf("attempt %d failed", nextCount)
	if httpStatus != nil {
		errSummary = fmt.Sprintf("HTTP %d", *httpStatus)
	} else if snippet != "" {
		errSummary = truncate(snippet, 256)
	}

	if _, err := q.UpdateDeliveryState(ctx, db.UpdateDeliveryStateParams{
		ID:            deliveryID,
		Status:        newStatus,
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nextAttemptAt,
		LastError:     pgtype.Text{String: errSummary, Valid: true},
	}); err != nil {
		return true, w.opts.RetryBaseDelay
	}
	attemptID, _ := uuid.NewV7()
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      deliveryID,
		AttemptNumber:   attemptNum,
		WorkerID:        w.opts.WorkerID,
		HttpStatus:      nullableInt4(httpStatus),
		LatencyMs:       int32(latencyMs),
		Outcome:         outcome,
		ResponseSnippet: pgtype.Text{String: snippet, Valid: snippet != ""},
		TraceID:         pgtype.Text{String: traceID, Valid: traceID != ""},
	}); err != nil {
		return true, w.opts.RetryBaseDelay
	}
	if err := tx.Commit(ctx); err != nil {
		return true, w.opts.RetryBaseDelay
	}

	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: deliveryID.String(),
		EventID:    ev.ID.String(),
		EndpointID: ep.ID.String(),
		TenantID:   ev.TenantID.String(),
		EventType:  ev.EventType,
		Status:     newStatus,
		Attempt:    nextCount,
		HTTPStatus: httpStatus,
		LatencyMs:  latencyMs,
		Outcome:    outcome,
		TraceID:    traceID,
		TS:         w.opts.Now().UTC(),
	})
	return needsRetry, delay
}

func (w *Worker) recordSuccess(ctx context.Context, ev db.Event, ep db.Endpoint, deliveryID uuid.UUID, statusCode, latencyMs int, snippet string) error {
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := q.GetDeliveryForUpdate(ctx, deliveryID)
	if err != nil || d.Status == "DELIVERED" {
		return err
	}
	nextCount := int(d.AttemptCount) + 1
	attemptNum, _ := q.NextAttemptNumber(ctx, deliveryID)
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)

	if _, err := q.UpdateDeliveryState(ctx, db.UpdateDeliveryStateParams{
		ID:            deliveryID,
		Status:        "DELIVERED",
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nil,
		LastError:     pgtype.Text{},
	}); err != nil {
		return err
	}
	attemptID, _ := uuid.NewV7()
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      deliveryID,
		AttemptNumber:   attemptNum,
		WorkerID:        w.opts.WorkerID,
		HttpStatus:      pgtype.Int4{Int32: int32(statusCode), Valid: true},
		LatencyMs:       int32(latencyMs),
		Outcome:         OutcomeSucceeded,
		ResponseSnippet: pgtype.Text{String: snippet, Valid: snippet != ""},
		TraceID:         pgtype.Text{String: traceID, Valid: traceID != ""},
	}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: deliveryID.String(),
		EventID:    ev.ID.String(),
		EndpointID: ep.ID.String(),
		TenantID:   ev.TenantID.String(),
		EventType:  ev.EventType,
		Status:     "DELIVERED",
		Attempt:    nextCount,
		HTTPStatus: &statusCode,
		LatencyMs:  latencyMs,
		Outcome:    OutcomeSucceeded,
		TraceID:    traceID,
		TS:         w.opts.Now().UTC(),
	})
	return nil
}

func (w *Worker) recordPermanentFailure(ctx context.Context, ev db.Event, ep db.Endpoint, deliveryID uuid.UUID, httpStatus *int, latencyMs int, snippet string) error {
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := q.GetDeliveryForUpdate(ctx, deliveryID)
	if err != nil || d.Status == "DELIVERED" || d.Status == "DLQ" {
		return err
	}
	nextCount := int(d.AttemptCount) + 1
	attemptNum, _ := q.NextAttemptNumber(ctx, deliveryID)
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)

	errSummary := truncate(snippet, 256)
	if httpStatus != nil && errSummary == "" {
		errSummary = fmt.Sprintf("HTTP %d (permanent)", *httpStatus)
	}

	if _, err := q.UpdateDeliveryState(ctx, db.UpdateDeliveryStateParams{
		ID:            deliveryID,
		Status:        "DLQ",
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nil,
		LastError:     pgtype.Text{String: errSummary, Valid: errSummary != ""},
	}); err != nil {
		return err
	}
	attemptID, _ := uuid.NewV7()
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      deliveryID,
		AttemptNumber:   attemptNum,
		WorkerID:        w.opts.WorkerID,
		HttpStatus:      nullableInt4(httpStatus),
		LatencyMs:       int32(latencyMs),
		Outcome:         OutcomeFailedPermanent,
		ResponseSnippet: pgtype.Text{String: snippet, Valid: snippet != ""},
		TraceID:         pgtype.Text{String: traceID, Valid: traceID != ""},
	}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: deliveryID.String(),
		EventID:    ev.ID.String(),
		EndpointID: ep.ID.String(),
		TenantID:   ev.TenantID.String(),
		EventType:  ev.EventType,
		Status:     "DLQ",
		Attempt:    nextCount,
		HTTPStatus: httpStatus,
		LatencyMs:  latencyMs,
		Outcome:    OutcomeFailedPermanent,
		TraceID:    traceID,
		TS:         w.opts.Now().UTC(),
	})
	return nil
}

func (w *Worker) recordDeferred(ctx context.Context, ev db.Event, ep db.Endpoint, deliveryID uuid.UUID, outcome, reason string, delay time.Duration) error {
	now := w.opts.Now()
	nextAt := now.Add(delay).UTC()
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := q.GetDeliveryForUpdate(ctx, deliveryID)
	if err != nil || d.Status == "DELIVERED" || d.Status == "DLQ" {
		return err
	}
	traceID := telemetry.TraceIDFromContext(ctx)
	if _, err := q.UpdateDeliveryState(ctx, db.UpdateDeliveryStateParams{
		ID:            deliveryID,
		Status:        "RETRY_SCHEDULED",
		AttemptCount:  d.AttemptCount,
		NextAttemptAt: &nextAt,
		LastError:     pgtype.Text{String: reason, Valid: true},
	}); err != nil {
		return err
	}
	attemptNum, _ := q.NextAttemptNumber(ctx, deliveryID)
	if attemptNum <= 0 {
		attemptNum = 1
	}
	attemptID, _ := uuid.NewV7()
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      deliveryID,
		AttemptNumber:   attemptNum,
		WorkerID:        w.opts.WorkerID,
		LatencyMs:       0,
		Outcome:         outcome,
		ResponseSnippet: pgtype.Text{String: reason, Valid: true},
		TraceID:         pgtype.Text{String: traceID, Valid: traceID != ""},
	}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: deliveryID.String(),
		EventID:    ev.ID.String(),
		EndpointID: ep.ID.String(),
		TenantID:   ev.TenantID.String(),
		EventType:  ev.EventType,
		Status:     "RETRY_SCHEDULED",
		Attempt:    int(d.AttemptCount),
		LatencyMs:  0,
		Outcome:    outcome,
		TraceID:    traceID,
		TS:         now.UTC(),
	})
	return nil
}

func (w *Worker) emitMetricsAndStream(ctx context.Context, update stream.DeliveryUpdate) {
	if w.opts.Metrics != nil {
		w.opts.Metrics.DispatchTotal.WithLabelValues(update.Outcome).Inc()
		if update.LatencyMs > 0 {
			w.opts.Metrics.DispatchDuration.WithLabelValues(update.Outcome).Observe(float64(update.LatencyMs) / 1000.0)
		}
	}
	if w.opts.StreamPublisher != nil {
		pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = w.opts.StreamPublisher.Publish(pubCtx, update)
	}
}

func (w *Worker) endpointSemaphore(epID uuid.UUID, maxConc int) chan struct{} {
	if maxConc < 1 {
		maxConc = 1
	}
	w.semMu.Lock()
	defer w.semMu.Unlock()
	ch, ok := w.epSem[epID]
	if !ok || cap(ch) != maxConc {
		// Note: preserve existing channel if currently held to avoid over-admission.
		if !ok {
			ch = make(chan struct{}, maxConc)
			w.epSem[epID] = ch
		}
	}
	return ch
}

func nullableInt4(v *int) pgtype.Int4 {
	if v == nil {
		return pgtype.Int4{}
	}
	return pgtype.Int4{Int32: int32(*v), Valid: true}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
