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
	"github.com/mohamed2ze/RelayGrid/internal/backoff"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/eventspec"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"github.com/nats-io/nats.go"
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

	defaultClaimLease     = 30 * time.Second
	concurrencyRetryDelay = 100 * time.Millisecond
	pausedEndpointDelay   = 2 * time.Second
)

var (
	errAlreadySettled      = errors.New("delivery already settled")
	errEpochSuperseded     = errors.New("delivery replay epoch superseded")
	errClaimLost           = errors.New("delivery claim lost or expired")
	errTenantMismatch      = errors.New("cross-tenant envelope rejected")
	errTargetEventMismatch = errors.New("targeted endpoint does not match event type")
	errEndpointPaused      = errors.New("targeted endpoint is paused")
)

// Options tunes worker dispatch behavior.
type Options struct {
	WorkerID        string
	GlobalConc      int
	RetryBaseDelay  time.Duration
	RetryMaxDelay   time.Duration
	FetchBatchSize  int
	FetchMaxWait    time.Duration
	ShutdownGrace   time.Duration
	ClaimLease      time.Duration
	Now             func() time.Time
	RandFloat       func() float64
	StreamPublisher *stream.Publisher
	Metrics         *telemetry.Metrics
	Logger          *slog.Logger
}

type deliveryClaim struct {
	DeliveryID uuid.UUID
	Epoch      int32
	Token      uuid.UUID
}

// Worker pulls event envelopes from NATS JetStream and dispatches signed HTTP webhooks.
type Worker struct {
	pool        *pgxpool.Pool
	queries     *db.Queries
	broker      *broker.Client
	vault       *crypto.Vault
	circuit     *circuit.Coordinator
	httpClient  *http.Client
	opts        Options
	tracer      trace.Tracer
	dispatchSem chan struct{}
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
	if opts.ClaimLease <= 0 {
		opts.ClaimLease = defaultClaimLease
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Worker{
		pool:        pool,
		queries:     db.New(pool),
		broker:      b,
		vault:       vault,
		circuit:     coord,
		httpClient:  httpClient,
		opts:        opts,
		tracer:      otel.Tracer("relaygrid/worker"),
		dispatchSem: make(chan struct{}, opts.GlobalConc),
	}
}

// Run consumes JetStream messages until ctx is cancelled, then drains in-flight dispatches.
// ctx cancellation only stops new fetches; in-flight handlers keep a detached drain context
// bounded by ShutdownGrace, after which stragglers are cancelled and Run returns an error.
func (w *Worker) Run(ctx context.Context) error {
	sub, err := w.broker.PullSubscribe()
	if err != nil {
		return fmt.Errorf("pull subscribe: %w", err)
	}

	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()

	handlerSem := make(chan struct{}, w.opts.GlobalConc)
	var wg sync.WaitGroup

	for ctx.Err() == nil {
		// nats.go rejects combining Context and MaxWait. A child deadline bounds
		// idle polling while preserving parent cancellation for shutdown.
		fetchCtx, cancelFetch := context.WithTimeout(ctx, w.opts.FetchMaxWait)
		msgs, err := sub.Fetch(w.opts.FetchBatchSize, nats.Context(fetchCtx))
		cancelFetch()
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
			case handlerSem <- struct{}{}:
			case <-ctx.Done():
				_ = msg.Nak()
				continue
			}
			wg.Add(1)
			go func(m *nats.Msg) {
				defer wg.Done()
				defer func() { <-handlerSem }()
				w.HandleMessage(handlerCtx, m)
			}(msg)
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(w.opts.ShutdownGrace)
	defer timer.Stop()

	select {
	case <-done:
		return nil
	case <-timer.C:
		w.opts.Logger.Error("worker shutdown grace elapsed; cancelling in-flight deliveries",
			"worker_id", w.opts.WorkerID,
			"shutdown_grace", w.opts.ShutdownGrace,
		)
		cancelHandlers()
		<-done
		return fmt.Errorf("worker shutdown grace %s exceeded with in-flight deliveries", w.opts.ShutdownGrace)
	}
}

// HandleMessage processes a single JetStream envelope, fanning out to matching active endpoints.
// It ACKs only after every required delivery state transition has committed.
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
		w.opts.Logger.Error("failed loading event for envelope", "event_id", env.EventID, "err", err)
		_ = msg.NakWithDelay(2 * time.Second)
		return
	}
	if ev.TenantID != env.TenantID {
		w.opts.Logger.Error("cross-tenant event envelope rejected",
			"event_id", env.EventID,
			"envelope_tenant", env.TenantID,
			"event_tenant", ev.TenantID,
		)
		_ = msg.Term()
		return
	}
	if ev.EventType != env.EventType {
		w.opts.Logger.Error("envelope event type mismatch rejected",
			"event_id", env.EventID,
			"envelope_type", env.EventType,
			"event_type", ev.EventType,
		)
		_ = msg.Term()
		return
	}

	endpoints, err := w.resolveEndpoints(msgCtx, env)
	if err != nil {
		switch {
		case errors.Is(err, errTenantMismatch), errors.Is(err, errTargetEventMismatch):
			w.opts.Logger.Error("rejected envelope targeting invalid endpoint",
				"event_id", env.EventID,
				"tenant_id", env.TenantID,
				"err", err,
			)
			_ = msg.Term()
		case errors.Is(err, errEndpointPaused):
			w.opts.Logger.Info("targeted endpoint is paused; deferring redelivery",
				"event_id", env.EventID,
				"tenant_id", env.TenantID,
			)
			_ = msg.NakWithDelay(pausedEndpointDelay)
		default:
			w.opts.Logger.Warn("failed resolving endpoints", "err", err, "event_id", env.EventID)
			_ = msg.NakWithDelay(2 * time.Second)
		}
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
				// Deleted endpoint: message can be acknowledged safely.
				return nil, nil
			}
			return nil, err
		}
		if ep.TenantID != env.TenantID {
			return nil, errTenantMismatch
		}
		if !eventspec.MatchesAny(ep.EventTypes, env.EventType) {
			return nil, errTargetEventMismatch
		}
		if ep.Status != "ACTIVE" {
			return nil, errEndpointPaused
		}
		return []db.Endpoint{ep}, nil
	}
	all, err := w.queries.ListActiveEndpointsWithSecretByTenant(ctx, env.TenantID)
	if err != nil {
		return nil, err
	}
	matched := make([]db.Endpoint, 0, len(all))
	for _, ep := range all {
		if ep.TenantID != env.TenantID {
			w.opts.Logger.Error("ignoring cross-tenant endpoint during fan-out",
				"event_id", env.EventID,
				"envelope_tenant", env.TenantID,
				"endpoint_tenant", ep.TenantID,
				"endpoint_id", ep.ID,
			)
			continue
		}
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
		w.opts.Logger.Error("generate delivery id failed", "err", err)
		return true, time.Second
	}
	deliv, err := w.queries.EnsureDelivery(ctx, db.EnsureDeliveryParams{
		ID:         deliveryID,
		EventID:    ev.ID,
		EndpointID: ep.ID,
		TenantID:   ev.TenantID,
	})
	if err != nil {
		w.opts.Logger.Error("ensure delivery failed", "event_id", ev.ID, "endpoint_id", ep.ID, "err", err)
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

	select {
	case w.dispatchSem <- struct{}{}:
		defer func() { <-w.dispatchSem }()
	case <-ctx.Done():
		return true, 250 * time.Millisecond
	}

	concToken, err := uuid.NewV7()
	if err != nil {
		w.opts.Logger.Error("generate concurrency token failed", "err", err)
		return true, time.Second
	}
	lease, acquired := w.circuit.TryAcquireConcurrency(ctx, ep.ID, int(ep.MaxConcurrency), concToken.String(), w.opts.ClaimLease)
	if !acquired {
		return true, concurrencyRetryDelay
	}
	defer w.circuit.ReleaseConcurrency(ctx, lease)

	claimToken, err := uuid.NewV7()
	if err != nil {
		w.opts.Logger.Error("generate delivery claim token failed", "err", err)
		return true, time.Second
	}
	claimed, err := w.queries.ClaimDeliveryForDispatch(ctx, db.ClaimDeliveryForDispatchParams{
		ClaimToken:   claimToken,
		ClaimedBy:    pgtype.Text{String: w.opts.WorkerID, Valid: true},
		LeaseSeconds: w.opts.ClaimLease.Seconds(),
		ID:           deliv.ID,
	})
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			w.opts.Logger.Error("claim delivery failed", "delivery_id", deliv.ID, "err", err)
			return true, time.Second
		}
		// Another worker holds the claim, the attempt is not due yet, or the delivery settled.
		cur, getErr := w.queries.GetDeliveryForUpdate(ctx, deliv.ID)
		if getErr != nil {
			if errors.Is(getErr, pgx.ErrNoRows) {
				return false, 0
			}
			w.opts.Logger.Error("load contended delivery failed", "delivery_id", deliv.ID, "err", getErr)
			return true, time.Second
		}
		if cur.Status == "DELIVERED" || cur.Status == "DLQ" {
			return false, 0
		}
		if cur.NextAttemptAt != nil {
			curNow := w.opts.Now()
			if curNow.Before(*cur.NextAttemptAt) {
				return true, cur.NextAttemptAt.Sub(curNow)
			}
		}
		return true, concurrencyRetryDelay
	}
	claim := deliveryClaim{DeliveryID: claimed.ID, Epoch: claimed.ReplayEpoch, Token: claimToken}

	// 1. Check distributed circuit breaker with generation-fenced admission.
	cbRes := w.circuit.AllowCircuit(ctx, ep.ID)
	if !cbRes.Allowed {
		delay := clampDuration(cbRes.RetryAfter, 250*time.Millisecond, 30*time.Second)
		if err := w.recordDeferred(ctx, ev, ep, claim, OutcomeCircuitOpen, "circuit breaker "+cbRes.State, delay); err != nil {
			return w.retryFromPersistError(err)
		}
		return true, delay
	}

	// 2. Check distributed token-bucket rate limiter.
	rateRes := w.circuit.AllowRate(ctx, ep.ID, int(ep.MaxRps))
	if !rateRes.Allowed {
		w.releaseAdmissionDetached(ep.ID, cbRes)
		delay := clampDuration(rateRes.RetryAfter, 50*time.Millisecond, 30*time.Second)
		if err := w.recordDeferred(ctx, ev, ep, claim, OutcomeRateLimited, "rate limit exceeded", delay); err != nil {
			return w.retryFromPersistError(err)
		}
		return true, delay
	}

	// 3. Decrypt signing secret in memory immediately before signing.
	secretBytes, err := w.vault.Decrypt(ep.SecretCiphertext, ep.SecretNonce, ep.ID[:])
	if err != nil {
		w.releaseAdmissionDetached(ep.ID, cbRes)
		w.opts.Logger.Error("decrypt endpoint signing secret failed", "endpoint_id", ep.ID, "err", err)
		if err := w.recordPermanentFailure(ctx, ev, ep, claim, nil, 0, "failed to decrypt signing secret"); err != nil {
			return w.retryFromPersistError(err)
		}
		return false, 0
	}
	bodyBytes, err := json.Marshal(webhookEnvelope{
		ID:        ev.ID.String(),
		Type:      ev.EventType,
		CreatedAt: ev.CreatedAt.UTC().Format(time.RFC3339Nano),
		Data:      json.RawMessage(ev.Payload),
	})
	if err != nil {
		w.releaseAdmissionDetached(ep.ID, cbRes)
		w.opts.Logger.Error("marshal webhook envelope failed", "event_id", ev.ID, "err", err)
		if err := w.recordPermanentFailure(ctx, ev, ep, claim, nil, 0, "failed to marshal envelope"); err != nil {
			return w.retryFromPersistError(err)
		}
		return false, 0
	}

	sendCtx, span := w.tracer.Start(ctx, "worker.DispatchHTTP",
		trace.WithAttributes(
			attribute.String("relaygrid.delivery_id", claim.DeliveryID.String()),
			attribute.String("relaygrid.endpoint_id", ep.ID.String()),
			attribute.String("relaygrid.event_type", ev.EventType),
		),
	)
	defer span.End()

	sigHeader, unixTS := crypto.SignWebhook(string(secretBytes), w.opts.Now(), bodyBytes)
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, ep.Url, bytes.NewReader(bodyBytes))
	if err != nil {
		w.releaseAdmissionDetached(ep.ID, cbRes)
		if err := w.recordPermanentFailure(ctx, ev, ep, claim, nil, 0, "invalid endpoint request URL"); err != nil {
			return w.retryFromPersistError(err)
		}
		return false, 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "RelayGrid-Webhook/1.0")
	req.Header.Set("X-Relay-Event-Id", ev.ID.String())
	req.Header.Set("X-Relay-Delivery-Id", claim.DeliveryID.String())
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
		// Handler context cancellation means shutdown/drain deadline, not an endpoint
		// failure: release admission and claim without charging an attempt so redelivery
		// can proceed promptly.
		if ctx.Err() != nil {
			span.SetAttributes(attribute.String("error.message", "context cancelled"))
			w.releaseAdmissionDetached(ep.ID, cbRes)
			w.releaseClaimBestEffort(claim)
			return true, 250 * time.Millisecond
		}
		if errors.Is(doErr, ssrf.ErrBlockedAddress) {
			w.releaseAdmissionDetached(ep.ID, cbRes)
			span.SetAttributes(attribute.String("error.message", doErr.Error()))
			if err := w.recordPermanentFailure(ctx, ev, ep, claim, nil, latencyMs,
				"blocked by SSRF guard: "+truncate(doErr.Error(), 512)); err != nil {
				return w.retryFromPersistError(err)
			}
			return false, 0
		}
		w.circuit.RecordFailure(ctx, ep.ID, cbRes)
		span.SetAttributes(attribute.String("error.message", doErr.Error()))
		needsRetry, delay, persistErr := w.handleRetryableFailure(ctx, ev, ep, claim, nil, latencyMs, truncate(doErr.Error(), 512), "")
		if persistErr != nil {
			return w.retryFromPersistError(persistErr)
		}
		return needsRetry, delay
	}
	defer func() { _ = resp.Body.Close() }()

	snippet, readErr := ssrf.ReadSnippet(resp.Body)
	if readErr != nil {
		w.opts.Logger.Debug("response snippet read failed", "delivery_id", claim.DeliveryID, "err", readErr)
	}
	statusCode := resp.StatusCode
	span.SetAttributes(attribute.Int("http.response.status_code", statusCode))

	if ctx.Err() != nil {
		w.releaseAdmissionDetached(ep.ID, cbRes)
		w.releaseClaimBestEffort(claim)
		return true, 250 * time.Millisecond
	}

	if backoff.IsSuccessStatus(statusCode) {
		w.circuit.RecordSuccess(ctx, ep.ID, cbRes)
		if err := w.recordSuccess(ctx, ev, ep, claim, statusCode, latencyMs, snippet); err != nil {
			return w.retryFromPersistError(err)
		}
		return false, 0
	}

	if backoff.IsRetryableStatus(statusCode) {
		// 429 indicates throttling rather than endpoint outage; settle a HALF_OPEN probe
		// as reachable, while 408/5xx count as failures.
		if statusCode == http.StatusTooManyRequests {
			w.circuit.RecordNeutral(ctx, ep.ID, cbRes)
		} else {
			w.circuit.RecordFailure(ctx, ep.ID, cbRes)
		}
		needsRetry, delay, persistErr := w.handleRetryableFailure(ctx, ev, ep, claim, &statusCode, latencyMs, snippet, resp.Header.Get("Retry-After"))
		if persistErr != nil {
			return w.retryFromPersistError(persistErr)
		}
		return needsRetry, delay
	}

	// Non-retryable 4xx (or disabled 3xx redirect) -> DLQ immediately; settle probes.
	w.circuit.RecordNeutral(ctx, ep.ID, cbRes)
	if err := w.recordPermanentFailure(ctx, ev, ep, claim, &statusCode, latencyMs, snippet); err != nil {
		return w.retryFromPersistError(err)
	}
	return false, 0
}

func (w *Worker) retryFromPersistError(err error) (bool, time.Duration) {
	if err == nil {
		return false, 0
	}
	if errors.Is(err, errAlreadySettled) || errors.Is(err, errEpochSuperseded) {
		return false, 0
	}
	if errors.Is(err, errClaimLost) {
		w.opts.Logger.Warn("delivery claim lost before state transition", "err", err)
		return true, 250 * time.Millisecond
	}
	w.opts.Logger.Error("delivery state persistence failed; leaving message for redelivery", "err", err)
	return true, time.Second
}

func (w *Worker) releaseAdmissionDetached(endpointID uuid.UUID, admission circuit.AllowResult) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	w.circuit.ReleaseAdmission(ctx, endpointID, admission)
}

func (w *Worker) releaseClaimBestEffort(claim deliveryClaim) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := w.queries.ReleaseDeliveryClaim(ctx, db.ReleaseDeliveryClaimParams{
		ID:          claim.DeliveryID,
		ReplayEpoch: claim.Epoch,
		ClaimToken:  claim.Token,
	}); err != nil {
		w.opts.Logger.Debug("best-effort delivery claim release failed", "delivery_id", claim.DeliveryID, "err", err)
	}
}

func (w *Worker) checkClaimedDelivery(ctx context.Context, q *db.Queries, claim deliveryClaim) (db.Delivery, error) {
	d, err := q.GetDeliveryForUpdate(ctx, claim.DeliveryID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Delivery{}, errAlreadySettled
		}
		return db.Delivery{}, err
	}
	if d.Status == "DELIVERED" || d.Status == "DLQ" {
		return d, errAlreadySettled
	}
	if d.ReplayEpoch != claim.Epoch {
		return d, errEpochSuperseded
	}
	if !d.ClaimToken.Valid || d.ClaimToken.UUID != claim.Token {
		return d, errClaimLost
	}
	return d, nil
}

func (w *Worker) handleRetryableFailure(
	ctx context.Context,
	ev db.Event,
	ep db.Endpoint,
	claim deliveryClaim,
	httpStatus *int,
	latencyMs int,
	snippet string,
	retryAfterHdr string,
) (needsRetry bool, delay time.Duration, err error) {
	now := w.opts.Now()
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := w.checkClaimedDelivery(ctx, q, claim)
	if err != nil {
		return false, 0, err
	}

	nextCount := int(d.AttemptCount) + 1
	attemptNum, err := q.NextAttemptNumber(ctx, claim.DeliveryID)
	if err != nil {
		return false, 0, err
	}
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

	if _, err := q.UpdateDeliveryStateFenced(ctx, db.UpdateDeliveryStateFencedParams{
		Status:        newStatus,
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nextAttemptAt,
		LastError:     pgtype.Text{String: errSummary, Valid: true},
		ID:            claim.DeliveryID,
		ReplayEpoch:   claim.Epoch,
		ClaimToken:    claim.Token,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, 0, errClaimLost
		}
		return false, 0, err
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		return false, 0, fmt.Errorf("generate attempt id: %w", err)
	}
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      claim.DeliveryID,
		AttemptNumber:   attemptNum,
		WorkerID:        w.opts.WorkerID,
		HttpStatus:      nullableInt4(httpStatus),
		LatencyMs:       int32(latencyMs),
		Outcome:         outcome,
		ResponseSnippet: pgtype.Text{String: snippet, Valid: snippet != ""},
		TraceID:         pgtype.Text{String: traceID, Valid: traceID != ""},
	}); err != nil {
		return false, 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, 0, err
	}

	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: claim.DeliveryID.String(),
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
		TS:         now.UTC(),
	})
	return needsRetry, delay, nil
}

func (w *Worker) recordSuccess(ctx context.Context, ev db.Event, ep db.Endpoint, claim deliveryClaim, statusCode, latencyMs int, snippet string) error {
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := w.checkClaimedDelivery(ctx, q, claim)
	if err != nil {
		return err
	}
	nextCount := int(d.AttemptCount) + 1
	attemptNum, err := q.NextAttemptNumber(ctx, claim.DeliveryID)
	if err != nil {
		return err
	}
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)

	if _, err := q.UpdateDeliveryStateFenced(ctx, db.UpdateDeliveryStateFencedParams{
		Status:        "DELIVERED",
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nil,
		LastError:     pgtype.Text{},
		ID:            claim.DeliveryID,
		ReplayEpoch:   claim.Epoch,
		ClaimToken:    claim.Token,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errClaimLost
		}
		return err
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate attempt id: %w", err)
	}
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      claim.DeliveryID,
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
		DeliveryID: claim.DeliveryID.String(),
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

func (w *Worker) recordPermanentFailure(ctx context.Context, ev db.Event, ep db.Endpoint, claim deliveryClaim, httpStatus *int, latencyMs int, snippet string) error {
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := w.checkClaimedDelivery(ctx, q, claim)
	if err != nil {
		return err
	}
	nextCount := int(d.AttemptCount) + 1
	attemptNum, err := q.NextAttemptNumber(ctx, claim.DeliveryID)
	if err != nil {
		return err
	}
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)

	errSummary := truncate(snippet, 256)
	if httpStatus != nil && errSummary == "" {
		errSummary = fmt.Sprintf("HTTP %d (permanent)", *httpStatus)
	}

	if _, err := q.UpdateDeliveryStateFenced(ctx, db.UpdateDeliveryStateFencedParams{
		Status:        "DLQ",
		AttemptCount:  int32(nextCount),
		NextAttemptAt: nil,
		LastError:     pgtype.Text{String: errSummary, Valid: errSummary != ""},
		ID:            claim.DeliveryID,
		ReplayEpoch:   claim.Epoch,
		ClaimToken:    claim.Token,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errClaimLost
		}
		return err
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate attempt id: %w", err)
	}
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      claim.DeliveryID,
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
		DeliveryID: claim.DeliveryID.String(),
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

func (w *Worker) recordDeferred(ctx context.Context, ev db.Event, ep db.Endpoint, claim deliveryClaim, outcome, reason string, delay time.Duration) error {
	now := w.opts.Now()
	nextAt := now.Add(delay).UTC()
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	d, err := w.checkClaimedDelivery(ctx, q, claim)
	if err != nil {
		return err
	}
	nextCount := int(d.AttemptCount) + 1
	attemptNum, err := q.NextAttemptNumber(ctx, claim.DeliveryID)
	if err != nil {
		return err
	}
	if attemptNum <= 0 {
		attemptNum = int32(nextCount)
	}
	traceID := telemetry.TraceIDFromContext(ctx)
	if _, err := q.UpdateDeliveryStateFenced(ctx, db.UpdateDeliveryStateFencedParams{
		Status:        "RETRY_SCHEDULED",
		AttemptCount:  int32(nextCount),
		NextAttemptAt: &nextAt,
		LastError:     pgtype.Text{String: reason, Valid: true},
		ID:            claim.DeliveryID,
		ReplayEpoch:   claim.Epoch,
		ClaimToken:    claim.Token,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errClaimLost
		}
		return err
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate attempt id: %w", err)
	}
	if _, err := q.InsertDeliveryAttempt(ctx, db.InsertDeliveryAttemptParams{
		ID:              attemptID,
		DeliveryID:      claim.DeliveryID,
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
		DeliveryID: claim.DeliveryID.String(),
		EventID:    ev.ID.String(),
		EndpointID: ep.ID.String(),
		TenantID:   ev.TenantID.String(),
		EventType:  ev.EventType,
		Status:     "RETRY_SCHEDULED",
		Attempt:    nextCount,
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
		if err := w.opts.StreamPublisher.Publish(pubCtx, update); err != nil {
			w.opts.Logger.Debug("stream delivery update publish failed", "delivery_id", update.DeliveryID, "err", err)
		}
	}
}

func nullableInt4(v *int) pgtype.Int4 {
	if v == nil {
		return pgtype.Int4{}
	}
	return pgtype.Int4{Int32: int32(*v), Valid: true}
}

func clampDuration(d, min, max time.Duration) time.Duration {
	if d < min {
		return min
	}
	if d > max {
		return max
	}
	return d
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
