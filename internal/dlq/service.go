package dlq

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

var (
	ErrNotFound      = errors.New("delivery not found")
	ErrInvalidCursor = errors.New("invalid pagination cursor")
)

// DeliveryDTO represents a delivery record enriched with event/endpoint metadata.
type DeliveryDTO struct {
	ID             uuid.UUID  `json:"id"`
	EventID        uuid.UUID  `json:"event_id"`
	EndpointID     uuid.UUID  `json:"endpoint_id"`
	EndpointURL    string     `json:"endpoint_url"`
	TenantID       uuid.UUID  `json:"tenant_id"`
	EventType      string     `json:"event_type"`
	IdempotencyKey string     `json:"idempotency_key"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	NextAttemptAt  *time.Time `json:"next_attempt_at,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
	TraceContext   string     `json:"trace_context,omitempty"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// AttemptDTO represents an immutable dispatch attempt audit record.
type AttemptDTO struct {
	ID              uuid.UUID `json:"id"`
	DeliveryID      uuid.UUID `json:"delivery_id"`
	AttemptNumber   int       `json:"attempt_number"`
	WorkerID        string    `json:"worker_id"`
	HTTPStatus      *int      `json:"http_status,omitempty"`
	LatencyMs       int       `json:"latency_ms"`
	Outcome         string    `json:"outcome"`
	ResponseSnippet string    `json:"response_snippet,omitempty"`
	TraceID         string    `json:"trace_id,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// ListFilter filters delivery/DLQ queries with stable keyset pagination.
type ListFilter struct {
	TenantID   *uuid.UUID
	EndpointID *uuid.UUID
	Status     string
	EventType  string
	From       *time.Time
	To         *time.Time
	Cursor     string
	Limit      int
}

// ListResult returns paginated delivery items and an optional next cursor.
type ListResult struct {
	Items      []DeliveryDTO `json:"items"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

// ReplayInput specifies a single or filtered batch DLQ replay.
type ReplayInput struct {
	TenantID   *uuid.UUID
	DeliveryID *uuid.UUID
	EndpointID *uuid.UUID
	EventType  string
	From       *time.Time
	To         *time.Time
	Limit      int
}

// ReplayResult reports how many deliveries were atomically requeued via the outbox.
type ReplayResult struct {
	RequeuedCount int       `json:"requeued_count"`
	ReplayJobID   uuid.UUID `json:"replay_job_id"`
}

// Stats holds aggregate delivery and outbox counts.
type Stats struct {
	Pending           int  `json:"pending"`
	RetryScheduled    int  `json:"retry_scheduled"`
	Delivered         int  `json:"delivered"`
	DLQ               int  `json:"dlq"`
	OutboxUnpublished int  `json:"outbox_unpublished"`
	RedisDegraded     bool `json:"redis_degraded"`
}

// Service handles delivery inspection, DLQ listing, and transactional replay.
type Service struct {
	pool    *pgxpool.Pool
	queries *db.Queries
	metrics *telemetry.Metrics
}

// NewService constructs a DLQ Service.
func NewService(pool *pgxpool.Pool, metrics *telemetry.Metrics) *Service {
	return &Service{
		pool:    pool,
		queries: db.New(pool),
		metrics: metrics,
	}
}

// List queries deliveries matching filter using deterministic (updated_at, id) keyset pagination.
func (s *Service) List(ctx context.Context, f ListFilter) (ListResult, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	params := db.ListDeliveriesParams{
		Limit: int32(limit + 1),
	}
	if f.TenantID != nil {
		params.TenantID = uuid.NullUUID{UUID: *f.TenantID, Valid: true}
	}
	if f.EndpointID != nil {
		params.EndpointID = uuid.NullUUID{UUID: *f.EndpointID, Valid: true}
	}
	if f.Status != "" {
		params.Status = pgtype.Text{String: f.Status, Valid: true}
	}
	if f.EventType != "" {
		params.EventType = pgtype.Text{String: f.EventType, Valid: true}
	}
	params.FromTs = f.From
	params.ToTs = f.To

	if f.Cursor != "" {
		ts, id, err := decodeCursor(f.Cursor)
		if err != nil {
			return ListResult{}, err
		}
		params.CursorTs = &ts
		params.CursorID = uuid.NullUUID{UUID: id, Valid: true}
	}

	rows, err := s.queries.ListDeliveries(ctx, params)
	if err != nil {
		return ListResult{}, err
	}

	var nextCursor string
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[limit-1]
		nextCursor = encodeCursor(last.UpdatedAt, last.ID)
	}

	items := make([]DeliveryDTO, 0, len(rows))
	for _, r := range rows {
		items = append(items, DeliveryDTO{
			ID:             r.ID,
			EventID:        r.EventID,
			EndpointID:     r.EndpointID,
			EndpointURL:    r.EndpointUrl,
			TenantID:       r.TenantID,
			EventType:      r.EventType,
			IdempotencyKey: r.IdempotencyKey,
			Status:         r.Status,
			AttemptCount:   int(r.AttemptCount),
			NextAttemptAt:  r.NextAttemptAt,
			LastError:      r.LastError.String,
			TraceContext:   r.TraceContext.String,
			UpdatedAt:      r.UpdatedAt.UTC(),
		})
	}
	return ListResult{Items: items, NextCursor: nextCursor}, nil
}

// GetWithAttempts returns a delivery and its immutable attempt history (tenant-isolated).
func (s *Service) GetWithAttempts(ctx context.Context, tenantID *uuid.UUID, deliveryID uuid.UUID) (DeliveryDTO, []AttemptDTO, error) {
	params := db.GetDeliveryByIDParams{ID: deliveryID}
	if tenantID != nil {
		params.TenantID = uuid.NullUUID{UUID: *tenantID, Valid: true}
	}
	r, err := s.queries.GetDeliveryByID(ctx, params)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return DeliveryDTO{}, nil, ErrNotFound
		}
		return DeliveryDTO{}, nil, err
	}

	attemptRows, err := s.queries.ListDeliveryAttempts(ctx, db.ListDeliveryAttemptsParams{
		DeliveryID: deliveryID,
		Limit:      100,
	})
	if err != nil {
		return DeliveryDTO{}, nil, err
	}
	attempts := make([]AttemptDTO, 0, len(attemptRows))
	for _, a := range attemptRows {
		var status *int
		if a.HttpStatus.Valid {
			v := int(a.HttpStatus.Int32)
			status = &v
		}
		attempts = append(attempts, AttemptDTO{
			ID:              a.ID,
			DeliveryID:      a.DeliveryID,
			AttemptNumber:   int(a.AttemptNumber),
			WorkerID:        a.WorkerID,
			HTTPStatus:      status,
			LatencyMs:       int(a.LatencyMs),
			Outcome:         a.Outcome,
			ResponseSnippet: a.ResponseSnippet.String,
			TraceID:         a.TraceID.String,
			CreatedAt:       a.CreatedAt.UTC(),
		})
	}

	return DeliveryDTO{
		ID:             r.ID,
		EventID:        r.EventID,
		EndpointID:     r.EndpointID,
		EndpointURL:    r.EndpointUrl,
		TenantID:       r.TenantID,
		EventType:      r.EventType,
		IdempotencyKey: r.IdempotencyKey,
		Status:         r.Status,
		AttemptCount:   int(r.AttemptCount),
		NextAttemptAt:  r.NextAttemptAt,
		LastError:      r.LastError.String,
		TraceContext:   r.TraceContext.String,
		UpdatedAt:      r.UpdatedAt.UTC(),
	}, attempts, nil
}

// Replay atomically moves matching DLQ deliveries back to PENDING (resetting retry budget),
// inserts targeted outbox_records rows, and emits pg_notify('outbox_events', ...).
func (s *Service) Replay(ctx context.Context, in ReplayInput) (ReplayResult, error) {
	limit := in.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}

	jobID, err := uuid.NewV7()
	if err != nil {
		return ReplayResult{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return ReplayResult{}, fmt.Errorf("begin replay tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := db.New(tx)
	params := db.SelectDLQForReplayParams{
		Limit:  int32(limit),
		FromTs: in.From,
		ToTs:   in.To,
	}
	if in.TenantID != nil {
		params.TenantID = uuid.NullUUID{UUID: *in.TenantID, Valid: true}
	}
	if in.DeliveryID != nil {
		params.DeliveryID = uuid.NullUUID{UUID: *in.DeliveryID, Valid: true}
	}
	if in.EndpointID != nil {
		params.EndpointID = uuid.NullUUID{UUID: *in.EndpointID, Valid: true}
	}
	if in.EventType != "" {
		params.EventType = pgtype.Text{String: in.EventType, Valid: true}
	}

	selected, err := q.SelectDLQForReplay(ctx, params)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("select dlq rows: %w", err)
	}
	if len(selected) == 0 {
		return ReplayResult{RequeuedCount: 0, ReplayJobID: jobID}, tx.Commit(ctx)
	}

	ids := make([]uuid.UUID, 0, len(selected))
	for _, row := range selected {
		ids = append(ids, row.ID)
	}
	resetCount, err := q.ResetDeliveryForReplay(ctx, ids)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("reset deliveries for replay: %w", err)
	}
	if resetCount != int64(len(selected)) {
		return ReplayResult{}, fmt.Errorf("reset deliveries for replay: expected %d rows, reset %d", len(selected), resetCount)
	}
	for _, row := range selected {
		outboxID, err := uuid.NewV7()
		if err != nil {
			return ReplayResult{}, err
		}
		if _, err := q.InsertOutboxRecord(ctx, db.InsertOutboxRecordParams{
			ID:               outboxID,
			EventID:          row.EventID,
			TenantID:         row.TenantID,
			EventType:        row.EventType,
			TargetEndpointID: uuid.NullUUID{UUID: row.EndpointID, Valid: true},
			ReplayJobID:      uuid.NullUUID{UUID: jobID, Valid: true},
		}); err != nil {
			return ReplayResult{}, fmt.Errorf("insert replay outbox row: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, ingest.OutboxNotifyChannel, jobID.String()); err != nil {
		return ReplayResult{}, fmt.Errorf("notify replay outbox: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return ReplayResult{}, fmt.Errorf("commit replay tx: %w", err)
	}

	if s.metrics != nil {
		s.metrics.DLQReplayed.Add(float64(len(selected)))
	}
	return ReplayResult{RequeuedCount: len(selected), ReplayJobID: jobID}, nil
}

// GetStats computes aggregate delivery and outbox backlog counts.
func (s *Service) GetStats(ctx context.Context, tenantID *uuid.UUID, redisDegraded bool) (Stats, error) {
	var t uuid.NullUUID
	if tenantID != nil {
		t = uuid.NullUUID{UUID: *tenantID, Valid: true}
	}
	row, err := s.queries.DeliveryStats(ctx, t)
	if err != nil {
		return Stats{}, err
	}
	var lag int32
	if tenantID != nil {
		lag, err = s.queries.CountUnpublishedOutboxByTenant(ctx, *tenantID)
	} else {
		lag, err = s.queries.CountUnpublishedOutbox(ctx)
	}
	if err != nil {
		return Stats{}, err
	}
	return Stats{
		Pending:           int(row.Pending),
		RetryScheduled:    int(row.RetryScheduled),
		Delivered:         int(row.Delivered),
		DLQ:               int(row.Dlq),
		OutboxUnpublished: int(lag),
		RedisDegraded:     redisDegraded,
	}, nil
}

func encodeCursor(ts time.Time, id uuid.UUID) string {
	raw := fmt.Sprintf("%d|%s", ts.UTC().UnixNano(), id.String())
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(cursor string) (time.Time, uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	nsStr, idStr, ok := strings.Cut(string(raw), "|")
	if !ok {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	var ns int64
	if _, err := fmt.Sscanf(nsStr, "%d", &ns); err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	return time.Unix(0, ns).UTC(), id, nil
}
