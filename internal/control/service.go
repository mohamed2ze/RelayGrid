package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/eventspec"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
)

var (
	ErrNotFound         = errors.New("resource not found")
	ErrConflict         = errors.New("resource already exists")
	ErrValidation       = errors.New("validation failed")
	ErrSSRFBlocked      = errors.New("webhook URL blocked by SSRF policy")
	ErrEndpointLimitHit = errors.New("tenant endpoint limit reached (max 100)")
)

// TenantDTO is the API representation of a tenant.
type TenantDTO struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// APIKeyDTO exposes key metadata; RawKey is only populated on creation.
type APIKeyDTO struct {
	ID        uuid.UUID  `json:"id"`
	TenantID  uuid.UUID  `json:"tenant_id"`
	KeyPrefix string     `json:"key_prefix"`
	Scope     string     `json:"scope"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	APIKey    string     `json:"api_key,omitempty"`
}

// EndpointDTO omits encrypted secret material; SigningSecret is populated only on create/rotate.
type EndpointDTO struct {
	ID             uuid.UUID              `json:"id"`
	TenantID       uuid.UUID              `json:"tenant_id"`
	URL            string                 `json:"url"`
	EventTypes     []string               `json:"event_types"`
	Status         string                 `json:"status"`
	MaxRPS         int                    `json:"max_rps"`
	MaxConcurrency int                    `json:"max_concurrency"`
	MaxAttempts    int                    `json:"max_attempts"`
	CreatedAt      time.Time              `json:"created_at"`
	UpdatedAt      time.Time              `json:"updated_at"`
	Circuit        circuit.StatusSnapshot `json:"circuit"`
	SigningSecret  string                 `json:"signing_secret,omitempty"`
}

// CreateEndpointInput describes endpoint registration fields.
type CreateEndpointInput struct {
	TenantID       uuid.UUID
	URL            string
	EventTypes     []string
	MaxRPS         int
	MaxConcurrency int
	MaxAttempts    int
}

// UpdateEndpointInput describes partial endpoint updates.
type UpdateEndpointInput struct {
	URL            *string
	EventTypes     []string
	Status         *string
	MaxRPS         *int
	MaxConcurrency *int
	MaxAttempts    *int
}

// Service manages tenants, API keys, and webhook endpoints.
type Service struct {
	pool    *pgxpool.Pool
	queries *db.Queries
	vault   *crypto.Vault
	hasher  *crypto.KeyHasher
	guard   ssrf.Guard
	circuit *circuit.Coordinator
}

// NewService constructs a control plane Service.
func NewService(pool *pgxpool.Pool, vault *crypto.Vault, hasher *crypto.KeyHasher, guard ssrf.Guard, coord *circuit.Coordinator) *Service {
	return &Service{
		pool:    pool,
		queries: db.New(pool),
		vault:   vault,
		hasher:  hasher,
		guard:   guard,
		circuit: coord,
	}
}

// CreateTenant registers a new active tenant.
func (s *Service) CreateTenant(ctx context.Context, name string) (TenantDTO, error) {
	trimmed := strings.TrimSpace(name)
	if len(trimmed) < 2 || len(trimmed) > 80 {
		return TenantDTO{}, fmt.Errorf("%w: tenant name must be 2..80 characters", ErrValidation)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return TenantDTO{}, err
	}
	row, err := s.queries.CreateTenant(ctx, db.CreateTenantParams{
		ID:   id,
		Name: trimmed,
	})
	if err != nil {
		if isUniqueViolation(err) {
			return TenantDTO{}, fmt.Errorf("%w: tenant %q already exists", ErrConflict, trimmed)
		}
		return TenantDTO{}, err
	}
	return TenantDTO{ID: row.ID, Name: row.Name, Status: row.Status, CreatedAt: row.CreatedAt.UTC()}, nil
}

// ListTenants lists tenants ordered newest first.
func (s *Service) ListTenants(ctx context.Context, limit int32) ([]TenantDTO, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.queries.ListTenants(ctx, limit)
	if err != nil {
		return nil, err
	}
	out := make([]TenantDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, TenantDTO{ID: r.ID, Name: r.Name, Status: r.Status, CreatedAt: r.CreatedAt.UTC()})
	}
	return out, nil
}

// CreateAPIKey provisions a scoped API key and returns the plaintext value once.
func (s *Service) CreateAPIKey(ctx context.Context, tenantID uuid.UUID, scope string) (APIKeyDTO, error) {
	switch scope {
	case auth.ScopeIngest, auth.ScopeManage, auth.ScopeRead:
	default:
		return APIKeyDTO{}, fmt.Errorf("%w: scope must be ingest, manage, or read", ErrValidation)
	}
	if _, err := s.queries.GetTenantByID(ctx, tenantID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return APIKeyDTO{}, ErrNotFound
		}
		return APIKeyDTO{}, err
	}

	rawKey, prefix, err := crypto.GenerateAPIKey()
	if err != nil {
		return APIKeyDTO{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return APIKeyDTO{}, err
	}
	row, err := s.queries.CreateAPIKey(ctx, db.CreateAPIKeyParams{
		ID:        id,
		TenantID:  tenantID,
		KeyPrefix: prefix,
		KeyHash:   s.hasher.Hash(rawKey),
		Scope:     scope,
	})
	if err != nil {
		return APIKeyDTO{}, err
	}
	return APIKeyDTO{
		ID:        row.ID,
		TenantID:  row.TenantID,
		KeyPrefix: row.KeyPrefix,
		Scope:     row.Scope,
		RevokedAt: row.RevokedAt,
		CreatedAt: row.CreatedAt.UTC(),
		APIKey:    rawKey,
	}, nil
}

// ListAPIKeys returns key metadata (never hashes or plaintext keys).
func (s *Service) ListAPIKeys(ctx context.Context, tenantID uuid.UUID) ([]APIKeyDTO, error) {
	rows, err := s.queries.ListAPIKeysByTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	out := make([]APIKeyDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, APIKeyDTO{
			ID:        r.ID,
			TenantID:  r.TenantID,
			KeyPrefix: r.KeyPrefix,
			Scope:     r.Scope,
			RevokedAt: r.RevokedAt,
			CreatedAt: r.CreatedAt.UTC(),
		})
	}
	return out, nil
}

// RevokeAPIKey marks an API key as revoked.
func (s *Service) RevokeAPIKey(ctx context.Context, tenantID, keyID uuid.UUID) error {
	affected, err := s.queries.RevokeAPIKey(ctx, db.RevokeAPIKeyParams{
		ID:       keyID,
		TenantID: tenantID,
	})
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

// CreateEndpoint validates SSRF rules, generates & encrypts whsec_..., and stores the endpoint.
func (s *Service) CreateEndpoint(ctx context.Context, in CreateEndpointInput) (EndpointDTO, error) {
	if in.TenantID == uuid.Nil {
		return EndpointDTO{}, fmt.Errorf("%w: tenant_id is required", ErrValidation)
	}
	if err := s.validateEndpointURL(ctx, in.URL); err != nil {
		return EndpointDTO{}, err
	}
	patterns, err := validateEventPatterns(in.EventTypes)
	if err != nil {
		return EndpointDTO{}, err
	}
	maxRPS := defaultInt(in.MaxRPS, 50)
	maxConc := defaultInt(in.MaxConcurrency, 10)
	maxAttempts := defaultInt(in.MaxAttempts, 5)
	if err := validateLimits(maxRPS, maxConc, maxAttempts); err != nil {
		return EndpointDTO{}, err
	}

	if _, err := s.queries.GetTenantByID(ctx, in.TenantID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EndpointDTO{}, ErrNotFound
		}
		return EndpointDTO{}, err
	}

	count, err := s.queries.CountEndpointsByTenant(ctx, in.TenantID)
	if err != nil {
		return EndpointDTO{}, err
	}
	if count >= eventspec.MaxEndpointsPerTen {
		return EndpointDTO{}, ErrEndpointLimitHit
	}

	epID, err := uuid.NewV7()
	if err != nil {
		return EndpointDTO{}, err
	}
	secret, err := crypto.GenerateWebhookSecret()
	if err != nil {
		return EndpointDTO{}, err
	}
	ct, nonce, err := s.vault.Encrypt([]byte(secret), epID[:])
	if err != nil {
		return EndpointDTO{}, err
	}

	row, err := s.queries.CreateEndpoint(ctx, db.CreateEndpointParams{
		ID:               epID,
		TenantID:         in.TenantID,
		Url:              strings.TrimSpace(in.URL),
		EventTypes:       patterns,
		SecretCiphertext: ct,
		SecretNonce:      nonce,
		MaxRps:           int32(maxRPS),
		MaxConcurrency:   int32(maxConc),
		MaxAttempts:      int32(maxAttempts),
	})
	if err != nil {
		return EndpointDTO{}, err
	}

	dto := EndpointDTO{
		ID:             row.ID,
		TenantID:       row.TenantID,
		URL:            row.Url,
		EventTypes:     row.EventTypes,
		Status:         row.Status,
		MaxRPS:         int(row.MaxRps),
		MaxConcurrency: int(row.MaxConcurrency),
		MaxAttempts:    int(row.MaxAttempts),
		CreatedAt:      row.CreatedAt.UTC(),
		UpdatedAt:      row.UpdatedAt.UTC(),
		Circuit:        s.circuitStatus(ctx, row.ID),
		SigningSecret:  secret,
	}
	return dto, nil
}

// ListEndpoints returns endpoints scoped to tenantID (or all endpoints when tenantID is nil for admin).
func (s *Service) ListEndpoints(ctx context.Context, tenantID *uuid.UUID) ([]EndpointDTO, error) {
	if tenantID != nil {
		rows, err := s.queries.ListEndpointsByTenant(ctx, *tenantID)
		if err != nil {
			return nil, err
		}
		out := make([]EndpointDTO, 0, len(rows))
		for _, r := range rows {
			out = append(out, EndpointDTO{
				ID:             r.ID,
				TenantID:       r.TenantID,
				URL:            r.Url,
				EventTypes:     r.EventTypes,
				Status:         r.Status,
				MaxRPS:         int(r.MaxRps),
				MaxConcurrency: int(r.MaxConcurrency),
				MaxAttempts:    int(r.MaxAttempts),
				CreatedAt:      r.CreatedAt.UTC(),
				UpdatedAt:      r.UpdatedAt.UTC(),
				Circuit:        s.circuitStatus(ctx, r.ID),
			})
		}
		return out, nil
	}

	rows, err := s.queries.ListAllEndpoints(ctx, 200)
	if err != nil {
		return nil, err
	}
	out := make([]EndpointDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, EndpointDTO{
			ID:             r.ID,
			TenantID:       r.TenantID,
			URL:            r.Url,
			EventTypes:     r.EventTypes,
			Status:         r.Status,
			MaxRPS:         int(r.MaxRps),
			MaxConcurrency: int(r.MaxConcurrency),
			MaxAttempts:    int(r.MaxAttempts),
			CreatedAt:      r.CreatedAt.UTC(),
			UpdatedAt:      r.UpdatedAt.UTC(),
			Circuit:        s.circuitStatus(ctx, r.ID),
		})
	}
	return out, nil
}

// UpdateEndpoint updates endpoint configuration (pause/resume/url/limits).
func (s *Service) UpdateEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID, in UpdateEndpointInput) (EndpointDTO, error) {
	params := db.UpdateEndpointParams{
		ID:       endpointID,
		TenantID: tenantID,
	}
	if in.URL != nil {
		if err := s.validateEndpointURL(ctx, *in.URL); err != nil {
			return EndpointDTO{}, err
		}
		params.Url = pgtype.Text{String: strings.TrimSpace(*in.URL), Valid: true}
	}
	if in.EventTypes != nil {
		patterns, err := validateEventPatterns(in.EventTypes)
		if err != nil {
			return EndpointDTO{}, err
		}
		params.EventTypes = patterns
	}
	if in.Status != nil {
		st := strings.ToUpper(strings.TrimSpace(*in.Status))
		if st != "ACTIVE" && st != "PAUSED" {
			return EndpointDTO{}, fmt.Errorf("%w: status must be ACTIVE or PAUSED", ErrValidation)
		}
		params.Status = pgtype.Text{String: st, Valid: true}
	}
	if in.MaxRPS != nil {
		if *in.MaxRPS < 1 || *in.MaxRPS > 1000 {
			return EndpointDTO{}, fmt.Errorf("%w: max_rps must be 1..1000", ErrValidation)
		}
		params.MaxRps = pgtype.Int4{Int32: int32(*in.MaxRPS), Valid: true}
	}
	if in.MaxConcurrency != nil {
		if *in.MaxConcurrency < 1 || *in.MaxConcurrency > 50 {
			return EndpointDTO{}, fmt.Errorf("%w: max_concurrency must be 1..50", ErrValidation)
		}
		params.MaxConcurrency = pgtype.Int4{Int32: int32(*in.MaxConcurrency), Valid: true}
	}
	if in.MaxAttempts != nil {
		if *in.MaxAttempts < 1 || *in.MaxAttempts > 10 {
			return EndpointDTO{}, fmt.Errorf("%w: max_attempts must be 1..10", ErrValidation)
		}
		params.MaxAttempts = pgtype.Int4{Int32: int32(*in.MaxAttempts), Valid: true}
	}

	row, err := s.queries.UpdateEndpoint(ctx, params)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EndpointDTO{}, ErrNotFound
		}
		return EndpointDTO{}, err
	}
	return EndpointDTO{
		ID:             row.ID,
		TenantID:       row.TenantID,
		URL:            row.Url,
		EventTypes:     row.EventTypes,
		Status:         row.Status,
		MaxRPS:         int(row.MaxRps),
		MaxConcurrency: int(row.MaxConcurrency),
		MaxAttempts:    int(row.MaxAttempts),
		CreatedAt:      row.CreatedAt.UTC(),
		UpdatedAt:      row.UpdatedAt.UTC(),
		Circuit:        s.circuitStatus(ctx, row.ID),
	}, nil
}

// RotateEndpointSecret generates and encrypts a new signing secret, returning it once.
func (s *Service) RotateEndpointSecret(ctx context.Context, tenantID, endpointID uuid.UUID) (EndpointDTO, error) {
	secret, err := crypto.GenerateWebhookSecret()
	if err != nil {
		return EndpointDTO{}, err
	}
	ct, nonce, err := s.vault.Encrypt([]byte(secret), endpointID[:])
	if err != nil {
		return EndpointDTO{}, err
	}
	row, err := s.queries.RotateEndpointSecret(ctx, db.RotateEndpointSecretParams{
		ID:               endpointID,
		TenantID:         tenantID,
		SecretCiphertext: ct,
		SecretNonce:      nonce,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EndpointDTO{}, ErrNotFound
		}
		return EndpointDTO{}, err
	}
	return EndpointDTO{
		ID:             row.ID,
		TenantID:       row.TenantID,
		URL:            row.Url,
		EventTypes:     row.EventTypes,
		Status:         row.Status,
		MaxRPS:         int(row.MaxRps),
		MaxConcurrency: int(row.MaxConcurrency),
		MaxAttempts:    int(row.MaxAttempts),
		CreatedAt:      row.CreatedAt.UTC(),
		UpdatedAt:      row.UpdatedAt.UTC(),
		Circuit:        s.circuitStatus(ctx, row.ID),
		SigningSecret:  secret,
	}, nil
}

// LookupEndpointTenant resolves the owning tenant for an admin-scoped endpoint PATCH/rotate call.
func (s *Service) LookupEndpointTenant(ctx context.Context, endpointID uuid.UUID) (uuid.UUID, error) {
	ep, err := s.queries.GetEndpointWithSecretByID(ctx, endpointID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, ErrNotFound
		}
		return uuid.Nil, err
	}
	return ep.TenantID, nil
}

func (s *Service) validateEndpointURL(ctx context.Context, raw string) error {
	if _, err := s.guard.ValidateURL(raw); err != nil {
		if errors.Is(err, ssrf.ErrBlockedAddress) || errors.Is(err, ssrf.ErrForbiddenScheme) || errors.Is(err, ssrf.ErrForbiddenUserinfo) {
			return fmt.Errorf("%w: %v", ErrSSRFBlocked, err)
		}
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	if !s.guard.AllowPrivateSinks {
		if err := s.guard.ValidateResolvedHost(ctx, raw); err != nil {
			if errors.Is(err, ssrf.ErrBlockedAddress) {
				return fmt.Errorf("%w: %v", ErrSSRFBlocked, err)
			}
			// DNS lookup failures on non-resolvable test domains should fail validation cleanly.
			return fmt.Errorf("%w: %v", ErrValidation, err)
		}
	}
	return nil
}

func (s *Service) circuitStatus(ctx context.Context, epID uuid.UUID) circuit.StatusSnapshot {
	if s.circuit == nil {
		return circuit.StatusSnapshot{State: circuit.StateClosed}
	}
	return s.circuit.GetStatus(ctx, epID)
}

func validateEventPatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 || len(patterns) > eventspec.MaxEventTypesPerEP {
		return nil, fmt.Errorf("%w: event_types must contain 1..%d entries", ErrValidation, eventspec.MaxEventTypesPerEP)
	}
	seen := make(map[string]struct{}, len(patterns))
	out := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		p := strings.TrimSpace(raw)
		if err := eventspec.ValidateEventPattern(p); err != nil {
			return nil, fmt.Errorf("%w: invalid event pattern %q: %v", ErrValidation, p, err)
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out, nil
}

func validateLimits(rps, conc, attempts int) error {
	if rps < 1 || rps > 1000 {
		return fmt.Errorf("%w: max_rps must be 1..1000", ErrValidation)
	}
	if conc < 1 || conc > 50 {
		return fmt.Errorf("%w: max_concurrency must be 1..50", ErrValidation)
	}
	if attempts < 1 || attempts > 10 {
		return fmt.Errorf("%w: max_attempts must be 1..10", ErrValidation)
	}
	return nil
}

func defaultInt(v, fallback int) int {
	if v == 0 {
		return fallback
	}
	return v
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
