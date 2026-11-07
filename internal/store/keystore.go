package store

import (
	"context"

	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/db"
)

// APIKeyStore adapts sqlc Queries to auth.KeyStore.
type APIKeyStore struct {
	queries *db.Queries
}

// NewAPIKeyStore creates an APIKeyStore backed by PostgreSQL queries.
func NewAPIKeyStore(queries *db.Queries) *APIKeyStore {
	return &APIKeyStore{queries: queries}
}

// LookupActiveKeyByHash returns an active API key record matching the HMAC-SHA256 hash.
func (s *APIKeyStore) LookupActiveKeyByHash(ctx context.Context, keyHash []byte) (auth.APIKeyRecord, error) {
	row, err := s.queries.GetActiveAPIKeyByHash(ctx, keyHash)
	if err != nil {
		return auth.APIKeyRecord{}, err
	}
	return auth.APIKeyRecord{
		ID:           row.ID,
		TenantID:     row.TenantID,
		KeyHash:      row.KeyHash,
		Scope:        row.Scope,
		TenantStatus: row.TenantStatus,
	}, nil
}
