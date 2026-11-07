package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
)

type fakeKeyStore struct {
	records map[string]APIKeyRecord
}

func (f fakeKeyStore) LookupActiveKeyByHash(_ context.Context, keyHash []byte) (APIKeyRecord, error) {
	rec, ok := f.records[string(keyHash)]
	if !ok {
		return APIKeyRecord{}, errors.New("not found")
	}
	return rec, nil
}

func TestAuthenticator_AdminAndScopedKeys(t *testing.T) {
	pepper := make([]byte, 32)
	if _, err := rand.Read(pepper); err != nil {
		t.Fatal(err)
	}
	hasher, err := crypto.NewKeyHasher(pepper)
	if err != nil {
		t.Fatal(err)
	}

	rawIngest, _, _ := crypto.GenerateAPIKey()
	rawSuspended, _, _ := crypto.GenerateAPIKey()
	tenantID := uuid.New()

	store := fakeKeyStore{records: map[string]APIKeyRecord{
		string(hasher.Hash(rawIngest)): {
			ID:           uuid.New(),
			TenantID:     tenantID,
			KeyHash:      hasher.Hash(rawIngest),
			Scope:        ScopeIngest,
			TenantStatus: "ACTIVE",
		},
		string(hasher.Hash(rawSuspended)): {
			ID:           uuid.New(),
			TenantID:     uuid.New(),
			KeyHash:      hasher.Hash(rawSuspended),
			Scope:        ScopeManage,
			TenantStatus: "SUSPENDED",
		},
	}}

	a := NewAuthenticator(hasher, "super-admin-token-0123456789", store)

	// Admin passes admin-only middleware.
	hAdmin := a.Require(true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok || !p.IsAdmin {
			t.Fatal("expected admin principal")
		}
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/v1/tenants", nil)
	req.Header.Set("Authorization", "Bearer super-admin-token-0123456789")
	rec := httptest.NewRecorder()
	hAdmin.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for admin, got %d", rec.Code)
	}

	// Ingest key allowed on ingest route, forbidden on manage route.
	hIngest := a.Require(false, ScopeIngest)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	req = httptest.NewRequest(http.MethodPost, "/v1/events", nil)
	req.Header.Set("Authorization", "Bearer "+rawIngest)
	rec = httptest.NewRecorder()
	hIngest.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for ingest key, got %d", rec.Code)
	}

	hManage := a.Require(true, ScopeManage)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req = httptest.NewRequest(http.MethodPost, "/v1/endpoints", nil)
	req.Header.Set("Authorization", "Bearer "+rawIngest)
	rec = httptest.NewRecorder()
	hManage.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for ingest key on manage route, got %d", rec.Code)
	}

	// Suspended tenant rejected with 403.
	req = httptest.NewRequest(http.MethodPost, "/v1/endpoints", nil)
	req.Header.Set("Authorization", "Bearer "+rawSuspended)
	rec = httptest.NewRecorder()
	hManage.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for suspended tenant, got %d", rec.Code)
	}

	// Missing/malformed headers return 401.
	for _, hdr := range []string{"", "Basic abc", "Bearer "} {
		req = httptest.NewRequest(http.MethodPost, "/v1/events", nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		rec = httptest.NewRecorder()
		hIngest.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("header %q: expected 401, got %d", hdr, rec.Code)
		}
	}
}
