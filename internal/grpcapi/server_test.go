package grpcapi

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	relayv1 "github.com/mohamed2ze/RelayGrid/internal/gen/relay/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeKeys struct {
	recs map[string]auth.APIKeyRecord
}

func (f fakeKeys) LookupActiveKeyByHash(_ context.Context, keyHash []byte) (auth.APIKeyRecord, error) {
	r, ok := f.recs[string(keyHash)]
	if !ok {
		return auth.APIKeyRecord{}, errors.New("not found")
	}
	return r, nil
}

func TestPublishEvent_AuthAndValidation(t *testing.T) {
	pepper := make([]byte, 32)
	_, _ = rand.Read(pepper)
	hasher, _ := crypto.NewKeyHasher(pepper)
	readKey, _, _ := crypto.GenerateAPIKey()
	suspendedKey, _, _ := crypto.GenerateAPIKey()

	store := fakeKeys{recs: map[string]auth.APIKeyRecord{
		string(hasher.Hash(readKey)): {
			ID:           uuid.New(),
			TenantID:     uuid.New(),
			KeyHash:      hasher.Hash(readKey),
			Scope:        auth.ScopeRead,
			TenantStatus: "ACTIVE",
		},
		string(hasher.Hash(suspendedKey)): {
			ID:           uuid.New(),
			TenantID:     uuid.New(),
			KeyHash:      hasher.Hash(suspendedKey),
			Scope:        auth.ScopeIngest,
			TenantStatus: "SUSPENDED",
		},
	}}

	a := auth.NewAuthenticator(hasher, "admin-token-for-grpc-test-012345", store)
	_ = NewGRPCServer(a, nil)
	srv := &Server{auth: a}

	// Missing metadata -> Unauthenticated.
	if _, err := srv.PublishEvent(context.Background(), &relayv1.PublishEventRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	// Missing authorization header -> Unauthenticated.
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-other", "1"))
	if _, err := srv.PublishEvent(ctx, &relayv1.PublishEventRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	// Malformed bearer header -> Unauthenticated.
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Basic foo"))
	if _, err := srv.PublishEvent(ctx, &relayv1.PublishEventRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	// Wrong token -> Unauthenticated.
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer rg_live_invalid"))
	if _, err := srv.PublishEvent(ctx, &relayv1.PublishEventRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	// Suspended tenant -> PermissionDenied.
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+suspendedKey))
	if _, err := srv.PublishEvent(ctx, &relayv1.PublishEventRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for suspended tenant, got %v", err)
	}

	// Read-only key -> PermissionDenied (needs ingest scope).
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+readKey))
	if _, err := srv.PublishEvent(ctx, &relayv1.PublishEventRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for read key, got %v", err)
	}
}
