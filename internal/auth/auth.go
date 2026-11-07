package auth

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/httpx"
)

const (
	ScopeIngest = "ingest"
	ScopeManage = "manage"
	ScopeRead   = "read"
)

var (
	ErrMissingAuth     = errors.New("missing bearer authorization header")
	ErrInvalidToken    = errors.New("invalid or revoked token")
	ErrTenantSuspended = errors.New("tenant is suspended")
	ErrForbiddenScope  = errors.New("insufficient scope for this operation")
)

// Principal represents an authenticated caller (either admin or tenant API key).
type Principal struct {
	IsAdmin  bool
	KeyID    uuid.UUID
	TenantID uuid.UUID
	Scope    string
}

// APIKeyRecord is the persistence projection needed to verify a tenant API key.
type APIKeyRecord struct {
	ID           uuid.UUID
	TenantID     uuid.UUID
	KeyHash      []byte
	Scope        string
	TenantStatus string
}

// KeyStore loads an active API key record by its HMAC-SHA256 digest.
type KeyStore interface {
	LookupActiveKeyByHash(ctx context.Context, keyHash []byte) (APIKeyRecord, error)
}

// Authenticator verifies admin bearer tokens and scoped tenant API keys.
type Authenticator struct {
	hasher     *crypto.KeyHasher
	adminToken string
	store      KeyStore
}

// NewAuthenticator creates an Authenticator.
func NewAuthenticator(hasher *crypto.KeyHasher, adminToken string, store KeyStore) *Authenticator {
	return &Authenticator{
		hasher:     hasher,
		adminToken: adminToken,
		store:      store,
	}
}

// ExtractBearer parses an Authorization header with the Bearer scheme.
func ExtractBearer(headerValue string) (string, error) {
	if headerValue == "" {
		return "", ErrMissingAuth
	}
	scheme, token, ok := strings.Cut(headerValue, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", ErrInvalidToken
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", ErrInvalidToken
	}
	return token, nil
}

// Authenticate verifies a raw bearer token (admin or tenant API key).
func (a *Authenticator) Authenticate(ctx context.Context, rawToken string) (Principal, error) {
	if rawToken == "" {
		return Principal{}, ErrMissingAuth
	}
	if a.adminToken != "" && subtle.ConstantTimeCompare([]byte(rawToken), []byte(a.adminToken)) == 1 {
		return Principal{IsAdmin: true, Scope: "admin"}, nil
	}
	if !strings.HasPrefix(rawToken, crypto.APIKeyPrefix) || a.store == nil || a.hasher == nil {
		return Principal{}, ErrInvalidToken
	}
	digest := a.hasher.Hash(rawToken)
	rec, err := a.store.LookupActiveKeyByHash(ctx, digest)
	if err != nil {
		return Principal{}, ErrInvalidToken
	}
	if !crypto.EqualHash(digest, rec.KeyHash) {
		return Principal{}, ErrInvalidToken
	}
	if rec.TenantStatus != "ACTIVE" {
		return Principal{}, ErrTenantSuspended
	}
	return Principal{
		IsAdmin:  false,
		KeyID:    rec.ID,
		TenantID: rec.TenantID,
		Scope:    rec.Scope,
	}, nil
}

// Authorize checks whether principal is permitted by the allowed scope list.
// When allowAdmin is true, an admin principal bypasses tenant key scopes.
func Authorize(p Principal, allowAdmin bool, allowedScopes ...string) bool {
	if p.IsAdmin {
		return allowAdmin
	}
	for _, s := range allowedScopes {
		if p.Scope == s {
			return true
		}
	}
	return false
}

type contextKey struct{}

// WithPrincipal stores the authenticated Principal on ctx.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, contextKey{}, p)
}

// PrincipalFromContext retrieves the authenticated Principal if present.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(contextKey{}).(Principal)
	return p, ok
}

// Require returns middleware authenticating bearer tokens and enforcing scope.
func (a *Authenticator) Require(allowAdmin bool, allowedScopes ...string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, err := ExtractBearer(r.Header.Get("Authorization"))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "Authentication required", err.Error())
				return
			}
			p, err := a.Authenticate(r.Context(), token)
			if err != nil {
				if errors.Is(err, ErrTenantSuspended) {
					httpx.WriteProblem(w, r, http.StatusForbidden, "TENANT_SUSPENDED", "Tenant is suspended", "")
					return
				}
				httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "Invalid credentials", "")
				return
			}
			if !Authorize(p, allowAdmin, allowedScopes...) {
				httpx.WriteProblem(w, r, http.StatusForbidden, "FORBIDDEN", "Insufficient scope", "")
				return
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
		})
	}
}
