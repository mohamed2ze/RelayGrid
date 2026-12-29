package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

const testAdminToken = "admin-token-for-unit-test-123456"

type fakeKeyStore struct {
	rec auth.APIKeyRecord
}

func (f fakeKeyStore) LookupActiveKeyByHash(_ context.Context, keyHash []byte) (auth.APIKeyRecord, error) {
	if !bytes.Equal(f.rec.KeyHash, keyHash) {
		return auth.APIKeyRecord{}, errors.New("not found")
	}
	return f.rec, nil
}

func TestRouter_MeConfigStaticCacheAndProblemErrors(t *testing.T) {
	consoleFS := fstest.MapFS{
		"index.html":    {Data: []byte(`<!doctype html><title>RelayGrid</title>`)},
		"assets/app.js": {Data: []byte(`console.log("ok")`)},
	}
	a := auth.NewAuthenticator(nil, testAdminToken, nil)
	router := NewRouter(Dependencies{
		Auth:               a,
		Hub:                stream.NewHub(nil),
		ConsoleFS:          consoleFS,
		JaegerBaseURL:      "https://jaeger.internal:16686/",
		MockSinkControlURL: "http://mock-sink:9090",
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/me", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /v1/me, got %d: %s", rec.Code, rec.Body.String())
	}
	var me struct {
		IsAdmin      bool     `json:"is_admin"`
		Scopes       []string `json:"scopes"`
		TenantID     string   `json:"tenant_id"`
		ChaosEnabled bool     `json:"chaos_enabled"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if !me.IsAdmin || len(me.Scopes) != 1 || me.Scopes[0] != "admin" || me.TenantID != "" || !me.ChaosEnabled {
		t.Fatalf("unexpected /v1/me response: %+v", me)
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/config", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /v1/config, got %d", rec.Code)
	}
	var cfgResp struct {
		JaegerBaseURL string `json:"jaeger_base_url"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &cfgResp); err != nil {
		t.Fatal(err)
	}
	if cfgResp.JaegerBaseURL != "https://jaeger.internal:16686" {
		t.Fatalf("unexpected jaeger base URL %q", cfgResp.JaegerBaseURL)
	}

	// Unauthenticated API route stays RFC 9457.
	req = httptest.NewRequest(http.MethodGet, "/v1/me", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("Content-Type"), "application/problem+json") {
		t.Fatalf("expected 401 problem, got %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}

	// Unknown /v1 route -> RFC 9457 404.
	req = httptest.NewRequest(http.MethodGet, "/v1/does-not-exist", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Header().Get("Content-Type"), "application/problem+json") {
		t.Fatalf("expected problem 404, got %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	var problem struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil || problem.Code != "NOT_FOUND" {
		t.Fatalf("unexpected 404 body: %s", rec.Body.String())
	}

	// Method not allowed -> RFC 9457 405.
	req = httptest.NewRequest(http.MethodDelete, "/v1/me", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed || !strings.Contains(rec.Header().Get("Content-Type"), "application/problem+json") {
		t.Fatalf("expected problem 405, got %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}

	// Hashed assets are immutable; missing assets are 404 instead of index.html.
	req = httptest.NewRequest(http.MethodGet, "/assets/app.js", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "public, max-age=31536000, immutable" {
		t.Fatalf("expected immutable asset response, got %d %q", rec.Code, rec.Header().Get("Cache-Control"))
	}
	req = httptest.NewRequest(http.MethodGet, "/assets/missing.js", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing asset, got %d", rec.Code)
	}
	for _, path := range []string{"/", "/index.html", "/dlq"} {
		req = httptest.NewRequest(http.MethodGet, path, nil)
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-cache" || !strings.Contains(rec.Body.String(), "<title>RelayGrid</title>") {
			t.Fatalf("expected no-cache index for %s, got %d %q", path, rec.Code, rec.Header().Get("Cache-Control"))
		}
	}
}

func TestRouter_ReplayTenantValidationAndInvalidLimit(t *testing.T) {
	hasher, err := crypto.NewKeyHasher(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	rawKey, _, err := crypto.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	tenantID := uuid.New()
	digest := hasher.Hash(rawKey)
	a := auth.NewAuthenticator(hasher, testAdminToken, fakeKeyStore{rec: auth.APIKeyRecord{
		ID:           uuid.New(),
		TenantID:     tenantID,
		KeyHash:      digest,
		Scope:        auth.ScopeManage,
		TenantStatus: "ACTIVE",
	}})
	router := NewRouter(Dependencies{Auth: a, Hub: stream.NewHub(nil)})

	postReplay := func(token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/dlq/replay", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	// Admin bulk replay without tenant_id is rejected before touching storage.
	rec := postReplay(testAdminToken, `{"limit":10}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"TENANT_REQUIRED"`) {
		t.Fatalf("expected TENANT_REQUIRED, got %d %s", rec.Code, rec.Body.String())
	}
	rec = postReplay(testAdminToken, `{"tenant_id":"not-a-uuid","limit":10}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"INVALID_TENANT_ID"`) {
		t.Fatalf("expected INVALID_TENANT_ID, got %d %s", rec.Code, rec.Body.String())
	}

	// Tenant key cannot replay another tenant's deliveries.
	rec = postReplay(rawKey, `{"tenant_id":"`+uuid.NewString()+`","limit":10}`)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `"code":"TENANT_FORBIDDEN"`) {
		t.Fatalf("expected TENANT_FORBIDDEN, got %d %s", rec.Code, rec.Body.String())
	}
	rec = postReplay(rawKey, `{"tenant_id":"bad","limit":10}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"INVALID_TENANT_ID"`) {
		t.Fatalf("expected INVALID_TENANT_ID for tenant mismatch parse, got %d %s", rec.Code, rec.Body.String())
	}

	// Invalid list limit is 400 before hitting the database service.
	for _, limit := range []string{"abc", "0", "-1", "201", "1.5"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/dlq?limit="+limit, nil)
		req.Header.Set("Authorization", "Bearer "+testAdminToken)
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"INVALID_LIMIT"`) {
			t.Fatalf("limit %q: expected INVALID_LIMIT 400, got %d %s", limit, rec.Code, rec.Body.String())
		}
	}

	// Invalid stats tenant filter is rejected before hitting storage.
	req := httptest.NewRequest(http.MethodGet, "/v1/stats?tenant_id=bad", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"INVALID_TENANT_ID"`) {
		t.Fatalf("expected INVALID_TENANT_ID for stats, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestRouter_RateLimitAndStructuredTraceLog(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	a := auth.NewAuthenticator(nil, testAdminToken, nil)
	router := NewRouter(Dependencies{
		Auth:           a,
		Hub:            stream.NewHub(nil),
		Logger:         logger,
		RateLimitRPS:   1,
		RateLimitBurst: 1,
	})

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	doReq := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/me", nil)
		req.Header.Set("Authorization", "Bearer "+testAdminToken)
		req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	first := doReq()
	if first.Code != http.StatusOK {
		t.Fatalf("expected first request 200, got %d", first.Code)
	}
	second := doReq()
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on second burst request, got %d", second.Code)
	}
	if second.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}
	if !strings.Contains(second.Body.String(), `"code":"RATE_LIMITED"`) {
		t.Fatalf("expected RATE_LIMITED problem, got %s", second.Body.String())
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"trace_id":"`+traceID+`"`) {
		t.Fatalf("expected trace_id in structured request log, got %s", logs)
	}
	if !strings.Contains(logs, `"status":429`) || !strings.Contains(logs, `"error_class":"client_error"`) {
		t.Fatalf("expected structured status/error_class in log, got %s", logs)
	}
}

func TestRouter_SSECredentialLimit(t *testing.T) {
	a := auth.NewAuthenticator(nil, testAdminToken, nil)
	hub := stream.NewHub(nil)
	router := NewRouter(Dependencies{Auth: a, Hub: hub})

	authHeader := "Bearer " + testAdminToken
	var cancels []func()
	for i := 0; i < stream.DefaultMaxSubscribersPerCredential; i++ {
		_, cancel, err := hub.SubscribeForCredential(stream.Filter{}, credentialKey(authHeader))
		if err != nil {
			t.Fatalf("prefill subscription %d failed: %v", i, err)
		}
		cancels = append(cancels, cancel)
	}
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()

	req := httptest.NewRequest(http.MethodGet, "/v1/stream/deliveries", nil)
	req.Header.Set("Authorization", authHeader)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"SSE_LIMIT_REACHED"`) {
		t.Fatalf("expected SSE_LIMIT_REACHED 429, got %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After on SSE limit")
	}
}

func TestReadyz_MissingNATSReported(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	handleReadyz(rec, req, Dependencies{})
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 without postgres, got %d", rec.Code)
	}
	var body struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Status != "unavailable" || body.Checks["postgres"] != "down" || body.Checks["nats"] != "unavailable" {
		t.Fatalf("unexpected readyz payload: %+v", body)
	}
}

func TestServeWithTimeout(t *testing.T) {
	t.Run("timeout returns RFC 9457 504", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/events", nil)
		rec := httptest.NewRecorder()
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		})
		serveWithTimeout(rec, req, 10*time.Millisecond, h)
		if rec.Code != http.StatusGatewayTimeout || !strings.Contains(rec.Body.String(), `"code":"REQUEST_TIMEOUT"`) {
			t.Fatalf("expected 504 REQUEST_TIMEOUT, got %d %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("completes before timeout", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/me", nil)
		rec := httptest.NewRecorder()
		h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Test", "yes")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))
		})
		serveWithTimeout(rec, req, time.Second, h)
		if rec.Code != http.StatusCreated || rec.Header().Get("X-Test") != "yes" || rec.Body.String() != `{"ok":true}` {
			t.Fatalf("unexpected buffered response: %d %q %q", rec.Code, rec.Header().Get("X-Test"), rec.Body.String())
		}
	})
}

func TestNewRouter_DefaultJaegerAndMetrics(t *testing.T) {
	a := auth.NewAuthenticator(nil, testAdminToken, nil)
	router := NewRouter(Dependencies{Auth: a, Hub: stream.NewHub(nil), Metrics: telemetry.NewMetricsFor("relay-api")})
	req := httptest.NewRequest(http.MethodGet, "/v1/config", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"jaeger_base_url":"http://127.0.0.1:16686"`) {
		t.Fatalf("unexpected default config response: %d %s", rec.Code, rec.Body.String())
	}
}
