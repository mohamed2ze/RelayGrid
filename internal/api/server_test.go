package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func TestRouter_HealthReadySecurityAndSPA(t *testing.T) {
	consoleFS := fstest.MapFS{
		"index.html": {Data: []byte(`<!doctype html><title>RelayGrid</title>`)},
		"app.js":     {Data: []byte(`console.log("ok")`)},
	}
	hub := stream.NewHub(nil)
	metrics := telemetry.NewMetrics()
	a := auth.NewAuthenticator(nil, "admin-token-for-unit-test-123456", nil)

	router := NewRouter(Dependencies{
		Auth:               a,
		Hub:                hub,
		Metrics:            metrics,
		ConsoleFS:          consoleFS,
		CORSAllowedOrigins: []string{"https://console.example.com"},
	})

	// /healthz returns 200 with security headers.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", rec.Code)
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("expected DENY frame header")
	}

	// /readyz returns 503 when postgres pool is nil.
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 without postgres, got %d", rec.Code)
	}

	// /metrics exposes Prometheus counters.
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "relaygrid_redis_degraded") {
		t.Fatalf("expected prometheus metrics output, got %d", rec.Code)
	}

	// Unauthenticated API call returns RFC 9457 401.
	req = httptest.NewRequest(http.MethodGet, "/v1/endpoints", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("Content-Type"), "problem+json") {
		t.Fatalf("expected 401 problem+json, got %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}

	// Chaos route disabled when MockSinkControlURL unset.
	req = httptest.NewRequest(http.MethodGet, "/v1/chaos/status", nil)
	req.Header.Set("Authorization", "Bearer admin-token-for-unit-test-123456")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for disabled chaos proxy, got %d", rec.Code)
	}

	// SPA route fallback serves index.html.
	req = httptest.NewRequest(http.MethodGet, "/dlq", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<title>RelayGrid</title>") {
		t.Fatalf("expected SPA index.html, got %d %q", rec.Code, rec.Body.String())
	}

	// CORS preflight honors allowlist only.
	req = httptest.NewRequest(http.MethodOptions, "/v1/events", nil)
	req.Header.Set("Origin", "https://console.example.com")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "https://console.example.com" {
		t.Fatalf("expected CORS allowlist match, got %d %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}
}
