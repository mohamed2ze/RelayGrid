package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/httpx"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
)

func TestRouter_ChaosProxyForwardsAndHandlesErrors(t *testing.T) {
	var mu sync.Mutex
	var gotMethod, gotPath, gotAuth, gotCT, gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		gotBody = string(raw)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	a := auth.NewAuthenticator(nil, testAdminToken, nil)
	router := NewRouter(Dependencies{
		Auth:                 a,
		Hub:                  stream.NewHub(nil),
		MockSinkControlURL:   upstream.URL,
		MockSinkControlToken: "control-secret",
	})
	do := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testAdminToken)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	rec := do(http.MethodGet, "/v1/chaos/status", "")
	if rec.Code != http.StatusOK || rec.Body.String() != `{"ok":true}` {
		t.Fatalf("chaos status failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Content-Type") != "application/json; charset=utf-8" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected proxy response headers: %v", rec.Header())
	}
	mu.Lock()
	if gotMethod != http.MethodGet || gotPath != "/control/status" || gotAuth != "Bearer control-secret" || gotBody != "" {
		t.Fatalf("unexpected upstream GET: method=%s path=%s auth=%s body=%q", gotMethod, gotPath, gotAuth, gotBody)
	}
	mu.Unlock()

	rec = do(http.MethodPost, "/v1/chaos/mode", `{"mode":"fail"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("chaos mode failed: %d %s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	if gotMethod != http.MethodPost || gotPath != "/control/mode" || gotCT != "application/json" || gotBody != `{"mode":"fail"}` {
		t.Fatalf("unexpected upstream POST: method=%s path=%s ct=%s body=%q", gotMethod, gotPath, gotCT, gotBody)
	}
	mu.Unlock()

	// Oversized chaos body is rejected before forwarding.
	rec = do(http.MethodPost, "/v1/chaos/reset", strings.Repeat("x", 9000))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"INVALID_REQUEST"`) {
		t.Fatalf("expected 400 INVALID_REQUEST for oversized body, got %d %s", rec.Code, rec.Body.String())
	}

	// Unreachable mock-sink control plane returns 502.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	badRouter := NewRouter(Dependencies{
		Auth:               a,
		Hub:                stream.NewHub(nil),
		MockSinkControlURL: closedURL,
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/chaos/status", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rr := httptest.NewRecorder()
	badRouter.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadGateway || !strings.Contains(rr.Body.String(), `"code":"MOCK_SINK_UNAVAILABLE"`) {
		t.Fatalf("expected 502 MOCK_SINK_UNAVAILABLE, got %d %s", rr.Code, rr.Body.String())
	}

	// Invalid upstream URL fails while constructing the proxy request.
	h := proxyChaos("://bad", "", http.MethodGet, "/control/status")
	req = httptest.NewRequest(http.MethodGet, "/v1/chaos/status", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusInternalServerError || !strings.Contains(rr.Body.String(), `"code":"PROXY_ERROR"`) {
		t.Fatalf("expected 500 PROXY_ERROR, got %d %s", rr.Code, rr.Body.String())
	}
}

func TestWriteControlAndDecodeErrorHelpers(t *testing.T) {
	controlCases := []struct {
		err    error
		status int
		code   string
	}{
		{control.ErrNotFound, http.StatusNotFound, "NOT_FOUND"},
		{control.ErrConflict, http.StatusConflict, "CONFLICT"},
		{control.ErrSSRFBlocked, http.StatusUnprocessableEntity, "SSRF_BLOCKED"},
		{control.ErrEndpointLimitHit, http.StatusUnprocessableEntity, "ENDPOINT_LIMIT_REACHED"},
		{fmt.Errorf("%w: bad limits", control.ErrValidation), http.StatusBadRequest, "VALIDATION_ERROR"},
		{errors.New("unexpected"), http.StatusInternalServerError, "INTERNAL_ERROR"},
	}
	for _, tc := range controlCases {
		rr := httptest.NewRecorder()
		writeControlErr(rr, httptest.NewRequest(http.MethodGet, "/", nil), tc.err)
		if rr.Code != tc.status || !strings.Contains(rr.Body.String(), `"code":"`+tc.code+`"`) {
			t.Errorf("control error %v: got %d %s", tc.err, rr.Code, rr.Body.String())
		}
	}

	rr := httptest.NewRecorder()
	writeDecodeErr(rr, httptest.NewRequest(http.MethodPost, "/", nil), fmt.Errorf("wrapped: %w", httpx.ErrBodyTooLarge))
	if rr.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rr.Body.String(), `"code":"PAYLOAD_TOO_LARGE"`) {
		t.Fatalf("expected 413 PAYLOAD_TOO_LARGE, got %d %s", rr.Code, rr.Body.String())
	}
	rr = httptest.NewRecorder()
	writeDecodeErr(rr, httptest.NewRequest(http.MethodPost, "/", nil), errors.New("bad token"))
	if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), `"code":"INVALID_JSON"`) {
		t.Fatalf("expected 400 INVALID_JSON, got %d %s", rr.Code, rr.Body.String())
	}
}
