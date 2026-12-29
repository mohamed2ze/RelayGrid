package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSinkState_ModesAndBoundedHistory(t *testing.T) {
	s := newSinkState("whsec_demo")
	if !s.setMode(modeFailing, 0) {
		t.Fatal("expected 503 mode accepted")
	}
	if s.setMode("999", 0) {
		t.Fatal("expected invalid mode rejected")
	}
	if !s.setMode(modeSlow, 2*time.Second) {
		t.Fatal("expected slow mode accepted")
	}

	for i := 0; i < maxStoredEvents+10; i++ {
		s.record(receivedEvent{EventID: "evt"})
	}
	mode, delay, total, evs := s.snapshot()
	if mode != modeSlow || delay != 2*time.Second {
		t.Fatalf("unexpected mode/delay: %s / %v", mode, delay)
	}
	if total != maxStoredEvents+10 || len(evs) != maxStoredEvents {
		t.Fatalf("expected total=%d len=%d, got %d / %d", maxStoredEvents+10, maxStoredEvents, total, len(evs))
	}
	if truncateString("abcdef", 3) != "abc" || truncateString("ab", 5) != "ab" {
		t.Fatal("unexpected truncateString output")
	}
}

func TestHandler_ControlTokenProtection(t *testing.T) {
	state := newSinkState("")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := newHandler(state, "control-secret-token", logger)

	// Public endpoints stay unauthenticated.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(`{"ok":true}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /webhook 200, got %d", rec.Code)
	}

	// Control endpoints require the bearer token.
	req = httptest.NewRequest(http.MethodGet, "/control/status", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/control/status", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong token, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/control/status", nil)
	req.Header.Set("Authorization", "Bearer control-secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with token, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/control/mode", strings.NewReader(`{"mode":"410"}`))
	req.Header.Set("Authorization", "Bearer control-secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"410"`) {
		t.Fatalf("expected mode 410 update, got %d %s", rec.Code, rec.Body.String())
	}

	// Empty control token disables /control entirely with 404.
	disabled := newHandler(state, "", logger)
	req = httptest.NewRequest(http.MethodGet, "/control/status", nil)
	req.Header.Set("Authorization", "Bearer anything")
	rec = httptest.NewRecorder()
	disabled.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when control token is empty, got %d", rec.Code)
	}
}
