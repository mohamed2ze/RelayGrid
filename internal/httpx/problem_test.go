package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWriteProblemAndSecurityHeaders(t *testing.T) {
	h := SecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteProblem(w, r, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "Payload exceeds limit", "max 262144 bytes")
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/events", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
		t.Fatalf("unexpected content-type %q", ct)
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing security headers: %v", rec.Header())
	}
	var p Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.Code != "PAYLOAD_TOO_LARGE" || p.Status != 413 {
		t.Fatalf("unexpected problem payload: %+v", p)
	}
}

func TestDecodeStrictJSON(t *testing.T) {
	type reqDTO struct {
		Name string `json:"name"`
	}
	var dst reqDTO

	// Valid
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"name":"acme"}`))
	if err := DecodeStrictJSON(httptest.NewRecorder(), r, 1024, &dst); err != nil || dst.Name != "acme" {
		t.Fatalf("expected valid decode, got %v (%+v)", err, dst)
	}

	// Unknown field rejected
	r = httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"name":"acme","extra":1}`))
	if err := DecodeStrictJSON(httptest.NewRecorder(), r, 1024, &dst); err == nil {
		t.Fatal("expected unknown field error")
	}

	// Trailing garbage rejected
	r = httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"name":"acme"}{"x":2}`))
	if err := DecodeStrictJSON(httptest.NewRecorder(), r, 1024, &dst); err == nil {
		t.Fatal("expected trailing data error")
	}

	// Too large rejected with ErrBodyTooLarge
	r = httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"name":"`+strings.Repeat("x", 200)+`"}`))
	if err := DecodeStrictJSON(httptest.NewRecorder(), r, 64, &dst); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge, got %v", err)
	}
}
