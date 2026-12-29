package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRun_HealthcheckStatusCodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/ready":
			w.WriteHeader(http.StatusNoContent)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()

	var out bytes.Buffer
	if err := run([]string{"-url", server.URL + "/ok"}, &out); err != nil {
		t.Fatalf("expected 200 to pass, got %v", err)
	}
	if !strings.Contains(out.String(), "ok") {
		t.Fatalf("unexpected output %q", out.String())
	}
	if err := run([]string{"-url", server.URL + "/ready"}, &out); err != nil {
		t.Fatalf("expected 204 to pass, got %v", err)
	}
	if err := run([]string{"-url", server.URL + "/fail"}, &out); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 failure, got %v", err)
	}
	if err := run([]string{"-url", server.URL + "/redirect"}, &out); err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("expected redirect not followed and treated as failure, got %v", err)
	}
}

func TestRun_ValidationAndTimeout(t *testing.T) {
	if err := run(nil, &bytes.Buffer{}); err == nil {
		t.Fatal("expected missing URL error")
	}
	if err := run([]string{"-url", "ftp://example.test/healthz"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected unsupported scheme error")
	}
	if err := run([]string{"-url", "http://127.0.0.1:1/healthz", "-timeout", "0s"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected non-positive timeout error")
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(250 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slow.Close()
	if err := run([]string{"-url", slow.URL + "/healthz", "-timeout", "30ms"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected timeout error")
	}

	t.Setenv("HEALTHCHECK_URL", slow.URL+"/healthz")
	if err := run([]string{"-timeout", "30ms"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected timeout from HEALTHCHECK_URL")
	}
}
