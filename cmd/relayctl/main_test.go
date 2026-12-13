package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mohamed2ze/RelayGrid/internal/crypto"
)

func TestVerifySignatureCommand(t *testing.T) {
	dir := t.TempDir()
	bodyPath := filepath.Join(dir, "payload.json")
	body := []byte(`{"id":"evt_1","type":"order.paid","data":{"ok":true}}`)
	if err := os.WriteFile(bodyPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	secret := "whsec_" + "cli_test_secret"
	sig, _ := crypto.SignWebhook(secret, time.Now(), body)

	var out bytes.Buffer
	if err := run([]string{"verify-signature", "--secret", secret, "--header", sig, "--body-file", bodyPath}, &out); err != nil {
		t.Fatalf("expected valid signature, got %v", err)
	}
	if !strings.Contains(out.String(), "signature valid") {
		t.Fatalf("unexpected output: %q", out.String())
	}

	if err := run([]string{"verify-signature", "--secret", "whsec_wrong", "--header", sig, "--body-file", bodyPath}, &out); err == nil {
		t.Fatal("expected invalid signature error")
	}
}

func TestEventPublishAndDLQCommands(t *testing.T) {
	var seenAuth, seenKey, seenPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		seenKey = r.Header.Get("Idempotency-Key")
		seenPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"event_id":"evt-1","status":"accepted"}`))
	}))
	defer srv.Close()

	t.Setenv("RELAYGRID_URL", srv.URL)
	t.Setenv("RELAYGRID_TOKEN", "rg_live_test_token")

	var out bytes.Buffer
	if err := run([]string{"event", "publish", "--type", "order.paid", "--key", "ord-1", "--data", `{"a":1}`}, &out); err != nil {
		t.Fatalf("event publish failed: %v", err)
	}
	if seenPath != "/v1/events" || seenAuth != "Bearer rg_live_test_token" || seenKey != "ord-1" {
		t.Fatalf("unexpected request: path=%q auth=%q key=%q", seenPath, seenAuth, seenKey)
	}

	if err := run([]string{"dlq", "replay", "--limit", "25"}, &out); err != nil {
		t.Fatalf("dlq replay failed: %v", err)
	}
	if seenPath != "/v1/dlq/replay" {
		t.Fatalf("expected /v1/dlq/replay, got %q", seenPath)
	}
}
