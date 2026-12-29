package main

import (
	"bytes"
	"io"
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

func TestVerifySignature_SecretSources(t *testing.T) {
	dir := t.TempDir()
	bodyPath := filepath.Join(dir, "payload.json")
	body := []byte(`{"id":"evt_2"}`)
	if err := os.WriteFile(bodyPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	secret := "whsec_" + "file_source_secret"
	sig, _ := crypto.SignWebhook(secret, time.Now(), body)

	secretPath := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"verify-signature", "--secret-file", secretPath, "--header", sig, "--body-file", bodyPath}, &out); err != nil {
		t.Fatalf("expected secret-file verification, got %v", err)
	}

	t.Setenv("RELAYGRID_SIGNING_SECRET", secret)
	out.Reset()
	if err := run([]string{"verify-signature", "--header", sig, "--body-file", bodyPath}, &out); err != nil {
		t.Fatalf("expected env secret verification, got %v", err)
	}

	// Secret from stdin via --secret-file -.
	stdinFile, err := os.CreateTemp(t.TempDir(), "stdin-secret")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stdinFile.WriteString(secret); err != nil {
		t.Fatal(err)
	}
	if _, err := stdinFile.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	oldStdin := os.Stdin
	os.Stdin = stdinFile
	defer func() {
		os.Stdin = oldStdin
		_ = stdinFile.Close()
	}()
	out.Reset()
	if err := run([]string{"verify-signature", "--secret-file", "-", "--header", sig, "--body-file", bodyPath}, &out); err != nil {
		t.Fatalf("expected stdin secret verification, got %v", err)
	}

	// Conflicting explicit secret flags are rejected.
	os.Stdin = oldStdin
	if err := run([]string{"verify-signature", "--secret", secret, "--secret-file", secretPath, "--header", sig, "--body-file", bodyPath}, &out); err == nil {
		t.Fatal("expected conflicting secret sources to be rejected")
	}
}

func TestValidateAPIBaseURL_HttpsGuard(t *testing.T) {
	for _, okURL := range []string{
		"http://localhost:8080",
		"http://127.0.0.1:8080",
		"http://[::1]:8080",
		"https://relaygrid.example.com",
	} {
		if err := validateAPIBaseURL(okURL); err != nil {
			t.Errorf("expected %q allowed, got %v", okURL, err)
		}
	}
	for _, badURL := range []string{
		"http://relaygrid.example.com",
		"http://192.168.1.10:8080",
		"ftp://relaygrid.example.com",
		"https://user:pass@relaygrid.example.com",
		"https://relaygrid.example.com?x=1",
	} {
		if err := validateAPIBaseURL(badURL); err == nil {
			t.Errorf("expected %q rejected", badURL)
		}
	}

	t.Setenv("RELAYGRID_URL", "http://relaygrid.example.com")
	if err := run([]string{"tenant", "create", "--name", "acme"}, io.Discard); err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("expected HTTPS guard error, got %v", err)
	}
}

func TestDoJSON_RedactsTokenFromOutput(t *testing.T) {
	token := "super-secret-bearer-token-value"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"echo":"` + r.Header.Get("Authorization") + `"}`))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := doJSON(http.MethodGet, srv.URL+"/v1/me", token, nil, nil, &out)
	if err == nil {
		t.Fatal("expected HTTP error")
	}
	if strings.Contains(out.String(), token) || !strings.Contains(out.String(), "[REDACTED]") {
		t.Fatalf("expected token redacted from output, got %q", out.String())
	}
	if got := redactString("failed with "+token, token); strings.Contains(got, token) || !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("expected redacted error text, got %q", got)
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
