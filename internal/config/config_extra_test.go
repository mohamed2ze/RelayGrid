package config

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func TestLoadFromEnvAndHelperBranches(t *testing.T) {
	env := testEnv()
	env["RELAY_ENV"] = "test"
	env["CORS_ALLOWED_ORIGINS"] = " https://a.example.com, ,https://b.example.com "
	env["WORKER_ID"] = ""
	env["OTEL_SERVICE_NAME"] = ""
	for k, v := range env {
		t.Setenv(k, v)
	}
	cfg, err := LoadFromEnv("relay-api")
	if err != nil {
		t.Fatalf("LoadFromEnv failed: %v", err)
	}
	if cfg.Env != EnvTest || cfg.AdminToken == "" || len(cfg.MasterKey) != 32 || len(cfg.KeyPepper) != 32 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if len(cfg.CORSAllowedOrigins) != 2 || cfg.CORSAllowedOrigins[0] != "https://a.example.com" || cfg.CORSAllowedOrigins[1] != "https://b.example.com" {
		t.Fatalf("unexpected CORS origins: %v", cfg.CORSAllowedOrigins)
	}
	if cfg.StreamName != "RELAY_EVENTS" || cfg.ConsumerName != "relay-workers" {
		t.Fatalf("unexpected NATS defaults: %q %q", cfg.StreamName, cfg.ConsumerName)
	}
	if cfg.WorkerID == "" || cfg.OTELServiceName != "relay-api" {
		t.Fatalf("unexpected worker/service defaults: %q %q", cfg.WorkerID, cfg.OTELServiceName)
	}

	if _, err := decodeSecret("", 32, true, "X"); err == nil {
		t.Fatal("expected empty secret error")
	}
	if _, err := decodeSecret("!!!", 32, true, "X"); err == nil {
		t.Fatal("expected invalid base64 error")
	}
	if _, err := decodeSecret(base64.StdEncoding.EncodeToString(make([]byte, 8)), 32, true, "X"); err == nil {
		t.Fatal("expected exact length error")
	}
	if _, err := decodeSecret(base64.StdEncoding.EncodeToString(make([]byte, 8)), 32, false, "X"); err == nil {
		t.Fatal("expected minimum length error")
	}
	if b, err := parseBool("true", false); err != nil || !b {
		t.Fatalf("parseBool true: %v %v", b, err)
	}
	if _, err := parseBool("maybe", false); err == nil {
		t.Fatal("expected parseBool error")
	}
	if _, err := parseIntDefault("abc", 1, 1, 10); err == nil {
		t.Fatal("expected parseIntDefault parse error")
	}
	if _, err := parseIntDefault("11", 1, 1, 10); err == nil {
		t.Fatal("expected parseIntDefault range error")
	}
	if d, err := parseDurationDefault("1500ms", time.Second); err != nil || d != 1500*time.Millisecond {
		t.Fatalf("parseDurationDefault: %v %v", d, err)
	}
	if _, err := parseDurationDefault("nope", time.Second); err == nil {
		t.Fatal("expected parseDurationDefault parse error")
	}
	if _, err := parseDurationDefault("0s", time.Second); err == nil {
		t.Fatal("expected non-positive duration error")
	}
	if stringDefault("  ", "fallback") != "fallback" || stringDefault(" value ", "fallback") != "value" {
		t.Fatal("unexpected stringDefault behavior")
	}
	if err := validateHTTPBaseURL("X", "https://user:pass@host"); err == nil {
		t.Fatal("expected userinfo rejection")
	}
	if err := validateHTTPBaseURL("X", "https://host/?q=1"); err == nil {
		t.Fatal("expected query rejection")
	}
	if err := validateHTTPBaseURL("X", "https://host/#frag"); err == nil {
		t.Fatal("expected fragment rejection")
	}
	if err := validateHTTPBaseURL("X", "http://[::1"); err == nil {
		t.Fatal("expected malformed URL rejection")
	}
	if !uniformBytes([]byte("aaaa")) || uniformBytes([]byte("ab")) || !uniformBytes(nil) {
		t.Fatal("unexpected uniformBytes results")
	}
	if !isPlaceholderValue("my-example-token") || isPlaceholderValue("real-random-value") || isPlaceholderValue("") {
		t.Fatal("unexpected isPlaceholderValue results")
	}
	if err := rejectPlaceholderSecret("X", "replace-with-secret", []byte("not-uniform"), "production"); err == nil {
		t.Fatal("expected marker placeholder rejection")
	}
	if err := rejectPlaceholderSecret("X", "abc", []byte("0123456789abcdef0123456789abcdef"), "production"); err == nil {
		t.Fatal("expected known default rejection")
	}

	// Exercise worker-specific and timeout parse error branches in Parse.
	for _, tc := range []struct {
		key string
		val string
		svc string
	}{
		{"ALLOW_PRIVATE_SINKS", "notabool", "relay-api"},
		{"OUTBOX_BATCH_SIZE", "0", "relay-worker"},
		{"WORKER_CONCURRENCY", "999", "relay-worker"},
		{"EXPECTED_WORKERS", "0", "relay-worker"},
		{"CB_FAILURE_THRESHOLD", "0", "relay-worker"},
		{"RATE_LIMIT_RPS", "0", "relay-api"},
		{"RATE_LIMIT_BURST", "0", "relay-api"},
		{"WEBHOOK_DIAL_TIMEOUT", "bogus", "relay-worker"},
		{"WEBHOOK_REQUEST_TIMEOUT", "-1s", "relay-worker"},
		{"RETRY_BASE_DELAY", "0s", "relay-worker"},
		{"RETRY_MAX_DELAY", "bogus", "relay-worker"},
		{"CB_FAILURE_WINDOW", "0s", "relay-worker"},
		{"CB_COOLDOWN", "bogus", "relay-worker"},
		{"RETENTION_ENABLED", "maybe", "relay-worker"},
		{"RETENTION_INTERVAL", "0s", "relay-worker"},
		{"RETENTION_EVENTS_MAX_AGE", "bogus", "relay-worker"},
		{"RETENTION_OUTBOX_MAX_AGE", "-1h", "relay-worker"},
		{"RETENTION_ATTEMPTS_MAX_AGE", "0h", "relay-worker"},
		{"RETENTION_BATCH_SIZE", "99999", "relay-worker"},
	} {
		e := testEnv()
		e[tc.key] = tc.val
		if _, err := Parse(mapGetter(e), tc.svc); err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.key)) {
			t.Errorf("%s=%q: expected contextual error, got %v", tc.key, tc.val, err)
		}
	}
}
