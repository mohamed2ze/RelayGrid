package config

import (
	"encoding/base64"
	"strings"
	"testing"
)

func testEnv() map[string]string {
	return map[string]string{
		"RELAY_ENV":         "development",
		"DATABASE_URL":      "postgres://user:pass@localhost:5432/relaygrid?sslmode=disable",
		"NATS_URL":          "nats://localhost:4222",
		"REDIS_URL":         "redis://localhost:6379",
		"RELAY_MASTER_KEY":  base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"RELAY_KEY_PEPPER":  base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"RELAY_ADMIN_TOKEN": "admin-secret-token-at-least-24-chars",
	}
}

func mapGetter(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestParse_ValidDevelopmentConfig(t *testing.T) {
	env := testEnv()
	env["ALLOW_PRIVATE_SINKS"] = "true"
	env["MOCK_SINK_CONTROL_URL"] = "http://localhost:9090/"
	cfg, err := Parse(mapGetter(env), "relay-api")
	if err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}
	if !cfg.AllowPrivateSinks {
		t.Fatal("expected AllowPrivateSinks=true in development")
	}
	if cfg.MockSinkControlURL != "http://localhost:9090" {
		t.Fatalf("expected trimmed MockSinkControlURL, got %q", cfg.MockSinkControlURL)
	}
	if cfg.OutboxPollInterval.Milliseconds() != 250 {
		t.Fatalf("expected default 250ms poll interval, got %v", cfg.OutboxPollInterval)
	}
}

func TestParse_RejectsAllowPrivateSinksInProduction(t *testing.T) {
	env := testEnv()
	env["RELAY_ENV"] = "production"
	env["ALLOW_PRIVATE_SINKS"] = "true"
	if _, err := Parse(mapGetter(env), "relay-api"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected production ALLOW_PRIVATE_SINKS rejection, got %v", err)
	}
}

func TestParse_DefaultsToProductionAndClearsMockSink(t *testing.T) {
	env := testEnv()
	delete(env, "RELAY_ENV")
	env["MOCK_SINK_CONTROL_URL"] = "http://mock-sink:9090"
	cfg, err := Parse(mapGetter(env), "relay-api")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Env != EnvProduction {
		t.Fatalf("expected default env production, got %q", cfg.Env)
	}
	if cfg.MockSinkControlURL != "" {
		t.Fatalf("expected mock sink control disabled in production, got %q", cfg.MockSinkControlURL)
	}
}

func TestParse_RejectsInvalidKeysAndMissingRequired(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]string)
		svc    string
	}{
		{"bad master key len", func(e map[string]string) {
			e["RELAY_MASTER_KEY"] = base64.StdEncoding.EncodeToString(make([]byte, 16))
		}, "relay-api"},
		{"short pepper", func(e map[string]string) {
			e["RELAY_KEY_PEPPER"] = base64.StdEncoding.EncodeToString(make([]byte, 12))
		}, "relay-api"},
		{"short admin token", func(e map[string]string) {
			e["RELAY_ADMIN_TOKEN"] = "short"
		}, "relay-api"},
		{"missing db", func(e map[string]string) {
			delete(e, "DATABASE_URL")
		}, "relay-api"},
		{"missing nats for worker", func(e map[string]string) {
			delete(e, "NATS_URL")
		}, "relay-worker"},
		{"bad env", func(e map[string]string) {
			e["RELAY_ENV"] = "staging"
		}, "relay-api"},
		{"bad poll interval", func(e map[string]string) {
			e["OUTBOX_POLL_INTERVAL_MS"] = "5"
		}, "relay-worker"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := testEnv()
			tc.mutate(env)
			if _, err := Parse(mapGetter(env), tc.svc); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
