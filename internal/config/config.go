package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	EnvDevelopment = "development"
	EnvTest        = "test"
	EnvProduction  = "production"
)

// Config holds validated runtime configuration shared by RelayGrid services.
type Config struct {
	Env string

	HTTPAddr    string
	GRPCAddr    string
	MetricsAddr string

	DatabaseURL string
	NATSURL     string
	RedisURL    string

	MasterKey  []byte
	KeyPepper  []byte
	AdminToken string

	AllowPrivateSinks bool

	OTELExporterEndpoint string
	OTELServiceName      string
	JaegerBaseURL        string
	MockSinkControlURL   string
	MockSinkControlToken string
	CORSAllowedOrigins   []string
	RateLimitRPS         int
	RateLimitBurst       int

	WorkerID            string
	WorkerConcurrency   int
	ExpectedWorkers     int
	OutboxPollInterval  time.Duration
	OutboxBatchSize     int
	WebhookDialTimeout  time.Duration
	WebhookTotalTimeout time.Duration
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	CBFailureThreshold  int
	CBFailureWindow     time.Duration
	CBCooldown          time.Duration
	StreamName           string
	ConsumerName         string
	RetentionEnabled     bool
	RetentionInterval    time.Duration
	RetentionEventsAge   time.Duration
	RetentionOutboxAge   time.Duration
	RetentionAttemptsAge time.Duration
	RetentionBatchSize   int
}

// LoadFromEnv parses and validates configuration from environment variables.
// Security-sensitive settings fail closed when missing or unsafe.
func LoadFromEnv(serviceName string) (Config, error) {
	return Parse(os.Getenv, serviceName)
}

// Parse builds a Config from an arbitrary lookup function for deterministic testing.
func Parse(getenv func(string) string, serviceName string) (Config, error) {
	env := strings.ToLower(strings.TrimSpace(getenv("RELAY_ENV")))
	if env == "" {
		env = EnvProduction
	}
	if env != EnvDevelopment && env != EnvTest && env != EnvProduction {
		return Config{}, fmt.Errorf("invalid RELAY_ENV %q: must be development, test, or production", env)
	}

	allowPrivate, err := parseBool(getenv("ALLOW_PRIVATE_SINKS"), false)
	if err != nil {
		return Config{}, fmt.Errorf("invalid ALLOW_PRIVATE_SINKS: %w", err)
	}
	if allowPrivate && env == EnvProduction {
		return Config{}, errors.New("ALLOW_PRIVATE_SINKS=true is forbidden when RELAY_ENV=production")
	}

	masterKey, err := decodeSecret(getenv("RELAY_MASTER_KEY"), 32, true, "RELAY_MASTER_KEY")
	if err != nil {
		return Config{}, err
	}
	if err := rejectPlaceholderSecret("RELAY_MASTER_KEY", getenv("RELAY_MASTER_KEY"), masterKey, env); err != nil {
		return Config{}, err
	}
	keyPepper, err := decodeSecret(getenv("RELAY_KEY_PEPPER"), 32, false, "RELAY_KEY_PEPPER")
	if err != nil {
		return Config{}, err
	}
	if err := rejectPlaceholderSecret("RELAY_KEY_PEPPER", getenv("RELAY_KEY_PEPPER"), keyPepper, env); err != nil {
		return Config{}, err
	}

	adminToken := strings.TrimSpace(getenv("RELAY_ADMIN_TOKEN"))
	if serviceName == "relay-api" && len(adminToken) < 24 {
		return Config{}, errors.New("RELAY_ADMIN_TOKEN must be set and at least 24 characters long")
	}
	if adminToken != "" && env != EnvTest && isPlaceholderValue(adminToken) {
		return Config{}, errors.New("RELAY_ADMIN_TOKEN must not use a default, placeholder, or well-known value")
	}

	dbURL := strings.TrimSpace(getenv("DATABASE_URL"))
	if dbURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}

	natsURL := strings.TrimSpace(getenv("NATS_URL"))
	if natsURL == "" && serviceName == "relay-worker" {
		return Config{}, errors.New("NATS_URL is required for relay-worker")
	}

	redisURL := strings.TrimSpace(getenv("REDIS_URL"))

	workerID := strings.TrimSpace(getenv("WORKER_ID"))
	if workerID == "" {
		if h, err := os.Hostname(); err == nil && h != "" {
			workerID = h
		} else {
			workerID = "worker-unknown"
		}
	}

	otelService := strings.TrimSpace(getenv("OTEL_SERVICE_NAME"))
	if otelService == "" {
		otelService = serviceName
	}

	pollMs, err := parseIntDefault(getenv("OUTBOX_POLL_INTERVAL_MS"), 250, 20, 10000)
	if err != nil {
		return Config{}, fmt.Errorf("invalid OUTBOX_POLL_INTERVAL_MS: %w", err)
	}
	batchSize, err := parseIntDefault(getenv("OUTBOX_BATCH_SIZE"), 100, 1, 1000)
	if err != nil {
		return Config{}, fmt.Errorf("invalid OUTBOX_BATCH_SIZE: %w", err)
	}
	workerConcurrency, err := parseIntDefault(getenv("WORKER_CONCURRENCY"), 64, 1, 512)
	if err != nil {
		return Config{}, fmt.Errorf("invalid WORKER_CONCURRENCY: %w", err)
	}
	expectedWorkers, err := parseIntDefault(getenv("EXPECTED_WORKERS"), 2, 1, 100)
	if err != nil {
		return Config{}, fmt.Errorf("invalid EXPECTED_WORKERS: %w", err)
	}
	cbThreshold, err := parseIntDefault(getenv("CB_FAILURE_THRESHOLD"), 5, 1, 100)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CB_FAILURE_THRESHOLD: %w", err)
	}
	rateLimitRPS, err := parseIntDefault(getenv("RATE_LIMIT_RPS"), 2000, 1, 1000000)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RATE_LIMIT_RPS: %w", err)
	}
	rateLimitBurst, err := parseIntDefault(getenv("RATE_LIMIT_BURST"), 4000, 1, 1000000)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RATE_LIMIT_BURST: %w", err)
	}

	dialTimeout, err := parseDurationDefault(getenv("WEBHOOK_DIAL_TIMEOUT"), 5*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid WEBHOOK_DIAL_TIMEOUT: %w", err)
	}
	totalTimeout, err := parseDurationDefault(getenv("WEBHOOK_REQUEST_TIMEOUT"), 10*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid WEBHOOK_REQUEST_TIMEOUT: %w", err)
	}
	retryBase, err := parseDurationDefault(getenv("RETRY_BASE_DELAY"), 1*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETRY_BASE_DELAY: %w", err)
	}
	retryMax, err := parseDurationDefault(getenv("RETRY_MAX_DELAY"), 60*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETRY_MAX_DELAY: %w", err)
	}
	cbWindow, err := parseDurationDefault(getenv("CB_FAILURE_WINDOW"), 60*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CB_FAILURE_WINDOW: %w", err)
	}
	cbCooldown, err := parseDurationDefault(getenv("CB_COOLDOWN"), 30*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("invalid CB_COOLDOWN: %w", err)
	}

	var corsOrigins []string
	for _, raw := range strings.Split(getenv("CORS_ALLOWED_ORIGINS"), ",") {
		o := strings.TrimSpace(raw)
		if o != "" {
			corsOrigins = append(corsOrigins, o)
		}
	}

	mockControl := ""
	if env == EnvDevelopment || env == EnvTest {
		mockControl = strings.TrimRight(strings.TrimSpace(getenv("MOCK_SINK_CONTROL_URL")), "/")
	}
	mockControlToken := ""
	if env == EnvDevelopment || env == EnvTest {
		mockControlToken = strings.TrimSpace(getenv("MOCK_SINK_CONTROL_TOKEN"))
	}

	jaegerBaseURL := strings.TrimRight(stringDefault(getenv("JAEGER_BASE_URL"), "http://127.0.0.1:16686"), "/")
	if err := validateHTTPBaseURL("JAEGER_BASE_URL", jaegerBaseURL); err != nil {
		return Config{}, err
	}

	streamName := strings.TrimSpace(getenv("NATS_STREAM"))
	if streamName == "" {
		streamName = "RELAY_EVENTS"
	}
	consumerName := strings.TrimSpace(getenv("NATS_CONSUMER"))
	if consumerName == "" {
		consumerName = "relay-workers"
	}

	retentionEnabled, err := parseBool(getenv("RETENTION_ENABLED"), true)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_ENABLED: %w", err)
	}
	retentionInterval, err := parseDurationDefault(getenv("RETENTION_INTERVAL"), 1*time.Hour)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_INTERVAL: %w", err)
	}
	retentionEventsAge, err := parseDurationDefault(getenv("RETENTION_EVENTS_MAX_AGE"), 30*24*time.Hour)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_EVENTS_MAX_AGE: %w", err)
	}
	retentionOutboxAge, err := parseDurationDefault(getenv("RETENTION_OUTBOX_MAX_AGE"), 7*24*time.Hour)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_OUTBOX_MAX_AGE: %w", err)
	}
	retentionAttemptsAge, err := parseDurationDefault(getenv("RETENTION_ATTEMPTS_MAX_AGE"), 30*24*time.Hour)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_ATTEMPTS_MAX_AGE: %w", err)
	}
	retentionBatchSize, err := parseIntDefault(getenv("RETENTION_BATCH_SIZE"), 1000, 1, 10000)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETENTION_BATCH_SIZE: %w", err)
	}

	return Config{
		Env:                  env,
		HTTPAddr:             stringDefault(getenv("HTTP_ADDR"), ":8080"),
		GRPCAddr:             stringDefault(getenv("GRPC_ADDR"), ":9091"),
		MetricsAddr:          stringDefault(getenv("METRICS_ADDR"), ":9092"),
		DatabaseURL:          dbURL,
		NATSURL:              natsURL,
		RedisURL:             redisURL,
		MasterKey:            masterKey,
		KeyPepper:            keyPepper,
		AdminToken:           adminToken,
		AllowPrivateSinks:    allowPrivate,
		OTELExporterEndpoint: strings.TrimSpace(getenv("OTEL_EXPORTER_OTLP_ENDPOINT")),
		OTELServiceName:      otelService,
		JaegerBaseURL:        jaegerBaseURL,
		MockSinkControlURL:   mockControl,
		MockSinkControlToken: mockControlToken,
		CORSAllowedOrigins:   corsOrigins,
		RateLimitRPS:         rateLimitRPS,
		RateLimitBurst:       rateLimitBurst,
		WorkerID:             workerID,
		WorkerConcurrency:    workerConcurrency,
		ExpectedWorkers:      expectedWorkers,
		OutboxPollInterval:   time.Duration(pollMs) * time.Millisecond,
		OutboxBatchSize:      batchSize,
		WebhookDialTimeout:   dialTimeout,
		WebhookTotalTimeout:  totalTimeout,
		RetryBaseDelay:       retryBase,
		RetryMaxDelay:        retryMax,
		CBFailureThreshold:   cbThreshold,
		CBFailureWindow:      cbWindow,
		CBCooldown:           cbCooldown,
		StreamName:           streamName,
		ConsumerName:         consumerName,
		RetentionEnabled:     retentionEnabled,
		RetentionInterval:    retentionInterval,
		RetentionEventsAge:   retentionEventsAge,
		RetentionOutboxAge:   retentionOutboxAge,
		RetentionAttemptsAge: retentionAttemptsAge,
		RetentionBatchSize:   retentionBatchSize,
	}, nil
}

func decodeSecret(raw string, wantLen int, exact bool, name string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%s is required (base64-encoded)", name)
	}
	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%s must be valid standard base64: %w", name, err)
	}
	if exact && len(decoded) != wantLen {
		return nil, fmt.Errorf("%s must decode to exactly %d bytes (got %d)", name, wantLen, len(decoded))
	}
	if !exact && len(decoded) < wantLen {
		return nil, fmt.Errorf("%s must decode to at least %d bytes (got %d)", name, wantLen, len(decoded))
	}
	return decoded, nil
}

func parseBool(raw string, fallback bool) (bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	return strconv.ParseBool(trimmed)
}

func parseIntDefault(raw string, fallback, minVal, maxVal int) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, err
	}
	if v < minVal || v > maxVal {
		return 0, fmt.Errorf("value %d out of range [%d, %d]", v, minVal, maxVal)
	}
	return v, nil
}

func parseDurationDefault(raw string, fallback time.Duration) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	return d, nil
}

func stringDefault(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

var placeholderMarkers = []string{
	"change-me",
	"change_me",
	"changeme",
	"placeholder",
	"replace-with",
	"replace_with",
	"replace",
	"example",
	"dev-only",
	"dev_only",
	"insecure",
	"default",
	"dummy",
}

var knownDefaultSecrets = []string{
	"0123456789abcdef0123456789abcdef",
	"fedcba9876543210fedcba9876543210",
	"relaygrid-dev-master-key-32bytes",
	"relaygrid-dev-pepper-32bytes",
	"dev-admin-token-change-me-0123456",
}

func rejectPlaceholderSecret(name, raw string, decoded []byte, env string) error {
	// The test environment is allowed to use deterministic low-entropy keys.
	if env == EnvTest {
		return nil
	}
	if uniformBytes(decoded) {
		return fmt.Errorf("%s must not be a default or placeholder key; generate 32 random bytes (openssl rand -base64 32)", name)
	}
	if isPlaceholderValue(raw) || isPlaceholderValue(string(decoded)) {
		return fmt.Errorf("%s must not be a default or placeholder key; generate 32 random bytes (openssl rand -base64 32)", name)
	}
	for _, known := range knownDefaultSecrets {
		if strings.EqualFold(string(decoded), known) || strings.EqualFold(strings.TrimSpace(raw), known) {
			return fmt.Errorf("%s must not use a known default key; generate unique random bytes", name)
		}
	}
	return nil
}

func isPlaceholderValue(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	if lower == "" {
		return false
	}
	for _, marker := range placeholderMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	for _, known := range knownDefaultSecrets {
		if lower == known {
			return true
		}
	}
	return false
}

func uniformBytes(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	for i := 1; i < len(b); i++ {
		if b[i] != b[0] {
			return false
		}
	}
	return true
}

func validateHTTPBaseURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid %s: %w", name, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("invalid %s: scheme must be http or https", name)
	}
	if u.Host == "" {
		return fmt.Errorf("invalid %s: host is required", name)
	}
	if u.User != nil {
		return fmt.Errorf("invalid %s: userinfo is not permitted", name)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("invalid %s: query and fragment are not permitted", name)
	}
	return nil
}
