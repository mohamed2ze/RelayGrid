package config

import (
	"encoding/base64"
	"errors"
	"fmt"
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
	MockSinkControlURL   string
	CORSAllowedOrigins   []string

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
	StreamName          string
	ConsumerName        string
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
	keyPepper, err := decodeSecret(getenv("RELAY_KEY_PEPPER"), 32, false, "RELAY_KEY_PEPPER")
	if err != nil {
		return Config{}, err
	}

	adminToken := strings.TrimSpace(getenv("RELAY_ADMIN_TOKEN"))
	if serviceName == "relay-api" && len(adminToken) < 24 {
		return Config{}, errors.New("RELAY_ADMIN_TOKEN must be set and at least 24 characters long")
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

	streamName := strings.TrimSpace(getenv("NATS_STREAM"))
	if streamName == "" {
		streamName = "RELAY_EVENTS"
	}
	consumerName := strings.TrimSpace(getenv("NATS_CONSUMER"))
	if consumerName == "" {
		consumerName = "relay-workers"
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
		MockSinkControlURL:   mockControl,
		CORSAllowedOrigins:   corsOrigins,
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
