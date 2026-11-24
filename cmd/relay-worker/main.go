package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/config"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/dispatch"
	"github.com/mohamed2ze/RelayGrid/internal/outbox"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadFromEnv("relay-worker")
	if err != nil {
		logger.Error("invalid worker configuration", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, cfg.OTELServiceName, cfg.OTELExporterEndpoint)
	if err != nil {
		logger.Warn("otel tracing init failed; continuing without export", "err", err)
	} else {
		defer func() {
			sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTrace(sCtx)
		}()
	}

	metrics := telemetry.NewMetrics()
	vault, err := crypto.NewVault(cfg.MasterKey)
	if err != nil {
		logger.Error("vault init failed", "err", err)
		os.Exit(1)
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("postgres pool creation failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("postgres ping failed", "err", err)
		os.Exit(1)
	}

	var rdb *redis.Client
	var streamPub *stream.Publisher
	if cfg.RedisURL != "" {
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			logger.Error("invalid REDIS_URL", "err", err)
			os.Exit(1)
		}
		rdb = redis.NewClient(opts)
		defer func() { _ = rdb.Close() }()
		streamPub = stream.NewPublisher(rdb)
	}

	coord := circuit.NewCoordinator(rdb, circuit.Config{
		FailureThreshold: cfg.CBFailureThreshold,
		FailureWindow:    cfg.CBFailureWindow,
		Cooldown:         cfg.CBCooldown,
		ExpectedWorkers:  cfg.ExpectedWorkers,
		OnDegraded: func(degraded bool) {
			if degraded {
				metrics.RedisDegraded.Set(1)
			} else {
				metrics.RedisDegraded.Set(0)
			}
		},
		OnTransition: func(toState string) {
			metrics.CircuitTransitions.WithLabelValues(toState).Inc()
		},
	})

	natsClient, err := broker.Connect(cfg.NATSURL, cfg.StreamName, cfg.ConsumerName, broker.DefaultAckWait)
	if err != nil {
		logger.Error("nats jetstream connect failed", "err", err)
		os.Exit(1)
	}
	defer natsClient.Close()

	guard := ssrf.Guard{AllowPrivateSinks: cfg.AllowPrivateSinks}
	httpClient := guard.NewHTTPClient(cfg.WebhookDialTimeout, cfg.WebhookTotalTimeout)

	relay := outbox.NewRelay(pool, natsClient, cfg.OutboxPollInterval, cfg.OutboxBatchSize, metrics, logger)
	worker := dispatch.NewWorker(pool, natsClient, vault, coord, httpClient, dispatch.Options{
		WorkerID:        cfg.WorkerID,
		GlobalConc:      cfg.WorkerConcurrency,
		RetryBaseDelay:  cfg.RetryBaseDelay,
		RetryMaxDelay:   cfg.RetryMaxDelay,
		ShutdownGrace:   12 * time.Second,
		StreamPublisher: streamPub,
		Metrics:         metrics,
		Logger:          logger,
	})

	// Metrics and health HTTP server.
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(rCtx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"unavailable","postgres":"down"}`))
			return
		}
		if coord.Degraded() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"degraded","redis":"degraded"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Warn("worker metrics server error", "err", err)
		}
	}()

	errCh := make(chan error, 2)
	go func() {
		errCh <- relay.Run(ctx)
	}()
	go func() {
		errCh <- worker.Run(ctx)
	}()

	logger.Info("relay-worker started",
		"worker_id", cfg.WorkerID,
		"env", cfg.Env,
		"allow_private_sinks", cfg.AllowPrivateSinks,
		"metrics_addr", cfg.MetricsAddr,
	)

	<-ctx.Done()
	logger.Info("relay-worker draining in-flight deliveries", "worker_id", cfg.WorkerID)
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsSrv.Shutdown(shutCtx)

	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			logger.Warn("worker loop exited with error", "err", err)
		}
	}
	logger.Info("relay-worker stopped cleanly", "worker_id", cfg.WorkerID)
}
