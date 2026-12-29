package main

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/api"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/config"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/dlq"
	"github.com/mohamed2ze/RelayGrid/internal/grpcapi"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/migrate"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/store"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"github.com/mohamed2ze/RelayGrid/migrations"
	"github.com/mohamed2ze/RelayGrid/web"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadFromEnv("relay-api")
	if err != nil {
		logger.Error("invalid relay-api configuration", "err", err)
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

	metrics := telemetry.NewMetricsFor("relay-api")
	vault, err := crypto.NewVault(cfg.MasterKey)
	if err != nil {
		logger.Error("vault init failed", "err", err)
		os.Exit(1)
	}
	hasher, err := crypto.NewKeyHasher(cfg.KeyPepper)
	if err != nil {
		logger.Error("key hasher init failed", "err", err)
		os.Exit(1)
	}

	poolCfg, err := config.NewPGXPoolConfig(cfg.DatabaseURL)
	if err != nil {
		logger.Error("postgres pool config failed", "err", err)
		os.Exit(1)
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		logger.Error("postgres pool creation failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("postgres ping failed", "err", err)
		os.Exit(1)
	}

	applied, err := migrate.ApplyUp(ctx, pool, migrations.Files)
	if err != nil {
		logger.Error("database migration failed", "err", err)
		os.Exit(1)
	}
	if len(applied) > 0 {
		logger.Info("applied migrations", "versions", applied)
	}

	var natsClient *broker.Client
	if cfg.NATSURL != "" {
		natsClient, err = broker.Connect(cfg.NATSURL, cfg.StreamName, cfg.ConsumerName, broker.DefaultAckWait)
		if err != nil {
			// API remains able to accept events durably into Postgres even if NATS is temporarily down.
			logger.Warn("nats unavailable at startup; continuing in durable outbox mode", "err", err)
		} else {
			defer natsClient.Close()
		}
	}

	var rdb *redis.Client
	if cfg.RedisURL != "" {
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			logger.Error("invalid REDIS_URL", "err", err)
			os.Exit(1)
		}
		rdb = redis.NewClient(opts)
		defer func() { _ = rdb.Close() }()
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
	})

	hub := stream.NewHub(func(n int) {
		metrics.SSEClients.Set(float64(n))
	})
	hubDone := make(chan struct{})
	go func() {
		defer close(hubDone)
		hub.RunRedisListener(ctx, rdb)
	}()

	guard := ssrf.Guard{AllowPrivateSinks: cfg.AllowPrivateSinks}
	authSvc := auth.NewAuthenticator(hasher, cfg.AdminToken, store.NewAPIKeyStore(db.New(pool)))
	ingestSvc := ingest.NewService(pool, metrics)
	controlSvc := control.NewService(pool, vault, hasher, guard, coord)
	dlqSvc := dlq.NewService(pool, metrics)

	distFS, err := fs.Sub(web.Dist, "dist")
	if err != nil {
		logger.Error("failed to mount embedded web console", "err", err)
		os.Exit(1)
	}

	router := api.NewRouter(api.Dependencies{
		Pool:                 pool,
		Broker:               natsClient,
		Circuit:              coord,
		Auth:                 authSvc,
		Ingest:               ingestSvc,
		Control:              controlSvc,
		DLQ:                  dlqSvc,
		Hub:                  hub,
		Metrics:              metrics,
		Logger:               logger,
		ConsoleFS:            distFS,
		JaegerBaseURL:        cfg.JaegerBaseURL,
		MockSinkControlURL:   cfg.MockSinkControlURL,
		MockSinkControlToken: cfg.MockSinkControlToken,
		CORSAllowedOrigins:   cfg.CORSAllowedOrigins,
		RateLimitRPS:         cfg.RateLimitRPS,
		RateLimitBurst:       cfg.RateLimitBurst,
	})

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      0, // Required for long-lived SSE connections.
		IdleTimeout:       60 * time.Second,
	}

	grpcSrv := grpcapi.NewGRPCServer(authSvc, ingestSvc)
	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("grpc listen failed", "addr", cfg.GRPCAddr, "err", err)
		os.Exit(1)
	}

	go func() {
		logger.Info("relay-api HTTP listening", "addr", cfg.HTTPAddr, "env", cfg.Env, "allow_private_sinks", cfg.AllowPrivateSinks)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "err", err)
			os.Exit(1)
		}
	}()
	go func() {
		logger.Info("relay-api gRPC listening", "addr", cfg.GRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			logger.Error("grpc server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("relay-api shutting down gracefully")
	// Close SSE subscribers first so long-lived stream handlers exit before
	// http.Server.Shutdown waits for active requests to drain.
	hub.Close()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = httpSrv.Shutdown(shutCtx)
	cancel()

	select {
	case <-hubDone:
	case <-time.After(2 * time.Second):
		logger.Warn("stream listener did not stop before timeout")
	}

	grpcDone := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(grpcDone)
	}()
	select {
	case <-grpcDone:
	case <-time.After(10 * time.Second):
		grpcSrv.Stop()
	}
	logger.Info("relay-api stopped cleanly")
}
