package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/config"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/dispatch"
	"github.com/mohamed2ze/RelayGrid/internal/outbox"
	"github.com/mohamed2ze/RelayGrid/internal/retention"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"github.com/redis/go-redis/v9"
)

const (
	workerShutdownGrace = 12 * time.Second
	loopJoinTimeout     = 30 * time.Second
)

func main() {
	os.Exit(run())
}

func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadFromEnv("relay-worker")
	if err != nil {
		logger.Error("invalid worker configuration", "err", err)
		return 1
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

	metrics := telemetry.NewMetricsFor("relay-worker")
	vault, err := crypto.NewVault(cfg.MasterKey)
	if err != nil {
		logger.Error("vault init failed", "err", err)
		return 1
	}

	poolCfg, err := config.NewPGXPoolConfig(cfg.DatabaseURL)
	if err != nil {
		logger.Error("postgres pool config failed", "err", err)
		return 1
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		logger.Error("postgres pool creation failed", "err", err)
		return 1
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("postgres ping failed", "err", err)
		return 1
	}

	var rdb *redis.Client
	var streamPub *stream.Publisher
	if cfg.RedisURL != "" {
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			logger.Error("invalid REDIS_URL", "err", err)
			return 1
		}
		rdb = redis.NewClient(opts)
		defer func() { _ = rdb.Close() }()
		streamPub = stream.NewPublisher(rdb)
	}

	// A claim/probe/lease must outlive the max webhook request duration, while
	// remaining short enough that crashed workers recover quickly.
	claimLease := cfg.WebhookTotalTimeout + 5*time.Second
	if claimLease < 10*time.Second {
		claimLease = 10 * time.Second
	}

	coord := circuit.NewCoordinator(rdb, circuit.Config{
		FailureThreshold: cfg.CBFailureThreshold,
		FailureWindow:    cfg.CBFailureWindow,
		Cooldown:         cfg.CBCooldown,
		ExpectedWorkers:  cfg.ExpectedWorkers,
		ProbeLease:       claimLease,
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

	natsClient, err := connectNATSWithRetry(ctx, cfg, logger)
	if err != nil {
		if ctx.Err() != nil {
			logger.Info("relay-worker startup cancelled", "worker_id", cfg.WorkerID)
			return 0
		}
		logger.Error("nats jetstream connect failed", "err", err)
		return 1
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
		ShutdownGrace:   workerShutdownGrace,
		ClaimLease:      claimLease,
		StreamPublisher: streamPub,
		Metrics:         metrics,
		Logger:          logger,
	})

	var (
		relayRunning  atomic.Bool
		workerRunning atomic.Bool
	)
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		postgresUp := pool.Ping(rCtx) == nil
		natsErr := natsClient.Ping()
		relayUp := relayRunning.Load()
		workerUp := workerRunning.Load()

		redisDegraded := coord.Degraded()
		if rdb != nil {
			if err := coord.RedisHealth(rCtx); err != nil {
				redisDegraded = true
			}
		}
		redisState := "ok"
		if redisDegraded {
			redisState = "degraded"
		}
		pgState := "ok"
		if !postgresUp {
			pgState = "down"
		}
		natsState := "ok"
		if natsErr != nil {
			natsState = "unavailable"
		}
		loopState := "ok"
		if !relayUp || !workerUp {
			loopState = "stopped"
		}

		if !postgresUp || natsErr != nil || !relayUp || !workerUp {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":   "unavailable",
				"postgres": pgState,
				"nats":     natsState,
				"loops":    loopState,
				"redis":    redisState,
			})
			return
		}
		status := "ready"
		if redisDegraded {
			status = "degraded"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   status,
			"postgres": pgState,
			"nats":     natsState,
			"loops":    loopState,
			"redis":    redisState,
		})
	})
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	metricsLn, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		logger.Error("worker metrics listen failed", "addr", cfg.MetricsAddr, "err", err)
		return 1
	}
	metricsDone := make(chan struct{})
	metricsErrCh := make(chan error, 1)
	go func() {
		defer close(metricsDone)
		if err := metricsSrv.Serve(metricsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErrCh <- err
		}
	}()

	loopCtx, cancelLoops := context.WithCancel(ctx)
	defer cancelLoops()

	type loopResult struct {
		name string
		err  error
	}
	results := make(chan loopResult, 2)
	var loopWG sync.WaitGroup
	loopWG.Add(2)
	go func() {
		defer loopWG.Done()
		relayRunning.Store(true)
		defer relayRunning.Store(false)
		err := relay.Run(loopCtx)
		if err == nil && loopCtx.Err() == nil {
			err = errors.New("relay loop exited unexpectedly")
		}
		results <- loopResult{name: "outbox relay", err: err}
	}()
	go func() {
		defer loopWG.Done()
		workerRunning.Store(true)
		defer workerRunning.Store(false)
		err := worker.Run(loopCtx)
		if err == nil && loopCtx.Err() == nil {
			err = errors.New("worker loop exited unexpectedly")
		}
		results <- loopResult{name: "delivery worker", err: err}
	}()
	if cfg.RetentionEnabled {
		pruner := retention.NewPruner(pool, retention.Options{
			Interval:    cfg.RetentionInterval,
			EventsAge:   cfg.RetentionEventsAge,
			OutboxAge:   cfg.RetentionOutboxAge,
			AttemptsAge: cfg.RetentionAttemptsAge,
			BatchSize:   cfg.RetentionBatchSize,
		}, metrics, logger)
		loopWG.Add(1)
		go func() {
			defer loopWG.Done()
			_ = pruner.Run(loopCtx)
		}()
	}

	logger.Info("relay-worker started",
		"worker_id", cfg.WorkerID,
		"env", cfg.Env,
		"allow_private_sinks", cfg.AllowPrivateSinks,
		"metrics_addr", cfg.MetricsAddr,
	)

	var (
		firstErr  error
		remaining = 2
		signalCh  = ctx.Done()
		serverErr = metricsErrCh
		shutting  = false
	)
	for remaining > 0 {
		select {
		case res := <-results:
			remaining--
			if res.err != nil {
				logger.Error("worker loop exited with error", "loop", res.name, "err", res.err)
				if firstErr == nil {
					firstErr = fmt.Errorf("%s: %w", res.name, res.err)
				}
				cancelLoops()
			} else if loopCtx.Err() == nil {
				err := fmt.Errorf("%s exited unexpectedly", res.name)
				logger.Error("worker loop exited unexpectedly", "loop", res.name)
				if firstErr == nil {
					firstErr = err
				}
				cancelLoops()
			}
		case <-signalCh:
			signalCh = nil
			shutting = true
			logger.Info("relay-worker draining in-flight deliveries", "worker_id", cfg.WorkerID)
			cancelLoops()
		case err := <-serverErr:
			serverErr = nil
			logger.Error("worker metrics server error", "err", err)
			if firstErr == nil {
				firstErr = fmt.Errorf("metrics server: %w", err)
			}
			cancelLoops()
		}
	}

	joinDone := make(chan struct{})
	go func() {
		loopWG.Wait()
		close(joinDone)
	}()
	joinTimer := time.NewTimer(loopJoinTimeout)
	defer joinTimer.Stop()
	select {
	case <-joinDone:
	case <-joinTimer.C:
		if firstErr == nil {
			firstErr = fmt.Errorf("loops did not exit within %s", loopJoinTimeout)
		}
		logger.Error("worker loops did not exit before join timeout", "timeout", loopJoinTimeout)
	}

	shutCtx, cancelShut := context.WithTimeout(context.Background(), 5*time.Second)
	_ = metricsSrv.Shutdown(shutCtx)
	cancelShut()
	<-metricsDone

	if firstErr != nil {
		logger.Error("relay-worker stopped with error", "worker_id", cfg.WorkerID, "err", firstErr)
		return 1
	}
	if shutting {
		logger.Info("relay-worker stopped cleanly", "worker_id", cfg.WorkerID)
	}
	return 0
}

func connectNATSWithRetry(ctx context.Context, cfg config.Config, logger *slog.Logger) (*broker.Client, error) {
	backoff := 500 * time.Millisecond
	for attempt := 1; ; attempt++ {
		client, err := broker.Connect(cfg.NATSURL, cfg.StreamName, cfg.ConsumerName, broker.DefaultAckWait)
		if err == nil {
			return client, nil
		}
		logger.Warn("nats jetstream connect failed; retrying",
			"attempt", attempt,
			"backoff", backoff,
			"err", err,
		)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
		if backoff > 10*time.Second {
			backoff = 10 * time.Second
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
