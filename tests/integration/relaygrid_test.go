//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/mohamed2ze/RelayGrid/internal/api"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/dispatch"
	"github.com/mohamed2ze/RelayGrid/internal/dlq"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/migrate"
	"github.com/mohamed2ze/RelayGrid/internal/outbox"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/store"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"github.com/mohamed2ze/RelayGrid/migrations"
)

type testStack struct {
	pool    *pgxpool.Pool
	nats    *broker.Client
	redis   *redis.Client
	vault   *crypto.Vault
	hasher  *crypto.KeyHasher
	control *control.Service
	ingest  *ingest.Service
	dlq     *dlq.Service
	coord   *circuit.Coordinator
	router  http.Handler
	server  *httptest.Server
	admin   string
}

func startStack(t *testing.T) *testStack {
	t.Helper()
	ctx := context.Background()

	pgCtr, err := tcpostgres.Run(ctx, "postgres:17.5-alpine",
		tcpostgres.WithDatabase("relaygrid"),
		tcpostgres.WithUsername("relaygrid"),
		tcpostgres.WithPassword("relaygrid"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = pgCtr.Terminate(ctx) })

	pgURL, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.ApplyUp(ctx, pool, migrations.Files); err != nil {
		t.Fatal(err)
	}

	natsCtr, err := tcnats.Run(ctx, "nats:2.11-alpine")
	if err != nil {
		t.Fatalf("start nats: %v", err)
	}
	t.Cleanup(func() { _ = natsCtr.Terminate(ctx) })

	natsURL, err := natsCtr.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	nc, err := broker.Connect(natsURL, "RELAY_EVENTS", "relay-workers", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	redisCtr, err := tcredis.Run(ctx, "redis:7.4-alpine")
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() { _ = redisCtr.Terminate(ctx) })

	redisURL, err := redisCtr.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ropts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(ropts)
	t.Cleanup(func() { _ = rdb.Close() })

	masterKey := make([]byte, 32)
	pepper := make([]byte, 32)
	_, _ = rand.Read(masterKey)
	_, _ = rand.Read(pepper)
	vault, _ := crypto.NewVault(masterKey)
	hasher, _ := crypto.NewKeyHasher(pepper)
	admin := "integration-admin-token-0123456789"
	metrics := telemetry.NewMetrics()
	coord := circuit.NewCoordinator(rdb, circuit.Config{
		FailureThreshold: 5,
		FailureWindow:    60 * time.Second,
		Cooldown:         2 * time.Second,
		ExpectedWorkers:  2,
	})
	guard := ssrf.Guard{AllowPrivateSinks: true}
	authSvc := auth.NewAuthenticator(hasher, admin, store.NewAPIKeyStore(db.New(pool)))
	ingestSvc := ingest.NewService(pool, metrics)
	controlSvc := control.NewService(pool, vault, hasher, guard, coord)
	dlqSvc := dlq.NewService(pool, metrics)
	hub := stream.NewHub(nil)

	router := api.NewRouter(api.Dependencies{
		Pool:    pool,
		Broker:  nc,
		Circuit: coord,
		Auth:    authSvc,
		Ingest:  ingestSvc,
		Control: controlSvc,
		DLQ:     dlqSvc,
		Hub:     hub,
		Metrics: metrics,
		Logger:  slog.Default(),
	})
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	return &testStack{
		pool:    pool,
		nats:    nc,
		redis:   rdb,
		vault:   vault,
		hasher:  hasher,
		control: controlSvc,
		ingest:  ingestSvc,
		dlq:     dlqSvc,
		coord:   coord,
		router:  router,
		server:  srv,
		admin:   admin,
	}
}

func TestIntegration_ConcurrentIdempotency50Goroutines(t *testing.T) {
	st := startStack(t)
	ctx := context.Background()

	tenant, err := st.control.CreateTenant(ctx, "race-tenant")
	if err != nil {
		t.Fatal(err)
	}
	key, err := st.control.CreateAPIKey(ctx, tenant.ID, auth.ScopeIngest)
	if err != nil {
		t.Fatal(err)
	}

	var status202, status200 atomic.Int32
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	body := []byte(`{"event_type":"order.paid","payload":{"order_id":"ord-race"}}`)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			req, _ := http.NewRequest(http.MethodPost, st.server.URL+"/v1/events", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+key.APIKey)
			req.Header.Set("Idempotency-Key", "race-key-001")
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("request failed: %v", err)
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusAccepted:
				status202.Add(1)
			case http.StatusOK:
				status200.Add(1)
			default:
				t.Errorf("unexpected status %d", resp.StatusCode)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	if status202.Load() != 1 || status200.Load() != 49 {
		t.Fatalf("expected 1x202 and 49x200, got %dx202 and %dx200", status202.Load(), status200.Load())
	}

	var eventsCount, outboxCount int
	_ = st.pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE tenant_id = $1`, tenant.ID).Scan(&eventsCount)
	_ = st.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_records WHERE tenant_id = $1`, tenant.ID).Scan(&outboxCount)
	if eventsCount != 1 || outboxCount != 1 {
		t.Fatalf("expected 1 event and 1 outbox row, got %d / %d", eventsCount, outboxCount)
	}
}

func TestIntegration_OutboxDispatchCircuitDLQReplayAndCrashRecovery(t *testing.T) {
	st := startStack(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sinkStatus atomic.Int32
	sinkStatus.Store(http.StatusOK)
	var receivedCount atomic.Int32
	var epSecret atomic.Value
	epSecret.Store("")

	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if sec, _ := epSecret.Load().(string); sec != "" {
			if err := crypto.VerifyWebhookSignature(sec, r.Header.Get("X-Relay-Signature"), raw, time.Now(), crypto.DefaultMaxSkew); err != nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		receivedCount.Add(1)
		w.WriteHeader(int(sinkStatus.Load()))
	}))
	defer sink.Close()

	tenant, err := st.control.CreateTenant(ctx, "flow-tenant")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := st.control.CreateEndpoint(ctx, control.CreateEndpointInput{
		TenantID:       tenant.ID,
		URL:            sink.URL,
		EventTypes:     []string{"order.*"},
		MaxRPS:         50,
		MaxConcurrency: 10,
		MaxAttempts:    3,
	})
	if err != nil {
		t.Fatal(err)
	}
	epSecret.Store(ep.SigningSecret)

	// Verify plaintext secret is never persisted in DB or returned by ListEndpoints.
	var storedCT []byte
	_ = st.pool.QueryRow(ctx, `SELECT secret_ciphertext FROM endpoints WHERE id = $1`, ep.ID).Scan(&storedCT)
	if bytes.Contains(storedCT, []byte(ep.SigningSecret)) {
		t.Fatal("plaintext signing secret leaked in database column")
	}
	listed, _ := st.control.ListEndpoints(ctx, &tenant.ID)
	if listed[0].SigningSecret != "" {
		t.Fatal("plaintext signing secret leaked in ListEndpoints")
	}

	relay := outbox.NewRelay(st.pool, st.nats, 100*time.Millisecond, 50, nil, slog.Default())
	go func() { _ = relay.Run(ctx) }()

	httpClient := (ssrf.Guard{AllowPrivateSinks: true}).NewHTTPClient(2*time.Second, 5*time.Second)
	wCtx1, cancelW1 := context.WithCancel(ctx)
	w1 := dispatch.NewWorker(st.pool, st.nats, st.vault, st.coord, httpClient, dispatch.Options{
		WorkerID:       "w1",
		RetryBaseDelay: 100 * time.Millisecond,
		RetryMaxDelay:  400 * time.Millisecond,
	})
	w2 := dispatch.NewWorker(st.pool, st.nats, st.vault, st.coord, httpClient, dispatch.Options{
		WorkerID:       "w2",
		RetryBaseDelay: 100 * time.Millisecond,
		RetryMaxDelay:  400 * time.Millisecond,
	})
	go func() { _ = w1.Run(wCtx1) }()
	go func() { _ = w2.Run(ctx) }()

	// 1. Happy path + worker-1 cancellation survival.
	for i := 0; i < 10; i++ {
		if i == 4 {
			cancelW1()
		}
		_, err := st.ingest.Publish(ctx, ingest.Request{
			TenantID:       tenant.ID,
			IdempotencyKey: fmt.Sprintf("happy-%d", i),
			EventType:      "order.paid",
			Payload:        json.RawMessage(`{"amount":4990}`),
		}, "http")
		if err != nil {
			t.Fatal(err)
		}
	}

	eventually(t, 10*time.Second, func() bool {
		stats, _ := st.dlq.GetStats(ctx, &tenant.ID, false)
		return stats.Delivered == 10
	}, "expected all 10 happy-path deliveries delivered")

	// Assert <= 1 SUCCEEDED attempt per delivery.
	var dupSucceeded int
	_ = st.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT delivery_id FROM delivery_attempts WHERE outcome = 'SUCCEEDED'
			GROUP BY delivery_id HAVING COUNT(*) > 1
		) s`).Scan(&dupSucceeded)
	if dupSucceeded != 0 {
		t.Fatalf("found %d deliveries with duplicate SUCCEEDED rows", dupSucceeded)
	}

	// 2. Non-retryable 410 lands in DLQ immediately -> replay succeeds on 200.
	sinkStatus.Store(http.StatusGone)
	_, err = st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenant.ID,
		IdempotencyKey: "perm-fail-1",
		EventType:      "order.refunded",
		Payload:        json.RawMessage(`{"reason":"gone"}`),
	}, "http")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, func() bool {
		res, _ := st.dlq.List(ctx, dlq.ListFilter{TenantID: &tenant.ID, Status: "DLQ"})
		return len(res.Items) == 1
	}, "expected 410 delivery in DLQ")

	sinkStatus.Store(http.StatusOK)
	replayRes, err := st.dlq.Replay(ctx, dlq.ReplayInput{TenantID: &tenant.ID, EndpointID: &ep.ID, Limit: 10})
	if err != nil || replayRes.RequeuedCount != 1 {
		t.Fatalf("expected replay requeued 1, got %+v (%v)", replayRes, err)
	}
	eventually(t, 10*time.Second, func() bool {
		stats, _ := st.dlq.GetStats(ctx, &tenant.ID, false)
		return stats.Delivered == 11 && stats.DLQ == 0
	}, "expected replayed delivery to reach DELIVERED")

	// 3. Shared Redis circuit breaker trips OPEN after 5 consecutive failures.
	cbEp := uuid.New()
	for i := 0; i < 5; i++ {
		st.coord.RecordFailure(ctx, cbEp)
	}
	if res := st.coord.AllowCircuit(ctx, cbEp); res.Allowed || res.State != circuit.StateOpen {
		t.Fatalf("expected Redis circuit OPEN, got %+v", res)
	}
	time.Sleep(2200 * time.Millisecond)
	probe := st.coord.AllowCircuit(ctx, cbEp)
	if !probe.Allowed || !probe.IsProbe {
		t.Fatalf("expected HALF_OPEN probe allowed after cooldown, got %+v", probe)
	}
	st.coord.RecordSuccess(ctx, cbEp)
	if snap := st.coord.GetStatus(ctx, cbEp); snap.State != circuit.StateClosed {
		t.Fatalf("expected circuit CLOSED after probe success, got %+v", snap)
	}

	// 4. Shared Redis token bucket caps RPS across calls.
	rlEp := uuid.New()
	allowed := 0
	for i := 0; i < 10; i++ {
		if st.coord.AllowRate(ctx, rlEp, 4).Allowed {
			allowed++
		}
	}
	if allowed != 4 {
		t.Fatalf("expected token bucket to allow exactly 4 out of 10 burst, got %d", allowed)
	}
}

func eventually(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(msg)
}
