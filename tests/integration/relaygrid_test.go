//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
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
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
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
	hub     *stream.Hub
	router  http.Handler
	server  *httptest.Server
	admin   string
}

func startPostgres(t *testing.T) *pgxpool.Pool {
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
	return pool
}

func startRedis(t *testing.T) *redis.Client {
	t.Helper()
	ctx := context.Background()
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
	return rdb
}

func startStack(t *testing.T) *testStack {
	t.Helper()
	ctx := context.Background()
	pool := startPostgres(t)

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

	rdb := startRedis(t)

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
		Pool:          pool,
		Broker:        nc,
		Circuit:       coord,
		Auth:          authSvc,
		Ingest:        ingestSvc,
		Control:       controlSvc,
		DLQ:           dlqSvc,
		Hub:           hub,
		Metrics:       metrics,
		Logger:        slog.Default(),
		JaegerBaseURL: "http://jaeger.test:16686/",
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
		hub:     hub,
		router:  router,
		server:  srv,
		admin:   admin,
	}
}

type failAtPublisher struct {
	mu     sync.Mutex
	calls  int
	failAt int
}

func (p *failAtPublisher) PublishOutbox(_ context.Context, _ broker.Envelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.failAt > 0 && p.calls == p.failAt {
		return errors.New("simulated jetstream publish failure")
	}
	return nil
}

type recordingSink struct {
	calls        atomic.Int32
	mu           sync.Mutex
	traceparents []string
}

func newRecordingSink(t *testing.T) (*httptest.Server, *recordingSink) {
	t.Helper()
	rec := &recordingSink{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		rec.calls.Add(1)
		rec.mu.Lock()
		rec.traceparents = append(rec.traceparents, r.Header.Get("traceparent"))
		rec.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func (r *recordingSink) lastTraceparent() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.traceparents) == 0 {
		return ""
	}
	return r.traceparents[len(r.traceparents)-1]
}

func mustCreateEndpoint(t *testing.T, st *testStack, tenantID uuid.UUID, url string, eventTypes []string) control.EndpointDTO {
	t.Helper()
	ep, err := st.control.CreateEndpoint(context.Background(), control.CreateEndpointInput{
		TenantID:       tenantID,
		URL:            url,
		EventTypes:     eventTypes,
		MaxRPS:         50,
		MaxConcurrency: 10,
		MaxAttempts:    3,
	})
	if err != nil {
		t.Fatalf("create endpoint %s: %v", url, err)
	}
	return ep
}

func newSchemaPool(t *testing.T, pool *pgxpool.Pool, schema string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	cfg := pool.Config()
	cfg.ConnConfig = cfg.ConnConfig.Copy()
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	schemaPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create schema pool: %v", err)
	}
	t.Cleanup(schemaPool.Close)
	return schemaPool
}

func TestIntegration_MigrationChecksumBackfillAndAdvisoryLock(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()

	schema := "mig_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	schemaPool := newSchemaPool(t, pool, schema)
	if _, err := schemaPool.Exec(ctx, `CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatal(err)
	}
	if _, err := schemaPool.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ('0001_legacy')`); err != nil {
		t.Fatal(err)
	}
	// Pre-create the table that the legacy migration would create; if ApplyUp
	// re-executed an already-applied migration it would fail here.
	if _, err := schemaPool.Exec(ctx, `CREATE TABLE legacy_widgets (id UUID PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	legacyFS := fstest.MapFS{
		"0001_legacy.up.sql": &fstest.MapFile{Data: []byte(`CREATE TABLE legacy_widgets (id UUID PRIMARY KEY)`)},
	}
	applied, err := migrate.ApplyUp(ctx, schemaPool, legacyFS)
	if err != nil {
		t.Fatalf("legacy checksum backfill failed: %v", err)
	}
	if len(applied) != 0 {
		t.Fatalf("expected legacy migration to be skipped after backfill, applied=%v", applied)
	}
	var checksum string
	if err := schemaPool.QueryRow(ctx, `SELECT checksum FROM schema_migrations WHERE version = '0001_legacy'`).Scan(&checksum); err != nil {
		t.Fatalf("read backfilled checksum: %v", err)
	}
	if len(checksum) != 64 {
		t.Fatalf("expected SHA-256 hex checksum, got %q", checksum)
	}

	legacyFS["0001_legacy.up.sql"] = &fstest.MapFile{
		Data: []byte(`CREATE TABLE legacy_widgets (id UUID PRIMARY KEY, extra INT)`),
	}
	if _, err := migrate.ApplyUp(ctx, schemaPool, legacyFS); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch after editing applied migration, got %v", err)
	}

	// Concurrent runners must serialize on the PostgreSQL session advisory lock.
	schema2 := "mig_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	schemaPool2 := newSchemaPool(t, pool, schema2)
	slowFS := fstest.MapFS{
		"0001_slow.up.sql": &fstest.MapFile{Data: []byte(`SELECT pg_sleep(0.25); CREATE TABLE concurrent_widgets (id INT PRIMARY KEY)`)},
	}
	type applyResult struct {
		applied []string
		err     error
	}
	results := make(chan applyResult, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a, e := migrate.ApplyUp(ctx, schemaPool2, slowFS)
			results <- applyResult{applied: a, err: e}
		}()
	}
	wg.Wait()
	close(results)
	totalApplied := 0
	for res := range results {
		if res.err != nil {
			t.Fatalf("concurrent ApplyUp failed: %v", res.err)
		}
		totalApplied += len(res.applied)
	}
	if totalApplied != 1 {
		t.Fatalf("expected exactly one runner to apply migration, got %d", totalApplied)
	}
	var rows int
	if err := schemaPool2.QueryRow(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = '0001_slow'`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("expected one recorded migration row, got %d (%v)", rows, err)
	}
}

func TestIntegration_OutboxLeaseFencingRelayPartialProgressAndReplay(t *testing.T) {
	st := startStack(t)
	ctx := context.Background()

	tenant, err := st.control.CreateTenant(ctx, "outbox-tenant")
	if err != nil {
		t.Fatal(err)
	}
	ev1, err := st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenant.ID,
		IdempotencyKey: "relay-partial-1",
		EventType:      "order.paid",
		Payload:        json.RawMessage(`{"n":1}`),
	}, "http")
	if err != nil {
		t.Fatal(err)
	}
	ev2, err := st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenant.ID,
		IdempotencyKey: "relay-partial-2",
		EventType:      "order.paid",
		Payload:        json.RawMessage(`{"n":2}`),
	}, "http")
	if err != nil {
		t.Fatal(err)
	}

	pub := &failAtPublisher{failAt: 2}
	relay := outbox.NewRelayWithOptions(st.pool, pub, outbox.Options{
		BatchSize:      10,
		PollInterval:   50 * time.Millisecond,
		PublishTimeout: time.Second,
		ClaimLease:     5 * time.Second,
	}, nil, slog.Default())
	processed, err := relay.ProcessBatch(ctx)
	if err == nil || !strings.Contains(err.Error(), "simulated jetstream publish failure") {
		t.Fatalf("expected partial publish error, got processed=%d err=%v", processed, err)
	}
	if processed != 1 {
		t.Fatalf("expected one row published before failure, got %d", processed)
	}
	var publishedCount, failedCount int
	if err := st.pool.QueryRow(ctx, `
		SELECT
		  COUNT(*) FILTER (WHERE published_at IS NOT NULL),
		  COUNT(*) FILTER (WHERE published_at IS NULL AND publish_attempts = 1 AND last_publish_error IS NOT NULL)
		FROM outbox_records WHERE tenant_id = $1`, tenant.ID).Scan(&publishedCount, &failedCount); err != nil {
		t.Fatal(err)
	}
	if publishedCount != 1 || failedCount != 1 {
		t.Fatalf("expected one published and one failed-with-backoff row, got %d / %d", publishedCount, failedCount)
	}

	time.Sleep(600 * time.Millisecond)
	pub.mu.Lock()
	pub.failAt = 0
	pub.calls = 0
	pub.mu.Unlock()
	processed, err = relay.ProcessBatch(ctx)
	if err != nil || processed != 1 {
		t.Fatalf("expected failed row republished, got processed=%d err=%v", processed, err)
	}

	// Direct claim-token fencing: expired leases are reclaimable, stale owners cannot mark.
	ev3, err := st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenant.ID,
		IdempotencyKey: "claim-fence-1",
		EventType:      "order.paid",
		Payload:        json.RawMessage(`{"n":3}`),
	}, "http")
	if err != nil {
		t.Fatal(err)
	}
	q := db.New(st.pool)
	claimA, claimB := uuid.New(), uuid.New()
	rows, err := q.ClaimUnpublishedOutbox(ctx, db.ClaimUnpublishedOutboxParams{
		Limit: 10, LeaseSeconds: 60, ClaimToken: claimA,
	})
	if err != nil || len(rows) != 1 || rows[0].EventID != ev3.EventID {
		t.Fatalf("expected one claimed outbox row for event 3, got %+v (%v)", rows, err)
	}
	secondClaim, err := q.ClaimUnpublishedOutbox(ctx, db.ClaimUnpublishedOutboxParams{
		Limit: 10, LeaseSeconds: 60, ClaimToken: uuid.New(),
	})
	if err != nil || len(secondClaim) != 0 {
		t.Fatalf("expected active lease to block second claim, got %d rows (%v)", len(secondClaim), err)
	}
	if _, err := st.pool.Exec(ctx, `UPDATE outbox_records SET claimed_until = now() - interval '1 second' WHERE id = $1`, rows[0].ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := q.ClaimUnpublishedOutbox(ctx, db.ClaimUnpublishedOutboxParams{
		Limit: 10, LeaseSeconds: 60, ClaimToken: claimB,
	})
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != rows[0].ID {
		t.Fatalf("expected expired lease to be reclaimed, got %+v (%v)", reclaimed, err)
	}
	staleAffected, err := q.MarkOutboxPublished(ctx, db.MarkOutboxPublishedParams{
		Ids: []uuid.UUID{rows[0].ID}, ClaimToken: claimA,
	})
	if err != nil || staleAffected != 0 {
		t.Fatalf("expected stale claim token to affect 0 rows, got %d (%v)", staleAffected, err)
	}
	affected, err := q.MarkOutboxPublished(ctx, db.MarkOutboxPublishedParams{
		Ids: []uuid.UUID{rows[0].ID}, ClaimToken: claimB,
	})
	if err != nil || affected != 1 {
		t.Fatalf("expected current claim token to publish 1 row, got %d (%v)", affected, err)
	}

	// DLQ replay resets retry budget/state and only selects ACTIVE endpoints.
	replayEp := mustCreateEndpoint(t, st, tenant.ID, "https://example.com/hook", []string{"order.*"})
	dlv1 := uuid.New()
	if _, err := st.pool.Exec(ctx, `
		INSERT INTO deliveries (id, event_id, endpoint_id, tenant_id, status, attempt_count, next_attempt_at, last_error)
		VALUES ($1, $2, $3, $4, 'DLQ', 5, now(), 'boom')`,
		dlv1, ev1.EventID, replayEp.ID, tenant.ID); err != nil {
		t.Fatal(err)
	}
	replayRes, err := st.dlq.Replay(ctx, dlq.ReplayInput{TenantID: &tenant.ID, EndpointID: &replayEp.ID, Limit: 10})
	if err != nil || replayRes.RequeuedCount != 1 {
		t.Fatalf("expected 1 requeued delivery, got %+v (%v)", replayRes, err)
	}
	var (
		status       string
		attemptCount int
		replayEpoch  int
		nextNull     bool
		lastErrNull  bool
	)
	if err := st.pool.QueryRow(ctx, `
		SELECT status, attempt_count, replay_epoch, next_attempt_at IS NULL, last_error IS NULL
		FROM deliveries WHERE id = $1`, dlv1).Scan(&status, &attemptCount, &replayEpoch, &nextNull, &lastErrNull); err != nil {
		t.Fatal(err)
	}
	if status != "PENDING" || attemptCount != 0 || replayEpoch != 1 || !nextNull || !lastErrNull {
		t.Fatalf("unexpected reset delivery: status=%s attempts=%d epoch=%d nextNull=%v lastErrNull=%v",
			status, attemptCount, replayEpoch, nextNull, lastErrNull)
	}
	var replayOutboxCount int
	if err := st.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_records
		WHERE event_id = $1 AND target_endpoint_id = $2 AND replay_job_id = $3`,
		ev1.EventID, replayEp.ID, replayRes.ReplayJobID).Scan(&replayOutboxCount); err != nil {
		t.Fatal(err)
	}
	if replayOutboxCount != 1 {
		t.Fatalf("expected one targeted replay outbox row, got %d", replayOutboxCount)
	}

	paused := "PAUSED"
	if _, err := st.control.UpdateEndpoint(ctx, tenant.ID, replayEp.ID, control.UpdateEndpointInput{Status: &paused}); err != nil {
		t.Fatal(err)
	}
	dlv2 := uuid.New()
	if _, err := st.pool.Exec(ctx, `
		INSERT INTO deliveries (id, event_id, endpoint_id, tenant_id, status, attempt_count)
		VALUES ($1, $2, $3, $4, 'DLQ', 2)`,
		dlv2, ev2.EventID, replayEp.ID, tenant.ID); err != nil {
		t.Fatal(err)
	}
	pausedReplay, err := st.dlq.Replay(ctx, dlq.ReplayInput{TenantID: &tenant.ID, EndpointID: &replayEp.ID, Limit: 10})
	if err != nil || pausedReplay.RequeuedCount != 0 {
		t.Fatalf("expected paused endpoint deliveries not selected for replay, got %+v (%v)", pausedReplay, err)
	}
}

func TestIntegration_WorkerEnvelopeValidationAndTraceChain(t *testing.T) {
	ctx := context.Background()
	shutdownTrace, err := telemetry.InitTracing(ctx, "integration-worker-test", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = shutdownTrace(sCtx)
	})
	st := startStack(t)

	tenantA, err := st.control.CreateTenant(ctx, "worker-tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	tenantB, err := st.control.CreateTenant(ctx, "worker-tenant-b")
	if err != nil {
		t.Fatal(err)
	}

	sinkA, recA := newRecordingSink(t)
	epA := mustCreateEndpoint(t, st, tenantA.ID, sinkA.URL, []string{"order.*"})
	sinkB, recB := newRecordingSink(t)
	epB := mustCreateEndpoint(t, st, tenantB.ID, sinkB.URL, []string{"order.*"})
	sinkRefund, recRefund := newRecordingSink(t)
	_ = mustCreateEndpoint(t, st, tenantA.ID, sinkRefund.URL, []string{"order.refunded"})
	sinkBilling, recBilling := newRecordingSink(t)
	epBilling := mustCreateEndpoint(t, st, tenantA.ID, sinkBilling.URL, []string{"billing.*"})
	sinkPaused, recPaused := newRecordingSink(t)
	epPaused := mustCreateEndpoint(t, st, tenantA.ID, sinkPaused.URL, []string{"order.*"})
	paused := "PAUSED"
	if _, err := st.control.UpdateEndpoint(ctx, tenantA.ID, epPaused.ID, control.UpdateEndpointInput{Status: &paused}); err != nil {
		t.Fatal(err)
	}

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	incomingTraceparent := "00-" + traceID + "-00f067aa0ba902b7-01"
	evA, err := st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenantA.ID,
		IdempotencyKey: "worker-a-1",
		EventType:      "order.paid",
		Payload:        json.RawMessage(`{"n":1}`),
		Traceparent:    incomingTraceparent,
	}, "http")
	if err != nil {
		t.Fatal(err)
	}

	httpClient := (ssrf.Guard{AllowPrivateSinks: true}).NewHTTPClient(2*time.Second, 3*time.Second)
	worker := dispatch.NewWorker(st.pool, st.nats, st.vault, st.coord, httpClient, dispatch.Options{
		WorkerID:       "integration-worker",
		RetryBaseDelay: 100 * time.Millisecond,
		RetryMaxDelay:  400 * time.Millisecond,
	})
	sub, err := st.nats.PullSubscribe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	publish := func(env broker.Envelope) {
		t.Helper()
		if err := st.nats.PublishOutbox(ctx, env); err != nil {
			t.Fatalf("publish envelope: %v", err)
		}
	}
	fetch := func(wait time.Duration) (*nats.Msg, error) {
		t.Helper()
		fetchCtx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		msgs, err := sub.Fetch(1, nats.Context(fetchCtx))
		if err != nil {
			return nil, err
		}
		if len(msgs) == 0 {
			return nil, nats.ErrTimeout
		}
		return msgs[0], nil
	}
	expectNoRedelivery := func() {
		t.Helper()
		msg, err := fetch(350 * time.Millisecond)
		if err == nil {
			_ = msg.Ack()
			t.Fatalf("expected terminated/acked message not to be redelivered, got subject %s", msg.Subject)
		}
		if !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected fetch error while checking redelivery: %v", err)
		}
	}
	handle := func(env broker.Envelope) {
		t.Helper()
		publish(env)
		msg, err := fetch(2 * time.Second)
		if err != nil {
			t.Fatalf("fetch published envelope: %v", err)
		}
		worker.HandleMessage(ctx, msg)
	}
	deliveryCount := func(eventID, endpointID uuid.UUID) int {
		t.Helper()
		var n int
		if err := st.pool.QueryRow(ctx, `SELECT COUNT(*) FROM deliveries WHERE event_id = $1 AND endpoint_id = $2`, eventID, endpointID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Cross-tenant envelope is terminated before fan-out.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantB.ID, EventType: "order.paid",
	})
	expectNoRedelivery()
	if recA.calls.Load() != 0 || recB.calls.Load() != 0 {
		t.Fatalf("cross-tenant envelope reached a sink: A=%d B=%d", recA.calls.Load(), recB.calls.Load())
	}

	// Event-type mismatch between stored event and envelope is terminated before fan-out.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.refunded",
	})
	expectNoRedelivery()
	if recA.calls.Load() != 0 || recRefund.calls.Load() != 0 {
		t.Fatalf("event-type mismatch envelope reached a sink: A=%d refund=%d", recA.calls.Load(), recRefund.calls.Load())
	}

	// Targeted endpoint belonging to another tenant is rejected.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.paid", TargetEndpointID: &epB.ID,
	})
	expectNoRedelivery()
	if recB.calls.Load() != 0 {
		t.Fatalf("cross-tenant targeted endpoint received %d calls", recB.calls.Load())
	}

	// Targeted endpoint that does not match the event type is rejected.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.paid", TargetEndpointID: &epBilling.ID,
	})
	expectNoRedelivery()
	if recBilling.calls.Load() != 0 {
		t.Fatalf("event-type mismatched targeted endpoint received %d calls", recBilling.calls.Load())
	}

	// Paused targeted endpoint defers redelivery (NAK) without creating a delivery.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.paid", TargetEndpointID: &epPaused.ID,
	})
	if msg, err := fetch(500 * time.Millisecond); err == nil {
		_ = msg.Ack()
		t.Fatalf("paused endpoint NAK should delay redelivery, but message %s arrived early", msg.Subject)
	} else if !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected fetch error after paused NAK: %v", err)
	}
	redelivered, err := fetch(4 * time.Second)
	if err != nil {
		t.Fatalf("expected paused endpoint message to be redelivered, got %v", err)
	}
	_ = redelivered.Ack()
	if recPaused.calls.Load() != 0 || deliveryCount(evA.EventID, epPaused.ID) != 0 {
		t.Fatalf("paused endpoint should not receive a delivery: calls=%d rows=%d", recPaused.calls.Load(), deliveryCount(evA.EventID, epPaused.ID))
	}

	// Deleted/deleted-target endpoint is acknowledged without fan-out.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.paid", TargetEndpointID: ptrUUID(uuid.New()),
	})
	expectNoRedelivery()

	// Valid targeted envelope propagates the trace chain into HTTP headers and attempt audit.
	handle(broker.Envelope{
		OutboxID: uuid.New(), EventID: evA.EventID, TenantID: tenantA.ID, EventType: "order.paid",
		TargetEndpointID: &epA.ID, Traceparent: incomingTraceparent,
	})
	expectNoRedelivery()
	if recA.calls.Load() != 1 {
		t.Fatalf("expected valid targeted delivery once, got %d", recA.calls.Load())
	}
	sinkTraceparent := recA.lastTraceparent()
	if !strings.Contains(sinkTraceparent, traceID) {
		t.Fatalf("sink traceparent %q does not preserve trace id %s", sinkTraceparent, traceID)
	}
	var (
		deliveryStatus string
		attemptTraceID string
		attemptOutcome string
	)
	if err := st.pool.QueryRow(ctx, `
		SELECT d.status, a.trace_id, a.outcome
		FROM deliveries d
		JOIN delivery_attempts a ON a.delivery_id = d.id
		WHERE d.event_id = $1 AND d.endpoint_id = $2
		ORDER BY a.created_at DESC LIMIT 1`, evA.EventID, epA.ID).Scan(&deliveryStatus, &attemptTraceID, &attemptOutcome); err != nil {
		t.Fatal(err)
	}
	if deliveryStatus != "DELIVERED" || attemptOutcome != "SUCCEEDED" || attemptTraceID != traceID {
		t.Fatalf("unexpected delivery/attempt trace state: status=%s outcome=%s trace=%q", deliveryStatus, attemptOutcome, attemptTraceID)
	}
}

func ptrUUID(id uuid.UUID) *uuid.UUID { return &id }

func TestIntegration_APITenantScopingConfigAndActiveTrace(t *testing.T) {
	ctx := context.Background()
	shutdownTrace, err := telemetry.InitTracing(ctx, "integration-api-test", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = shutdownTrace(sCtx)
	})
	st := startStack(t)

	tenantA, err := st.control.CreateTenant(ctx, "api-tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	tenantB, err := st.control.CreateTenant(ctx, "api-tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	ingestA, err := st.control.CreateAPIKey(ctx, tenantA.ID, auth.ScopeIngest)
	if err != nil {
		t.Fatal(err)
	}
	manageA, err := st.control.CreateAPIKey(ctx, tenantA.ID, auth.ScopeManage)
	if err != nil {
		t.Fatal(err)
	}

	doJSON := func(method, path, token string, body any, headers map[string]string) *http.Response {
		t.Helper()
		var r io.Reader
		if body != nil {
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			r = bytes.NewReader(encoded)
		}
		req, err := http.NewRequest(method, st.server.URL+path, r)
		if err != nil {
			t.Fatal(err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	decodeBody := func(resp *http.Response) []byte {
		t.Helper()
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	resp := doJSON(http.MethodGet, "/v1/me", st.admin, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/me admin status=%d body=%s", resp.StatusCode, decodeBody(resp))
	}
	var adminMe struct {
		IsAdmin      bool     `json:"is_admin"`
		Scopes       []string `json:"scopes"`
		TenantID     string   `json:"tenant_id"`
		ChaosEnabled bool     `json:"chaos_enabled"`
	}
	if err := json.Unmarshal(decodeBody(resp), &adminMe); err != nil {
		t.Fatal(err)
	}
	if !adminMe.IsAdmin || len(adminMe.Scopes) != 1 || adminMe.Scopes[0] != "admin" || adminMe.TenantID != "" || adminMe.ChaosEnabled {
		t.Fatalf("unexpected admin /v1/me: %+v", adminMe)
	}

	resp = doJSON(http.MethodGet, "/v1/me", manageA.APIKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/me tenant status=%d", resp.StatusCode)
	}
	var tenantMe struct {
		IsAdmin      bool     `json:"is_admin"`
		Scopes       []string `json:"scopes"`
		TenantID     string   `json:"tenant_id"`
		ChaosEnabled bool     `json:"chaos_enabled"`
	}
	if err := json.Unmarshal(decodeBody(resp), &tenantMe); err != nil {
		t.Fatal(err)
	}
	if tenantMe.IsAdmin || tenantMe.TenantID != tenantA.ID.String() || len(tenantMe.Scopes) != 1 || tenantMe.Scopes[0] != auth.ScopeManage || tenantMe.ChaosEnabled {
		t.Fatalf("unexpected tenant /v1/me: %+v", tenantMe)
	}

	resp = doJSON(http.MethodGet, "/v1/config", manageA.APIKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/config status=%d", resp.StatusCode)
	}
	var cfgResp struct {
		JaegerBaseURL string `json:"jaeger_base_url"`
	}
	if err := json.Unmarshal(decodeBody(resp), &cfgResp); err != nil {
		t.Fatal(err)
	}
	if cfgResp.JaegerBaseURL != "http://jaeger.test:16686" {
		t.Fatalf("unexpected jaeger_base_url %q", cfgResp.JaegerBaseURL)
	}

	// Stored trace_context must come from the active server span, not the raw header.
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentSpanID := "00f067aa0ba902b7"
	incomingTraceparent := "00-" + traceID + "-" + parentSpanID + "-01"
	resp = doJSON(http.MethodPost, "/v1/events", ingestA.APIKey,
		map[string]any{"event_type": "order.paid", "payload": map[string]any{"n": 1}},
		map[string]string{"Idempotency-Key": "api-trace-1", "traceparent": incomingTraceparent})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/events status=%d body=%s", resp.StatusCode, decodeBody(resp))
	}
	var created struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(decodeBody(resp), &created); err != nil {
		t.Fatal(err)
	}
	eventID, err := uuid.Parse(created.EventID)
	if err != nil {
		t.Fatal(err)
	}
	var storedTraceparent string
	if err := st.pool.QueryRow(ctx, `SELECT trace_context FROM events WHERE id = $1`, eventID).Scan(&storedTraceparent); err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(storedTraceparent, "-")
	if len(parts) != 4 || parts[0] != "00" || parts[1] != traceID || len(parts[2]) != 16 || parts[2] == parentSpanID {
		t.Fatalf("expected active server span traceparent for trace %s, got %q (raw=%q)", traceID, storedTraceparent, incomingTraceparent)
	}

	// Second tenant event for stats scoping.
	if _, err := st.ingest.Publish(ctx, ingest.Request{
		TenantID:       tenantB.ID,
		IdempotencyKey: "api-stats-b-1",
		EventType:      "order.paid",
		Payload:        json.RawMessage(`{"n":2}`),
	}, "http"); err != nil {
		t.Fatal(err)
	}
	type statsResp struct {
		OutboxUnpublished int `json:"outbox_unpublished"`
	}
	getStats := func(token, query string) statsResp {
		t.Helper()
		resp := doJSON(http.MethodGet, "/v1/stats"+query, token, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/stats%s status=%d body=%s", query, resp.StatusCode, decodeBody(resp))
		}
		var stats statsResp
		if err := json.Unmarshal(decodeBody(resp), &stats); err != nil {
			t.Fatal(err)
		}
		return stats
	}
	if got := getStats(manageA.APIKey, ""); got.OutboxUnpublished != 1 {
		t.Fatalf("expected tenant A stats outbox_unpublished=1, got %d", got.OutboxUnpublished)
	}
	if got := getStats(st.admin, "?tenant_id="+tenantB.ID.String()); got.OutboxUnpublished != 1 {
		t.Fatalf("expected tenant B stats outbox_unpublished=1, got %d", got.OutboxUnpublished)
	}
	if got := getStats(st.admin, ""); got.OutboxUnpublished != 2 {
		t.Fatalf("expected global stats outbox_unpublished=2, got %d", got.OutboxUnpublished)
	}

	// Cross-tenant and admin replay validation errors.
	resp = doJSON(http.MethodPost, "/v1/dlq/replay", manageA.APIKey,
		map[string]any{"tenant_id": tenantB.ID.String(), "limit": 10}, nil)
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(decodeBody(resp)), "TENANT_FORBIDDEN") {
		t.Fatalf("expected 403 TENANT_FORBIDDEN, got %d", resp.StatusCode)
	}
	resp = doJSON(http.MethodPost, "/v1/dlq/replay", st.admin, map[string]any{"limit": 10}, nil)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(decodeBody(resp)), "TENANT_REQUIRED") {
		t.Fatalf("expected 400 TENANT_REQUIRED, got %d", resp.StatusCode)
	}
	resp = doJSON(http.MethodPost, "/v1/dlq/replay", st.admin, map[string]any{"tenant_id": "not-a-uuid"}, nil)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(decodeBody(resp)), "INVALID_TENANT_ID") {
		t.Fatalf("expected 400 INVALID_TENANT_ID, got %d", resp.StatusCode)
	}
}

func TestIntegration_RedisCircuitGenerationFencing(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t)
	coord := circuit.NewCoordinator(rdb, circuit.Config{
		FailureThreshold: 2,
		FailureWindow:    time.Minute,
		Cooldown:         120 * time.Millisecond,
		ProbeLease:       250 * time.Millisecond,
		ExpectedWorkers:  2,
	})
	ep := uuid.New()

	staleClosed := coord.AllowCircuit(ctx, ep)
	if !staleClosed.Allowed || staleClosed.State != circuit.StateClosed || staleClosed.Generation != 0 {
		t.Fatalf("expected initial CLOSED generation-0 admission, got %+v", staleClosed)
	}
	coord.RecordFailure(ctx, ep, staleClosed)
	coord.RecordFailure(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateOpen {
		t.Fatalf("expected OPEN after threshold failures, got %+v", snap)
	}

	// A pre-OPEN CLOSED admission must not close the OPEN circuit.
	coord.RecordSuccess(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateOpen {
		t.Fatalf("stale pre-OPEN success must not close OPEN circuit, got %+v", snap)
	}

	// Wait for cooldown, then admit exactly one HALF_OPEN probe generation.
	var probe circuit.AllowResult
	deadline := time.Now().Add(3 * time.Second)
	for {
		probe = coord.AllowCircuit(ctx, ep)
		if probe.Allowed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected probe admission after cooldown, last=%+v", probe)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !probe.IsProbe || probe.State != circuit.StateHalfOpen || probe.Generation <= staleClosed.Generation {
		t.Fatalf("expected HALF_OPEN probe with newer generation, got %+v", probe)
	}
	if concurrent := coord.AllowCircuit(ctx, ep); concurrent.Allowed || concurrent.State != circuit.StateHalfOpen {
		t.Fatalf("expected concurrent probe blocked, got %+v", concurrent)
	}

	// Stale CLOSED generation cannot settle the active probe.
	coord.RecordSuccess(ctx, ep, staleClosed)
	coord.RecordFailure(ctx, ep, staleClosed)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateHalfOpen {
		t.Fatalf("stale CLOSED admission must not settle HALF_OPEN probe, got %+v", snap)
	}

	// Let the probe lease expire; the next probe gets a strictly newer generation.
	time.Sleep(350 * time.Millisecond)
	probe2 := coord.AllowCircuit(ctx, ep)
	if !probe2.Allowed || !probe2.IsProbe || probe2.Generation <= probe.Generation {
		t.Fatalf("expected fresh probe generation after lease expiry, got old=%+v new=%+v", probe, probe2)
	}

	// Old probe outcomes cannot close or reopen the new probe generation.
	coord.RecordSuccess(ctx, ep, probe)
	coord.RecordFailure(ctx, ep, probe)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateHalfOpen {
		t.Fatalf("stale probe outcome must leave new HALF_OPEN probe active, got %+v", snap)
	}

	// Releasing the active probe frees the slot without changing circuit state.
	coord.ReleaseAdmission(ctx, ep, probe2)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateHalfOpen {
		t.Fatalf("release must leave circuit HALF_OPEN, got %+v", snap)
	}
	probe3 := coord.AllowCircuit(ctx, ep)
	if !probe3.Allowed || !probe3.IsProbe {
		t.Fatalf("expected new probe after release, got %+v", probe3)
	}
	coord.RecordNeutral(ctx, ep, probe3)
	if snap := coord.GetStatus(ctx, ep); snap.State != circuit.StateClosed || snap.Failures != 0 {
		t.Fatalf("expected neutral probe outcome to close circuit, got %+v", snap)
	}
}

func TestIntegration_RedisConcurrencyLeaseTTLAndOwnerRelease(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t)
	coord := circuit.NewCoordinator(rdb, circuit.Config{})
	ep := uuid.New()

	lease1, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-1", 200*time.Millisecond)
	if !ok || lease1.Local {
		t.Fatalf("expected first Redis lease, got %+v ok=%v", lease1, ok)
	}
	lease2, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-2", 5*time.Second)
	if !ok || lease2.Local {
		t.Fatalf("expected second Redis lease, got %+v ok=%v", lease2, ok)
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-3", 5*time.Second); ok {
		t.Fatal("expected third owner rejected at max_concurrency=2")
	}

	// Wrong-owner release must not free capacity.
	coord.ReleaseConcurrency(ctx, circuit.ConcurrencyLease{EndpointID: ep, Token: "spoofed-owner"})
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-3", 5*time.Second); ok {
		t.Fatal("wrong-owner release must not free a slot")
	}

	// Expired lease auto-releases capacity even if the owner never calls release.
	var lease3 circuit.ConcurrencyLease
	deadline := time.Now().Add(3 * time.Second)
	for {
		lease3, ok = coord.TryAcquireConcurrency(ctx, ep, 2, "owner-3", 5*time.Second)
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected expired owner-1 lease to free capacity")
		}
		time.Sleep(30 * time.Millisecond)
	}
	if lease3.Local {
		t.Fatalf("expected Redis lease after TTL expiry, got %+v", lease3)
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-4", 5*time.Second); ok {
		t.Fatal("expected capacity full with owner-2 and owner-3 active")
	}

	// Duplicate release is idempotent and only removes that owner's token.
	coord.ReleaseConcurrency(ctx, lease2)
	coord.ReleaseConcurrency(ctx, lease2)
	lease4, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-4", 5*time.Second)
	if !ok || lease4.Local {
		t.Fatalf("expected one released slot to admit owner-4, got %+v ok=%v", lease4, ok)
	}
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-5", 5*time.Second); ok {
		t.Fatal("expected owner-3 and owner-4 to occupy both slots")
	}
	// Releasing a stale token for owner-2 again must not evict owner-3/4.
	coord.ReleaseConcurrency(ctx, lease2)
	if _, ok := coord.TryAcquireConcurrency(ctx, ep, 2, "owner-5", 5*time.Second); ok {
		t.Fatal("duplicate stale release must not free another owner's slot")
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
