//go:build integration

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/api"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/db"
	"github.com/mohamed2ze/RelayGrid/internal/ssrf"
	"github.com/mohamed2ze/RelayGrid/internal/store"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func httpJSON(t *testing.T, method, url, token string, headers map[string]string, body string) (int, http.Header, []byte) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, resp.Header, raw
}

func requireProblem(t *testing.T, status int, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("expected status %d, got %d: %s", wantStatus, status, body)
	}
	var p struct {
		Code    string `json:"code"`
		Type    string `json:"type"`
		Status  int    `json:"status"`
		Detail  string `json:"detail"`
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("decode problem response: %v: %s", err, body)
	}
	if p.Code != wantCode || p.Status != wantStatus || !strings.Contains(p.Type, "relaygrid.dev/errors/") {
		t.Fatalf("unexpected problem body: %+v (raw %s)", p, body)
	}
}

func decodeObject(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode JSON object: %v: %s", err, body)
	}
	return out
}

func TestIntegration_HTTPControlPlaneDeliveriesReplayAndSSE(t *testing.T) {
	st := startStack(t)
	base := st.server.URL
	ctx := context.Background()

	status, _, body := httpJSON(t, http.MethodGet, base+"/readyz", "", nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), `"status":"ready"`) || !strings.Contains(string(body), `"nats":"ok"`) {
		t.Fatalf("expected ready stack, got %d %s", status, body)
	}

	// Tenant lifecycle, validation, conflicts, and listing.
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{"name":"api-tenant"}`)
	if status != http.StatusCreated {
		t.Fatalf("create tenant: %d %s", status, body)
	}
	tenantA := uuid.MustParse(decodeObject(t, body)["id"].(string))

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{"name":"api-tenant"}`)
	requireProblem(t, status, body, http.StatusConflict, "CONFLICT")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{"name":"a"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{bad`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_JSON")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{"name":"`+strings.Repeat("x", 17*1024)+`"}`)
	requireProblem(t, status, body, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants", st.admin, nil, `{"name":"api-tenant-b"}`)
	if status != http.StatusCreated {
		t.Fatalf("create tenant B: %d %s", status, body)
	}
	tenantB := uuid.MustParse(decodeObject(t, body)["id"].(string))

	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/tenants", st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), `"api-tenant"`) || !strings.Contains(string(body), `"api-tenant-b"`) {
		t.Fatalf("list tenants: %d %s", status, body)
	}

	// API key lifecycle, one-time plaintext, revocation.
	makeKey := func(tenant uuid.UUID, scope string) (uuid.UUID, string) {
		t.Helper()
		s, _, b := httpJSON(t, http.MethodPost, base+"/v1/tenants/"+tenant.String()+"/keys", st.admin, nil, `{"scope":"`+scope+`"}`)
		if s != http.StatusCreated {
			t.Fatalf("create %s key: %d %s", scope, s, b)
		}
		obj := decodeObject(t, b)
		raw, _ := obj["api_key"].(string)
		if raw == "" || !strings.HasPrefix(raw, "rg_live_") {
			t.Fatalf("expected one-time plaintext key, got %s", b)
		}
		id, err := uuid.Parse(obj["id"].(string))
		if err != nil {
			t.Fatal(err)
		}
		return id, raw
	}
	_, ingestA := makeKey(tenantA, auth.ScopeIngest)
	_, manageA := makeKey(tenantA, auth.ScopeManage)
	readAID, readA := makeKey(tenantA, auth.ScopeRead)
	_, readB := makeKey(tenantB, auth.ScopeRead)

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants/"+tenantA.String()+"/keys", st.admin, nil, `{"scope":"bogus"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants/not-a-uuid/keys", st.admin, nil, `{"scope":"read"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/tenants/"+uuid.NewString()+"/keys", st.admin, nil, `{"scope":"read"}`)
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")

	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/tenants/"+tenantA.String()+"/keys", st.admin, nil, "")
	if status != http.StatusOK || strings.Contains(string(body), ingestA) || strings.Contains(string(body), manageA) || !strings.Contains(string(body), `"key_prefix"`) {
		t.Fatalf("list keys leaked plaintext or failed: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/tenants/bad/keys", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")

	status, _, body = httpJSON(t, http.MethodDelete, base+"/v1/tenants/bad/keys/"+readAID.String(), st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodDelete, base+"/v1/tenants/"+tenantA.String()+"/keys/bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodDelete, base+"/v1/tenants/"+tenantA.String()+"/keys/"+uuid.NewString(), st.admin, nil, "")
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")
	status, _, body = httpJSON(t, http.MethodDelete, base+"/v1/tenants/"+tenantA.String()+"/keys/"+readAID.String(), st.admin, nil, "")
	if status != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("revoke key: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/me", readA, nil, "")
	requireProblem(t, status, body, http.StatusUnauthorized, "UNAUTHORIZED")
	// Create a fresh read key after revoking the original.
	_, readA = makeKey(tenantA, auth.ScopeRead)

	// /v1/me and /v1/config role-aware contracts.
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/me", st.admin, nil, "")
	if obj := decodeObject(t, body); status != http.StatusOK || obj["is_admin"] != true || obj["chaos_enabled"] != false {
		t.Fatalf("admin /v1/me: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/me", manageA, nil, "")
	if obj := decodeObject(t, body); status != http.StatusOK || obj["is_admin"] != false || obj["tenant_id"] != tenantA.String() {
		t.Fatalf("tenant /v1/me: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/config", readA, nil, "")
	if obj := decodeObject(t, body); status != http.StatusOK || obj["jaeger_base_url"] != "http://jaeger.test:16686" {
		t.Fatalf("config: %d %s", status, body)
	}

	// Endpoint lifecycle, validation, SSRF, and admin/tenant scoping.
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil, `{"url":"https://example.com/a","event_types":["order.*"]}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil, `{"tenant_id":"bad","url":"https://example.com/a","event_types":["order.*"]}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil, `{"tenant_id":"`+uuid.NewString()+`","url":"https://example.com/a","event_types":["order.*"]}`)
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","url":"https://example.com/a","event_types":[]}`)
	requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","url":"https://example.com/a","event_types":["order.*"],"max_rps":1001,"max_concurrency":1,"max_attempts":1}`)
	requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil,
		`{"tenant_id":"`+tenantA.String()+`","url":"https://example.com/hook-a","event_types":["order.*","billing.charged"]}`)
	if status != http.StatusCreated {
		t.Fatalf("create endpoint A: %d %s", status, body)
	}
	epAObj := decodeObject(t, body)
	epA := uuid.MustParse(epAObj["id"].(string))
	secretA, _ := epAObj["signing_secret"].(string)
	if !strings.HasPrefix(secretA, "whsec_") || epAObj["max_rps"] != float64(50) || epAObj["status"] != "ACTIVE" {
		t.Fatalf("unexpected endpoint create response: %s", body)
	}

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", st.admin, nil,
		`{"tenant_id":"`+tenantB.String()+`","url":"https://example.com/hook-b","event_types":["order.*"]}`)
	if status != http.StatusCreated {
		t.Fatalf("create endpoint B: %d %s", status, body)
	}
	epB := uuid.MustParse(decodeObject(t, body)["id"].(string))

	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/endpoints", st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), epA.String()) || !strings.Contains(string(body), epB.String()) {
		t.Fatalf("admin list endpoints: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/endpoints?tenant_id="+tenantA.String(), st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), epA.String()) || strings.Contains(string(body), epB.String()) {
		t.Fatalf("tenant-filtered endpoint list: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/endpoints?tenant_id=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/endpoints", manageA, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), epA.String()) || strings.Contains(string(body), epB.String()) {
		t.Fatalf("tenant endpoint list: %d %s", status, body)
	}

	// PATCH: admin lookup-by-endpoint, explicit tenant, and validation branches.
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), st.admin, nil,
		`{"url":"https://example.com/hook-a2","event_types":["order.paid","billing.*"],"status":"PAUSED","max_rps":75,"max_concurrency":12,"max_attempts":4}`)
	if status != http.StatusOK {
		t.Fatalf("admin patch endpoint: %d %s", status, body)
	}
	if obj := decodeObject(t, body); obj["url"] != "https://example.com/hook-a2" || obj["status"] != "PAUSED" || obj["max_attempts"] != float64(4) {
		t.Fatalf("unexpected patch response: %s", body)
	}
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","status":"ACTIVE"}`)
	if status != http.StatusOK || decodeObject(t, body)["status"] != "ACTIVE" {
		t.Fatalf("admin explicit-tenant patch: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/bad", st.admin, nil, `{"status":"ACTIVE"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), st.admin, nil, `{"tenant_id":"bad","status":"ACTIVE"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+uuid.NewString(), st.admin, nil, `{"status":"ACTIVE"}`)
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), manageA, nil, `{"status":"INVALID"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")
	for _, patch := range []string{
		`{"url":"ftp://example.com/bad"}`,
		`{"event_types":["BAD"]}`,
		`{"max_rps":0}`,
		`{"max_concurrency":51}`,
		`{"max_attempts":11}`,
	} {
		status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), st.admin, nil, patch)
		if strings.Contains(patch, "ftp://") {
			requireProblem(t, status, body, http.StatusUnprocessableEntity, "SSRF_BLOCKED")
		} else {
			requireProblem(t, status, body, http.StatusBadRequest, "VALIDATION_ERROR")
		}
	}
	status, _, body = httpJSON(t, http.MethodPatch, base+"/v1/endpoints/"+epA.String(), manageA, nil, `{"url":"https://example.com/hook-a3","status":"ACTIVE"}`)
	if status != http.StatusOK {
		t.Fatalf("tenant patch endpoint: %d %s", status, body)
	}

	// Tenant-scoped endpoint creation (no tenant_id field).
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", manageA, nil, `{"url":"https://example.com/tenant-created","event_types":["order.refunded"]}`)
	if status != http.StatusCreated {
		t.Fatalf("tenant create endpoint: %d %s", status, body)
	}

	// Rotate secret as tenant and as admin lookup.
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints/"+epA.String()+"/rotate-secret", manageA, nil, "")
	if status != http.StatusOK {
		t.Fatalf("tenant rotate secret: %d %s", status, body)
	}
	rotatedSecret, _ := decodeObject(t, body)["signing_secret"].(string)
	if !strings.HasPrefix(rotatedSecret, "whsec_") || rotatedSecret == secretA {
		t.Fatalf("expected new signing secret, got %s", body)
	}
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints/"+epA.String()+"/rotate-secret", st.admin, nil, "")
	if status != http.StatusOK || decodeObject(t, body)["signing_secret"] == rotatedSecret {
		t.Fatalf("admin rotate secret: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints/bad/rotate-secret", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints/"+uuid.NewString()+"/rotate-secret", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")

	// Strict SSRF guard router (production-like) blocks literal and private hosts.
	strictControl := control.NewService(st.pool, st.vault, st.hasher, ssrf.Guard{AllowPrivateSinks: false}, st.coord)
	strictRouter := api.NewRouter(api.Dependencies{
		Pool: st.pool, Broker: st.nats, Circuit: st.coord,
		Auth:    auth.NewAuthenticator(st.hasher, st.admin, store.NewAPIKeyStore(db.New(st.pool))),
		Ingest:  st.ingest,
		Control: strictControl,
		DLQ:     st.dlq,
		Hub:     st.hub,
		Metrics: telemetry.NewMetrics(),
	})
	strictSrv := httptest.NewServer(strictRouter)
	defer strictSrv.Close()
	for _, tc := range []struct {
		url      string
		status   int
		code     string
		contains string
	}{
		{"http://127.0.0.1:9090/webhook", http.StatusUnprocessableEntity, "SSRF_BLOCKED", "Destination URL is not permitted"},
		{"http://localhost:9090/webhook", http.StatusUnprocessableEntity, "SSRF_BLOCKED", "Destination URL is not permitted"},
		{"https://user:pass@example.com/hook", http.StatusUnprocessableEntity, "SSRF_BLOCKED", "Destination URL is not permitted"},
		{"http:///missing-host", http.StatusBadRequest, "VALIDATION_ERROR", ""},
	} {
		payload := fmt.Sprintf(`{"tenant_id":%q,"url":%q,"event_types":["order.paid"]}`, tenantA.String(), tc.url)
		status, _, body = httpJSON(t, http.MethodPost, strictSrv.URL+"/v1/endpoints", st.admin, nil, payload)
		requireProblem(t, status, body, tc.status, tc.code)
		if tc.contains != "" && !strings.Contains(string(body), tc.contains) {
			t.Fatalf("expected generic detail %q, got %s", tc.contains, body)
		}
	}

	// Event ingestion validation, dedupe, admin tenant header, and scope enforcement.
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "no-tenant"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "bad-tenant", "X-Tenant-Id": "bad"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"X-Tenant-Id": tenantA.String()}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusBadRequest, "MISSING_IDEMPOTENCY_KEY")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "bad-json", "X-Tenant-Id": tenantA.String()}, `{not-json`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_JSON")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "too-large", "X-Tenant-Id": tenantA.String()},
		`{"event_type":"order.paid","payload":"`+strings.Repeat("a", 266300)+`"}`)
	requireProblem(t, status, body, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "payload-too-large", "X-Tenant-Id": tenantA.String()},
		`{"event_type":"order.paid","payload":"`+strings.Repeat("a", 262145)+`"}`)
	requireProblem(t, status, body, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "bad-event", "X-Tenant-Id": tenantA.String()}, `{"event_type":"BAD EVENT","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_REQUEST")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "bad key!", "X-Tenant-Id": tenantA.String()}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_REQUEST")

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", ingestA, map[string]string{"Idempotency-Key": "api-order-1"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	if status != http.StatusAccepted {
		t.Fatalf("ingest event 1: %d %s", status, body)
	}
	event1 := uuid.MustParse(decodeObject(t, body)["event_id"].(string))
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", ingestA, map[string]string{"Idempotency-Key": "api-order-1"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	if obj := decodeObject(t, body); status != http.StatusOK || obj["deduplicated"] != true || obj["event_id"] != event1.String() {
		t.Fatalf("dedupe event 1: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "api-billing-1", "X-Tenant-Id": tenantA.String()}, `{"event_type":"billing.charged","payload":{"amount":10}}`)
	if status != http.StatusAccepted {
		t.Fatalf("admin ingest billing event: %d %s", status, body)
	}
	event2 := uuid.MustParse(decodeObject(t, body)["event_id"].(string))
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "api-order-2", "X-Tenant-Id": tenantA.String()}, `{"event_type":"order.paid","payload":{"n":2}}`)
	if status != http.StatusAccepted {
		t.Fatalf("admin ingest order event 2: %d %s", status, body)
	}
	event3 := uuid.MustParse(decodeObject(t, body)["event_id"].(string))
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", st.admin, map[string]string{"Idempotency-Key": "api-order-b", "X-Tenant-Id": tenantB.String()}, `{"event_type":"order.paid","payload":{"n":3}}`)
	if status != http.StatusAccepted {
		t.Fatalf("admin ingest tenant B event: %d %s", status, body)
	}
	eventB := uuid.MustParse(decodeObject(t, body)["event_id"].(string))

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", readA, map[string]string{"Idempotency-Key": "forbidden-read"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusForbidden, "FORBIDDEN")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/events", manageA, map[string]string{"Idempotency-Key": "forbidden-manage"}, `{"event_type":"order.paid","payload":{"n":1}}`)
	requireProblem(t, status, body, http.StatusForbidden, "FORBIDDEN")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/endpoints", readA, nil, `{"url":"https://example.com/nope","event_types":["order.paid"]}`)
	requireProblem(t, status, body, http.StatusForbidden, "FORBIDDEN")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries", ingestA, nil, "")
	requireProblem(t, status, body, http.StatusForbidden, "FORBIDDEN")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", readA, nil, `{}`)
	requireProblem(t, status, body, http.StatusForbidden, "FORBIDDEN")

	// Seed deterministic delivery rows and attempts for listing, detail, stats, replay.
	now := time.Now().UTC().Truncate(time.Second)
	d1, d2, d3, d4 := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	insertDelivery := func(id, eventID, endpointID, tenantID uuid.UUID, status string, attempts int, updated time.Time, lastErr string, next *time.Time) {
		t.Helper()
		_, err := st.pool.Exec(ctx, `
			INSERT INTO deliveries (id, event_id, endpoint_id, tenant_id, status, attempt_count, next_attempt_at, last_error, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			id, eventID, endpointID, tenantID, status, attempts, next, nullableText(lastErr), updated)
		if err != nil {
			t.Fatalf("insert delivery: %v", err)
		}
	}
	insertDelivery(d1, event1, epA, tenantA, "DELIVERED", 1, now.Add(-4*time.Second), "", nil)
	insertDelivery(d2, event2, epA, tenantA, "DLQ", 3, now.Add(-3*time.Second), "HTTP 410", nil)
	insertDelivery(d3, eventB, epB, tenantB, "DELIVERED", 1, now.Add(-2*time.Second), "", nil)
	nextAttempt := now.Add(30 * time.Second)
	insertDelivery(d4, event3, epA, tenantA, "RETRY_SCHEDULED", 1, now.Add(-time.Second), "HTTP 503", &nextAttempt)
	if _, err := st.pool.Exec(ctx, `
		INSERT INTO delivery_attempts (id, delivery_id, attempt_number, worker_id, http_status, latency_ms, outcome, response_snippet, trace_id)
		VALUES ($1,$2,1,'w-test',200,12,'SUCCEEDED','ok','trace-1'),
		       ($3,$4,1,'w-test',410,8,'FAILED_PERMANENT','gone','trace-2')`,
		uuid.New(), d1, uuid.New(), d2); err != nil {
		t.Fatalf("insert attempts: %v", err)
	}

	// Listing filters, validation, cursor pagination, and scoping.
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String(), st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d1.String()) || !strings.Contains(string(body), d2.String()) || strings.Contains(string(body), d3.String()) {
		t.Fatalf("list deliveries: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&status=DLQ", st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d2.String()) || strings.Contains(string(body), d1.String()) {
		t.Fatalf("filter status: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?status=BAD", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_STATUS")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?endpoint_id=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&endpoint_id="+epA.String(), st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d4.String()) {
		t.Fatalf("filter endpoint: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&event_type=order.paid", st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d1.String()) || !strings.Contains(string(body), d4.String()) || strings.Contains(string(body), d2.String()) {
		t.Fatalf("filter event_type: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?from=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TIME")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?to=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TIME")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&from="+now.Add(-2500*time.Millisecond).Format(time.RFC3339)+"&to="+now.Add(-500*time.Millisecond).Format(time.RFC3339), st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d2.String()) || !strings.Contains(string(body), d4.String()) || strings.Contains(string(body), d1.String()) {
		t.Fatalf("filter time range: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?cursor=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_CURSOR")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&limit=2", st.admin, nil, "")
	if status != http.StatusOK {
		t.Fatalf("page 1: %d %s", status, body)
	}
	page1 := decodeObject(t, body)
	cursor, _ := page1["next_cursor"].(string)
	if cursor == "" {
		t.Fatalf("expected next_cursor: %s", body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantA.String()+"&limit=2&cursor="+cursor, st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d1.String()) {
		t.Fatalf("page 2: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries", readA, nil, "")
	if status != http.StatusOK || strings.Contains(string(body), d3.String()) || !strings.Contains(string(body), d2.String()) {
		t.Fatalf("tenant list scoping: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id="+tenantB.String(), readA, nil, "")
	if status != http.StatusOK || strings.Contains(string(body), d3.String()) {
		t.Fatalf("tenant query override ignored: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries?tenant_id=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/dlq", readA, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d2.String()) || strings.Contains(string(body), d1.String()) {
		t.Fatalf("dlq list: %d %s", status, body)
	}

	// Delivery detail + attempts and tenant isolation.
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/"+uuid.NewString(), st.admin, nil, "")
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/"+d2.String(), st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), `"response_snippet":"gone"`) || !strings.Contains(string(body), `"http_status":410`) {
		t.Fatalf("delivery detail: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/"+d2.String(), readA, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), d2.String()) {
		t.Fatalf("tenant delivery detail: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/"+d3.String(), readA, nil, "")
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/deliveries/"+d2.String(), readB, nil, "")
	requireProblem(t, status, body, http.StatusNotFound, "NOT_FOUND")

	// Stats scoping.
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/stats?tenant_id="+tenantA.String(), readA, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), `"delivered":1`) || !strings.Contains(string(body), `"dlq":1`) {
		t.Fatalf("tenant stats: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/stats", st.admin, nil, "")
	if status != http.StatusOK || !strings.Contains(string(body), `"delivered":2`) {
		t.Fatalf("admin stats: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/stats?tenant_id=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")

	// Replay validation and committed state transitions.
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","delivery_id":"bad"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","endpoint_id":"bad"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","from":"bad"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TIME")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","to":"bad"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TIME")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"tenant_id":"`+tenantA.String()+`","limit":-1}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_LIMIT")

	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"delivery_id":"`+uuid.NewString()+`"}`)
	if status != http.StatusAccepted || !strings.Contains(string(body), `"requeued_count":0`) {
		t.Fatalf("empty targeted replay: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", st.admin, nil, `{"delivery_id":"`+d2.String()+`"}`)
	if status != http.StatusAccepted || !strings.Contains(string(body), `"requeued_count":1`) {
		t.Fatalf("targeted replay: %d %s", status, body)
	}
	replayJob := decodeObject(t, body)["replay_job_id"].(string)
	var dStatus string
	var dAttempts, dEpoch int
	var lastErr *string
	if err := st.pool.QueryRow(ctx, `SELECT status, attempt_count, replay_epoch, last_error FROM deliveries WHERE id = $1`, d2).Scan(&dStatus, &dAttempts, &dEpoch, &lastErr); err != nil {
		t.Fatal(err)
	}
	if dStatus != "PENDING" || dAttempts != 0 || dEpoch != 1 || lastErr != nil {
		t.Fatalf("unexpected replayed delivery state: status=%s attempts=%d epoch=%d lastErr=%v", dStatus, dAttempts, dEpoch, lastErr)
	}
	var outboxCount int
	if err := st.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_records WHERE replay_job_id = $1 AND target_endpoint_id = $2`, replayJob, epA).Scan(&outboxCount); err != nil || outboxCount != 1 {
		t.Fatalf("expected targeted replay outbox row, count=%d err=%v", outboxCount, err)
	}

	// Tenant-scoped filtered replay with endpoint/event/time filters.
	if _, err := st.pool.Exec(ctx, `UPDATE deliveries SET status = 'DLQ', updated_at = $2 WHERE id = $1`, d4, now); err != nil {
		t.Fatal(err)
	}
	replayBody := fmt.Sprintf(`{"endpoint_id":%q,"event_type":"order.paid","from":%q,"to":%q,"limit":5}`,
		epA.String(), now.Add(-time.Hour).Format(time.RFC3339), now.Add(time.Hour).Format(time.RFC3339))
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", manageA, nil, replayBody)
	if status != http.StatusAccepted || !strings.Contains(string(body), `"requeued_count":1`) {
		t.Fatalf("tenant filtered replay: %d %s", status, body)
	}
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", manageA, nil, `{"tenant_id":"bad"}`)
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")
	status, _, body = httpJSON(t, http.MethodPost, base+"/v1/dlq/replay", manageA, nil, `{"tenant_id":"`+tenantB.String()+`"}`)
	requireProblem(t, status, body, http.StatusForbidden, "TENANT_FORBIDDEN")

	// Authenticated SSE stream: headers, connected comment, filtered live frame.
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/stream/deliveries?endpoint_id=bad", readA, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_ID")
	status, _, body = httpJSON(t, http.MethodGet, base+"/v1/stream/deliveries?tenant_id=bad", st.admin, nil, "")
	requireProblem(t, status, body, http.StatusBadRequest, "INVALID_TENANT_ID")

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, base+"/v1/stream/deliveries?endpoint_id="+epA.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+readA)
	streamClient := &http.Client{Timeout: 5 * time.Second}
	resp, err := streamClient.Do(req)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") ||
		resp.Header.Get("Cache-Control") != "no-cache" || resp.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("unexpected SSE response: %d %v", resp.StatusCode, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil || line != ": connected\n" {
		t.Fatalf("expected connected comment, got %q err=%v", line, err)
	}
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	st.hub.Broadcast(stream.DeliveryUpdate{
		DeliveryID: "sse-delivery-1",
		EventID:    event1.String(),
		EndpointID: epA.String(),
		TenantID:   tenantA.String(),
		EventType:  "order.paid",
		Status:     "DELIVERED",
		Attempt:    1,
		LatencyMs:  9,
		TS:         now,
	})
	var eventLine, dataLine string
	for i := 0; i < 4; i++ {
		l, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE frame: %v", err)
		}
		if strings.HasPrefix(l, "event:") {
			eventLine = strings.TrimSpace(l)
		}
		if strings.HasPrefix(l, "data:") {
			dataLine = strings.TrimSpace(l)
			break
		}
	}
	if eventLine != "event: delivery_update" || !strings.Contains(dataLine, `"delivery_id":"sse-delivery-1"`) {
		t.Fatalf("unexpected SSE frame: %q / %q", eventLine, dataLine)
	}
	cancelStream()

	// Redis Pub/Sub listener forwards published delivery updates into hub subscribers.
	listenCtx, cancelListen := context.WithCancel(ctx)
	defer cancelListen()
	go st.hub.RunRedisListener(listenCtx, st.redis)
	listenTenant := tenantA
	liveCh, cancelLive, err := st.hub.SubscribeForCredential(stream.Filter{TenantID: &listenTenant}, "redis-listener-test")
	if err != nil {
		t.Fatalf("subscribe live listener: %v", err)
	}
	defer cancelLive()
	if err := st.redis.Publish(ctx, stream.ChannelDeliveries, "not-json").Err(); err != nil {
		t.Fatalf("publish malformed stream update: %v", err)
	}
	livePublisher := stream.NewPublisher(st.redis)
	liveUpdate := stream.DeliveryUpdate{
		DeliveryID: "redis-sse-1",
		EventID:    event1.String(),
		EndpointID: epA.String(),
		TenantID:   tenantA.String(),
		EventType:  "order.paid",
		Status:     "DELIVERED",
		Attempt:    1,
		LatencyMs:  5,
		TS:         now,
	}
	timeout := time.After(5 * time.Second)
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
waitLoop:
	for {
		select {
		case got := <-liveCh:
			if got.DeliveryID == "redis-sse-1" {
				break waitLoop
			}
		case <-ticker.C:
			if err := livePublisher.Publish(ctx, liveUpdate); err != nil {
				t.Fatalf("publish stream update: %v", err)
			}
		case <-timeout:
			t.Fatal("timed out waiting for Redis-backed stream delivery")
		}
	}
	cancelListen()
}

func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
