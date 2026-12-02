package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohamed2ze/RelayGrid/internal/auth"
	"github.com/mohamed2ze/RelayGrid/internal/broker"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/control"
	"github.com/mohamed2ze/RelayGrid/internal/dlq"
	"github.com/mohamed2ze/RelayGrid/internal/eventspec"
	"github.com/mohamed2ze/RelayGrid/internal/httpx"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Dependencies groups all services wired into the HTTP API server.
type Dependencies struct {
	Pool               *pgxpool.Pool
	Broker             *broker.Client
	Circuit            *circuit.Coordinator
	Auth               *auth.Authenticator
	Ingest             *ingest.Service
	Control            *control.Service
	DLQ                *dlq.Service
	Hub                *stream.Hub
	Metrics            *telemetry.Metrics
	Logger             *slog.Logger
	ConsoleFS          fs.FS
	MockSinkControlURL string
	CORSAllowedOrigins []string
}

// NewRouter builds the full RelayGrid HTTP router (REST + SSE + metrics + health + SPA).
func NewRouter(d Dependencies) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(httpx.SecurityHeaders)
	if len(d.CORSAllowedOrigins) > 0 {
		r.Use(corsMiddleware(d.CORSAllowedOrigins))
	}

	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		handleReadyz(w, r, d)
	})
	if d.Metrics != nil {
		r.Handle("/metrics", d.Metrics.Handler())
	}

	r.Route("/v1", func(v1 chi.Router) {
		// Tenant ingestion (ingest scope; admin may also pass X-Tenant-Id for operator testing).
		v1.With(d.Auth.Require(true, auth.ScopeIngest)).Post("/events", func(w http.ResponseWriter, r *http.Request) {
			handlePublishEvent(w, r, d.Ingest)
		})

		// Admin-only tenant & API key lifecycle.
		v1.Group(func(adm chi.Router) {
			adm.Use(d.Auth.Require(true))
			adm.Post("/tenants", func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Name string `json:"name"`
				}
				if err := httpx.DecodeStrictJSON(w, r, 16*1024, &req); err != nil {
					writeDecodeErr(w, r, err)
					return
				}
				res, err := d.Control.CreateTenant(r.Context(), req.Name)
				if err != nil {
					writeControlErr(w, r, err)
					return
				}
				httpx.WriteJSON(w, http.StatusCreated, res)
			})
			adm.Get("/tenants", func(w http.ResponseWriter, r *http.Request) {
				items, err := d.Control.ListTenants(r.Context(), 100)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to list tenants", "")
					return
				}
				httpx.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
			})
			adm.Post("/tenants/{id}/keys", func(w http.ResponseWriter, r *http.Request) {
				tenantID, err := uuid.Parse(chi.URLParam(r, "id"))
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid tenant UUID", "")
					return
				}
				var req struct {
					Scope string `json:"scope"`
				}
				if err := httpx.DecodeStrictJSON(w, r, 8*1024, &req); err != nil {
					writeDecodeErr(w, r, err)
					return
				}
				key, err := d.Control.CreateAPIKey(r.Context(), tenantID, req.Scope)
				if err != nil {
					writeControlErr(w, r, err)
					return
				}
				httpx.WriteJSON(w, http.StatusCreated, key)
			})
			adm.Get("/tenants/{id}/keys", func(w http.ResponseWriter, r *http.Request) {
				tenantID, err := uuid.Parse(chi.URLParam(r, "id"))
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid tenant UUID", "")
					return
				}
				items, err := d.Control.ListAPIKeys(r.Context(), tenantID)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to list API keys", "")
					return
				}
				httpx.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
			})
			adm.Delete("/tenants/{id}/keys/{keyId}", func(w http.ResponseWriter, r *http.Request) {
				tenantID, err := uuid.Parse(chi.URLParam(r, "id"))
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid tenant UUID", "")
					return
				}
				keyID, err := uuid.Parse(chi.URLParam(r, "keyId"))
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid key UUID", "")
					return
				}
				if err := d.Control.RevokeAPIKey(r.Context(), tenantID, keyID); err != nil {
					writeControlErr(w, r, err)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			})
		})

		// Endpoints management.
		v1.With(d.Auth.Require(true, auth.ScopeManage)).Post("/endpoints", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			var req struct {
				TenantID       string   `json:"tenant_id"`
				URL            string   `json:"url"`
				EventTypes     []string `json:"event_types"`
				MaxRPS         int      `json:"max_rps"`
				MaxConcurrency int      `json:"max_concurrency"`
				MaxAttempts    int      `json:"max_attempts"`
			}
			if err := httpx.DecodeStrictJSON(w, r, 32*1024, &req); err != nil {
				writeDecodeErr(w, r, err)
				return
			}
			tenantID := p.TenantID
			if p.IsAdmin {
				parsed, err := uuid.Parse(req.TenantID)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TENANT_ID", "Admin requests must specify a valid tenant_id", "")
					return
				}
				tenantID = parsed
			}
			ep, err := d.Control.CreateEndpoint(r.Context(), control.CreateEndpointInput{
				TenantID:       tenantID,
				URL:            req.URL,
				EventTypes:     req.EventTypes,
				MaxRPS:         req.MaxRPS,
				MaxConcurrency: req.MaxConcurrency,
				MaxAttempts:    req.MaxAttempts,
			})
			if err != nil {
				writeControlErr(w, r, err)
				return
			}
			httpx.WriteJSON(w, http.StatusCreated, ep)
		})

		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/endpoints", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			tenantID, ok := scopedTenantFilter(w, r, p)
			if !ok {
				return
			}
			items, err := d.Control.ListEndpoints(r.Context(), tenantID)
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to list endpoints", "")
				return
			}
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
		})

		v1.With(d.Auth.Require(true, auth.ScopeManage)).Patch("/endpoints/{id}", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			epID, err := uuid.Parse(chi.URLParam(r, "id"))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid endpoint UUID", "")
				return
			}
			var req struct {
				TenantID       *string  `json:"tenant_id"`
				URL            *string  `json:"url"`
				EventTypes     []string `json:"event_types"`
				Status         *string  `json:"status"`
				MaxRPS         *int     `json:"max_rps"`
				MaxConcurrency *int     `json:"max_concurrency"`
				MaxAttempts    *int     `json:"max_attempts"`
			}
			if err := httpx.DecodeStrictJSON(w, r, 32*1024, &req); err != nil {
				writeDecodeErr(w, r, err)
				return
			}
			tenantID := p.TenantID
			if p.IsAdmin {
				if req.TenantID != nil && *req.TenantID != "" {
					tenantID, err = uuid.Parse(*req.TenantID)
					if err != nil {
						httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TENANT_ID", "Invalid tenant_id", "")
						return
					}
				} else {
					tenantID, err = d.Control.LookupEndpointTenant(r.Context(), epID)
					if err != nil {
						writeControlErr(w, r, err)
						return
					}
				}
			}
			ep, err := d.Control.UpdateEndpoint(r.Context(), tenantID, epID, control.UpdateEndpointInput{
				URL:            req.URL,
				EventTypes:     req.EventTypes,
				Status:         req.Status,
				MaxRPS:         req.MaxRPS,
				MaxConcurrency: req.MaxConcurrency,
				MaxAttempts:    req.MaxAttempts,
			})
			if err != nil {
				writeControlErr(w, r, err)
				return
			}
			httpx.WriteJSON(w, http.StatusOK, ep)
		})

		v1.With(d.Auth.Require(true, auth.ScopeManage)).Post("/endpoints/{id}/rotate-secret", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			epID, err := uuid.Parse(chi.URLParam(r, "id"))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid endpoint UUID", "")
				return
			}
			tenantID := p.TenantID
			if p.IsAdmin {
				tenantID, err = d.Control.LookupEndpointTenant(r.Context(), epID)
				if err != nil {
					writeControlErr(w, r, err)
					return
				}
			}
			ep, err := d.Control.RotateEndpointSecret(r.Context(), tenantID, epID)
			if err != nil {
				writeControlErr(w, r, err)
				return
			}
			httpx.WriteJSON(w, http.StatusOK, ep)
		})

		// Deliveries, DLQ & Stats.
		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/deliveries", func(w http.ResponseWriter, r *http.Request) {
			handleListDeliveries(w, r, d.DLQ, "")
		})
		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/deliveries/{id}", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			id, err := uuid.Parse(chi.URLParam(r, "id"))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid delivery UUID", "")
				return
			}
			var tenantFilter *uuid.UUID
			if !p.IsAdmin {
				tid := p.TenantID
				tenantFilter = &tid
			}
			deliv, attempts, err := d.DLQ.GetWithAttempts(r.Context(), tenantFilter, id)
			if err != nil {
				if errors.Is(err, dlq.ErrNotFound) {
					httpx.WriteProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Delivery not found", "")
					return
				}
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load delivery", "")
				return
			}
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"delivery": deliv, "attempts": attempts})
		})
		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/dlq", func(w http.ResponseWriter, r *http.Request) {
			handleListDeliveries(w, r, d.DLQ, "DLQ")
		})
		v1.With(d.Auth.Require(true, auth.ScopeManage)).Post("/dlq/replay", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			var req struct {
				DeliveryID string `json:"delivery_id"`
				EndpointID string `json:"endpoint_id"`
				EventType  string `json:"event_type"`
				From       string `json:"from"`
				To         string `json:"to"`
				Limit      int    `json:"limit"`
			}
			if err := httpx.DecodeStrictJSON(w, r, 16*1024, &req); err != nil {
				writeDecodeErr(w, r, err)
				return
			}
			in := dlq.ReplayInput{EventType: strings.TrimSpace(req.EventType), Limit: req.Limit}
			if !p.IsAdmin {
				tid := p.TenantID
				in.TenantID = &tid
			}
			if req.DeliveryID != "" {
				id, err := uuid.Parse(req.DeliveryID)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid delivery_id", "")
					return
				}
				in.DeliveryID = &id
			}
			if req.EndpointID != "" {
				id, err := uuid.Parse(req.EndpointID)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid endpoint_id", "")
					return
				}
				in.EndpointID = &id
			}
			if req.From != "" {
				t, err := time.Parse(time.RFC3339, req.From)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TIME", "Invalid from timestamp", "")
					return
				}
				in.From = &t
			}
			if req.To != "" {
				t, err := time.Parse(time.RFC3339, req.To)
				if err != nil {
					httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TIME", "Invalid to timestamp", "")
					return
				}
				in.To = &t
			}
			res, err := d.DLQ.Replay(r.Context(), in)
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Replay failed", "")
				return
			}
			httpx.WriteJSON(w, http.StatusAccepted, res)
		})
		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/stats", func(w http.ResponseWriter, r *http.Request) {
			p, _ := auth.PrincipalFromContext(r.Context())
			var tid *uuid.UUID
			if !p.IsAdmin {
				id := p.TenantID
				tid = &id
			}
			degraded := false
			if d.Circuit != nil {
				degraded = d.Circuit.RedisHealth(r.Context()) != nil
			}
			stats, err := d.DLQ.GetStats(r.Context(), tid, degraded)
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load stats", "")
				return
			}
			httpx.WriteJSON(w, http.StatusOK, stats)
		})

		// Real-time SSE stream.
		v1.With(d.Auth.Require(true, auth.ScopeManage, auth.ScopeRead)).Get("/stream/deliveries", func(w http.ResponseWriter, r *http.Request) {
			handleSSEStream(w, r, d.Hub)
		})

		// Development-only mock-sink chaos proxy (disabled unless MOCK_SINK_CONTROL_URL is configured).
		if d.MockSinkControlURL != "" {
			v1.Group(func(chaos chi.Router) {
				chaos.Use(d.Auth.Require(true))
				chaos.Get("/chaos/status", proxyChaos(d.MockSinkControlURL, http.MethodGet, "/control/status"))
				chaos.Post("/chaos/mode", proxyChaos(d.MockSinkControlURL, http.MethodPost, "/control/mode"))
				chaos.Post("/chaos/reset", proxyChaos(d.MockSinkControlURL, http.MethodPost, "/control/reset"))
			})
		}
	})

	if d.ConsoleFS != nil {
		r.NotFound(spaHandler(d.ConsoleFS))
	}

	return otelhttp.NewHandler(r, "relay-api")
}

func handleReadyz(w http.ResponseWriter, r *http.Request, d Dependencies) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	status := "ready"
	httpCode := http.StatusOK
	checks := map[string]string{}

	if d.Pool == nil || d.Pool.Ping(ctx) != nil {
		checks["postgres"] = "down"
		status = "unavailable"
		httpCode = http.StatusServiceUnavailable
	} else {
		checks["postgres"] = "ok"
	}

	if d.Broker != nil {
		if err := d.Broker.Ping(); err != nil {
			checks["nats"] = "degraded"
			if status == "ready" {
				status = "degraded"
			}
		} else {
			checks["nats"] = "ok"
		}
	}

	if d.Circuit != nil {
		if err := d.Circuit.RedisHealth(ctx); err != nil {
			checks["redis"] = "degraded"
			if status == "ready" {
				status = "degraded"
			}
		} else {
			checks["redis"] = "ok"
		}
	}

	httpx.WriteJSON(w, httpCode, map[string]any{"status": status, "checks": checks})
}

func handlePublishEvent(w http.ResponseWriter, r *http.Request, svc *ingest.Service) {
	p, _ := auth.PrincipalFromContext(r.Context())
	tenantID := p.TenantID
	if p.IsAdmin {
		rawTID := strings.TrimSpace(r.Header.Get("X-Tenant-Id"))
		parsed, err := uuid.Parse(rawTID)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TENANT_ID", "Admin ingestion requires X-Tenant-Id header", "")
			return
		}
		tenantID = parsed
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required", "")
		return
	}

	var req struct {
		EventType string          `json:"event_type"`
		Payload   json.RawMessage `json:"payload"`
	}
	// Allow slight overhead for envelope JSON around the 256 KiB payload.
	if err := httpx.DecodeStrictJSON(w, r, eventspec.MaxPayloadBytes+4096, &req); err != nil {
		writeDecodeErr(w, r, err)
		return
	}

	res, err := svc.Publish(r.Context(), ingest.Request{
		TenantID:       tenantID,
		IdempotencyKey: idemKey,
		EventType:      strings.TrimSpace(req.EventType),
		Payload:        req.Payload,
		Traceparent:    r.Header.Get("traceparent"),
	}, "http")
	if err != nil {
		switch {
		case errors.Is(err, ingest.ErrPayloadTooLarge):
			httpx.WriteProblem(w, r, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "Payload exceeds 262144 bytes", "")
		case errors.Is(err, ingest.ErrInvalidEventType), errors.Is(err, ingest.ErrInvalidIdempotency), errors.Is(err, ingest.ErrInvalidPayload):
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), "")
		default:
			w.Header().Set("Retry-After", "5")
			httpx.WriteProblem(w, r, http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "Event persistence temporarily unavailable", "")
		}
		return
	}

	status := http.StatusAccepted
	if res.Deduplicated {
		status = http.StatusOK
	}
	httpx.WriteJSON(w, status, res)
}

func handleListDeliveries(w http.ResponseWriter, r *http.Request, svc *dlq.Service, forcedStatus string) {
	p, _ := auth.PrincipalFromContext(r.Context())
	tenantID, ok := scopedTenantFilter(w, r, p)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := dlq.ListFilter{
		TenantID:  tenantID,
		Status:    forcedStatus,
		EventType: strings.TrimSpace(q.Get("event_type")),
		Cursor:    strings.TrimSpace(q.Get("cursor")),
	}
	if forcedStatus == "" {
		st := strings.ToUpper(strings.TrimSpace(q.Get("status")))
		switch st {
		case "", "PENDING", "RETRY_SCHEDULED", "DELIVERED", "DLQ":
			filter.Status = st
		default:
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_STATUS", "Invalid status filter", "")
			return
		}
	}
	if rawEP := strings.TrimSpace(q.Get("endpoint_id")); rawEP != "" {
		id, err := uuid.Parse(rawEP)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid endpoint_id", "")
			return
		}
		filter.EndpointID = &id
	}
	if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
		t, err := time.Parse(time.RFC3339, rawFrom)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TIME", "Invalid from timestamp", "")
			return
		}
		filter.From = &t
	}
	if rawTo := strings.TrimSpace(q.Get("to")); rawTo != "" {
		t, err := time.Parse(time.RFC3339, rawTo)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TIME", "Invalid to timestamp", "")
			return
		}
		filter.To = &t
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		var n int
		if err := json.Unmarshal([]byte(rawLimit), &n); err == nil {
			filter.Limit = n
		}
	}

	res, err := svc.List(r.Context(), filter)
	if err != nil {
		if errors.Is(err, dlq.ErrInvalidCursor) {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_CURSOR", "Invalid pagination cursor", "")
			return
		}
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to list deliveries", "")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

func handleSSEStream(w http.ResponseWriter, r *http.Request, hub *stream.Hub) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "STREAM_UNSUPPORTED", "Streaming unsupported", "")
		return
	}
	p, _ := auth.PrincipalFromContext(r.Context())
	tenantID, valid := scopedTenantFilter(w, r, p)
	if !valid {
		return
	}
	var epID *uuid.UUID
	if raw := strings.TrimSpace(r.URL.Query().Get("endpoint_id")); raw != "" {
		parsed, err := uuid.Parse(raw)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_ID", "Invalid endpoint_id", "")
			return
		}
		epID = &parsed
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	ch, cancel := hub.Subscribe(stream.Filter{TenantID: tenantID, EndpointID: epID})
	defer cancel()

	_, _ = io.WriteString(w, ": connected\n\n")
	flusher.Flush()

	ticker := time.NewTicker(stream.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			_, _ = io.WriteString(w, ": heartbeat\n\n")
			flusher.Flush()
		case update, open := <-ch:
			if !open {
				return
			}
			b, err := json.Marshal(update)
			if err != nil {
				continue
			}
			_, _ = io.WriteString(w, "event: delivery_update\ndata: ")
			_, _ = w.Write(b)
			_, _ = io.WriteString(w, "\n\n")
			flusher.Flush()
		}
	}
}

func scopedTenantFilter(w http.ResponseWriter, r *http.Request, p auth.Principal) (*uuid.UUID, bool) {
	if !p.IsAdmin {
		tid := p.TenantID
		return &tid, true
	}
	raw := strings.TrimSpace(r.URL.Query().Get("tenant_id"))
	if raw == "" {
		return nil, true
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_TENANT_ID", "Invalid tenant_id query parameter", "")
		return nil, false
	}
	return &parsed, true
}

func proxyChaos(baseURL, method, path string) http.HandlerFunc {
	client := &http.Client{Timeout: 5 * time.Second}
	return func(w http.ResponseWriter, r *http.Request) {
		var bodyReader io.Reader
		if method == http.MethodPost {
			raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_REQUEST", "Invalid body", "")
				return
			}
			bodyReader = bytes.NewReader(raw)
		}
		req, err := http.NewRequestWithContext(r.Context(), method, baseURL+path, bodyReader)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusInternalServerError, "PROXY_ERROR", "Failed to build proxy request", "")
			return
		}
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadGateway, "MOCK_SINK_UNAVAILABLE", "Mock sink unreachable", "")
			return
		}
		defer func() { _ = resp.Body.Close() }()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 2*1024*1024))
	}
}

func spaHandler(consoleFS fs.FS) http.HandlerFunc {
	fileServer := http.FileServer(http.FS(consoleFS))
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			httpx.WriteProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Endpoint not found", "")
			return
		}
		clean := strings.TrimPrefix(r.URL.Path, "/")
		if clean == "" {
			clean = "index.html"
		}
		if info, err := fs.Stat(consoleFS, clean); err == nil && !info.IsDir() {
			fileServer.ServeHTTP(w, r)
			return
		}
		// Fallback to index.html for SPA client routes.
		idx, err := fs.ReadFile(consoleFS, "index.html")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(idx)
	}
}

func corsMiddleware(allowed []string) func(http.Handler) http.Handler {
	set := make(map[string]struct{}, len(allowed))
	for _, o := range allowed {
		set[o] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin != "" {
				if _, ok := set[origin]; ok {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Vary", "Origin")
					w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, traceparent")
					w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
				}
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writeDecodeErr(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, httpx.ErrBodyTooLarge) {
		httpx.WriteProblem(w, r, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "Request body exceeds maximum allowed size", "")
		return
	}
	httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_JSON", "Invalid JSON payload", err.Error())
}

func writeControlErr(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, control.ErrNotFound):
		httpx.WriteProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Resource not found", "")
	case errors.Is(err, control.ErrConflict):
		httpx.WriteProblem(w, r, http.StatusConflict, "CONFLICT", err.Error(), "")
	case errors.Is(err, control.ErrSSRFBlocked):
		httpx.WriteProblem(w, r, http.StatusUnprocessableEntity, "SSRF_BLOCKED", "Webhook URL blocked by SSRF protection", err.Error())
	case errors.Is(err, control.ErrEndpointLimitHit):
		httpx.WriteProblem(w, r, http.StatusUnprocessableEntity, "ENDPOINT_LIMIT_REACHED", err.Error(), "")
	case errors.Is(err, control.ErrValidation):
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	default:
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Internal error", "")
	}
}
