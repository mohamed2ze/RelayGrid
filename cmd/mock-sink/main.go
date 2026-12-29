package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mohamed2ze/RelayGrid/internal/crypto"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	modeHealthy     = "200"
	modeFailing     = "503"
	modeRateLimited = "429"
	modePermanent   = "410"
	modeSlow        = "slow"
	maxStoredEvents = 200
	maxWebhookBytes = 512 * 1024
)

type receivedEvent struct {
	ReceivedAt        time.Time `json:"received_at"`
	EventID           string    `json:"event_id"`
	DeliveryID        string    `json:"delivery_id"`
	EventType         string    `json:"event_type"`
	Traceparent       string    `json:"traceparent,omitempty"`
	TraceID           string    `json:"trace_id,omitempty"`
	SignatureHeader   string    `json:"signature_header,omitempty"`
	SignatureVerified *bool     `json:"signature_verified,omitempty"`
	SignatureError    string    `json:"signature_error,omitempty"`
	ResponseStatus    int       `json:"response_status"`
	Body              string    `json:"body"`
}

type sinkState struct {
	mu      sync.RWMutex
	mode    string
	secret  string
	delay   time.Duration
	events  []receivedEvent
	counter int64
}

func newSinkState(secret string) *sinkState {
	return &sinkState{
		mode:   modeHealthy,
		secret: secret,
		delay:  3 * time.Second,
	}
}

func (s *sinkState) setMode(mode string, delay time.Duration) bool {
	switch mode {
	case modeHealthy, modeFailing, modeRateLimited, modePermanent, modeSlow:
	default:
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = mode
	if delay > 0 && delay <= 15*time.Second {
		s.delay = delay
	}
	return true
}

func (s *sinkState) snapshot() (string, time.Duration, int64, []receivedEvent) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]receivedEvent, len(s.events))
	copy(out, s.events)
	return s.mode, s.delay, s.counter, out
}

func (s *sinkState) record(ev receivedEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counter++
	s.events = append([]receivedEvent{ev}, s.events...)
	if len(s.events) > maxStoredEvents {
		s.events = s.events[:maxStoredEvents]
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, envOr("OTEL_SERVICE_NAME", "mock-sink"), os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if err != nil {
		logger.Warn("otel init failed, continuing without export", "err", err)
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTrace(shutCtx)
		}()
	}

	state := newSinkState(os.Getenv("MOCK_SINK_SECRET"))
	controlToken := strings.TrimSpace(os.Getenv("MOCK_SINK_CONTROL_TOKEN"))
	if controlToken == "" {
		logger.Warn("MOCK_SINK_CONTROL_TOKEN is empty; /control endpoints are disabled")
	}
	handler := newHandler(state, controlToken, logger)

	addr := envOr("MOCK_SINK_ADDR", ":9090")
	srv := &http.Server{
		Addr:              addr,
		Handler:           otelhttp.NewHandler(handler, "mock-sink"),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("mock-sink listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("mock-sink server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func newHandler(state *sinkState, controlToken string, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxWebhookBytes)
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
			return
		}

		mode, delay, _, _ := state.snapshot()
		status := http.StatusOK
		switch mode {
		case modeFailing:
			status = http.StatusServiceUnavailable
		case modeRateLimited:
			status = http.StatusTooManyRequests
			w.Header().Set("Retry-After", "2")
		case modePermanent:
			status = http.StatusGone
		case modeSlow:
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
			status = http.StatusOK
		}

		sigHeader := r.Header.Get("X-Relay-Signature")
		ev := receivedEvent{
			ReceivedAt:      time.Now().UTC(),
			EventID:         r.Header.Get("X-Relay-Event-Id"),
			DeliveryID:      r.Header.Get("X-Relay-Delivery-Id"),
			EventType:       r.Header.Get("X-Relay-Event-Type"),
			Traceparent:     r.Header.Get("traceparent"),
			TraceID:         telemetry.TraceIDFromContext(r.Context()),
			SignatureHeader: sigHeader,
			ResponseStatus:  status,
			Body:            truncateString(string(rawBody), 2048),
		}

		state.mu.RLock()
		secret := state.secret
		state.mu.RUnlock()
		if secret != "" {
			err := crypto.VerifyWebhookSignature(secret, sigHeader, rawBody, time.Now(), crypto.DefaultMaxSkew)
			ok := err == nil
			ev.SignatureVerified = &ok
			if err != nil {
				ev.SignatureError = err.Error()
			}
		}

		state.record(ev)
		writeJSON(w, status, map[string]any{
			"received": true,
			"mode":     mode,
			"status":   status,
		})
	})

	control := func(h http.HandlerFunc) http.Handler {
		return requireControlToken(controlToken, h)
	}

	mux.Handle("GET /control/status", control(func(w http.ResponseWriter, _ *http.Request) {
		mode, delay, total, events := state.snapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"mode":          mode,
			"delay_ms":      delay.Milliseconds(),
			"total_counter": total,
			"events":        events,
		})
	}))

	mux.Handle("POST /control/mode", control(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Mode    string `json:"mode"`
			DelayMs int    `json:"delay_ms"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if !state.setMode(strings.TrimSpace(req.Mode), time.Duration(req.DelayMs)*time.Millisecond) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be 200, 503, 429, 410, or slow"})
			return
		}
		mode, delay, total, _ := state.snapshot()
		logger.Info("mock-sink mode updated", "mode", mode, "delay_ms", delay.Milliseconds())
		writeJSON(w, http.StatusOK, map[string]any{
			"mode":          mode,
			"delay_ms":      delay.Milliseconds(),
			"total_counter": total,
		})
	}))

	mux.Handle("POST /control/secret", control(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Secret string `json:"secret"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		state.mu.Lock()
		state.secret = strings.TrimSpace(req.Secret)
		state.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"status": "updated"})
	}))

	mux.Handle("POST /control/reset", control(func(w http.ResponseWriter, _ *http.Request) {
		state.mu.Lock()
		state.events = nil
		state.counter = 0
		state.mode = modeHealthy
		state.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	}))

	return mux
}

func requireControlToken(expected string, next http.Handler) http.Handler {
	expected = strings.TrimSpace(expected)
	expectedDigest := sha256.Sum256([]byte(expected))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if expected == "" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		token, ok := extractBearer(r.Header.Get("Authorization"))
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		providedDigest := sha256.Sum256([]byte(token))
		if subtle.ConstantTimeCompare(providedDigest[:], expectedDigest[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func extractBearer(header string) (string, bool) {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	return token, true
}

func envOr(k, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
