package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mohamed2ze/RelayGrid/internal/httpx"
)

const (
	DefaultRateLimitRPS   = 2000
	DefaultRateLimitBurst = 4000

	defaultRouteTimeout  = 10 * time.Second
	ingestRouteTimeout   = 15 * time.Second
	replayRouteTimeout   = 15 * time.Second
	chaosRouteTimeout    = 10 * time.Second
	rateBucketIdleExpiry = 10 * time.Minute
)

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status != 0 {
		return
	}
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(p []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(p)
	s.bytes += n
	return n, err
}

func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *statusRecorder) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}

func accessLogMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if logger == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w}
			next.ServeHTTP(rec, r)

			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", status,
				"duration_ms", time.Since(start).Milliseconds(),
				"bytes", rec.bytes,
				"error_class", statusClass(status),
			}
			if traceID := httpx.TraceIDFromRequest(r); traceID != "" {
				attrs = append(attrs, "trace_id", traceID)
			}
			switch {
			case status >= 500:
				logger.Error("http request", attrs...)
			case status >= 400:
				logger.Warn("http request", attrs...)
			default:
				logger.Info("http request", attrs...)
			}
		})
	}
}

func statusClass(status int) string {
	switch {
	case status >= 500:
		return "server_error"
	case status >= 400:
		return "client_error"
	default:
		return "success"
	}
}

func recoverMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				attrs := []any{"panic", rec, "stack", string(debug.Stack())}
				if traceID := httpx.TraceIDFromRequest(r); traceID != "" {
					attrs = append(attrs, "trace_id", traceID)
				}
				if logger != nil {
					logger.Error("panic recovered", attrs...)
				}
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "Internal server error", "")
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func routeTimeoutMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			timeout, ok := routeTimeoutFor(r.URL.Path)
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			serveWithTimeout(w, r, timeout, next)
		})
	}
}

func routeTimeoutFor(path string) (time.Duration, bool) {
	if path != "/v1" && !strings.HasPrefix(path, "/v1/") {
		return 0, false
	}
	if path == "/v1/stream/deliveries" {
		// Long-lived SSE connections manage their own lifetime and heartbeats.
		return 0, false
	}
	switch {
	case path == "/v1/events":
		return ingestRouteTimeout, true
	case path == "/v1/dlq/replay":
		return replayRouteTimeout, true
	case strings.HasPrefix(path, "/v1/chaos/"):
		return chaosRouteTimeout, true
	default:
		return defaultRouteTimeout, true
	}
}

type bufferedResponse struct {
	header      http.Header
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

func newBufferedResponse() *bufferedResponse {
	return &bufferedResponse{header: make(http.Header)}
}

func (b *bufferedResponse) Header() http.Header { return b.header }

func (b *bufferedResponse) WriteHeader(code int) {
	if b.wroteHeader {
		return
	}
	b.status = code
	b.wroteHeader = true
}

func (b *bufferedResponse) Write(p []byte) (int, error) {
	if !b.wroteHeader {
		b.WriteHeader(http.StatusOK)
	}
	return b.body.Write(p)
}

type handlerResult struct {
	panicValue any
	panicked   bool
}

func serveWithTimeout(w http.ResponseWriter, r *http.Request, timeout time.Duration, next http.Handler) {
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	buf := newBufferedResponse()
	done := make(chan handlerResult, 1)
	req := r.WithContext(ctx)
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				done <- handlerResult{panicValue: rec, panicked: true}
			}
		}()
		next.ServeHTTP(buf, req)
		done <- handlerResult{}
	}()

	select {
	case res := <-done:
		if res.panicked {
			panic(res.panicValue)
		}
		copyBufferedResponse(w, buf)
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			httpx.WriteProblem(w, r, http.StatusGatewayTimeout, "REQUEST_TIMEOUT", "Request timed out", "")
		}
	}
}

func copyBufferedResponse(w http.ResponseWriter, buf *bufferedResponse) {
	for k, values := range buf.header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	status := buf.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if buf.body.Len() > 0 {
		_, _ = w.Write(buf.body.Bytes())
	}
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

type rateLimiter struct {
	mu          sync.Mutex
	rps         float64
	burst       float64
	buckets     map[[32]byte]*tokenBucket
	lastCleanup time.Time
}

func newRateLimiter(rps, burst int) *rateLimiter {
	if rps <= 0 {
		rps = DefaultRateLimitRPS
	}
	if burst <= 0 {
		burst = DefaultRateLimitBurst
	}
	if burst < 1 {
		burst = 1
	}
	return &rateLimiter{
		rps:         float64(rps),
		burst:       float64(burst),
		buckets:     make(map[[32]byte]*tokenBucket),
		lastCleanup: time.Now(),
	}
}

func (rl *rateLimiter) allow(key [32]byte, now time.Time) (bool, time.Duration) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	if now.Sub(rl.lastCleanup) > time.Minute {
		rl.cleanupLocked(now)
	}

	bucket, ok := rl.buckets[key]
	if !ok {
		bucket = &tokenBucket{tokens: rl.burst, last: now}
		rl.buckets[key] = bucket
	}
	elapsed := now.Sub(bucket.last).Seconds()
	if elapsed > 0 {
		bucket.tokens = math.Min(rl.burst, bucket.tokens+elapsed*rl.rps)
		bucket.last = now
	}
	if bucket.tokens >= 1 {
		bucket.tokens--
		return true, 0
	}
	missing := 1 - bucket.tokens
	retryAfter := time.Duration(math.Ceil(missing / rl.rps * float64(time.Second)))
	if retryAfter < time.Second {
		retryAfter = time.Second
	}
	return false, retryAfter
}

func (rl *rateLimiter) cleanupLocked(now time.Time) {
	rl.lastCleanup = now
	for key, bucket := range rl.buckets {
		if now.Sub(bucket.last) > rateBucketIdleExpiry && bucket.tokens >= rl.burst {
			delete(rl.buckets, key)
		}
	}
}

func rateLimitMiddleware(rl *rateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1" && !strings.HasPrefix(r.URL.Path, "/v1/") {
				next.ServeHTTP(w, r)
				return
			}
			key := rateLimitKey(r)
			allowed, retryAfter := rl.allow(key, time.Now())
			if !allowed {
				seconds := int(math.Ceil(retryAfter.Seconds()))
				if seconds < 1 {
					seconds = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(seconds))
				httpx.WriteProblem(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "Rate limit exceeded", "")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func rateLimitKey(r *http.Request) [32]byte {
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		return sha256.Sum256([]byte("auth:" + auth))
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || host == "" {
		host = r.RemoteAddr
	}
	return sha256.Sum256([]byte("ip:" + host))
}

// credentialKey derives a stable non-secret identifier for SSE per-credential caps.
func credentialKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:16])
}
