package httpx

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

// Problem represents an RFC 9457 application/problem+json error body.
type Problem struct {
	Type    string `json:"type"`
	Title   string `json:"title"`
	Status  int    `json:"status"`
	Code    string `json:"code"`
	Detail  string `json:"detail,omitempty"`
	TraceID string `json:"trace_id,omitempty"`
}

// WriteProblem writes an RFC 9457 problem response with safe headers.
func WriteProblem(w http.ResponseWriter, r *http.Request, status int, code, title, detail string) {
	traceID := TraceIDFromRequest(r)
	slug := strings.ToLower(strings.ReplaceAll(code, "_", "-"))
	p := Problem{
		Type:    "https://relaygrid.dev/errors/" + slug,
		Title:   title,
		Status:  status,
		Code:    code,
		Detail:  detail,
		TraceID: traceID,
	}
	w.Header().Set("Content-Type", "application/problem+json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(p)
}

// WriteJSON writes a JSON response with no-store cache control.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// TraceIDFromRequest returns the active W3C trace ID if present, falling back to
// a syntactically valid inbound traceparent header for error correlation.
func TraceIDFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	sc := trace.SpanContextFromContext(r.Context())
	if sc.IsValid() {
		return sc.TraceID().String()
	}
	parts := strings.Split(strings.TrimSpace(r.Header.Get("traceparent")), "-")
	if len(parts) == 4 && len(parts[0]) == 2 && len(parts[1]) == 32 && len(parts[2]) == 16 && len(parts[3]) == 2 {
		if _, err := hex.DecodeString(parts[0] + parts[1] + parts[2] + parts[3]); err == nil {
			traceID := strings.ToLower(parts[1])
			if strings.Trim(traceID, "0") != "" {
				return traceID
			}
		}
	}
	return ""
}

// ErrBodyTooLarge is returned when a request exceeds maxBytes.
var ErrBodyTooLarge = errors.New("request body exceeds maximum allowed size")

// DecodeStrictJSON reads up to maxBytes and rejects unknown fields or trailing data.
func DecodeStrictJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return ErrBodyTooLarge
		}
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

// SecurityHeaders adds strict browser and API security headers.
func SecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; frame-ancestors 'none'; base-uri 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}
