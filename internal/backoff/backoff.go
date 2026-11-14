package backoff

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// Compute returns an exponential backoff duration with full jitter:
// random value in [minFloor, min(maxDelay, baseDelay * 2^(attempt-1))].
// attempt is 1-based.
func Compute(attempt int, baseDelay, maxDelay time.Duration, randFloat func() float64) time.Duration {
	if baseDelay <= 0 {
		baseDelay = time.Second
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	if attempt < 1 {
		attempt = 1
	}
	if randFloat == nil {
		randFloat = rand.Float64
	}
	exp := math.Pow(2, float64(attempt-1))
	capped := float64(baseDelay) * exp
	if capped > float64(maxDelay) || math.IsInf(capped, 0) || math.IsNaN(capped) {
		capped = float64(maxDelay)
	}
	r := randFloat()
	if r < 0 {
		r = 0
	}
	if r > 1 {
		r = 1
	}
	delay := time.Duration(r * capped)
	minFloor := 50 * time.Millisecond
	if baseDelay < minFloor {
		minFloor = baseDelay
	}
	if delay < minFloor {
		return minFloor
	}
	return delay
}

// ParseRetryAfter parses an HTTP Retry-After header (seconds or HTTP-date)
// and clamps it to [0, maxDelay]. Returns (0, false) if absent or invalid.
func ParseRetryAfter(header string, now time.Time, maxDelay time.Duration) (time.Duration, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(trimmed); err == nil {
		if secs <= 0 {
			return 0, false
		}
		d := time.Duration(secs) * time.Second
		if maxDelay > 0 && d > maxDelay {
			d = maxDelay
		}
		return d, true
	}
	if ts, err := time.Parse(time.RFC1123, trimmed); err == nil {
		d := ts.Sub(now)
		if d <= 0 {
			return 0, false
		}
		if maxDelay > 0 && d > maxDelay {
			d = maxDelay
		}
		return d, true
	}
	return 0, false
}

// IsRetryableStatus returns true for HTTP status codes eligible for retry.
func IsRetryableStatus(status int) bool {
	return status == 408 || status == 429 || (status >= 500 && status <= 599)
}

// IsSuccessStatus returns true for HTTP 2xx responses.
func IsSuccessStatus(status int) bool {
	return status >= 200 && status <= 299
}
