package eventspec

import (
	"errors"
	"regexp"
	"strings"
)

const (
	MaxPayloadBytes     = 256 * 1024
	MaxIdempotencyKey   = 128
	MaxEventTypesPerEP  = 50
	MaxEndpointsPerTen  = 100
)

var (
	eventTypeRe   = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*$`)
	idempotencyRe = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,128}$`)
)

// ValidateEventType validates a concrete event type safe for NATS JetStream subjects.
func ValidateEventType(eventType string) error {
	if len(eventType) == 0 || len(eventType) > 128 {
		return errors.New("event_type must be 1..128 characters")
	}
	if !eventTypeRe.MatchString(eventType) {
		return errors.New("event_type must contain lowercase alphanumeric dot-separated segments (e.g. order.paid)")
	}
	return nil
}

// ValidateEventPattern validates exact event types, "*", or trailing wildcard "<prefix>.*".
func ValidateEventPattern(pattern string) error {
	if pattern == "*" {
		return nil
	}
	if strings.HasSuffix(pattern, ".*") {
		prefix := strings.TrimSuffix(pattern, ".*")
		return ValidateEventType(prefix)
	}
	return ValidateEventType(pattern)
}

// ValidateIdempotencyKey validates producer idempotency keys (1..128 safe printable chars).
func ValidateIdempotencyKey(key string) error {
	if len(key) < 1 || len(key) > MaxIdempotencyKey {
		return errors.New("Idempotency-Key must be 1..128 characters")
	}
	if !idempotencyRe.MatchString(key) {
		return errors.New("Idempotency-Key may only contain letters, digits, '.', '_', ':', '/', and '-'")
	}
	return nil
}

// MatchesPattern returns true when eventType matches an exact or trailing-wildcard pattern.
func MatchesPattern(pattern, eventType string) bool {
	if pattern == "*" {
		return true
	}
	if strings.HasSuffix(pattern, ".*") {
		prefix := strings.TrimSuffix(pattern, "*") // keeps trailing dot
		return strings.HasPrefix(eventType, prefix) && len(eventType) > len(prefix)
	}
	return pattern == eventType
}

// MatchesAny returns true when eventType matches at least one configured pattern.
func MatchesAny(patterns []string, eventType string) bool {
	for _, p := range patterns {
		if MatchesPattern(p, eventType) {
			return true
		}
	}
	return false
}
