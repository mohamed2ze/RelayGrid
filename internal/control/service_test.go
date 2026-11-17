package control

import (
	"testing"
)

func TestValidationHelpers(t *testing.T) {
	patterns, err := validateEventPatterns([]string{" order.paid ", "order.*", "order.paid"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(patterns) != 2 {
		t.Fatalf("expected deduplicated 2 patterns, got %v", patterns)
	}
	if _, err := validateEventPatterns(nil); err == nil {
		t.Fatal("expected empty event_types error")
	}
	if _, err := validateEventPatterns([]string{"INVALID"}); err == nil {
		t.Fatal("expected invalid pattern error")
	}

	if err := validateLimits(50, 10, 5); err != nil {
		t.Fatalf("expected valid limits, got %v", err)
	}
	for _, bad := range [][3]int{{0, 10, 5}, {1001, 10, 5}, {50, 0, 5}, {50, 51, 5}, {50, 10, 0}, {50, 10, 11}} {
		if err := validateLimits(bad[0], bad[1], bad[2]); err == nil {
			t.Errorf("expected limits %v rejected", bad)
		}
	}
	if defaultInt(0, 50) != 50 || defaultInt(12, 50) != 12 {
		t.Fatal("unexpected defaultInt result")
	}
}
