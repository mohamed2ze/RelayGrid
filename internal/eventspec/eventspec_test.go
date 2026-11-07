package eventspec

import "testing"

func TestValidateEventTypeAndPattern(t *testing.T) {
	validTypes := []string{"order.paid", "a", "user.created_v2", "billing.invoice-sent.ok"}
	for _, et := range validTypes {
		if err := ValidateEventType(et); err != nil {
			t.Errorf("expected valid event type %q, got %v", et, err)
		}
	}
	invalidTypes := []string{"", "Order.Paid", "order..paid", "order.", ".order", "order.*", "order *", "order.>"}
	for _, et := range invalidTypes {
		if err := ValidateEventType(et); err == nil {
			t.Errorf("expected invalid event type %q", et)
		}
	}

	if err := ValidateEventPattern("*"); err != nil {
		t.Errorf("expected * valid, got %v", err)
	}
	if err := ValidateEventPattern("order.*"); err != nil {
		t.Errorf("expected order.* valid, got %v", err)
	}
	if err := ValidateEventPattern("order.paid"); err != nil {
		t.Errorf("expected order.paid valid, got %v", err)
	}
	if err := ValidateEventPattern("order*"); err == nil {
		t.Error("expected order* invalid")
	}
}

func TestMatchesPattern(t *testing.T) {
	cases := []struct {
		pattern string
		event   string
		want    bool
	}{
		{"*", "order.paid", true},
		{"order.paid", "order.paid", true},
		{"order.paid", "order.failed", false},
		{"order.*", "order.paid", true},
		{"order.*", "order.item.added", true},
		{"order.*", "orders.paid", false},
		{"order.*", "order", false},
		{"order.*", "order.", false},
	}
	for _, tc := range cases {
		if got := MatchesPattern(tc.pattern, tc.event); got != tc.want {
			t.Errorf("MatchesPattern(%q, %q) = %v, want %v", tc.pattern, tc.event, got, tc.want)
		}
	}
	if !MatchesAny([]string{"user.*", "order.paid"}, "order.paid") {
		t.Error("expected MatchesAny true")
	}
	if MatchesAny([]string{"user.*"}, "order.paid") {
		t.Error("expected MatchesAny false")
	}
}

func TestValidateIdempotencyKey(t *testing.T) {
	if err := ValidateIdempotencyKey("ord-901:v1/abc_123.ok"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := ValidateIdempotencyKey(""); err == nil {
		t.Fatal("expected empty key rejected")
	}
	if err := ValidateIdempotencyKey("has space"); err == nil {
		t.Fatal("expected space rejected")
	}
}
