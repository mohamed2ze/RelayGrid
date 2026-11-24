package main

import (
	"testing"
	"time"
)

func TestSinkState_ModesAndBoundedHistory(t *testing.T) {
	s := newSinkState("whsec_demo")
	if !s.setMode(modeFailing, 0) {
		t.Fatal("expected 503 mode accepted")
	}
	if s.setMode("999", 0) {
		t.Fatal("expected invalid mode rejected")
	}
	if !s.setMode(modeSlow, 2*time.Second) {
		t.Fatal("expected slow mode accepted")
	}

	for i := 0; i < maxStoredEvents+10; i++ {
		s.record(receivedEvent{EventID: "evt"})
	}
	mode, delay, total, evs := s.snapshot()
	if mode != modeSlow || delay != 2*time.Second {
		t.Fatalf("unexpected mode/delay: %s / %v", mode, delay)
	}
	if total != maxStoredEvents+10 || len(evs) != maxStoredEvents {
		t.Fatalf("expected total=%d len=%d, got %d / %d", maxStoredEvents+10, maxStoredEvents, total, len(evs))
	}
	if truncateString("abcdef", 3) != "abc" || truncateString("ab", 5) != "ab" {
		t.Fatal("unexpected truncateString output")
	}
}
