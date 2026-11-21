package dlq

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCursorRoundTripAndValidation(t *testing.T) {
	ts := time.Unix(1733500000, 123456789).UTC()
	id := uuid.New()

	cur := encodeCursor(ts, id)
	gotTS, gotID, err := decodeCursor(cur)
	if err != nil {
		t.Fatalf("decodeCursor failed: %v", err)
	}
	if !gotTS.Equal(ts) || gotID != id {
		t.Fatalf("round-trip mismatch: got (%v, %v), want (%v, %v)", gotTS, gotID, ts, id)
	}

	for _, bad := range []string{"!!!", "bm9waXBl", "bm90bnVtfDEyMw", "MTIzfG5vdC1hLXV1aWQ"} {
		if _, _, err := decodeCursor(bad); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("cursor %q: expected ErrInvalidCursor, got %v", bad, err)
		}
	}
}
