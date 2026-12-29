package dispatch

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mohamed2ze/RelayGrid/internal/circuit"
	"github.com/mohamed2ze/RelayGrid/internal/stream"
	"github.com/mohamed2ze/RelayGrid/internal/telemetry"
)

func TestWorker_RetryFromPersistError(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := NewWorker(nil, nil, nil, nil, nil, Options{Logger: logger})

	cases := []struct {
		name      string
		err       error
		wantRetry bool
		wantDelay time.Duration
	}{
		{"nil", nil, false, 0},
		{"already settled", errAlreadySettled, false, 0},
		{"epoch superseded", errEpochSuperseded, false, 0},
		{"claim lost", errClaimLost, true, 250 * time.Millisecond},
		{"generic persistence failure", errors.New("db down"), true, time.Second},
	}
	for _, tc := range cases {
		retry, delay := w.retryFromPersistError(tc.err)
		if retry != tc.wantRetry || delay != tc.wantDelay {
			t.Errorf("%s: got (%v, %v), want (%v, %v)", tc.name, retry, delay, tc.wantRetry, tc.wantDelay)
		}
	}
}

func TestWorker_EmitMetricsStreamAndAdmissionRelease(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()
	coord := circuit.NewCoordinator(nil, circuit.Config{ExpectedWorkers: 2})
	metrics := telemetry.NewMetrics()

	w := NewWorker(nil, nil, nil, coord, nil, Options{
		Logger:          logger,
		Metrics:         metrics,
		StreamPublisher: stream.NewPublisher(nil),
	})
	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: uuid.NewString(),
		Outcome:    OutcomeSucceeded,
		LatencyMs:  25,
	})
	// Zero-latency transitions skip the duration observation branch.
	w.emitMetricsAndStream(ctx, stream.DeliveryUpdate{
		DeliveryID: uuid.NewString(),
		Outcome:    OutcomeCircuitOpen,
		LatencyMs:  0,
	})

	// Nil metrics and nil stream publisher must both be handled without panicking.
	plain := NewWorker(nil, nil, nil, nil, nil, Options{})
	plain.emitMetricsAndStream(ctx, stream.DeliveryUpdate{Outcome: OutcomeSucceeded})

	// releaseAdmissionDetached uses a detached bounded context and releases the local admission.
	ep := uuid.New()
	admission := coord.AllowCircuit(ctx, ep)
	if !admission.Allowed {
		t.Fatalf("expected local admission allowed, got %+v", admission)
	}
	w.releaseAdmissionDetached(ep, admission)
	if got := coord.GetStatus(ctx, ep); got.State != circuit.StateClosed {
		t.Fatalf("expected circuit CLOSED after release, got %+v", got)
	}

	if nullableInt4(nil).Valid {
		t.Fatal("expected nil int to produce NULL pgtype")
	}
	v := 503
	got := nullableInt4(&v)
	if !got.Valid || got.Int32 != 503 {
		t.Fatalf("unexpected nullableInt4: %+v", got)
	}
}
