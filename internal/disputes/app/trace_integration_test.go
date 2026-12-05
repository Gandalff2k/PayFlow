//go:build integration

package app_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gandalff2k/PayFlow/internal/disputes/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type observedLedger struct {
	*fakeLedger
	mu      sync.Mutex
	freezes []trace.SpanContext
}

func (l *observedLedger) Freeze(ctx context.Context, id, payment uuid.UUID, merchant string, amount money.Amount) error {
	l.mu.Lock()
	l.freezes = append(l.freezes, trace.SpanContextFromContext(ctx))
	l.mu.Unlock()
	return l.fakeLedger.Freeze(ctx, id, payment, merchant, amount)
}

// Calls made by a step are traced only if the step starts a trace: HTTP clients start none.
func TestEveryStepIsATraceOfItsOwn(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	e := newEnv(t)
	ledger := &observedLedger{fakeLedger: e.ledger}
	ledger.failures = 1
	fees, _ := app.ParseFees(app.DefaultFees)
	svc := app.NewService(e.pool, app.Config{
		Banks: []string{"bank_a"}, Fees: fees, PollInterval: 20 * time.Millisecond,
		StepLease: 5 * time.Second, StepBatch: 20, BaseBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
	}, e.payments, fakeBilling{}, ledger, e.bank, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	e.bank.open("cb_trace", e.payment(), 1000, "product_not_received", time.Now().Add(time.Hour))
	e.settle(svc)

	spans := exp.GetSpans()
	steps := map[trace.SpanID]tracetest.SpanStub{}
	traces := map[trace.TraceID]bool{}
	byName := map[string]int{}
	for _, s := range spans {
		if !s.Parent.IsValid() {
			steps[s.SpanContext.SpanID()] = s
			traces[s.SpanContext.TraceID()] = true
			byName[s.Name]++
		}
	}
	if byName["step collect"] != 1 || byName["step freeze"] != 2 || len(steps) != 3 || len(traces) != 3 {
		t.Fatalf("roots %v in %d traces; the feed poll and the claims must start none", byName, len(traces))
	}
	for _, s := range spans {
		if !traces[s.SpanContext.TraceID()] {
			t.Errorf("span %q outside the steps' traces", s.Name)
		}
	}
	if len(ledger.freezes) != 2 {
		t.Fatalf("%d freeze calls", len(ledger.freezes))
	}
	for i, want := range []codes.Code{codes.Error, codes.Unset} {
		step, ok := steps[ledger.freezes[i].SpanID()]
		if !ok || step.Name != "step freeze" || step.Status.Code != want {
			t.Errorf("freeze call %d ran under %q with status %v, want %v", i, step.Name, step.Status.Code, want)
		}
	}
}
