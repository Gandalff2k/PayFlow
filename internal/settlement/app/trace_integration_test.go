//go:build integration

package app_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gandalff2k/PayFlow/internal/settlement/app"
	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
)

type observedLedger struct {
	*fakeLedger
	settle trace.SpanContext
}

func (l *observedLedger) Settle(ctx context.Context, fileID, bank string, totals []file.Total) error {
	l.settle = trace.SpanContextFromContext(ctx)
	return l.fakeLedger.Settle(ctx, fileID, bank, totals)
}

// Calls made by a step are traced only if the step starts a trace: HTTP clients start none.
func TestEveryStepIsATraceOfItsOwn(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	e := newEnv(t, 1)
	ledger := &observedLedger{fakeLedger: e.ledger}
	e.svcs = []*app.Service{app.NewService(e.pool, app.Config{
		Banks: []string{"bank_a"}, Period: time.Hour, FileDelay: time.Minute, GracePeriods: 2, PayoutInterval: time.Hour,
		PollInterval: 10 * time.Millisecond, StepLease: 30 * time.Second, FetchLease: time.Minute, StepBatch: 20,
		BaseBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, CallTimeout: 5 * time.Second, FileTimeout: time.Minute,
	}, e.bank, ledger, slog.New(slog.DiscardHandler), prometheus.NewRegistry())}
	pay := uuid.NewString()
	e.ledger.book("bank_a", "payment_captured", pay, 1000)
	e.bank.files[key("bank_a", 40)] = []line{capture(pay, 1000)}
	e.bank.flaky[key("bank_a", 40)] = 1
	e.process("bank_a", 40)

	steps := map[trace.SpanID]tracetest.SpanStub{}
	traces := map[trace.TraceID]bool{}
	statuses := map[string][]codes.Code{}
	for _, s := range exp.GetSpans() {
		if s.Parent.IsValid() {
			continue
		}
		steps[s.SpanContext.SpanID()] = s
		traces[s.SpanContext.TraceID()] = true
		statuses[s.Name] = append(statuses[s.Name], s.Status.Code)
	}
	if got := statuses["step fetch"]; len(got) != 2 || got[0] != codes.Error || got[1] != codes.Unset {
		t.Fatalf("fetch steps %v, want a failed one and a retry; all roots %v", got, statuses)
	}
	if len(statuses["step book"]) != 1 || len(statuses["step release"]) != 1 || len(traces) != len(steps) {
		t.Fatalf("roots %v in %d traces", statuses, len(traces))
	}
	if steps[ledger.settle.SpanID()].Name != "step book" {
		t.Fatalf("the ledger's settle ran under %q", steps[ledger.settle.SpanID()].Name)
	}
}
