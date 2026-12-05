//go:build integration

package scheduler

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestFailedTaskIsAFailedSpan(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	pool := setup(t)
	scheduleN(t, pool, "good", 1)
	scheduleN(t, pool, "bad", 1)
	runWorkers(t, pool, 1, map[string]Handler{
		"good": recordRun,
		"bad":  func(context.Context, pgx.Tx, Task) error { return errors.New("boom") },
	})

	statuses := func() map[string]codes.Code {
		out := map[string]codes.Code{}
		for _, s := range exp.GetSpans() {
			if !s.Parent.IsValid() {
				out[s.Name] = s.Status.Code
			}
		}
		return out
	}
	waitFor(t, "both task spans", func() bool { return len(statuses()) == 2 })
	if got := statuses(); got["task good"] != codes.Unset || got["task bad"] != codes.Error {
		t.Fatalf("task spans: %v", got)
	}
}
