package tracing_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func restoreGlobals(t *testing.T) {
	t.Helper()
	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
	})
}

func TestWithoutEndpointNothingIsExportedAndTheTraceStillTravels(t *testing.T) {
	restoreGlobals(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	before := noop.NewTracerProvider()
	otel.SetTracerProvider(before)

	shutdown, err := tracing.Setup(t.Context(), "payments")
	if err != nil {
		t.Fatal(err)
	}
	if err = shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if otel.GetTracerProvider() != before {
		t.Fatal("a provider was installed without an endpoint")
	}
	ctx := tracing.Extract(t.Context(), func(key string) string { return map[string]string{"traceparent": incoming}[key] })
	ctx, span := tracing.Tracer().Start(ctx, "handled")
	defer span.End()
	if span.IsRecording() {
		t.Fatal("recording without an endpoint")
	}
	if got := tracing.Inject(ctx, nil)["traceparent"]; got != incoming {
		t.Fatalf("traceparent %q, want the incoming one", got)
	}
}

func TestServiceName(t *testing.T) {
	for name, tc := range map[string]struct{ env, want string }{
		"the binary's own":       {"", "payments"},
		"OTEL_SERVICE_NAME wins": {"payments-api", "payments-api"},
	} {
		t.Run(name, func(t *testing.T) {
			restoreGlobals(t)
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
			t.Setenv("OTEL_SERVICE_NAME", tc.env)
			shutdown, err := tracing.Setup(t.Context(), "payments")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = shutdown(ctx)
			})
			// Never ended, so nothing is exported to the endpoint nobody listens on.
			_, span := tracing.Tracer().Start(t.Context(), "probe")
			recorded, ok := span.(sdktrace.ReadOnlySpan)
			if !ok {
				t.Fatalf("span %T is not recorded", span)
			}
			var got string
			for _, a := range recorded.Resource().Attributes() {
				if a.Key == "service.name" {
					got = a.Value.AsString()
				}
			}
			if got != tc.want {
				t.Fatalf("service.name %q, want %q", got, tc.want)
			}
		})
	}
}
