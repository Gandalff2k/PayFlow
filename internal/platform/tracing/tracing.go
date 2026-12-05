// Package tracing sets up OpenTelemetry for a service and carries W3C trace context through the
// places the contrib instrumentation does not reach: outbox rows and Kafka records.
package tracing

import (
	"context"
	"errors"
	"fmt"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "github.com/Gandalff2k/PayFlow"

func Tracer() trace.Tracer { return otel.Tracer(instrumentation) }

// StartRoot begins a trace of its own for a unit of background work.
func StartRoot(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...))
}

// Setup installs the W3C propagator and, when an OTLP endpoint is configured (the standard
// OTEL_EXPORTER_OTLP_* variables), a provider that exports to it; the sampler comes from
// OTEL_TRACES_SAMPLER (default: parent-based, always on). Without an endpoint nothing is recorded,
// but a trace that came in still goes out with the calls this service makes.
func Setup(ctx context.Context, service string) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	// The environment is applied last, so OTEL_SERVICE_NAME overrides the binary's own name.
	res, err := resource.New(ctx, resource.WithAttributes(attribute.String("service.name", service)), resource.WithFromEnv())
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, fmt.Errorf("trace resource: %w", err)
	}
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}

// Inject adds the context's trace to headers (traceparent), returning a copy; headers itself is
// not changed.
func Inject(ctx context.Context, headers map[string]string) map[string]string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return headers
	}
	out := make(map[string]string, len(headers)+len(carrier))
	for k, v := range headers {
		out[k] = v
	}
	for k, v := range carrier {
		out[k] = v
	}
	return out
}

// Extract returns ctx with the remote trace found through get (traceparent), if any.
func Extract(ctx context.Context, get func(key string) string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, getter(get))
}

// SpanContextFrom is the remote span context found through get; invalid when there is none.
func SpanContextFrom(get func(key string) string) trace.SpanContext {
	return trace.SpanContextFromContext(Extract(context.Background(), get))
}

type getter func(string) string

func (g getter) Get(key string) string { return g(key) }
func (getter) Keys() []string          { return []string{"traceparent", "tracestate"} }
func (getter) Set(string, string)      {}
