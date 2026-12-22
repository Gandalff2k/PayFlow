package risk_test

import (
	"context"
	"log/slog"
	"net"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/risk"
	"github.com/Gandalff2k/PayFlow/internal/platform/grpcx"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type approving struct {
	antifraudv1.UnimplementedAntifraudServiceServer
	handled chan trace.SpanContext
}

func (a approving) Check(ctx context.Context, _ *antifraudv1.CheckRequest) (*antifraudv1.CheckResponse, error) {
	a.handled <- trace.SpanContextFromContext(ctx)
	return &antifraudv1.CheckResponse{Decision: antifraudv1.Decision_DECISION_APPROVE}, nil
}

func TestCheckKeepsOneTraceAcrossGRPC(t *testing.T) {
	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(tracetest.NewInMemoryExporter())))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
	})

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stub := approving{handled: make(chan trace.SpanContext, 1)}
	server := grpcx.NewServer(slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	antifraudv1.RegisterAntifraudServiceServer(server, stub)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := risk.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx, payment := otel.Tracer("test").Start(t.Context(), "payment")
	defer payment.End()
	if _, err = client.Check(ctx, app.RiskRequest{PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(1, money.USD)}); err != nil {
		t.Fatal(err)
	}
	got := <-stub.handled
	if got.TraceID() != payment.SpanContext().TraceID() || got.SpanID() == payment.SpanContext().SpanID() {
		t.Fatalf("antifraud handled in trace %s span %s, want its own span in trace %s",
			got.TraceID(), got.SpanID(), payment.SpanContext().TraceID())
	}
}
