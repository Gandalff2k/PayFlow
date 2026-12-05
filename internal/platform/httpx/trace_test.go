package httpx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func recordSpans(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	prev, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
	return exp
}

func inTrace(t *testing.T) context.Context {
	t.Helper()
	ctx, span := otel.Tracer("test").Start(t.Context(), "caller")
	t.Cleanup(func() { span.End() })
	return ctx
}

func call(ctx context.Context, t *testing.T, client *http.Client, method, url string) {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
}

// A call through NewClient into a Trace-wrapped service: one trace, the server span a child of
// the client span, named by the route; probes leave no span.
func TestTraceJoinsClientAndServer(t *testing.T) {
	exp := recordSpans(t)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/payments/{id}/refunds", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusCreated) })
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	srv := httptest.NewServer(Trace(Instrument(mux, prometheus.NewRegistry())))
	defer srv.Close()

	ctx, client := inTrace(t), NewClient(0)
	call(ctx, t, client, http.MethodPost, srv.URL+"/v1/payments/p1/refunds")
	call(ctx, t, client, http.MethodGet, srv.URL+"/healthz")
	srv.Close()

	spans := exp.GetSpans()
	server, ok := named(spans, "POST /v1/payments/{id}/refunds")
	if !ok {
		t.Fatalf("no server span named by the route; spans: %v", names(spans))
	}
	var refundClient tracetest.SpanStub
	for _, s := range spans {
		if s.SpanContext.SpanID() == server.Parent.SpanID() {
			refundClient = s
		}
	}
	if !refundClient.SpanContext.IsValid() || refundClient.SpanContext.TraceID() != server.SpanContext.TraceID() {
		t.Fatalf("server span is not a child of the client span; spans: %v", names(spans))
	}
	for _, s := range spans {
		if s.Name == "GET /healthz" || s.Name == "http" {
			t.Fatalf("probe traced on the server: %v", names(spans))
		}
	}
}

// A poll is traced on neither side, while a request from a caller that knows nothing of tracing
// still is.
func TestCallOutsideATraceStartsNone(t *testing.T) {
	exp := recordSpans(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /banks/{bank}/v1/disputes/notices", func(http.ResponseWriter, *http.Request) {})
	srv := httptest.NewServer(Trace(Instrument(mux, prometheus.NewRegistry())))
	defer srv.Close()
	notices := srv.URL + "/banks/bank_a/v1/disputes/notices"

	polling := NewClient(0)
	call(t.Context(), t, polling, http.MethodGet, notices)
	call(t.Context(), t, polling, http.MethodGet, notices)
	call(t.Context(), t, &http.Client{}, http.MethodGet, notices)
	srv.Close()

	if spans := exp.GetSpans(); len(spans) != 1 || spans[0].Parent.IsValid() {
		t.Fatalf("want only the outside caller's request traced, got %v", names(spans))
	}
}

// Whatever a caller puts where vault expects a card token stays out of both sides' spans.
func TestCardTokenStaysOutOfTraces(t *testing.T) {
	exp := recordSpans(t)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/cards/{token}/detokenize", func(http.ResponseWriter, *http.Request) {})
	srv := httptest.NewServer(Trace(Instrument(mux, prometheus.NewRegistry())))
	defer srv.Close()

	ctx, client := inTrace(t), NewClient(0)
	secrets := []string{"card_sekretsekret", "4242424242424242", "head/sekrettail"}
	for _, secret := range secrets {
		call(ctx, t, client, http.MethodPost, srv.URL+"/v1/cards/"+url.PathEscape(secret)+"/detokenize")
		// No route matches the method: the span keeps the name it started with.
		call(ctx, t, client, http.MethodGet, srv.URL+"/v1/cards/"+url.PathEscape(secret)+"/detokenize")
	}
	srv.Close()
	// Nothing listens any more: the client span ends with an error.
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/cards/card_sekretsekret/detokenize", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, doErr := client.Do(r); doErr == nil {
		_ = resp.Body.Close()
		t.Fatal("want a refused connection")
	}

	spans := exp.GetSpans()
	if want := 2*2*len(secrets) + 1; len(spans) != want {
		t.Fatalf("%d spans, want %d: %v", len(spans), want, names(spans))
	}
	for _, s := range spans {
		text := []string{s.Name, s.Status.Description}
		for _, a := range s.Attributes {
			text = append(text, a.Value.String())
		}
		for _, e := range s.Events {
			for _, a := range e.Attributes {
				text = append(text, a.Value.String())
			}
		}
		for _, v := range text {
			if strings.Contains(v, "sekret") || strings.Contains(v, "4242424242424242") {
				t.Errorf("span %q carries the token: %q", s.Name, v)
			}
		}
		var paths int
		for _, a := range s.Attributes {
			if k := string(a.Key); k == "url.path" || k == "url.full" {
				paths++
				if !strings.HasSuffix(a.Value.String(), "/v1/cards/{token}/detokenize") {
					t.Errorf("span %q: %s = %q", s.Name, k, a.Value.String())
				}
			}
		}
		if paths != 1 {
			t.Errorf("span %q has %d URL attributes", s.Name, paths)
		}
	}
}

func named(spans tracetest.SpanStubs, name string) (tracetest.SpanStub, bool) {
	for _, s := range spans {
		if s.Name == name {
			return s, true
		}
	}
	return tracetest.SpanStub{}, false
}

func names(spans tracetest.SpanStubs) []string {
	out := make([]string, 0, len(spans))
	for _, s := range spans {
		out = append(out, s.Name)
	}
	return out
}
