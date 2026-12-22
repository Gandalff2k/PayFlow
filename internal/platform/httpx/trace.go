package httpx

import (
	"crypto/rand"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Trace starts a server span per request, continuing the caller's trace. Probes and /metrics are
// left out: they would bury the requests in traces nobody reads. Instrument renames the span to
// the route pattern once the mux has matched it.
func Trace(next http.Handler) http.Handler {
	redacted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if path, hidden := hideCardToken(r.URL); hidden {
			trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("url.path", path))
		}
		next.ServeHTTP(w, r)
	})
	return otelhttp.NewHandler(redacted, "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			switch r.URL.Path {
			case "/healthz", "/readyz", "/metrics":
				return false
			}
			return true
		}),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			path, _ := hideCardToken(r.URL)
			return r.Method + " " + path
		}),
	)
}

// NewClient is an http.Client whose calls, made inside a trace, are client spans that carry it to
// the callee. A call outside any trace is traced on neither side: the feed polls and the sweeps
// would otherwise be most of the traces and hide the requests. timeout 0 leaves the deadline to
// each call's context.
func NewClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: otelhttp.NewTransport(innerTransport{http.DefaultTransport},
			otelhttp.WithFilter(func(r *http.Request) bool { return trace.SpanContextFromContext(r.Context()).IsValid() }),
			otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
				path, _ := hideCardToken(r.URL)
				return r.Method + " " + r.URL.Host + path
			})),
	}
}

// innerTransport sees every call, inside otelhttp's span where there is one.
type innerTransport struct{ next http.RoundTripper }

func (t innerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	span := trace.SpanFromContext(r.Context())
	if !span.SpanContext().IsValid() {
		return t.next.RoundTrip(unsampled(r))
	}
	// Overrides the full URL otelhttp has just put on the span.
	if path, hidden := hideCardToken(r.URL); hidden {
		span.SetAttributes(attribute.String("url.full", r.URL.Scheme+"://"+r.URL.Host+path))
	}
	return t.next.RoundTrip(r)
}

// unsampled tells the callee not to record the call: without a traceparent it would start a trace
// of its own.
func unsampled(r *http.Request) *http.Request {
	var ids struct {
		trace trace.TraceID
		span  trace.SpanID
	}
	_, _ = rand.Read(ids.trace[:]) // never fails
	_, _ = rand.Read(ids.span[:])
	ctx := trace.ContextWithSpanContext(r.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: ids.trace, SpanID: ids.span}))
	r = r.Clone(r.Context())
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(r.Header))
	return r
}

const cardsPath = "/v1/cards/"

// hideCardToken is the path as a span may show it: vault takes the card token in the path.
// Whatever sits there is hidden, since a caller's mistake may have put a card number in it.
func hideCardToken(u *url.URL) (path string, hidden bool) {
	// Escaped, so a slash inside the segment does not split it.
	before, after, found := strings.Cut(u.EscapedPath(), cardsPath)
	if !found || after == "" {
		return u.Path, false
	}
	path = before + cardsPath + "{token}"
	if _, rest, more := strings.Cut(after, "/"); more {
		path += "/" + rest
	}
	return path, true
}
