package httpx

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
)

// Instrument records duration per route pattern (bounded, unlike raw paths with ids) and gives
// every request a correlation slot for its logs.
func Instrument(next http.Handler, reg prometheus.Registerer) http.Handler {
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds",
		Help: "HTTP request duration by route pattern, method and status code.",
		// The default buckets jump from 2.5 s to 5 s, so a p99 against the 4 s target of
		// POST /v1/payments could not be told (stage 11's bank-slow run read "4.9 s").
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10},
	}, []string{"route", "method", "code"})
	reg.MustRegister(duration)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		span := trace.SpanFromContext(r.Context())
		r = r.WithContext(logging.WithCorrelation(r.Context()))
		next.ServeHTTP(rec, r)
		route := r.Pattern // set by ServeMux on this request once it matched
		if route == "" {
			route = "unmatched"
		} else {
			span.SetName(route)
		}
		duration.WithLabelValues(route, r.Method, strconv.Itoa(rec.status)).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }
