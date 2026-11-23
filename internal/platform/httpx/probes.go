package httpx

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

const checkTimeout = 2 * time.Second

type Check struct {
	Name string
	Fn   func(ctx context.Context) error
}

// Not ready until SetReady(true), and again from the moment shutdown starts, so the load balancer
// stops sending traffic before the server drains.
type Probes struct {
	ready  atomic.Bool
	checks []Check
}

func NewProbes(checks ...Check) *Probes {
	return &Probes{checks: checks}
}

func (p *Probes) SetReady(ready bool) {
	p.ready.Store(ready)
}

// Liveness never checks dependencies: a database outage must not make Kubernetes restart the pod.
func (p *Probes) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (p *Probes) Readyz(w http.ResponseWriter, r *http.Request) {
	if !p.ready.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
	defer cancel()

	failed := map[string]string{}
	for _, c := range p.checks {
		if err := c.Fn(ctx); err != nil {
			failed[c.Name] = err.Error()
		}
	}
	if len(failed) > 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "failed": failed})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The client may already be gone; there is nothing useful to do with this error.
	_ = json.NewEncoder(w).Encode(body)
}
