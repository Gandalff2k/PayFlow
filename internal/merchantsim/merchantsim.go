// Package merchantsim is a fake merchant backend: it receives webhooks, verifies their signature
// and can be told to fail, so retries can be shown and tested.
package merchantsim

import (
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/webhooksig"
)

const signatureTolerance = 5 * time.Minute

type Received struct {
	Endpoint       string          `json:"endpoint"`
	EventID        string          `json:"event_id"`
	Type           string          `json:"type"`
	SignatureValid bool            `json:"signature_valid"`
	SignatureError string          `json:"signature_error,omitempty"`
	AnsweredStatus int             `json:"answered_status"`
	At             time.Time       `json:"at"`
	Body           json.RawMessage `json:"body"`
}

type Server struct {
	mu       sync.Mutex
	secrets  map[string]string
	failNext int
	received []Received
}

func New() *Server { return &Server{secrets: map[string]string{}} }

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /webhooks/{endpoint}", s.receive)
	mux.HandleFunc("PUT /v1/endpoints/{endpoint}/secret", s.setSecret)
	mux.HandleFunc("POST /v1/test/failures", s.setFailures)
	mux.HandleFunc("GET /v1/received", s.list)
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) {
	endpoint := r.PathValue("endpoint")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	var event struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(body, &event)

	s.mu.Lock()
	defer s.mu.Unlock()
	rec := Received{
		Endpoint: endpoint, EventID: r.Header.Get(webhooksig.EventIDHeader), Type: event.Type,
		At: time.Now().UTC(), Body: body, AnsweredStatus: http.StatusOK,
	}
	if secret, ok := s.secrets[endpoint]; !ok {
		rec.SignatureError = "no secret registered for this endpoint"
	} else if err := webhooksig.Verify(secret, r.Header.Get(webhooksig.Header), body, time.Now(), signatureTolerance); err != nil {
		rec.SignatureError = err.Error()
	} else {
		rec.SignatureValid = true
	}
	switch {
	case s.failNext > 0:
		s.failNext--
		rec.AnsweredStatus = http.StatusInternalServerError
	case !rec.SignatureValid:
		rec.AnsweredStatus = http.StatusUnauthorized
	}
	s.received = append(s.received, rec)
	w.WriteHeader(rec.AnsweredStatus)
}

func (s *Server) setSecret(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Secret string `json:"secret"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Secret == "" {
		http.Error(w, "secret is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.secrets[r.PathValue("endpoint")] = body.Secret
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) setFailures(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Next int `json:"next"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Next < 0 {
		http.Error(w, "next must be a non-negative number", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.failNext = body.Next
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	endpoint := r.URL.Query().Get("endpoint")
	s.mu.Lock()
	out := []Received{}
	for _, rec := range s.received {
		if endpoint == "" || rec.Endpoint == endpoint {
			out = append(out, rec)
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"received": out})
}
