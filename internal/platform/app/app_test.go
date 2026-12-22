package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type started struct {
	baseURL string
	logs    *syncBuffer
	cancel  context.CancelFunc
	result  chan error
}

func start(t *testing.T, opts Options) *started {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	opts.Name = "test"
	opts.Listener = ln
	opts.LogOutput = logs

	ctx, cancel := context.WithCancel(context.Background())
	s := &started{baseURL: "http://" + ln.Addr().String(), logs: logs, cancel: cancel, result: make(chan error, 1)}
	go func() { s.result <- Run(ctx, opts) }()
	t.Cleanup(cancel)
	return s
}

func (s *started) get(t *testing.T, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func (s *started) waitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if code, _ := s.get(t, "/readyz"); code == http.StatusOK {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("service never became ready; logs:\n%s", s.logs.String())
}

func (s *started) waitResult(t *testing.T) error {
	t.Helper()
	select {
	case err := <-s.result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("Run did not return; logs:\n%s", s.logs.String())
		return nil
	}
}

func TestRunServesProbesAndShutsDownCleanly(t *testing.T) {
	workerStopped := make(chan struct{})
	s := start(t, Options{Workers: []Worker{{
		Name: "idle",
		Run: func(ctx context.Context) error {
			<-ctx.Done()
			close(workerStopped)
			return ctx.Err()
		},
	}}})
	s.waitReady(t)

	if code, _ := s.get(t, "/healthz"); code != http.StatusOK {
		t.Fatalf("healthz status %d", code)
	}
	if code, body := s.get(t, "/metrics"); code != http.StatusOK || !strings.Contains(body, "go_goroutines") {
		t.Fatalf("metrics status %d, body has go_goroutines: %v", code, strings.Contains(body, "go_goroutines"))
	}

	s.cancel()
	if err := s.waitResult(t); err != nil {
		t.Fatalf("want clean shutdown, got %v", err)
	}
	select {
	case <-workerStopped:
	default:
		t.Fatal("worker was not stopped")
	}
	if !strings.Contains(s.logs.String(), `"msg":"stopped"`) {
		t.Fatalf("missing stopped log line:\n%s", s.logs.String())
	}
}

func TestRunStopsWhenAWorkerFails(t *testing.T) {
	boom := errors.New("boom")
	s := start(t, Options{Workers: []Worker{{
		Name: "broken",
		Run:  func(context.Context) error { return boom },
	}}})

	err := s.waitResult(t)
	if !errors.Is(err, boom) {
		t.Fatalf("want error wrapping boom, got %v", err)
	}
}

func TestRunReportsWorkerThatIgnoresCancellation(t *testing.T) {
	t.Setenv("SHUTDOWN_TIMEOUT", "200ms")
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	s := start(t, Options{Workers: []Worker{{
		Name: "stubborn",
		Run: func(context.Context) error {
			<-release
			return nil
		},
	}}})
	s.waitReady(t)

	s.cancel()
	err := s.waitResult(t)
	if err == nil || !strings.Contains(err.Error(), "did not stop") {
		t.Fatalf("want shutdown timeout error, got %v", err)
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	t.Setenv("SHUTDOWN_TIMEOUT", "never")
	if err := Run(t.Context(), Options{Name: "test", LogOutput: io.Discard}); err == nil {
		t.Fatal("want config error")
	}
}
