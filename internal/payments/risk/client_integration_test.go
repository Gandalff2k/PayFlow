//go:build integration

package risk_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/risk"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type approveAll struct {
	antifraudv1.UnimplementedAntifraudServiceServer
}

func (approveAll) Check(context.Context, *antifraudv1.CheckRequest) (*antifraudv1.CheckResponse, error) {
	return &antifraudv1.CheckResponse{Decision: antifraudv1.Decision_DECISION_APPROVE}, nil
}

func serve(t *testing.T, addr string) *grpc.Server {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	antifraudv1.RegisterAntifraudServiceServer(srv, approveAll{})
	go func() { _ = srv.Serve(ln) }()
	return srv
}

// After an outage the client must find antifraud again within about a second; with gRPC's default
// reconnect backoff it kept failing for many seconds and payments kept applying the fail policy.
func TestClientRecoversQuicklyAfterAnOutage(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	srv := serve(t, addr)
	c, err := risk.Dial("dns:///" + addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	check := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := c.Check(ctx, app.RiskRequest{PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(100, money.USD), CardToken: "tok"})
		return err
	}
	if err := check(); err != nil {
		t.Fatalf("before the outage: %v", err)
	}

	srv.Stop()
	// Payments keeps calling during the outage, which is what grows the reconnect backoff.
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		_ = check()
	}
	srv = serve(t, addr)
	defer srv.Stop()

	back := time.Now()
	for check() != nil {
		if time.Since(back) > 2500*time.Millisecond {
			t.Fatalf("checks still failing %s after antifraud came back", time.Since(back).Round(100*time.Millisecond))
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("recovered %s after antifraud came back", time.Since(back).Round(10*time.Millisecond))
}
