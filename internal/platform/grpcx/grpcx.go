// Package grpcx runs a gRPC server inside the app lifecycle, with RED metrics and panic recovery.
package grpcx

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

func NewServer(log *slog.Logger, reg prometheus.Registerer) *grpc.Server {
	handled := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "grpc_server_handled_total", Help: "gRPC calls by method and status code.",
	}, []string{"method", "code"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "grpc_server_handling_seconds", Help: "gRPC call duration by method and status code.",
		Buckets: []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1, .25, 1},
	}, []string{"method", "code"})
	reg.MustRegister(handled, duration)

	interceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			if p := recover(); p != nil {
				log.ErrorContext(ctx, "grpc handler panicked", slog.String("method", info.FullMethod), slog.Any("panic", p))
				err = status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err).String()
			handled.WithLabelValues(info.FullMethod, code).Inc()
			duration.WithLabelValues(info.FullMethod, code).Observe(time.Since(start).Seconds())
		}()
		return handler(ctx, req)
	}
	// Clients balance over the addresses DNS gave them when they connected, and resolve again only
	// when a connection ends. Ending each one after a while lets a pod added by a scale-out get
	// its share within a minute; the grace lets calls in flight finish.
	return grpc.NewServer(grpc.UnaryInterceptor(interceptor), grpc.StatsHandler(otelgrpc.NewServerHandler()), grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionAge: 30 * time.Second, MaxConnectionAgeGrace: 5 * time.Second,
	}))
}

// Serve listens on addr until ctx ends, then stops gracefully: in-flight calls finish, new ones are
// refused.
func Serve(ctx context.Context, srv *grpc.Server, addr string) error {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("grpc listen %s: %w", addr, err)
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
		srv.GracefulStop()
		if err := <-errc; err != nil {
			return fmt.Errorf("grpc serve: %w", err)
		}
		return nil
	case err := <-errc:
		return fmt.Errorf("grpc serve: %w", err)
	}
}
