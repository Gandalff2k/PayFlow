// Package app runs a service: config, logging, HTTP probes and metrics, background workers and
// graceful shutdown. Every cmd/<service>/main.go calls Run and nothing else.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

const defaultShutdownTimeout = 25 * time.Second

type Worker struct {
	Name string
	Run  func(ctx context.Context) error
}

type Env struct {
	Log      *slog.Logger
	Registry prometheus.Registerer
}

// Components are what a service builds in Init. Close runs after the workers have stopped.
type Components struct {
	Checks  []httpx.Check
	Workers []Worker
	Routes  func(mux *http.ServeMux)
	Close   func()
}

// Options describe one service.
type Options struct {
	Name    string
	Checks  []httpx.Check
	Workers []Worker
	// Routes registers the service's own handlers and metrics.
	Routes func(mux *http.ServeMux, reg prometheus.Registerer)
	// Init connects the service's dependencies once logging and metrics exist (startup order:
	// config, logger, dependencies, workers, HTTP).
	Init func(ctx context.Context, env Env) (Components, error)

	// Listener and LogOutput replace the defaults (HTTP_ADDR, stdout), mainly for tests.
	Listener  net.Listener
	LogOutput io.Writer
}

type settings struct {
	httpAddr        string
	logLevel        string
	shutdownTimeout time.Duration
}

func loadSettings() (settings, error) {
	timeout, err := config.Duration("SHUTDOWN_TIMEOUT", defaultShutdownTimeout)
	if err != nil {
		return settings{}, err
	}
	return settings{
		httpAddr:        config.String("HTTP_ADDR", ":8080"),
		logLevel:        config.String("LOG_LEVEL", "info"),
		shutdownTimeout: timeout,
	}, nil
}

// Run starts the service and blocks until ctx is cancelled, SIGINT/SIGTERM arrives, or a
// component fails. Shutdown order: readiness off, HTTP drained, workers cancelled and awaited.
// It returns nil after a clean shutdown triggered from outside.
func Run(ctx context.Context, opts Options) error {
	cfg, err := loadSettings()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	out := opts.LogOutput
	if out == nil {
		out = os.Stdout
	}
	log, err := logging.New(opts.Name, cfg.logLevel, out)
	if err != nil {
		return fmt.Errorf("logging: %w", err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := tracing.Setup(ctx, opts.Name)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	// Last, so spans of the drain are exported too.
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if flushErr := shutdownTracing(flushCtx); flushErr != nil {
			log.Warn("tracing flush failed", slog.Any("error", flushErr))
		}
	}()

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	checks, workers := opts.Checks, opts.Workers
	var built Components
	if opts.Init != nil {
		built, err = opts.Init(ctx, Env{Log: log, Registry: reg})
		if err != nil {
			log.Error("init failed", slog.Any("error", err))
			return fmt.Errorf("init: %w", err)
		}
		if built.Close != nil {
			defer built.Close()
		}
		checks = append(checks, built.Checks...)
		workers = append(workers, built.Workers...)
	}

	probes := httpx.NewProbes(checks...)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", probes.Healthz)
	mux.HandleFunc("GET /readyz", probes.Readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	if opts.Routes != nil {
		opts.Routes(mux, reg)
	}
	if built.Routes != nil {
		built.Routes(mux)
	}

	ln := opts.Listener
	if ln == nil {
		var lc net.ListenConfig
		ln, err = lc.Listen(ctx, "tcp", cfg.httpAddr)
		if err != nil {
			return fmt.Errorf("listen %s: %w", cfg.httpAddr, err)
		}
	}
	srv := httpx.NewServer(httpx.Trace(httpx.Instrument(mux, reg)))

	// Failures from the server or a worker; buffered so no sender blocks after shutdown starts.
	failures := make(chan error, len(workers)+1)

	var serving sync.WaitGroup
	serving.Go(func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			failures <- fmt.Errorf("http server: %w", err)
		}
	})

	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	var working sync.WaitGroup
	for _, w := range workers {
		working.Go(func() {
			if err := w.Run(workCtx); err != nil && !errors.Is(err, context.Canceled) {
				failures <- fmt.Errorf("worker %s: %w", w.Name, err)
			}
		})
	}

	probes.SetReady(true)
	log.Info("started", slog.String("addr", ln.Addr().String()), slog.Int("workers", len(workers)))

	var cause error
	select {
	case <-ctx.Done():
		log.Info("shutdown requested")
	case cause = <-failures:
		log.Error("component failed, shutting down", slog.Any("error", cause))
	}

	probes.SetReady(false)
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.shutdownTimeout)
	defer cancel()

	errs := []error{cause}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	serving.Wait()
	cancelWork()

	done := make(chan struct{})
	go func() {
		working.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-shutdownCtx.Done():
		errs = append(errs, fmt.Errorf("workers did not stop within %s", cfg.shutdownTimeout))
	}

	// Collect failures reported during shutdown. The channel is not closed: a worker that ignored
	// cancellation may still be running and would panic on a send to a closed channel.
	for drained := false; !drained; {
		select {
		case err := <-failures:
			errs = append(errs, err)
		default:
			drained = true
		}
	}

	if err := errors.Join(errs...); err != nil {
		log.Error("stopped with errors", slog.Any("error", err))
		return err
	}
	log.Info("stopped")
	return nil
}

// Migrate is the `<service> migrate` one-shot: applies the service's migrations from DATABASE_URL
// and exits.
func Migrate(ctx context.Context, name string, fsys fs.FS) error {
	log, err := logging.New(name, config.String("LOG_LEVEL", "info"), os.Stdout)
	if err != nil {
		return fmt.Errorf("logging: %w", err)
	}
	url, err := config.Required("DATABASE_URL")
	if err == nil {
		err = db.Migrate(ctx, url, fsys, log)
	}
	if err != nil {
		log.Error("migrate failed", slog.Any("error", err))
		return err
	}
	log.Info("migrations up to date")
	return nil
}

// Main dispatches `<service> migrate` or runs the service; it is the whole of cmd/<service>.
func Main(opts Options, migrations fs.FS) {
	ctx := context.Background()
	var err error
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		err = Migrate(ctx, opts.Name, migrations)
	} else {
		err = Run(ctx, opts)
	}
	if err != nil {
		os.Exit(1) // already logged
	}
}
