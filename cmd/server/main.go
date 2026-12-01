// Command server runs the balance service: an HTTP API that accepts card
// processor events and a background worker that applies them in order.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"saldo-tarjetas/internal/api"
	"saldo-tarjetas/internal/config"
	"saldo-tarjetas/internal/obs"
	"saldo-tarjetas/internal/store/postgres"
	"saldo-tarjetas/internal/worker"
)

const (
	startupTimeout  = 15 * time.Second
	shutdownTimeout = 10 * time.Second
)

// seedBalances are the initial accounts, created only if they do not exist.
var seedBalances = map[string]int64{"A1": 200_000, "A2": 50_000}

func main() {
	if err := run(); err != nil {
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("startup failed",
			obs.Step(obs.StepServer), obs.Err(err))
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	openCtx, cancelOpen := context.WithTimeout(ctx, startupTimeout)
	st, err := postgres.Open(openCtx, cfg.DatabaseURL, seedBalances)
	cancelOpen()
	if err != nil {
		// Driver errors may quote the connection string: scrub it.
		return errors.New("open store: " + strings.ReplaceAll(err.Error(), cfg.DatabaseURL, "[redacted]"))
	}
	defer st.Close()

	// The worker has its own context so it keeps running while HTTP drains.
	workerCtx, stopWorker := context.WithCancel(context.Background())
	defer stopWorker()
	wk := worker.New(st, logger, worker.Options{MaxAmount: cfg.MaxAmount})
	go wk.Run(workerCtx)

	srv := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           api.NewHandler(st, wk.Notify, logger, cfg.MaxAmount),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	logger.Info("listening", obs.Step(obs.StepServer), slog.Any("config", cfg))

	select {
	case err = <-serveErr: // could not listen, or the server died
	case <-ctx.Done():
		logger.Info("shutting down", obs.Step(obs.StepServer))
		err = shutdownHTTP(srv)
	}

	// Stop the worker after HTTP: it finishes the event in flight, the rest
	// stay RECEIVED and are resumed on the next start.
	stopWorker()
	<-wk.Done()
	logger.Info("stopped", obs.Step(obs.StepServer))

	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	return nil
}

// shutdownHTTP stops accepting connections and waits for in-flight requests.
func shutdownHTTP(srv *http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
