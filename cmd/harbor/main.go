package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"harbor-im/internal/im"
)

func main() {
	mode := flag.String("mode", "api", "api, business, worker, migrate, init-storage, init-kafka or cleanup")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *mode, im.LoadConfig()); err != nil {
		slog.Error("process failed", "error", err)
		os.Exit(1)
	}
}

// run releases process resources before main reports an error and exits.
func run(ctx context.Context, mode string, config im.Config) error {
	switch mode {
	case "api":
		gateway, err := im.OpenGateway(config)
		if err != nil {
			return fmt.Errorf("open gateway: %w", err)
		}
		defer gateway.Close()
		return serveAPI(ctx, gateway)
	case "migrate":
		return im.MigrateDatabase(ctx, config.DSN)
	case "init-storage":
		return im.InitStorage(ctx, config)
	case "init-kafka":
		return im.InitKafka(ctx, config)
	case "business":
		service, err := im.OpenBusiness(config)
		if err != nil {
			return fmt.Errorf("open business service: %w", err)
		}
		defer service.Close()
		return service.ServeBusiness(ctx)
	case "worker":
		service, err := im.OpenWorker(config)
		if err != nil {
			return fmt.Errorf("open worker: %w", err)
		}
		defer service.Close()
		return serveWorker(ctx, service)
	case "cleanup":
		service, err := im.OpenCleanup(config)
		if err != nil {
			return fmt.Errorf("open cleanup: %w", err)
		}
		defer service.Close()
		return service.Cleanup(ctx)
	default:
		return fmt.Errorf("unknown mode %q", mode)
	}
}

func serveWorker(parent context.Context, service *im.Service) error {
	if service.Config.PushProvider != "local" {
		return errors.New("unsupported PUSH_PROVIDER; implement PushProvider before using an external service")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	addr := os.Getenv("WORKER_METRICS_ADDR")
	if addr == "" {
		addr = ":9090"
	}
	metrics := &http.Server{
		Addr:              addr,
		Handler:           service.WorkerHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	defer metrics.Close()
	metricError := make(chan error, 1)
	go func() {
		err := metrics.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricError <- err
			cancel()
		}
	}()
	workerErr := service.RunWorker(ctx, im.LocalProvider{DB: service.DB})
	// Cleanup has its own deadline because the worker context is already cancelled.
	stop, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	shutdownErr := metrics.Shutdown(stop)
	var metricsErr error
	select {
	case metricsErr = <-metricError:
	default:
	}
	return errors.Join(workerErr, metricsErr, shutdownErr)
}

func serveAPI(parent context.Context, gateway *im.Gateway) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	handler, hub := gateway.Handler(ctx)
	server := &http.Server{
		Addr:              gateway.Config.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       65 * time.Second,
		WriteTimeout:      65 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	defer server.Close()
	shutdownResult := make(chan error, 1)
	go func() {
		<-ctx.Done()
		hub.Shutdown()
		stop, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		shutdownResult <- server.Shutdown(stop)
	}()
	gateway.Log.Info("api listening", "address", gateway.Config.Listen)
	serveErr := server.ListenAndServe()
	cancel()
	shutdownErr := <-shutdownResult
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr)
}
