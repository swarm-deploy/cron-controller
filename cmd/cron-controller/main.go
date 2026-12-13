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

	"golang.org/x/sync/errgroup"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/collector"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/docker"
	"github.com/swarm-deploy/cron-controller/internal/engine"
	"github.com/swarm-deploy/cron-controller/internal/grpcserver"
	"github.com/swarm-deploy/cron-controller/internal/health"
	"github.com/swarm-deploy/cron-controller/internal/metrics"
	"github.com/swarm-deploy/cron-controller/internal/registry"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

func main() {
	path := flag.String("config", "config.yaml", "path to the YAML configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	status := run(ctx, *path)
	stop()
	os.Exit(status)
}

func run(ctx context.Context, path string) int {
	cfg, configErr := config.Load(path)
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.Log.Level}))
	if configErr != nil {
		logger.ErrorContext(ctx, "configuration could not be loaded or validated",
			"operation", "load_config", "error", artifacts.SafeError(configErr))
		return 1
	}
	if err := serve(ctx, cfg, logger); err != nil {
		var phase *phaseError
		switch {
		case errors.Is(err, context.Canceled):
			return 0
		case errors.Is(err, storage.ErrLockContention):
			logger.ErrorContext(ctx, "controller database lock is held by another instance",
				"operation", "process_lock", "error", artifacts.SafeError(err))
		case errors.Is(err, storage.ErrClusterMismatch):
			logger.ErrorContext(ctx, "controller database belongs to another Swarm cluster",
				"operation", "bind_cluster", "error", artifacts.SafeError(err))
		case errors.As(err, &phase):
			logger.ErrorContext(ctx, "controller stopped with an error",
				"operation", phase.phase, "phase", phase.phase, "error", artifacts.SafeError(phase.cause))
		default:
			logger.ErrorContext(ctx, "controller stopped with an error",
				"operation", "serve", "error", artifacts.SafeError(err))
		}
		return 1
	}
	return 0
}

type phaseError struct {
	phase string
	cause error
}

func (e *phaseError) Error() string { return fmt.Sprintf("%s: %v", e.phase, e.cause) }
func (e *phaseError) Unwrap() error { return e.cause }

func serve(ctx context.Context, cfg config.Config, logger *slog.Logger) (result error) {
	lock, err := storage.AcquireLock(cfg.Storage.Path)
	if err != nil {
		return &phaseError{phase: "process_lock", cause: err}
	}
	defer func() { result = errors.Join(result, lock.Close()) }()
	store, err := storage.Open(ctx, cfg.Storage.Path)
	if err != nil {
		return &phaseError{phase: "sqlite_startup", cause: err}
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	dockerClient, err := docker.NewClient(cfg.Docker.Host)
	if err != nil {
		return &phaseError{phase: "docker_client", cause: err}
	}
	defer func() { result = errors.Join(result, dockerClient.Close()) }()

	registries := registry.New(cfg.Registries)
	defer registries.Close()
	prometheus := metrics.New()
	controller := engine.New(store, dockerClient, engine.Options{
		Timezone: cfg.Scheduler.Timezone, RetentionDays: cfg.Storage.RetentionDays,
		DiscoveryInterval: cfg.Scheduler.DiscoveryInterval, PollInterval: cfg.Scheduler.PollInterval,
		Now: time.Now, Logger: logger, Metrics: prometheus,
	})
	worker := collector.New(store, dockerClient, registries, logger, time.Now)
	api := grpcserver.New(store, controller, worker)
	handler := health.Handler(controller.Ready, controller.LastReconcile, dockerClient.Ping,
		store.CheckWritable, prometheus.Handler())
	return serveComponents(ctx, cfg, controller, worker, api, handler)
}

func serveComponents(ctx context.Context, cfg config.Config, controller *engine.Engine,
	worker *collector.Collector, api *grpcserver.Server, handler http.Handler,
) error {
	group, ctx := errgroup.WithContext(ctx)
	started := make(chan struct{})
	group.Go(func() error { return serveHealth(ctx, cfg.HealthServer.Address, handler) })
	group.Go(func() error {
		if err := controller.Start(ctx); err != nil {
			return &phaseError{phase: "controller_startup", cause: err}
		}
		close(started)
		return controller.Serve(ctx)
	})
	group.Go(func() error {
		select {
		case <-ctx.Done():
			return nil
		case <-started:
			return worker.Serve(ctx)
		}
	})
	if cfg.GRPC.Listen != "" {
		group.Go(func() error {
			if err := api.Serve(ctx, cfg.GRPC); err != nil {
				return &phaseError{phase: "grpc_serve", cause: err}
			}
			return nil
		})
	}
	return group.Wait()
}
