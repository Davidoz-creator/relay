// Command relay runs the HTTP API and, by default, the delivery worker in one process.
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
	"strconv"
	"syscall"
	"time"

	"github.com/Davidoz-creator/relay/internal/relay"
)

const version = "0.1.0"

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.ParseBool(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func main() {
	addr := flag.String("addr", envOr("RELAY_ADDR", ":8080"), "HTTP listen address")
	dbPath := flag.String("db", envOr("RELAY_DB", "relay.db"), "SQLite database path")
	apiKey := flag.String("api-key", envOr("RELAY_API_KEY", "dev-key"), "Bearer token for /v1 endpoints")
	runWorker := flag.Bool("worker", envBool("RELAY_WORKER", true), "run the delivery worker in this process")
	interval := flag.Duration("interval", envDuration("RELAY_INTERVAL", 500*time.Millisecond), "worker poll interval")
	maxAttempts := flag.Int("max-attempts", envInt("RELAY_MAX_ATTEMPTS", 5), "attempts before a delivery moves to the DLQ")
	backoffBase := flag.Duration("backoff-base", envDuration("RELAY_BACKOFF_BASE", 2*time.Second), "first retry delay")
	backoffMax := flag.Duration("backoff-max", envDuration("RELAY_BACKOFF_MAX", 5*time.Minute), "maximum retry delay")
	lease := flag.Duration("lease", envDuration("RELAY_LEASE", 30*time.Second), "how long a claimed delivery stays leased")
	batchSize := flag.Int("batch-size", envInt("RELAY_BATCH_SIZE", 25), "maximum deliveries claimed per pass")
	requestTimeout := flag.Duration("request-timeout", envDuration("RELAY_REQUEST_TIMEOUT", 10*time.Second), "webhook HTTP timeout")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("relay", version)
		return
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if *apiKey == "" {
		logger.Error("api key must not be empty")
		os.Exit(2)
	}
	if *maxAttempts < 1 || *interval <= 0 || *backoffBase <= 0 || *backoffMax < *backoffBase ||
		*lease <= 0 || *batchSize < 1 || *batchSize > 500 || *requestTimeout <= 0 {
		logger.Error("invalid worker configuration",
			"max_attempts", *maxAttempts, "interval", *interval, "backoff_base", *backoffBase,
			"backoff_max", *backoffMax, "lease", *lease, "batch_size", *batchSize,
			"request_timeout", *requestTimeout)
		os.Exit(2)
	}
	if *apiKey == "dev-key" {
		logger.Warn("using the default development API key; set RELAY_API_KEY or -api-key in any shared environment")
	}

	store, err := relay.Open(*dbPath)
	if err != nil {
		logger.Error("open database failed", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *runWorker {
		worker := relay.NewWorker(store, relay.WorkerConfig{
			MaxAttempts:    *maxAttempts,
			BackoffBase:    *backoffBase,
			BackoffMax:     *backoffMax,
			Lease:          *lease,
			Interval:       *interval,
			BatchSize:      *batchSize,
			RequestTimeout: *requestTimeout,
			Logger:         logger,
		})
		go worker.Run(ctx)
	}

	api := relay.NewAPI(store, *apiKey, version, logger)
	server := &http.Server{
		Addr:              *addr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("relay listening", "addr", *addr, "db", *dbPath, "worker", *runWorker, "version", version)
		errCh <- server.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server stopped unexpectedly", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("shutdown requested")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", "error", err)
			os.Exit(1)
		}
		logger.Info("shutdown complete")
	}
}
