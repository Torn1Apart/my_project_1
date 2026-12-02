package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"eventanalytics/internal/api"
	"eventanalytics/internal/config"
	"eventanalytics/internal/observe"
	"eventanalytics/internal/storage"
	"eventanalytics/internal/stream"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	cfg := config.Load()
	streamClient, err := stream.NewKafka(cfg.Brokers)
	if err != nil {
		return err
	}
	defer streamClient.Close()
	store, err := storage.New(cfg.ClickHouseURL, cfg.ClickHouseDatabase, cfg.ClickHouseUser, cfg.ClickHousePassword)
	if err != nil {
		return err
	}

	shutdownTrace, err := observe.SetupTracing(ctx, "event-analytics-api")
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTrace(flush); err != nil {
			logger.Warn("flush traces", "error", err)
		}
	}()

	metrics := observe.NewMetrics()
	go updateOffsets(ctx, streamClient, store, metrics)
	handler := api.New(streamClient, store, metrics, logger)
	traced := otelhttp.NewHandler(handler, "event-analytics HTTP",
		otelhttp.WithFilter(func(r *http.Request) bool {
			switch r.URL.Path {
			case "/healthz", "/readyz", "/metrics":
				return false
			default:
				return true
			}
		}),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method }),
	)
	server := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           traced,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	logger.Info("API listening", "address", cfg.APIAddr)
	return observe.Serve(ctx, server)
}

func updateOffsets(ctx context.Context, kafka *stream.Kafka, store *storage.Store, metrics *observe.Metrics) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		sampleCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		next, storeErr := store.NextOffset(sampleCtx)
		end, kafkaErr := kafka.EndOffset(sampleCtx)
		cancel()
		if kafkaErr == nil && storeErr == nil {
			metrics.SetOffsets(stream.Topic, stream.Partition, end, next)
		} else {
			metrics.ClearOffsets(stream.Topic, stream.Partition)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
