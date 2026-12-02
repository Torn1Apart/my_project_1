package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"eventanalytics/internal/config"
	"eventanalytics/internal/observe"
	"eventanalytics/internal/storage"
	"eventanalytics/internal/stream"
)

func main() {
	from := flag.Int64("replay-from", -1, "first Kafka offset to replay, inclusive")
	before := flag.Int64("replay-before", -1, "last Kafka offset boundary to replay, exclusive")
	timeout := flag.Duration("replay-timeout", time.Minute, "maximum duration of replay")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger, *from, *before, *timeout); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, replayFrom, replayBefore int64, replayTimeout time.Duration) error {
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

	shutdownTrace, err := observe.SetupTracing(ctx, "event-analytics-consumer")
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

	start, err := store.NextOffset(ctx)
	if err != nil {
		return fmt.Errorf("read durable Kafka checkpoint: %w", err)
	}
	metrics := observe.NewMetrics()
	worker := stream.NewWorker(store, streamClient, metrics, logger)
	reader := streamClient.NewReader()
	defer reader.Close()

	if replayFrom != -1 || replayBefore != -1 {
		if replayFrom < 0 || replayBefore <= replayFrom || replayBefore > start || replayTimeout <= 0 {
			return fmt.Errorf("replay requires 0 <= replay-from < replay-before <= durable next offset (%d) and a positive timeout", start)
		}
		replayCtx, cancel := context.WithTimeout(ctx, replayTimeout)
		defer cancel()
		if err := worker.Run(replayCtx, reader, replayFrom, &replayBefore); err != nil {
			return err
		}
		logger.Info("Kafka replay complete", "from", replayFrom, "before", replayBefore)
		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{\"status\":\"ok\"}\n")
	})
	server := &http.Server{Addr: cfg.ConsumerMetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	serverDone := make(chan error, 1)
	workerDone := make(chan error, 1)
	go func() { serverDone <- observe.Serve(ctx, server) }()
	go func() { workerDone <- worker.Run(ctx, reader, start, nil) }()
	logger.Info("reading Kafka partition", "topic", stream.Topic, "partition", stream.Partition, "next_offset", start)

	select {
	case err := <-workerDone:
		cancel()
		return errors.Join(err, <-serverDone)
	case err := <-serverDone:
		cancel()
		workerErr := <-workerDone
		if errors.Is(workerErr, context.Canceled) {
			workerErr = nil
		}
		return errors.Join(err, workerErr)
	}
}
