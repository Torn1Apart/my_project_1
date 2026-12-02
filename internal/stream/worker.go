package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"eventanalytics/internal/model"
	"eventanalytics/internal/observe"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type CheckpointStore interface {
	Append(context.Context, int, int64, model.Event) error
	SaveProgress(context.Context, int64) error
}

type QuarantineWriter interface {
	Quarantine(context.Context, kafka.Message, string) error
}

type MessageReader interface {
	SetOffset(int64) error
	FetchMessage(context.Context) (kafka.Message, error)
}

type Worker struct {
	store   CheckpointStore
	dlq     QuarantineWriter
	metrics *observe.Metrics
	logger  *slog.Logger
}

func NewWorker(store CheckpointStore, dlq QuarantineWriter, metrics *observe.Metrics, logger *slog.Logger) *Worker {
	return &Worker{store: store, dlq: dlq, metrics: metrics, logger: logger}
}

func (w *Worker) Run(ctx context.Context, reader MessageReader, from int64, before *int64) error {
	if from < 0 || (before != nil && *before <= from) {
		return errors.New("invalid consumer offset range")
	}
	if err := reader.SetOffset(from); err != nil {
		return fmt.Errorf("seek Kafka offset %d: %w", from, err)
	}

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return fmt.Errorf("fetch Kafka message: %w", err)
		}
		if before != nil && msg.Offset >= *before {
			return nil
		}
		if err := w.processWithRetry(ctx, msg); err != nil {
			return err
		}
		if before != nil && msg.Offset == *before-1 {
			return nil
		}
	}
}

func (w *Worker) processWithRetry(ctx context.Context, msg kafka.Message) error {
	wait := 250 * time.Millisecond
	for {
		attempt, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := w.Process(attempt, msg)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.metrics.RecordError()
		w.logger.Warn("retrying Kafka message", "offset", msg.Offset, "error", err, "delay", wait)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			wait = min(wait*2, 5*time.Second)
		}
	}
}

func (w *Worker) Process(ctx context.Context, msg kafka.Message) error {
	if msg.Topic != Topic || msg.Partition != Partition || msg.Offset < 0 || msg.Offset == math.MaxInt64 {
		return fmt.Errorf("unexpected Kafka position %s:%d:%d", msg.Topic, msg.Partition, msg.Offset)
	}
	ctx, span := tracer.Start(messageContext(ctx, msg), "kafka.process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", msg.Topic),
			attribute.Int("messaging.kafka.partition", msg.Partition), attribute.Int64("messaging.kafka.offset", msg.Offset)))
	defer span.End()

	event, rejection := decodeEvent(msg.Value)
	var err error
	if rejection != "" {
		err = w.dlq.Quarantine(ctx, msg, rejection)
	} else {
		err = w.appendEvent(ctx, msg, event)
	}
	if err != nil {
		recordError(span, err)
		return err
	}
	if err := w.store.SaveProgress(ctx, msg.Offset+1); err != nil {
		recordError(span, err)
		return fmt.Errorf("save progress after offset %d: %w", msg.Offset, err)
	}
	if rejection != "" {
		w.metrics.RecordDLQ()
		w.logger.Warn("quarantined Kafka message", "offset", msg.Offset, "reason", rejection)
	} else {
		w.metrics.RecordProcessed()
	}
	return nil
}

func decodeEvent(body []byte) (model.Event, string) {
	var event model.Event
	if err := json.Unmarshal(body, &event); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			return model.Event{}, "invalid_json"
		}
		return model.Event{}, "invalid_event"
	}
	if err := event.Validate(); err != nil {
		return model.Event{}, "invalid_event"
	}
	return event, ""
}

func (w *Worker) appendEvent(ctx context.Context, msg kafka.Message, event model.Event) error {
	ctx, span := tracer.Start(ctx, "clickhouse.insert_event",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system", "clickhouse")))
	defer span.End()
	if err := w.store.Append(ctx, msg.Partition, msg.Offset, event); err != nil {
		recordError(span, err)
		return fmt.Errorf("store event at offset %d: %w", msg.Offset, err)
	}
	return nil
}
