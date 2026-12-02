package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"eventanalytics/internal/model"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	Topic     = "store.events.v1"
	Partition = 0
	DLQTopic  = "store.events.dlq.v1"
)

var tracer = otel.Tracer("eventanalytics/stream")

type Kafka struct {
	brokers []string
	events  *kafka.Writer
	dlq     *kafka.Writer
}

func NewKafka(brokers []string) (*Kafka, error) {
	if len(brokers) == 0 {
		return nil, errors.New("KAFKA_BROKERS must contain a broker address")
	}
	return &Kafka{
		brokers: brokers,
		events:  newWriter(brokers, Topic),
		dlq:     newWriter(brokers, DLQTopic),
	}, nil
}

func newWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 10 * time.Millisecond,
		ReadTimeout:  4 * time.Second,
		WriteTimeout: 4 * time.Second,
		MaxAttempts:  3,
	}
}

func (k *Kafka) Close() error { return errors.Join(k.events.Close(), k.dlq.Close()) }

func (k *Kafka) Publish(ctx context.Context, event model.Event) error {
	ctx, span := tracer.Start(ctx, "kafka.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", Topic)))
	defer span.End()

	body, err := json.Marshal(event)
	if err != nil {
		recordError(span, err)
		return err
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	msg := kafka.Message{Key: []byte(event.ID), Value: body}
	for key, value := range carrier {
		msg.Headers = append(msg.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	if err := k.events.WriteMessages(ctx, msg); err != nil {
		recordError(span, err)
		return fmt.Errorf("publish event: %w", err)
	}
	return nil
}

type rejectedEvent struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Reason    string `json:"reason"`
	Payload   []byte `json:"payload_base64"`
}

func (k *Kafka) Quarantine(ctx context.Context, msg kafka.Message, reason string) error {
	body, err := json.Marshal(rejectedEvent{
		Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset, Reason: reason, Payload: msg.Value,
	})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s:%d:%d", msg.Topic, msg.Partition, msg.Offset)
	if err := k.dlq.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: body}); err != nil {
		return fmt.Errorf("publish DLQ record %s: %w", key, err)
	}
	return nil
}

func (k *Kafka) NewReader() *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:               k.brokers,
		Topic:                 Topic,
		Partition:             Partition,
		MinBytes:              1,
		MaxBytes:              2 << 20,
		MaxWait:               250 * time.Millisecond,
		ReadLagInterval:       -1,
		OffsetOutOfRangeError: true,
	})
}

func (k *Kafka) Ping(ctx context.Context) error {
	_, err := k.EndOffset(ctx)
	return err
}

func (k *Kafka) EndOffset(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var lastErr error
	dialer := &kafka.Dialer{Timeout: time.Second}
	for _, broker := range k.brokers {
		conn, err := dialer.DialLeader(ctx, "tcp", broker, Topic, Partition)
		if err != nil {
			lastErr = err
			continue
		}
		deadline, _ := ctx.Deadline()
		err = conn.SetDeadline(deadline)
		var offset int64
		if err == nil {
			offset, err = conn.ReadLastOffset()
		}
		_ = conn.Close()
		if err == nil {
			return offset, nil
		}
		lastErr = err
	}
	return 0, fmt.Errorf("read latest Kafka offset: %w", lastErr)
}

func messageContext(ctx context.Context, msg kafka.Message) context.Context {
	carrier := propagation.MapCarrier{}
	for _, header := range msg.Headers {
		key := strings.ToLower(header.Key)
		if key == "traceparent" || key == "tracestate" {
			carrier[key] = string(header.Value)
		}
	}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}

func recordError(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}
