package stream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"eventanalytics/internal/model"
	"eventanalytics/internal/observe"

	"github.com/segmentio/kafka-go"
)

type testStore struct {
	next     int64
	saved    []model.Event
	writeErr error
}

func (s *testStore) Append(_ context.Context, _ int, _ int64, event model.Event) error {
	s.saved = append(s.saved, event)
	return nil
}

func (s *testStore) SaveProgress(_ context.Context, next int64) error {
	if s.writeErr != nil {
		return s.writeErr
	}
	s.next = max(next, s.next)
	return nil
}

type testDLQ struct {
	reason string
	err    error
}

func (d *testDLQ) Quarantine(_ context.Context, _ kafka.Message, reason string) error {
	d.reason = reason
	return d.err
}

type testReader struct {
	msg  kafka.Message
	seek int64
	read bool
}

func (r *testReader) SetOffset(offset int64) error {
	r.seek = offset
	return nil
}

func (r *testReader) FetchMessage(context.Context) (kafka.Message, error) {
	if r.read || r.seek != r.msg.Offset {
		return kafka.Message{}, io.EOF
	}
	r.read = true
	return r.msg, nil
}

func TestPipelineRecovery(t *testing.T) {
	ctx := t.Context()
	injected := errors.New("checkpoint unavailable")
	store := &testStore{next: 42, writeErr: injected}
	dead := &testDLQ{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	event := model.Event{
		ID: "c9e6b95d-b3e7-4346-8792-0a776e4cd6f2", Type: "purchase",
		OccurredAt: time.Now().UTC(), AmountMinor: 700,
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	message := kafka.Message{Topic: Topic, Partition: Partition, Offset: 42, Value: body}
	first := NewWorker(store, dead, observe.NewMetrics(), logger)
	if err := first.Process(ctx, message); !errors.Is(err, injected) {
		t.Fatalf("first processing error = %v, want %v", err, injected)
	}
	if len(store.saved) != 1 || store.next != 42 {
		t.Fatalf("after failure: %d raw writes, next offset %d", len(store.saved), store.next)
	}

	store.writeErr = nil
	reader := &testReader{msg: message}
	restarted := NewWorker(store, dead, observe.NewMetrics(), logger)
	before := int64(43)
	if err := restarted.Run(ctx, reader, store.next, &before); err != nil {
		t.Fatal(err)
	}
	if !reader.read || reader.seek != 42 || len(store.saved) != 2 ||
		store.saved[1].ID != event.ID || store.next != 43 {
		t.Fatalf("after restart: seek=%d, read=%t, writes=%d, next=%d",
			reader.seek, reader.read, len(store.saved), store.next)
	}
}

func TestFailedDLQPublicationDoesNotAdvanceCheckpoint(t *testing.T) {
	store := &testStore{next: 17}
	dead := &testDLQ{err: errors.New("DLQ unavailable")}
	worker := NewWorker(store, dead, observe.NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	msg := kafka.Message{Topic: Topic, Partition: Partition, Offset: 17, Value: []byte(`{"id":`)}

	if err := worker.Process(t.Context(), msg); !errors.Is(err, dead.err) {
		t.Fatalf("processing error = %v, want %v", err, dead.err)
	}
	if store.next != 17 || len(store.saved) != 0 {
		t.Fatalf("checkpoint=%d raw writes=%d after failed DLQ", store.next, len(store.saved))
	}

	dead.err = nil
	if err := worker.Process(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	if store.next != 18 || dead.reason != "invalid_json" || len(store.saved) != 0 {
		t.Fatalf("checkpoint=%d DLQ reason=%q raw writes=%d", store.next, dead.reason, len(store.saved))
	}
}
