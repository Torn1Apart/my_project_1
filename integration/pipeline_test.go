//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"eventanalytics/internal/model"
	"eventanalytics/internal/observe"
	"eventanalytics/internal/storage"
	"eventanalytics/internal/stream"

	"github.com/segmentio/kafka-go"
)

func TestPipeline(t *testing.T) {
	p := openPipeline(t)
	from := time.Now().UTC().Truncate(time.Millisecond)
	to := from.Add(time.Millisecond)
	first := p.endOffset(t)
	p.waitForProgress(t, first)

	events := []model.Event{
		newEvent(t, from, "view", 0),
		newEvent(t, from, "view", 0),
		newEvent(t, from, "add_to_cart", 0),
		newEvent(t, from, "add_to_cart", 0),
		newEvent(t, from, "purchase", 2000),
		newEvent(t, from, "purchase", 3000),
	}
	for _, event := range events {
		p.publish(t, event)
	}
	duplicate := events[4]
	duplicate.AmountMinor = 9000
	p.publish(t, duplicate)

	initial := p.endOffset(t)
	if want := first + int64(len(events)) + 1; initial != want {
		t.Fatalf("initial Kafka end offset = %d, want %d; run without other producers", initial, want)
	}
	p.waitForProgress(t, initial)
	query := model.ReportQuery{From: from, To: to, BeforeOffset: initial}
	initialReport := p.recompute(t, query)
	requireTotals(t, "before late event", initialReport, 6, 2, 5000)
	stored, err := p.store.ReadSnapshot(p.ctx, query)
	if err != nil {
		t.Fatalf("read persisted snapshot directly: %v", err)
	}
	requireTotals(t, "persisted snapshot", stored, 6, 2, 5000)
	if !stored.CalculatedAt.Equal(initialReport.CalculatedAt) ||
		!p.readSnapshot(t, query).CalculatedAt.Equal(stored.CalculatedAt) {
		t.Fatal("report GET did not return the original persisted calculation")
	}

	p.publish(t, newEvent(t, from, "purchase", 700))
	cutoff := p.endOffset(t)
	if cutoff != initial+1 {
		t.Fatalf("Kafka end offset after late purchase = %d, want %d; run without other producers", cutoff, initial+1)
	}
	p.waitForProgress(t, cutoff)
	requireTotals(t, "recompute original boundary", p.recompute(t, query), 6, 2, 5000)
	query.BeforeOffset = cutoff
	requireTotals(t, "after late event", p.recompute(t, query), 7, 3, 5700)

	reader := &recordingReader{Reader: p.kafka.NewReader()}
	t.Cleanup(func() { _ = reader.Close() })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	worker := stream.NewWorker(p.store, p.kafka, observe.NewMetrics(), logger)
	replayCtx, cancel := context.WithTimeout(p.ctx, 20*time.Second)
	defer cancel()
	if err := worker.Run(replayCtx, reader, first, &cutoff); err != nil {
		t.Fatalf("replay Kafka offsets [%d, %d): %v", first, cutoff, err)
	}
	var wantOffsets []int64
	for offset := first; offset < cutoff; offset++ {
		wantOffsets = append(wantOffsets, offset)
	}
	if !slices.Equal(reader.offsets, wantOffsets) {
		t.Fatalf("replayed offsets = %v, want %v", reader.offsets, wantOffsets)
	}
	var progress struct {
		NextOffset int64 `json:"next_offset"`
	}
	p.request(t, p.ctx, http.MethodGet, "/v1/progress", nil, http.StatusOK, &progress)
	if progress.NextOffset != cutoff {
		t.Fatalf("progress after replay = %d, want %d", progress.NextOffset, cutoff)
	}
	requireTotals(t, "after replay", p.recompute(t, query), 7, 3, 5700)
	t.Logf("reprocessed Kafka offsets [%d, %d) with before_offset=%d", first, cutoff, cutoff)
}

func TestPipelineDLQ(t *testing.T) {
	p := openPipeline(t)
	first := p.endOffset(t)
	p.waitForProgress(t, first)

	dialer := &kafka.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialLeader(p.ctx, "tcp", p.brokers[0], stream.DLQTopic, stream.Partition)
	if err != nil {
		t.Fatalf("dial DLQ partition: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	dlqStart, err := conn.ReadLastOffset()
	if err != nil {
		t.Fatalf("read DLQ end offset: %v", err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:         p.brokers,
		Topic:           stream.DLQTopic,
		Partition:       stream.Partition,
		MinBytes:        1,
		MaxBytes:        2 << 20,
		MaxWait:         250 * time.Millisecond,
		ReadLagInterval: -1,
	})
	t.Cleanup(func() { _ = reader.Close() })
	if err := reader.SetOffset(dlqStart); err != nil {
		t.Fatalf("seek to DLQ end offset: %v", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(p.brokers...),
		Topic:        stream.Topic,
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: 5 * time.Second,
	}
	t.Cleanup(func() { _ = writer.Close() })
	poison := []byte(`{"id":`)
	if err := writer.WriteMessages(p.ctx, kafka.Message{Value: poison}); err != nil {
		t.Fatalf("write malformed Kafka record: %v", err)
	}

	from := time.Now().UTC().Truncate(time.Millisecond)
	p.publish(t, newEvent(t, from, "purchase", 700))
	cutoff := p.endOffset(t)
	if cutoff != first+2 {
		t.Fatalf("Kafka end offset after malformed and valid messages = %d, want %d; run without other producers", cutoff, first+2)
	}
	p.waitForProgress(t, cutoff)

	fetchCtx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
	defer cancel()
	msg, err := reader.FetchMessage(fetchCtx)
	if err != nil {
		t.Fatalf("read quarantine record: %v", err)
	}
	var rejected struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"offset"`
		Reason    string `json:"reason"`
		Payload   []byte `json:"payload_base64"`
	}
	if err := json.Unmarshal(msg.Value, &rejected); err != nil {
		t.Fatalf("decode quarantine record: %v", err)
	}
	wantKey := fmt.Sprintf("%s:%d:%d", stream.Topic, stream.Partition, first)
	if string(msg.Key) != wantKey || rejected.Topic != stream.Topic || rejected.Partition != stream.Partition ||
		rejected.Offset != first || rejected.Reason != "invalid_json" || !bytes.Equal(rejected.Payload, poison) {
		t.Fatalf("unexpected DLQ record with key %q: %+v", msg.Key, rejected)
	}
	query := model.ReportQuery{From: from, To: from.Add(time.Millisecond), BeforeOffset: cutoff}
	requireTotals(t, "valid event after malformed record", p.recompute(t, query), 1, 1, 700)
}

type recordingReader struct {
	*kafka.Reader
	offsets []int64
}

func (r *recordingReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	msg, err := r.Reader.FetchMessage(ctx)
	if err == nil {
		r.offsets = append(r.offsets, msg.Offset)
	}
	return msg, err
}

type pipeline struct {
	ctx     context.Context
	apiURL  string
	brokers []string
	kafka   *stream.Kafka
	store   *storage.Store
	client  *http.Client
}

func openPipeline(t *testing.T) *pipeline {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)

	var brokers []string
	for _, address := range strings.Split(env("INTEGRATION_KAFKA_BROKERS", "127.0.0.1:19092"), ",") {
		if address = strings.TrimSpace(address); address != "" {
			brokers = append(brokers, address)
		}
	}
	broker, err := stream.NewKafka(brokers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })

	store, err := storage.New(
		env("INTEGRATION_CLICKHOUSE_URL", "http://127.0.0.1:8123"),
		env("INTEGRATION_CLICKHOUSE_DATABASE", "event_analytics"),
		env("INTEGRATION_CLICKHOUSE_USER", "analytics"),
		env("INTEGRATION_CLICKHOUSE_PASSWORD", "analytics-local"),
	)
	if err != nil {
		t.Fatal(err)
	}
	p := &pipeline{
		ctx:     ctx,
		apiURL:  strings.TrimRight(env("INTEGRATION_API_URL", "http://127.0.0.1:18080"), "/"),
		brokers: brokers,
		kafka:   broker,
		store:   store,
		client:  &http.Client{Timeout: 10 * time.Second},
	}
	t.Log("the integration test requires a running Compose stack with no other producers")
	p.request(t, ctx, http.MethodGet, "/readyz", nil, http.StatusOK, nil)
	if err := p.store.Ping(ctx); err != nil {
		t.Fatalf("verify ClickHouse schema: %v", err)
	}
	return p
}

func (p *pipeline) publish(t *testing.T, event model.Event) {
	t.Helper()
	p.request(t, p.ctx, http.MethodPost, "/v1/events", event, http.StatusAccepted, nil)
}

func (p *pipeline) endOffset(t *testing.T) int64 {
	t.Helper()
	offset, err := p.kafka.EndOffset(p.ctx)
	if err != nil {
		t.Fatalf("get Kafka end offset: %v", err)
	}
	return offset
}

func (p *pipeline) waitForProgress(t *testing.T, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(p.ctx, 20*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	var progress struct {
		NextOffset int64 `json:"next_offset"`
	}
	for {
		p.request(t, ctx, http.MethodGet, "/v1/progress", nil, http.StatusOK, &progress)
		if progress.NextOffset >= want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("progress = %d after waiting for %d: %v", progress.NextOffset, want, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (p *pipeline) recompute(t *testing.T, query model.ReportQuery) model.Report {
	t.Helper()
	var report model.Report
	p.request(t, p.ctx, http.MethodPost, "/v1/reports/summary/recompute", query, http.StatusOK, &report)
	requireReportQuery(t, report, query)
	return report
}

func (p *pipeline) readSnapshot(t *testing.T, query model.ReportQuery) model.Report {
	t.Helper()
	parameters := url.Values{
		"from":          {query.From.Format(time.RFC3339Nano)},
		"to":            {query.To.Format(time.RFC3339Nano)},
		"before_offset": {strconv.FormatInt(query.BeforeOffset, 10)},
	}
	var report model.Report
	p.request(t, p.ctx, http.MethodGet, "/v1/reports/summary?"+parameters.Encode(), nil, http.StatusOK, &report)
	requireReportQuery(t, report, query)
	return report
}

func (p *pipeline) request(t *testing.T, ctx context.Context, method, path string, input any, status int, output any) {
	t.Helper()
	var body io.Reader
	if input != nil {
		payload, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(payload)
	}
	request, err := http.NewRequestWithContext(ctx, method, p.apiURL+path, body)
	if err != nil {
		t.Fatal(err)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := p.client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, request.URL, err)
	}
	defer response.Body.Close()
	if response.StatusCode != status {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.StatusCode, status, bytes.TrimSpace(message))
	}
	if output != nil {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			t.Fatalf("decode %s %s response: %v", method, path, err)
		}
	}
	_, _ = io.Copy(io.Discard, response.Body)
}

func requireReportQuery(t *testing.T, report model.Report, query model.ReportQuery) {
	t.Helper()
	if report.BeforeOffset != query.BeforeOffset || !report.From.Equal(query.From) || !report.To.Equal(query.To) {
		t.Fatalf("report query = %+v, want %+v", report.ReportQuery, query)
	}
	if report.CalculatedAt.IsZero() {
		t.Fatal("report has no calculation timestamp")
	}
}

func requireTotals(t *testing.T, label string, report model.Report, events, purchases, revenue int64) {
	t.Helper()
	if report.Events != events || report.Purchases != purchases || report.RevenueMinor != revenue {
		t.Fatalf("%s totals = %d/%d/%d, want %d/%d/%d", label, report.Events, report.Purchases, report.RevenueMinor, events, purchases, revenue)
	}
	t.Logf("%s: %d/%d/%d", label, report.Events, report.Purchases, report.RevenueMinor)
}

func newEvent(t *testing.T, occurredAt time.Time, kind string, amount int64) model.Event {
	t.Helper()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return model.Event{
		ID:          fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]),
		Type:        kind,
		OccurredAt:  occurredAt,
		AmountMinor: amount,
	}
}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}
