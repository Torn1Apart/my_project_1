package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"eventanalytics/internal/model"
	"eventanalytics/internal/storage"
)

type stubPublisher struct {
	events []model.Event
	err    error
}

func (p *stubPublisher) Publish(_ context.Context, event model.Event) error {
	p.events = append(p.events, event)
	return p.err
}

func (p *stubPublisher) Ping(context.Context) error { return nil }

type stubStore struct {
	next       int64
	reads      int
	recomputes int
	snapshot   model.Report
	readErr    error
}

func (s *stubStore) Ping(context.Context) error { return nil }

func (s *stubStore) NextOffset(context.Context) (int64, error) { return s.next, nil }

func (s *stubStore) ReadSnapshot(context.Context, model.ReportQuery) (model.Report, error) {
	s.reads++
	return s.snapshot, s.readErr
}

func (s *stubStore) RecomputeReport(_ context.Context, query model.ReportQuery) (model.Report, error) {
	s.recomputes++
	s.snapshot.ReportQuery = query
	return s.snapshot, nil
}

func TestReportCutoffMustBeDurable(t *testing.T) {
	cases := []struct {
		method string
		target string
		body   string
	}{
		{
			method: http.MethodGet,
			target: "/v1/reports/summary?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&before_offset=5",
		},
		{
			method: http.MethodPost,
			target: "/v1/reports/summary/recompute",
			body:   `{"from":"2026-01-01T00:00:00Z","to":"2026-01-02T00:00:00Z","before_offset":5}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			store := &stubStore{next: 4}
			api := New(nil, store, nil, nil)
			request := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			response := httptest.NewRecorder()

			api.ServeHTTP(response, request)

			if response.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409, body = %s", response.Code, response.Body)
			}
			var result errorResponse
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if result.NextOffset == nil || *result.NextOffset != 4 {
				t.Fatalf("response does not report durable next_offset 4: %s", response.Body)
			}
			if store.reads != 0 || store.recomputes != 0 {
				t.Fatalf("report queries ran before their cutoff was durable: reads=%d recomputes=%d", store.reads, store.recomputes)
			}
		})
	}
}

func TestReportComputesMissingSnapshot(t *testing.T) {
	store := &stubStore{
		next:     4,
		snapshot: model.Report{Events: 3, Purchases: 1, RevenueMinor: 5000},
		readErr:  storage.ErrSnapshotNotFound,
	}
	api := New(nil, store, nil, nil)
	target := "/v1/reports/summary?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&before_offset=4"
	response := httptest.NewRecorder()

	api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s", response.Code, response.Body)
	}
	if store.reads != 1 || store.recomputes != 1 {
		t.Fatalf("snapshot lookup and calculation: reads=%d recomputes=%d", store.reads, store.recomputes)
	}
	var report model.Report
	if err := json.Unmarshal(response.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.BeforeOffset != 4 || report.Events != 3 || report.Purchases != 1 || report.RevenueMinor != 5000 {
		t.Fatalf("unexpected report: %+v", report)
	}
}

func TestIngestPublishesOnlyValidSingleEvents(t *testing.T) {
	const valid = `{"id":"10000000-0000-4000-8000-000000000001","type":"purchase","occurred_at":"2026-01-01T00:00:00Z","amount_minor":700}`
	cases := []struct {
		name       string
		body       string
		publishErr error
		status     int
		published  int
	}{
		{name: "accepted", body: valid, status: http.StatusAccepted, published: 1},
		{name: "extra JSON document", body: valid + "{}", status: http.StatusBadRequest},
		{name: "unknown field", body: strings.TrimSuffix(valid, "}") + `,"extra":1}`, status: http.StatusBadRequest},
		{name: "publish failure", body: valid, publishErr: errors.New("broker unavailable"), status: http.StatusServiceUnavailable, published: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			publisher := &stubPublisher{err: tc.publishErr}
			api := New(publisher, nil, nil, nil)
			request := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(tc.body))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()

			api.ServeHTTP(response, request)

			if response.Code != tc.status {
				t.Fatalf("status = %d, want %d, body = %s", response.Code, tc.status, response.Body)
			}
			if got := len(publisher.events); got != tc.published {
				t.Fatalf("publish calls = %d, want %d", got, tc.published)
			}
		})
	}
}
