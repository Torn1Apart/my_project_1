package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"eventanalytics/internal/model"
	"eventanalytics/internal/observe"
	"eventanalytics/internal/storage"
)

const maxBodyBytes = 64 << 10

type Publisher interface {
	Publish(context.Context, model.Event) error
	Ping(context.Context) error
}

type Store interface {
	Ping(context.Context) error
	NextOffset(context.Context) (int64, error)
	ReadSnapshot(context.Context, model.ReportQuery) (model.Report, error)
	RecomputeReport(context.Context, model.ReportQuery) (model.Report, error)
}

type handler struct {
	publisher Publisher
	store     Store
	metrics   *observe.Metrics
	logger    *slog.Logger
}

func New(publisher Publisher, store Store, metrics *observe.Metrics, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	h := &handler{publisher: publisher, store: store, metrics: metrics, logger: logger}

	mux := http.NewServeMux()
	h.route(mux, http.MethodPost, "/v1/events", h.ingest)
	h.route(mux, http.MethodGet, "/v1/progress", h.progress)
	h.route(mux, http.MethodGet, "/v1/reports/summary", h.readReport)
	h.route(mux, http.MethodPost, "/v1/reports/summary/recompute", h.recomputeReport)
	h.route(mux, http.MethodGet, "/healthz", h.health)
	h.route(mux, http.MethodGet, "/readyz", h.ready)
	if metrics != nil {
		mux.Handle("GET /metrics", metrics.Handler())
	}

	return mux
}

func (h *handler) route(mux *http.ServeMux, method, path string, endpoint http.HandlerFunc) {
	mux.HandleFunc(method+" "+path, func(w http.ResponseWriter, r *http.Request) {
		if h.metrics == nil {
			endpoint(w, r)
			return
		}

		started := time.Now()
		response := &responseStatus{ResponseWriter: w}
		endpoint(response, r)
		if response.status != 0 {
			h.metrics.RecordHTTP(r.Method, path, response.status, time.Since(started))
		}
	})
}

type responseStatus struct {
	http.ResponseWriter
	status int
}

func (w *responseStatus) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseStatus) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

type errorResponse struct {
	Error      string `json:"error"`
	Message    string `json:"message"`
	NextOffset *int64 `json:"next_offset,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Error: code, Message: message})
}

func (h *handler) dependencyError(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.logger.ErrorContext(r.Context(), "dependency operation failed", "operation", operation, "error", err)
	writeError(w, http.StatusServiceUnavailable, "dependency_unavailable", "The service could not complete the request.")
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		mediaType, _, err := mime.ParseMediaType(contentType)
		if err != nil || mediaType != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Use application/json.")
			return false
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		var trailing json.RawMessage
		err = decoder.Decode(&trailing)
		if errors.Is(err, io.EOF) {
			return true
		}
	}

	var sizeError *http.MaxBytesError
	if errors.As(err, &sizeError) {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "JSON bodies may be at most 64 KiB.")
		return false
	}
	writeError(w, http.StatusBadRequest, "invalid_json", "Expected one JSON object with the documented fields.")
	return false
}

func (h *handler) ingest(w http.ResponseWriter, r *http.Request) {
	var event model.Event
	if !decodeJSON(w, r, &event) {
		return
	}
	if err := event.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_event", err.Error())
		return
	}

	if err := h.publisher.Publish(r.Context(), event); err != nil {
		h.dependencyError(w, r, "publish event", err)
		return
	}
	if h.metrics != nil {
		h.metrics.RecordAccepted()
	}
	writeJSON(w, http.StatusAccepted, struct {
		Status string `json:"status"`
		ID     string `json:"id"`
	}{Status: "accepted", ID: event.ID})
}

type offsetResponse struct {
	NextOffset int64 `json:"next_offset"`
}

func (h *handler) progress(w http.ResponseWriter, r *http.Request) {
	next, err := h.store.NextOffset(r.Context())
	if err != nil {
		h.dependencyError(w, r, "read progress", err)
		return
	}
	writeJSON(w, http.StatusOK, offsetResponse{NextOffset: next})
}

func parseReportQuery(rawQuery string) (model.ReportQuery, error) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return model.ReportQuery{}, errors.New("Invalid query parameters.")
	}
	for _, key := range []string{"from", "to", "before_offset"} {
		if len(values[key]) != 1 {
			return model.ReportQuery{}, fmt.Errorf("Supply %s exactly once", key)
		}
	}

	from, err := time.Parse(time.RFC3339Nano, values.Get("from"))
	if err != nil {
		return model.ReportQuery{}, errors.New("from must be an RFC3339 timestamp")
	}
	to, err := time.Parse(time.RFC3339Nano, values.Get("to"))
	if err != nil {
		return model.ReportQuery{}, errors.New("to must be an RFC3339 timestamp")
	}
	before, err := strconv.ParseInt(values.Get("before_offset"), 10, 64)
	if err != nil {
		return model.ReportQuery{}, errors.New("before_offset must be an integer")
	}

	return model.ReportQuery{From: from, To: to, BeforeOffset: before}, nil
}

func (h *handler) readReport(w http.ResponseWriter, r *http.Request) {
	query, err := parseReportQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_report_query", err.Error())
		return
	}
	h.report(w, r, query, false)
}

func (h *handler) recomputeReport(w http.ResponseWriter, r *http.Request) {
	var input struct {
		From         time.Time `json:"from"`
		To           time.Time `json:"to"`
		BeforeOffset *int64    `json:"before_offset"`
	}
	if !decodeJSON(w, r, &input) {
		return
	}
	if input.BeforeOffset == nil {
		writeError(w, http.StatusBadRequest, "invalid_report_query", "Supply before_offset.")
		return
	}
	h.report(w, r, model.ReportQuery{From: input.From, To: input.To, BeforeOffset: *input.BeforeOffset}, true)
}

func (h *handler) report(w http.ResponseWriter, r *http.Request, query model.ReportQuery, recompute bool) {
	if err := query.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_report_query", err.Error())
		return
	}

	next, err := h.store.NextOffset(r.Context())
	if err != nil {
		h.dependencyError(w, r, "read report progress", err)
		return
	}
	if query.BeforeOffset > next {
		writeJSON(w, http.StatusConflict, errorResponse{
			Error:      "report_not_ready",
			Message:    "The requested offset has not been processed yet.",
			NextOffset: &next,
		})
		return
	}

	if !recompute {
		snapshot, err := h.store.ReadSnapshot(r.Context(), query)
		if err == nil {
			writeJSON(w, http.StatusOK, snapshot)
			return
		}
		if !errors.Is(err, storage.ErrSnapshotNotFound) {
			h.dependencyError(w, r, "read report snapshot", err)
			return
		}
	}

	snapshot, err := h.store.RecomputeReport(r.Context(), query)
	if err != nil {
		h.dependencyError(w, r, "recompute report snapshot", err)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

type healthResponse struct {
	Status string `json:"status"`
}

func (h *handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

func (h *handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := h.publisher.Ping(ctx); err != nil {
		h.dependencyError(w, r, "check Kafka readiness", err)
		return
	}
	if err := h.store.Ping(ctx); err != nil {
		h.dependencyError(w, r, "check ClickHouse readiness", err)
		return
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}
