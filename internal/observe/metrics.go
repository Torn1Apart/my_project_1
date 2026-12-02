package observe

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry  *prometheus.Registry
	http      *prometheus.HistogramVec
	accepted  prometheus.Counter
	processed prometheus.Counter
	dlq       prometheus.Counter
	errors    prometheus.Counter
	end       *prometheus.GaugeVec
	next      *prometheus.GaugeVec
}

func NewMetrics() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		http: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "event_analytics_http_request_duration_seconds",
			Help: "HTTP request duration by route template and status.",
		}, []string{"method", "route", "status"}),
		accepted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "event_analytics_ingest_accepted_events_total",
			Help: "Events acknowledged by Kafka via the HTTP API.",
		}),
		processed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "event_analytics_consumer_processed_messages_total",
			Help: "Valid Kafka messages written to ClickHouse and checkpointed.",
		}),
		dlq: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "event_analytics_consumer_dlq_messages_total",
			Help: "Rejected Kafka messages published to the DLQ and checkpointed.",
		}),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "event_analytics_consumer_errors_total",
			Help: "Failed attempts to process a Kafka message.",
		}),
		end: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "event_analytics_kafka_end_offset",
			Help: "Next offset after the end of the source Kafka partition.",
		}, []string{"topic", "partition"}),
		next: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "event_analytics_consumer_next_offset",
			Help: "Next offset in the durable ClickHouse consumer checkpoint.",
		}, []string{"topic", "partition"}),
	}
	m.registry.MustRegister(m.http, m.accepted, m.processed, m.dlq, m.errors, m.end, m.next,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) RecordHTTP(method, route string, status int, duration time.Duration) {
	m.http.WithLabelValues(method, route, strconv.Itoa(status)).Observe(duration.Seconds())
}

func (m *Metrics) RecordAccepted()  { m.accepted.Inc() }
func (m *Metrics) RecordProcessed() { m.processed.Inc() }
func (m *Metrics) RecordDLQ()       { m.dlq.Inc() }
func (m *Metrics) RecordError()     { m.errors.Inc() }

func (m *Metrics) SetOffsets(topic string, partition int, end, next int64) {
	label := strconv.Itoa(partition)
	m.end.WithLabelValues(topic, label).Set(float64(end))
	m.next.WithLabelValues(topic, label).Set(float64(next))
}

func (m *Metrics) ClearOffsets(topic string, partition int) {
	label := strconv.Itoa(partition)
	m.end.DeleteLabelValues(topic, label)
	m.next.DeleteLabelValues(topic, label)
}
