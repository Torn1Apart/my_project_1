CREATE DATABASE IF NOT EXISTS event_analytics;

CREATE TABLE IF NOT EXISTS event_analytics.raw_events
(
    kafka_partition UInt16,
    kafka_offset Int64,
    event_id UUID,
    event_type LowCardinality(String),
    occurred_at DateTime64(3, 'UTC'),
    amount_minor Int64
)
ENGINE = MergeTree
ORDER BY (kafka_partition, kafka_offset, event_id);

CREATE TABLE IF NOT EXISTS event_analytics.ingest_progress
(
    kafka_partition UInt16,
    next_offset UInt64
)
ENGINE = ReplacingMergeTree(next_offset)
ORDER BY kafka_partition;

CREATE TABLE IF NOT EXISTS event_analytics.report_snapshots
(
    range_start DateTime64(3, 'UTC'),
    range_end DateTime64(3, 'UTC'),
    before_offset Int64,
    events Int64,
    purchases Int64,
    revenue_minor Int64,
    calculated_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (range_start, range_end, before_offset, calculated_at);
