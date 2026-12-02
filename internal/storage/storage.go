package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"eventanalytics/internal/model"
)

var ErrSnapshotNotFound = errors.New("report snapshot not found")

type Store struct {
	endpoint *url.URL
	database string
	username string
	password string
	client   *http.Client
}

func New(endpoint, database, username, password string) (*Store, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse ClickHouse endpoint: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, errors.New("ClickHouse endpoint must be an absolute HTTP(S) URL")
	}
	if strings.TrimSpace(database) == "" {
		return nil, errors.New("ClickHouse database is required")
	}

	return &Store{
		endpoint: parsed,
		database: database,
		username: username,
		password: password,
		client:   &http.Client{Timeout: 15 * time.Second},
	}, nil
}

func (s *Store) Ping(ctx context.Context) error {
	const query = `
		SELECT count() AS tables
		FROM system.tables
		WHERE database = currentDatabase()
		  AND name IN ('raw_events', 'ingest_progress', 'report_snapshots')
		FORMAT JSONEachRow`

	var result struct {
		Tables int `json:"tables"`
	}
	if err := s.execute(ctx, query, nil, &result); err != nil {
		return fmt.Errorf("check ClickHouse schema: %w", err)
	}
	if result.Tables != 3 {
		return errors.New("ClickHouse migrations are incomplete")
	}
	return nil
}

func (s *Store) Append(ctx context.Context, partition int, offset int64, event model.Event) error {
	if partition != 0 || offset < 0 {
		return errors.New("raw event must have a nonnegative offset in partition 0")
	}

	row := struct {
		Partition   int    `json:"kafka_partition"`
		Offset      int64  `json:"kafka_offset"`
		ID          string `json:"event_id"`
		Type        string `json:"event_type"`
		OccurredAt  string `json:"occurred_at"`
		AmountMinor int64  `json:"amount_minor"`
	}{
		Partition:   partition,
		Offset:      offset,
		ID:          event.ID,
		Type:        event.Type,
		OccurredAt:  event.OccurredAt.UTC().Format("2006-01-02 15:04:05.000"),
		AmountMinor: event.AmountMinor,
	}

	payload, err := json.Marshal(row)
	if err != nil {
		return fmt.Errorf("encode raw event: %w", err)
	}
	const query = "INSERT INTO raw_events (kafka_partition, kafka_offset, event_id, event_type, occurred_at, amount_minor) FORMAT JSONEachRow\n"
	if err := s.execute(ctx, query+string(payload), nil, nil); err != nil {
		return fmt.Errorf("insert raw event at offset %d: %w", offset, err)
	}
	return nil
}

func (s *Store) NextOffset(ctx context.Context) (int64, error) {
	const query = `
		SELECT coalesce(maxOrNull(next_offset), toUInt64(0)) AS next_offset
		FROM ingest_progress
		WHERE kafka_partition = 0
		FORMAT JSONEachRow`

	var result struct {
		NextOffset int64 `json:"next_offset"`
	}
	if err := s.execute(ctx, query, nil, &result); err != nil {
		return 0, fmt.Errorf("read ingest progress: %w", err)
	}
	return result.NextOffset, nil
}

func (s *Store) SaveProgress(ctx context.Context, next int64) error {
	if next < 0 {
		return errors.New("next offset must be nonnegative")
	}
	const query = "INSERT INTO ingest_progress (kafka_partition, next_offset) SELECT toUInt16(0), {next_offset:UInt64}"
	if err := s.execute(ctx, query, map[string]string{"next_offset": strconv.FormatInt(next, 10)}, nil); err != nil {
		return fmt.Errorf("save next offset %d: %w", next, err)
	}
	return nil
}

type reportRow struct {
	Events         int64 `json:"events"`
	Purchases      int64 `json:"purchases"`
	RevenueMinor   int64 `json:"revenue_minor"`
	CalculatedAtMS int64 `json:"calculated_at_ms"`
}

func (s *Store) ReadSnapshot(ctx context.Context, query model.ReportQuery) (model.Report, error) {
	query, params := reportParameters(query)
	const statement = `
		SELECT events, purchases, revenue_minor,
		       toUnixTimestamp64Milli(calculated_at) AS calculated_at_ms
		FROM report_snapshots
		WHERE range_start = fromUnixTimestamp64Milli({from_ms:Int64}, 'UTC')
		  AND range_end = fromUnixTimestamp64Milli({to_ms:Int64}, 'UTC')
		  AND before_offset = {before_offset:Int64}
		ORDER BY calculated_at DESC
		LIMIT 1
		FORMAT JSONEachRow`

	var row reportRow
	if err := s.execute(ctx, statement, params, &row); err != nil {
		if errors.Is(err, io.EOF) {
			return model.Report{}, ErrSnapshotNotFound
		}
		return model.Report{}, fmt.Errorf("read report snapshot: %w", err)
	}

	return model.Report{
		ReportQuery:  query,
		Events:       row.Events,
		Purchases:    row.Purchases,
		RevenueMinor: row.RevenueMinor,
		CalculatedAt: time.UnixMilli(row.CalculatedAtMS).UTC(),
	}, nil
}

func (s *Store) RecomputeReport(ctx context.Context, query model.ReportQuery) (model.Report, error) {
	query, params := reportParameters(query)
	const statement = `
		SELECT count() AS events,
		       countIf(tupleElement(first_event, 2) = 'purchase') AS purchases,
		       accurateCast(sumIf(toInt128(tupleElement(first_event, 3)), tupleElement(first_event, 2) = 'purchase'), 'Int64') AS revenue_minor
		FROM (
			SELECT argMin(tuple(occurred_at, event_type, amount_minor), kafka_offset) AS first_event
			FROM raw_events
			WHERE kafka_partition = 0
			  AND kafka_offset < {before_offset:Int64}
			GROUP BY event_id
		)
		WHERE tupleElement(first_event, 1) >= fromUnixTimestamp64Milli({from_ms:Int64}, 'UTC')
		  AND tupleElement(first_event, 1) < fromUnixTimestamp64Milli({to_ms:Int64}, 'UTC')
		FORMAT JSONEachRow`

	var row reportRow
	if err := s.execute(ctx, statement, params, &row); err != nil {
		return model.Report{}, fmt.Errorf("calculate report: %w", err)
	}

	calculatedAt := time.Now().UTC().Truncate(time.Millisecond)
	params["events"] = strconv.FormatInt(row.Events, 10)
	params["purchases"] = strconv.FormatInt(row.Purchases, 10)
	params["revenue_minor"] = strconv.FormatInt(row.RevenueMinor, 10)
	params["calculated_at_ms"] = strconv.FormatInt(calculatedAt.UnixMilli(), 10)

	const save = `
		INSERT INTO report_snapshots (range_start, range_end, before_offset, events, purchases, revenue_minor, calculated_at)
		SELECT fromUnixTimestamp64Milli({from_ms:Int64}, 'UTC'),
		       fromUnixTimestamp64Milli({to_ms:Int64}, 'UTC'),
		       {before_offset:Int64}, {events:Int64}, {purchases:Int64}, {revenue_minor:Int64},
		       fromUnixTimestamp64Milli({calculated_at_ms:Int64}, 'UTC')`
	if err := s.execute(ctx, save, params, nil); err != nil {
		return model.Report{}, fmt.Errorf("save report snapshot: %w", err)
	}

	return model.Report{
		ReportQuery:  query,
		Events:       row.Events,
		Purchases:    row.Purchases,
		RevenueMinor: row.RevenueMinor,
		CalculatedAt: calculatedAt,
	}, nil
}

func reportParameters(query model.ReportQuery) (model.ReportQuery, map[string]string) {
	query.From = query.From.UTC().Truncate(time.Millisecond)
	query.To = query.To.UTC().Truncate(time.Millisecond)
	return query, map[string]string{
		"from_ms":       strconv.FormatInt(query.From.UnixMilli(), 10),
		"to_ms":         strconv.FormatInt(query.To.UnixMilli(), 10),
		"before_offset": strconv.FormatInt(query.BeforeOffset, 10),
	}
}

func (s *Store) execute(ctx context.Context, query string, params map[string]string, output any) error {
	endpoint := *s.endpoint
	values := endpoint.Query()
	values.Set("database", s.database)
	values.Set("wait_end_of_query", "1")
	values.Set("async_insert", "0")
	values.Set("output_format_json_quote_64bit_integers", "0")
	for key, value := range params {
		values.Set("param_"+key, value)
	}
	endpoint.RawQuery = values.Encode()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewBufferString(query))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if s.username != "" {
		request.Header.Set("X-ClickHouse-User", s.username)
		request.Header.Set("X-ClickHouse-Key", s.password)
	}

	response, err := s.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		return fmt.Errorf("ClickHouse HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(message)))
	}
	if output != nil {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			return err
		}
	}
	_, err = io.Copy(io.Discard, response.Body)
	return err
}
