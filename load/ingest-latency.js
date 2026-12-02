import { sleep } from 'k6';
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';
import { eventID, positiveInteger, publishEvent } from './common.js';

const clickhouseURL = (__ENV.CLICKHOUSE_URL || 'http://127.0.0.1:8123').replace(/\/$/, '');
const clickhouseDatabase = __ENV.CLICKHOUSE_DATABASE || 'event_analytics';
const clickhouseUser = __ENV.CLICKHOUSE_USER || 'analytics';
const clickhousePassword = __ENV.CLICKHOUSE_PASSWORD || 'analytics-local';
const visibilityTimeout = positiveInteger('PROBE_TIMEOUT_MS', 10000);
const pollEvery = positiveInteger('PROBE_POLL_MS', 100);
const visible = new Rate('probe_event_visible');
const latency = new Trend('probe_visibility_ms', true);
const query = 'SELECT 1 FROM raw_events WHERE event_id = {event_id:UUID} LIMIT 1 FORMAT TabSeparated';

export const options = {
  vus: 1,
  iterations: positiveInteger('PROBE_ITERATIONS', 30),
  summaryTrendStats: ['med', 'p(95)', 'max'],
  thresholds: { probe_event_visible: ['rate==1'] },
};

export default function () {
  const id = eventID();
  const startedAt = Date.now();
  const published = publishEvent(id);
  if (published.status !== 202) {
    visible.add(false);
    console.error('Event ' + id + ': ingest HTTP ' + published.status);
    return;
  }

  const url = clickhouseURL + '/?database=' + encodeURIComponent(clickhouseDatabase)
    + '&param_event_id=' + encodeURIComponent(id) + '&query=' + encodeURIComponent(query);
  while (Date.now() - startedAt < visibilityTimeout) {
    const result = http.get(url, {
      headers: {
        'X-ClickHouse-User': clickhouseUser,
        'X-ClickHouse-Key': clickhousePassword,
      },
      tags: { name: 'ClickHouse visibility query' },
      timeout: '2s',
    });
    const elapsed = Date.now() - startedAt;
    if (result.status === 200 && result.body.trim() === '1' && elapsed <= visibilityTimeout) {
      visible.add(true);
      latency.add(elapsed);
      return;
    }
    if (result.status !== 200) {
      visible.add(false);
      console.error('Event ' + id + ': ClickHouse HTTP ' + result.status);
      return;
    }
    sleep(pollEvery / 1000);
  }
  visible.add(false);
  console.error('Event ' + id + ': visibility deadline exceeded');
}
