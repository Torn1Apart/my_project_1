# Event Analytics Platform

An event pipeline for retail purchase analytics. A Go API ingests events through Kafka and a separate consumer stores them in ClickHouse. The platform provides reproducible daily summaries, explicit replay boundaries and dashboards for tracking ingestion and processing.

## Technology stack

- **Go 1.25**, REST and OpenAPI for the API and consumer
- **Kafka** for event delivery and rejected-message routing, **ClickHouse** for events and report snapshots
- **Prometheus**, **Grafana**, **OpenTelemetry** and **Jaeger** for metrics and traces
- **Docker Compose**, **GitHub Actions** and **k6** for local services, automated checks and load testing

## Architecture

```mermaid
flowchart LR
    Client -->|POST event| API[Go API]
    API -->|Publish and wait for ACK| Kafka[(Kafka)]
    Kafka --> Worker[Go consumer]
    Worker -->|Valid events and checkpoint| CH[(ClickHouse)]
    Worker -->|Invalid payloads| DLQ[Kafka dead-letter topic]
    API -->|Summary query or refresh| CH
```

The consumer writes a valid event before advancing its checkpoint. If checkpoint persistence fails, replay may write another raw row. Reports deduplicate by event UUID using the earliest Kafka offset below the requested boundary. Summaries cover the half-open window `[from, to)`, and `before_offset` is exclusive. Late events can appear in a recomputed snapshot when the time window and new offset boundary include them.

```text
cmd/           API and consumer entry points
internal/      HTTP handlers, configuration, Kafka worker, storage, telemetry
migrations/    ClickHouse table definitions
infra/         Prometheus and Grafana configuration
integration/   end-to-end ingestion, replay, and rejection tests
load/          k6 ingestion and visibility probes
openapi.yaml   request and response contract
```

## Requirements and installation

Use Git and Docker with the Compose plugin and Linux containers. A local Go 1.25+ toolchain is needed for host-side unit and integration tests. Docker builds both binaries and downloads the Go dependencies.

```powershell
git clone "REPOSITORY_URL" event-analytics-platform
cd event-analytics-platform
docker compose config --quiet
docker compose up -d --build --wait --wait-timeout 240
Invoke-RestMethod 'http://127.0.0.1:18080/readyz'
```

Replace `REPOSITORY_URL` with the URL of the published repository. Kafka and ClickHouse initialization jobs normally finish with exit code 0. Run `docker compose down` to stop the stack.

## Configuration

The optional [`.env.example`](.env.example) defines the Compose setting below. Copy it to `.env` to override the default host port, then use that port in the examples.

| Setting | Purpose |
| --- | --- |
| `API_HOST_PORT` | Loopback port published by Compose for the API. Default `18080`. |

The Go processes also read these variables from their environment. Compose supplies development values for the containers.

| Setting | Purpose |
| --- | --- |
| `API_ADDR`, `CONSUMER_METRICS_ADDR` | Listen addresses for the API and consumer metrics endpoints. |
| `KAFKA_BROKERS` | Kafka bootstrap addresses. |
| `CLICKHOUSE_URL`, `CLICKHOUSE_DATABASE` | ClickHouse HTTP endpoint and database. |
| `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | Database credentials for a local run or deployment. |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Optional OTLP HTTP endpoint for traces. |

Compose binds published ports to loopback and uses local demo credentials. Use separate credentials and an appropriate network and access policy for a deployment.

## Usage

From PowerShell on the default local stack, send one purchase while no other events are being published. Wait for checkpoint progress, then query a narrow time window around that event.

```powershell
$api = 'http://127.0.0.1:18080'
$before = (Invoke-RestMethod "$api/v1/progress").next_offset
$now = [DateTime]::UtcNow
$event = @{
    id = [Guid]::NewGuid().ToString()
    type = 'purchase'
    occurred_at = $now.ToString('o')
    amount_minor = 700
} | ConvertTo-Json -Compress
Invoke-RestMethod "$api/v1/events" -Method Post -ContentType 'application/json' -Body $event

$deadline = [DateTime]::UtcNow.AddSeconds(15)
do {
    $next = (Invoke-RestMethod "$api/v1/progress").next_offset
    if ($next -gt $before) { break }
    Start-Sleep -Milliseconds 200
} while ([DateTime]::UtcNow -lt $deadline)
if ($next -le $before) { throw 'Consumer progress did not advance' }

$from = [Uri]::EscapeDataString($now.AddSeconds(-1).ToString('o'))
$to = [Uri]::EscapeDataString($now.AddSeconds(1).ToString('o'))
Invoke-RestMethod "$api/v1/reports/summary?from=$from&to=$to&before_offset=$next"
```

The ingest request returns HTTP 202. On an otherwise idle stack the summary shows one purchase and revenue of 700 minor units. The [OpenAPI contract](openapi.yaml) lists the progress and recompute endpoints. The dashboard shows throughput, consumer lag, rejected messages and HTTP p95. [Grafana dashboard](http://127.0.0.1:3000/d/event-analytics/event-analytics-platform) · [Jaeger](http://127.0.0.1:16686)

## Tests and measured results

```powershell
go test ./...
go test -tags=integration -count=1 -v ./integration
```

Run the integration command against the Compose stack. The suite covers ingestion, checkpoint recovery, replay, late events and routing of invalid Kafka messages. GitHub Actions starts the integration services and asserts that both end-to-end scenarios pass. [Workflow](.github/workflows/checks.yml)

The recorded local k6 run published **750 accepted events** at **25 events/s over 30 seconds**, with zero HTTP errors and zero dropped iterations. HTTP ingestion p95 was **12.65 ms**. The visibility probe p95 was **119.1 ms**, based on 20 events from the start of their HTTP request to their first successful ClickHouse read.

```powershell
docker compose --profile load run --rm --no-deps -e INGEST_RATE=25 -e INGEST_DURATION=30s k6 run /scripts/ingest.js
docker compose --profile load run --rm --no-deps -e PROBE_ITERATIONS=20 k6 run /scripts/ingest-latency.js
```

Run the second command concurrently in another terminal to reproduce the probe under load. The measurement describes the recorded development machine and test rate. The stack uses a single Kafka partition.
