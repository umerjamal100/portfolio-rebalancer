# Portfolio Rebalancer

Backend service that persists user portfolios and, when an upstream market
provider pushes a drifted allocation, asynchronously computes and stores the
BUY/SELL transactions needed to rebalance the user back to their target
allocation.

## Tech stack

- Go 1.20 (`net/http`, standard library only for routing)
- Elasticsearch 8 for document storage
- Kafka (Bitnami, ZooKeeper mode) for the async rebalance pipeline + DLQ
- Docker Compose for local orchestration

## Architecture

```
                   ┌──────────────────────┐
 POST /portfolio ──▶│  HTTP API (Go)       │─── index ───▶ ES: portfolios
 GET  /portfolio ◀─│  handlers.Server     │              
                   │                      │─── GET ─────▶ ES: portfolios
 POST /rebalance ─▶│  publisher.Publish   │─── produce ─▶ Kafka: rebalance
                   └──────────────────────┘
                                                           │
                                                           ▼
                                              ┌────────────────────────┐
                                              │ Rebalance Consumer     │
                                              │ (consumer group, retry)│
                                              └────────────────────────┘
                                                 │                    │
                                      bulk index │                    │ on permanent failure
                                                 ▼                    ▼
                                  ES: rebalance_transactions   Kafka: rebalance.DLQ
```

The `/rebalance` endpoint returns `202 Accepted` immediately after publishing
to Kafka. The consumer drains the topic, computes transactions with
`services.CalculateRebalance`, and bulk-indexes them into Elasticsearch. This
decouples provider-facing latency from the storage layer and makes the
pipeline horizontally scalable and fault tolerant.

## Quick start

```bash
docker compose up --build
```

Services:

| Service | Port | Purpose |
| --- | --- | --- |
| `api` | 8080 | HTTP API + rebalance consumer |
| `elasticsearch` | 9200 | Document store |
| `kafka` | 9092 | Message broker |
| `zookeeper` | - | Kafka coordination |

The `api` container waits for `elasticsearch` and `kafka` healthchecks
before it starts, so first-boot races no longer lose the initial message.

## API

### `POST /portfolio`

Create (or upsert) a user's portfolio. The `allocation` provided on creation
is also stored as `original_allocation` — the immutable target used for
future rebalancing.

```bash
curl -sS -X POST http://localhost:8080/portfolio \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}'
```

Response `201 Created`:

```json
{
  "user_id": "1",
  "allocation": {"stocks":60,"bonds":30,"gold":10},
  "original_allocation": {"stocks":60,"bonds":30,"gold":10},
  "created_at": "...",
  "updated_at": "..."
}
```

### `GET /portfolio?user_id=1`

Returns the stored portfolio (including the live `allocation` which is
updated by the consumer after each rebalance).

### `POST /rebalance`

Simulates the third-party provider pushing a drifted allocation. The request
is validated and enqueued; a `request_id` is returned for tracing.

```bash
curl -sS -X POST http://localhost:8080/rebalance \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}'
```

Response `202 Accepted`:

```json
{"request_id": "1-1767300000000000000", "status": "queued"}
```

### `GET /healthz`

Liveness probe used by orchestrators.

## Worked example (matches the spec)

Start with the portfolio from the first curl above (target 60/30/10). After
`/rebalance` with `{stocks:70, bonds:20, gold:10}`, the consumer persists:

| Action | Asset | Percent |
| --- | --- | --- |
| SELL  | stocks | 10 |
| BUY   | bonds  | 10 |

Query them with:

```bash
curl -sS "http://localhost:9200/rebalance_transactions/_search?q=user_id:1&pretty"
```

## Design notes (mapped to evaluation criteria)

- **Correctness** — `services.CalculateRebalance` is a pure function with
  deterministic (alphabetically sorted) output and epsilon-tolerant delta
  math. It's covered by table-driven tests including the README example,
  no-drift, new/removed assets, and floating-point edges.
- **Fault tolerance** — the consumer retries each message up to three times
  with exponential backoff (200ms → 400ms → 800ms). Permanent failures are
  forwarded to `rebalance.DLQ` with the original payload and cause, then
  committed so the partition never head-of-line blocks. Transaction doc IDs
  are deterministic (`userID:requestID:asset:action`), so retries upsert
  instead of duplicating.
- **Extensibility** — handlers depend on tiny interfaces (`storage.Store`,
  `handlers.Publisher`). Swapping Elasticsearch for Postgres, or Kafka for
  NATS, is a one-file change.
- **Scalability** — the consumer uses a Kafka consumer group; adding replicas
  of the API container rebalances partitions across them. Messages are keyed
  by `user_id` so per-user ordering is preserved.
- **Test coverage** — `go test ./...` runs pure-Go unit tests for the rebalance
  engine and the handlers (fake store + publisher, no infra required).
- **Error handling** — every handler returns structured JSON errors, malformed
  JSON returns `400`, publisher outage returns `503`, missing user returns
  `404`.

## Running tests

```bash
docker run --rm -v "$PWD":/app -w /app golang:1.20-alpine go test ./...
```

Or locally if you have Go 1.20+:

```bash
go test ./...
```

## Models

All JSON field names use `snake_case`.

- `Portfolio` — `user_id`, `allocation`, `original_allocation`, `created_at`,
  `updated_at`.
- `UpdatedPortfolio` — `user_id`, `new_allocation` (the `/rebalance` input).
- `RebalanceRequest` — Kafka wire envelope; adds `request_id`, `enqueued_at`.
- `RebalanceTransaction` — `id`, `user_id`, `request_id`, `action` (`BUY`/`SELL`),
  `asset`, `rebalance_percent`, `created_at`.

## Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `ELASTICSEARCH_URL` | `http://localhost:9200` | ES endpoint |
| `KAFKA_BROKER` | `localhost:9092` | Kafka broker |
| `KAFKA_TOPIC` | `rebalance` | Primary topic |
| `KAFKA_DLQ_TOPIC` | `rebalance.DLQ` | Dead-letter topic |
| `KAFKA_GROUP_ID` | `rebalance-workers` | Consumer group |

## Repository layout

```
cmd/api/                 HTTP server + consumer entrypoint
internal/handlers/       HTTP handlers + table-driven unit tests
internal/services/       Pure rebalance logic + tests
internal/storage/        Elasticsearch Store implementation
internal/kafka/          Publisher + retrying consumer with DLQ
internal/models/         Wire/DB types with Validate() helpers
```
