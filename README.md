# Relay

**A transactional-outbox and webhook delivery service in Go.** Accept events over HTTP, fan them out atomically to matching subscribers, deliver signed webhooks at-least-once with retries and a dead-letter queue, and replay failures after an operator fixes the cause.

[![CI](https://github.com/Davidoz-creator/relay/actions/workflows/ci.yml/badge.svg)](https://github.com/Davidoz-creator/relay/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## Why this exists

Sending a webhook directly from a request handler has two classic failure modes: the event is lost when the process crashes before the HTTP call, or the database commits while the webhook never leaves. Relay avoids the dual-write problem by writing the event and one delivery row per matching subscriber in a single transaction, then letting a worker deliver them.

It is deliberately small and dependency-light: one Go module, one SQLite database, `net/http` and one SQLite driver. That makes the delivery semantics easy to test and reason about.

## What it does

| Capability | Implementation |
|---|---|
| Transactional outbox | `events` and `deliveries` are inserted in one SQLite transaction; no event exists without its delivery rows |
| Fan-out | One delivery per active subscription whose `event_types` match the event |
| Idempotent ingestion | `Idempotency-Key` header or `idempotency_key` body field; a repeat returns the original event with `duplicate: true` |
| At-least-once delivery | Worker claims due deliveries with a lease, posts them, and retries failures |
| Retries | Exponential backoff (`backoff-base × 2^(attempt-1)`), capped at `backoff-max` |
| Permanent vs transient failures | `5xx`, `408`, `429`, network errors and redirects retry; other `4xx` responses go straight to the DLQ |
| Dead-letter queue | Exhausted or permanently rejected deliveries land in `dlq` with the last status and error; `POST /v1/deliveries/{id}/replay` resets and re-queues them |
| Crash recovery | Expired `in_flight` leases return to `pending`, so a killed worker does not strand a delivery |
| Signed webhooks | `X-Relay-Signature: sha256=<hex HMAC-SHA256(secret, raw body)>` when a subscription has a secret |
| Redirect safety | The HTTP client refuses to follow redirects; a `3xx` is a failed attempt, not a silent hop |
| Operations | Health check, Prometheus text metrics, `/v1` listing endpoints, graceful shutdown |

## Architecture

```text
                 POST /v1/events (Idempotency-Key)
                              │
                              ▼
   ┌───────────────────────────────────────────────────────┐
   │ relay (single Go binary)                              │
   │                                                       │
   │  HTTP API ──► Store (SQLite, one writer)              │
   │    │             │                                    │
   │    │             ├── events                           │
   │    │             ├── subscriptions                    │
   │    │             └── deliveries  (pending / in_flight │
   │    │                              / delivered / dlq)  │
   │    │                                                  │
   │  Worker ◄── claims due rows with a lease              │
   │    │                                                  │
   └────┼──────────────────────────────────────────────────┘
        │  POST event envelope
        │  X-Relay-Event-ID / X-Relay-Delivery-ID / X-Relay-Attempt
        │  X-Relay-Timestamp / X-Relay-Signature
        ▼
   Subscriber A (200)      Subscriber B (500 → backoff → retry → 200, or DLQ → replay)
```

The API process and worker run in the same binary by default (`-worker=true`). They share only the database, so the worker can be run as a separate process with `-worker=false` on the API instance if needed. See [`docs/adr/0001-outbox-and-delivery-semantics.md`](docs/adr/0001-outbox-and-delivery-semantics.md) for the design decisions and rejected alternatives.

## Quick start

You need **Go 1.24+** and a C compiler for `go-sqlite3` (Xcode command-line tools on macOS, `gcc` on Debian/Ubuntu).

**Terminal 1 — a local subscriber that fails the first request, proving retry works:**

```bash
go run ./cmd/webhook-sink -addr 127.0.0.1:9099 -secret local-secret -fail-first 1
```

**Terminal 2 — the relay:**

```bash
go run ./cmd/relay -db relay.db -api-key dev-key -interval 200ms -backoff-base 200ms -backoff-max 2s
```

**Terminal 3 — subscribe, publish, and inspect:**

```bash
# Register a subscriber for invoice events
curl -s -X POST http://127.0.0.1:8080/v1/subscriptions \
  -H 'Authorization: Bearer dev-key' -H 'Content-Type: application/json' \
  -d '{"url":"http://127.0.0.1:9099/webhook","secret":"local-secret","event_types":["invoice.*"]}'

# Publish an event (retry this exact request with the same key: it returns the original event)
curl -s -X POST http://127.0.0.1:8080/v1/events \
  -H 'Authorization: Bearer dev-key' -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-42-paid' \
  -d '{"type":"invoice.paid","data":{"invoice_id":"inv_42","amount":4200,"currency":"GBP"}}'

# Inspect deliveries: the first attempt gets 500, the second succeeds after the backoff
curl -s 'http://127.0.0.1:8080/v1/deliveries?status=delivered' -H 'Authorization: Bearer dev-key'

# Metrics
curl -s http://127.0.0.1:8080/metrics | grep '^relay_'
```

The sink logs request headers and payloads to its stdout. To exercise the DLQ, set `-fail-first 5` while `-max-attempts` is `3`, then replay the delivery with `POST /v1/deliveries/{id}/replay`.

## HTTP API

All `/v1/*` endpoints require `Authorization: Bearer <api-key>`. `/`, `/healthz` and `/metrics` are unauthenticated.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/` | Service name and version |
| `GET` | `/healthz` | Database ping |
| `GET` | `/metrics` | Prometheus text metrics |
| `POST` | `/v1/events` | Accept an event and fan out deliveries (`201`, or `200` with `duplicate: true`) |
| `GET` | `/v1/events?limit=50` | Recent events, newest first (`limit` 1–200) |
| `GET` | `/v1/events/{id}` | Event plus its current deliveries |
| `POST` | `/v1/subscriptions` | Create a webhook subscription (`201`) |
| `GET` | `/v1/subscriptions` | List subscriptions (secrets are never returned) |
| `DELETE` | `/v1/subscriptions/{id}` | Delete a subscription and cascade its deliveries (`204`) |
| `GET` | `/v1/deliveries?status=pending&limit=50` | List deliveries, optionally by `pending`, `in_flight`, `delivered` or `dlq` |
| `POST` | `/v1/deliveries/{id}/replay` | Re-queue a `dlq` delivery with a fresh attempt budget (`200`, `409` if not in DLQ) |

**Create event**

```json
{
  "type": "invoice.paid",
  "data": { "invoice_id": "inv_42", "amount": 4200, "currency": "GBP" },
  "idempotency_key": "optional-alternative-to-the-Idempotency-Key-header"
}
```

- `type`: lowercase dot-separated segments, e.g. `invoice.paid`.
- `data`: a JSON object or array.
- `idempotency_key` (optional, or `Idempotency-Key` header): repeating the same key returns the original event and does not create new deliveries. If both are provided, they must match.

**Create subscription**

```json
{
  "url": "https://example.com/hooks",
  "secret": "optional-hmac-secret",
  "event_types": ["invoice.*", "user.created"]
}
```

`event_types` omitted or empty means **all events**; `"*"` also matches everything; `"invoice.*"` matches any event whose type starts with `invoice.`. Subscriptions created after an event do not receive that historical event — fan-out is a snapshot taken when the event is accepted.

**Errors** use `{"error":"message"}` with appropriate `400`, `401`, `404`, `409` or `500` status codes.

## Webhook contract

Each attempt is a `POST` to the subscription URL with a JSON envelope:

```json
{
  "id": "evt_00dd23240908c376b67773d4",
  "type": "invoice.paid",
  "created_at": "2026-12-30T02:19:43.205094Z",
  "data": { "invoice_id": "inv_42", "amount": 4200, "currency": "GBP" }
}
```

| Header | Meaning |
|---|---|
| `Content-Type` | `application/json` |
| `User-Agent` | `relay-webhooks/0.1` |
| `X-Relay-Event-ID` | Event ID (stable across every retry and replay) |
| `X-Relay-Delivery-ID` | Delivery ID (stable across retries; use it as the consumer's dedupe key) |
| `X-Relay-Attempt` | 1-based attempt number within the current attempt budget (resets after a replay) |
| `X-Relay-Timestamp` | Unix seconds when the attempt was created |
| `X-Relay-Signature` | `sha256=` + hex HMAC-SHA256 of the raw body with the subscription secret; omitted when no secret is set |

**Verify the signature before trusting the payload** and deduplicate on `X-Relay-Delivery-ID`:

```go
func validSignature(secret string, body []byte, header string) bool {
    mac := hmac.New(sha256.New, []byte(secret))
    mac.Write(body)
    expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
    return hmac.Equal([]byte(expected), []byte(header))
}
```

A `2xx` response marks the delivery done. Anything else is a failure: `5xx`, `408`, `429`, network errors and `3xx` retry with backoff; other `4xx` responses are treated as permanent and go directly to the DLQ.

## Delivery semantics

| Situation | What happens | How it is proven |
|---|---|---|
| Subscriber returns `2xx` | Delivery becomes `delivered`; `attempts` increments; `delivered_at` is recorded | `TestWorkerDeliversSignedWebhook` |
| Subscriber returns `500` | Attempt is counted, error stored, next attempt scheduled with exponential backoff | `TestWorkerRetriesDeadLettersAndReplay` |
| Subscriber returns `400` / `404` | No retries; delivery goes straight to `dlq` | `TestWorkerDeadLettersPermanent4xxWithoutRetry` |
| Attempts reach `-max-attempts` | Delivery moves to `dlq` with `dead_at`, `last_status`, `last_error`; worker ignores it until replayed | `TestWorkerRetriesDeadLettersAndReplay` |
| Operator calls replay on a DLQ row | Status returns to `pending`, attempts reset to 0, `replays` increments, next worker pass delivers it | `TestWorkerRetriesDeadLettersAndReplay`, `TestAPIReplayDLQAndMetrics` |
| Worker crashes after claiming | Lease expires; the next claim resets the row to `pending` and delivers it again | `TestLeaseExpiryRecovery` |
| Process crashes after sending but before marking delivered | The same delivery is sent again after lease expiry — consumers must dedupe | Documented at-least-once trade-off (see ADR) |
| Same idempotency key posted twice | Original event returned; no new event or deliveries | `TestCreateEventFanOutAndIdempotency`, `TestAPICreateEventValidationIdempotencyAndQueries` |
| Subscriber returns a redirect | Redirect is not followed; the `3xx` counts as a failed attempt | `TestWorkerDoesNotFollowRedirects` |
| Subscription deleted | Pending/failed deliveries cascade away | `TestReplayRulesAndSubscriptionCascade` |

Relay is **at-least-once, not exactly-once**. Exactly-once delivery over arbitrary HTTP endpoints is not possible without cooperation from the consumer; a crash between the remote `2xx` and the local commit will cause a duplicate. Consumers should treat `X-Relay-Delivery-ID` (or the event ID) as an idempotency key.

## Configuration

Every flag has an environment variable fallback.

| Flag | Environment | Default | Notes |
|---|---|---|---|
| `-addr` | `RELAY_ADDR` | `:8080` | HTTP listen address |
| `-db` | `RELAY_DB` | `relay.db` | SQLite path (WAL mode, foreign keys on) |
| `-api-key` | `RELAY_API_KEY` | `dev-key` | Bearer token for `/v1/*`; the default logs a warning |
| `-worker` | `RELAY_WORKER` | `true` | Run the delivery worker in this process |
| `-interval` | `RELAY_INTERVAL` | `500ms` | Worker poll interval |
| `-max-attempts` | `RELAY_MAX_ATTEMPTS` | `5` | Attempts before automatic DLQ |
| `-backoff-base` | `RELAY_BACKOFF_BASE` | `2s` | First retry delay |
| `-backoff-max` | `RELAY_BACKOFF_MAX` | `5m` | Retry delay cap |
| `-lease` | `RELAY_LEASE` | `30s` | Claim lease; expired leases are recovered |
| `-batch-size` | `RELAY_BATCH_SIZE` | `25` | Deliveries claimed per pass (1–500) |
| `-request-timeout` | `RELAY_REQUEST_TIMEOUT` | `10s` | Per-attempt webhook timeout |

The webhook sink has its own flags: `-addr` (default `:9099`), `-secret`, and `-fail-first`.

## Run with Docker

```bash
RELAY_API_KEY=change-me docker compose up --build
```

This starts `relay` on `:8080` and `webhook-sink` on `:9099`; from inside the Compose network, register the subscriber URL as `http://sink:9099/webhook`. The image is a multi-stage Alpine build with a non-root user and a `/data` volume for SQLite. The Dockerfile and Compose file are provided for reproducibility; local verification in this repository was performed with the native Go toolchain.

## Testing

```bash
go test ./...            # 14 test functions (18 cases including 5 subtests)
go test -race ./...      # race detector
go vet ./...
```

Verified on 30 December 2026 with Go 1.27.5 (module targets Go 1.24):

- `go test ./...` — **ok** (`internal/relay`, 14 test functions / 18 cases including 5 status-class subtests)
- `go test -race ./...` — **ok**
- `go vet ./...` — clean
- End-to-end smoke: `webhook-sink -fail-first 1` → first attempt `500` → retry after backoff → `200` → delivery `delivered` with `attempts: 2`; metrics reflected `relay_delivery_attempts_total 2`

The tests use real SQLite databases in `t.TempDir()` and real `httptest` servers; there are no mocked stores. They cover fan-out, idempotency, leases, retries, DLQ, replay, HMAC signing, header correctness, redirect refusal, cascade deletion, JSON validation, auth and metrics.

## Project layout

```text
cmd/
  relay/            main binary: flags/env, HTTP server, worker, graceful shutdown
  webhook-sink/     local subscriber for demos: verifies HMAC, logs payloads, can fail first N calls
internal/relay/
  store.go          SQLite schema, events, subscriptions, deliveries, claims, replay, stats
  worker.go         claim → sign → POST → mark delivered / retry / DLQ
  api.go            HTTP handlers, auth middleware, validation, metrics
  *_test.go         14 test functions against real SQLite and httptest
docs/adr/
  0001-outbox-and-delivery-semantics.md
Dockerfile          multi-stage Alpine image (relay + webhook-sink)
docker-compose.yml  relay + sink demo stack
Makefile            run, sink, test, test-race, vet, build, fmt
.github/workflows/  CI: gofmt check, go vet, go test -race, go build
```

## Design decisions and honest limitations

- **SQLite, one writer.** `SetMaxOpenConns(1)` plus short write transactions keeps the outbox atomic and makes tests deterministic. This is a single-process worker design. Running several relay instances against the same SQLite file is not recommended; the production path is a Postgres store using `SELECT … FOR UPDATE SKIP LOCKED`, which the `Store` boundary is ready for.
- **Sequential delivery per pass.** A batch is delivered one request at a time, so a slow subscriber delays others in the same batch up to `-request-timeout`. Bounded concurrency is the next improvement.
- **Secrets at rest.** Subscription secrets are stored in plaintext in the SQLite file so the worker can compute HMACs. In production, encrypt them or load them from a secrets manager. The API never returns secrets after creation.
- **Single static API key.** Relay is not a multi-tenant control plane. Put it behind TLS and a reverse proxy with rate limiting; the default `dev-key` is for local use only.
- **Snapshot fan-out.** Subscriptions only receive events created after they were registered; there is no backfill of historical events.
- **No exactly-once claim.** Duplicates are possible on crash/timeout; consumers must dedupe by `X-Relay-Delivery-ID`.
- **No automatic DLQ discard.** Dead letters stay until replayed or the subscription is deleted; there is no retention policy yet.

## License

[MIT](LICENSE) © 2026 David Kuro Zipamone
