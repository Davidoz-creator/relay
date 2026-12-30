# ADR 0001 — Transactional outbox and delivery semantics

- **Status:** Accepted
- **Date:** 2026-12-30
- **Context:** Webhook delivery from an HTTP handler that also writes to a database

## Context

When an application accepts an event and must both persist it and notify subscribers, doing those two things directly creates a dual-write problem:

- commit first, then send: a crash between the two loses the webhook forever;
- send first, then commit: a crash or rollback notifies subscribers about an event that never existed.

Retrying the HTTP call also raises the question of duplicate deliveries. Exactly-once delivery over arbitrary HTTP endpoints is not achievable without the subscriber participating, because the sender cannot atomically commit its own state and the remote side effect.

## Decision

1. **Outbox in the primary database.** `events` and one `deliveries` row per matching active subscription are inserted in the same SQLite transaction. There is no window in which an accepted event has no delivery obligations.
2. **Snapshot fan-out.** Subscriptions are matched when the event is accepted. A subscription created later does not receive historical events. This keeps an event's delivery set immutable and avoids surprise backfills.
3. **At-least-once delivery with leases.** A worker claims due rows by setting `status = 'in_flight'` and a `lease_until` timestamp. If the worker dies, the lease expires and the row returns to `pending`. A delivery may therefore be sent more than once, but it cannot be silently forgotten.
4. **Backoff and dead-letter queue.** Failed attempts increment `attempts` and schedule the next attempt with exponential backoff (`base × 2^(attempt-1)`, capped). Once attempts reach `max-attempts`, the row becomes `dlq` with `dead_at`, `last_status` and `last_error`. It is not retried automatically; an operator replays it explicitly.
5. **Permanent client errors do not retry.** `400`, `401`, `403`, `404`, `410`, `422` and similar responses move straight to the DLQ. `408` (timeout) and `429` (rate limited) remain retryable, as do `5xx`, network errors and redirects.
6. **No redirect following.** The HTTP client refuses redirects so a subscriber cannot bounce Relay to an unintended internal destination; a `3xx` counts as a failed attempt.
7. **Idempotent ingestion.** A non-empty idempotency key is unique on `events`. Repeating it returns the existing event and deliveries with `duplicate: true` rather than creating new work. Empty keys are not deduplicated.
8. **Signed payloads.** If a subscription has a secret, every attempt carries `X-Relay-Signature: sha256=<HMAC-SHA256(secret, raw body)>`. Consumers verify it with a constant-time comparison before trusting the payload.

## Consequences

- **Positive:** an accepted event is durable and eventually attempted; crashes and timeouts recover without manual intervention; failures are observable and replayable; consumers have stable IDs and signatures for deduplication and authenticity.
- **Negative:** consumers must deduplicate on `X-Relay-Delivery-ID` or event ID. A worker crash after the subscriber returns `2xx` but before the local status commit produces a duplicate. SQLite with a single pooled connection serializes writes and limits throughput; horizontal scaling requires a Postgres store with row-level locking.
- **Operational:** DLQ rows need monitoring and a retention policy; replay resets `attempts` to 0 and increments `replays`, so the attempts counter reflects the current budget rather than lifetime attempts. Metrics sum the current attempts field.

## Alternatives considered and rejected

- **Send webhooks inline from the request handler.** Simplest, but loses events on crash and couples request latency to subscriber latency. Rejected.
- **Database triggers or change-data-capture.** Strong option for a larger platform, but a trigger cannot make an outbound HTTP call and CDC adds infrastructure that is disproportionate for this scope. Rejected.
- **In-memory queue.** Loses accepted events on restart. Rejected.
- **Claiming exactly-once.** Impossible without subscriber-side transactional deduplication; claiming it would hide a failure mode. Rejected in favour of explicit at-least-once semantics.
- **Retrying every non-2xx response.** Retrying permanent `4xx` responses wastes attempts and delays an operator seeing the real problem. Rejected.
