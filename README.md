# Hermes — Event-Driven Notification System

A production-grade, high-throughput notification platform built to explore the hard parts of
asynchronous backend engineering: **delivery guarantees, idempotency, dead-letter queues,
retries with backoff, fan-out, ordering, backpressure, and observability** — not a thin
wrapper around a message broker and a delivery vendor.

> Status: 🚧 in active development. Architecture and build plan live in
> [`docs/DESIGN.md`](docs/DESIGN.md).

## What it does

Accepts events (e.g. `order.shipped`, `password.reset`) and reliably fans them out to multiple
delivery channels (email, SMS, push, in-app WebSocket) according to per-user preferences —
with at-least-once delivery, effectively-once processing via idempotent consumers, automatic
retries, dead-letter handling, and per-user/per-channel/per-provider rate limiting.

## Tech stack

- **Go** — ingestion API + worker fleet (goroutines/channels for concurrent consumers)
- **PostgreSQL** — event log (event-sourced), delivery status, templates, preferences
- **Redis** — idempotency keys, rate-limiter state, dedup windows
- **Message broker** — (finalized in `docs/DESIGN.md`)
- **Prometheus + Grafana** — metrics & dashboards
- **Docker Compose** — one-command local environment

## Quickstart

```bash
# bring up infra (postgres, redis, prometheus, grafana)
make up

# tear down
make down
```

Grafana → http://localhost:3000 · Prometheus → http://localhost:9090

## Repository layout

```
cmd/            # service entrypoints (ingest, dispatcher, worker, gateway)
internal/       # application packages (broker, store, idempotency, retry, dlq, ...)
deploy/         # docker-compose, prometheus config, grafana dashboards
docs/           # DESIGN.md — architecture, delivery guarantees, build plan
test/           # integration + chaos/load harness
```
