# Hermes — Event-Driven Notification System

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
![Tests](https://img.shields.io/badge/tests-passing-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue)

**Repository:** https://github.com/Ishita-coder27/hermes

A production-grade notification platform in Go, built to demonstrate the *hard* parts of
asynchronous backend engineering: **delivery guarantees, idempotency, dead-letter handling,
retries with backoff, fan-out, ordering, backpressure, circuit-breaker failover, and
observability** — not a thin wrapper around a broker and a delivery vendor.

Accepts events (`order.shipped`, `password.reset`, …) and reliably fans them out to multiple
channels (email, SMS, push, in-app) per user preference, with **at-least-once delivery + idempotent
consumers → effectively-once processing**, automatic retries, DLQ, and multi-dimension rate limiting.

Full architecture, trade-offs, and the 8-week plan: [`docs/DESIGN.md`](docs/DESIGN.md).

## Why it's interesting (the anti-wrapper bar)

Everything below is implemented and covered by tests — this is what separates real messaging
infrastructure from a Kafka-plus-Twilio demo:

| Guarantee | Where | Test |
|---|---|---|
| At-least-once + **idempotent consumers** (effectively-once) | `internal/worker`, `internal/idempotency` | `TestCrashNoDuplicateSideEffect` |
| **Ack only after** durable outcome; crashed in-flight msgs reclaimed | `internal/worker`, `internal/broker/memory` (`Claim`) | `TestConsumeAckClaim`, chaos |
| **Transactional outbox** (DB write ≠ broker publish) | `cmd/hermes` relay, `internal/store` | end-to-end run |
| **DLQ** after exhausted/terminal | `internal/worker` | `TestRetryThenDLQ`, `TestTerminalErrorStraightToDLQ` |
| **Per-error-class retry** (retryable vs terminal) + backoff/jitter | `internal/retry` | `TestClassify`, `TestBackoffCapAndJitter` |
| **Per-user ordering** via hashed partition streams | `internal/dispatch`, `internal/model` | — |
| **Backpressure** (pull-based, bounded) + **rate limiting** (token bucket) | `internal/ratelimit`, `internal/worker` | `TestRateLimitReschedulesNotDrops` |
| **Circuit-breaker provider failover** | `internal/breaker`, `internal/provider` | `TestBreakerOpensAndRecovers` |
| **No-loss / no-duplicate under chaos** | `test/chaos` | `TestNoLossNoDuplicateUnderChaos` |
| Prometheus metrics + traceable pipeline | `internal/obs` | `/metrics` endpoint |

**Chaos result:** 500 events processed under randomized worker crashes → **500 unique deliveries,
0 lost, 0 duplicated** (160 crash-induced redeliveries correctly deduped).

## Design choice: broker behind an interface

Everything sits behind interfaces (`broker.Broker`, `store.Store`, `idempotency.Store`,
`provider.Provider`). The default implementations are **in-memory but faithfully model Redis
Streams consumer-group semantics** (pending-entries list, `XAUTOCLAIM`-style reclaim, delivery
counts) — so the full system runs and every guarantee is proven with fast `go test -race`, no
Docker required. The **Redis Streams broker** (`internal/broker/redisstream`), **Redis
idempotency store** (`internal/idempotency/redisidem`), and **Postgres store**
(`internal/store/postgres`) implement the identical interfaces for real multi-process
deployment. This is deliberate: Redis Streams forces the reliability logic to live in Hermes
(hand-built ack/claim/retry/DLQ via `XADD`/`XREADGROUP`/`XACK`/`XAUTOCLAIM`) rather than being
hidden by the broker.

## Run it (no dependencies)

```bash
go run ./cmd/hermes          # starts ingest + relay + dispatcher + workers in one process
```

```bash
# send an event
curl -X POST localhost:8080/events -H 'Content-Type: application/json' \
  -d '{"type":"order.shipped","user_id":"u1","payload":{"name":"Ishita","order":"A-42"}}'

curl "localhost:8080/feed?user=u1"   # in-app feed projection
curl localhost:8080/metrics          # Prometheus metrics
```

## Test

```bash
go test ./... -race        # unit + worker-contract + chaos, all green (no infra needed)
```

## Run on real infrastructure (Redis Streams + Postgres)

```bash
make up          # start redis, postgres, prometheus, grafana (Docker)
make itest       # integration tests against real Redis + Postgres
make run-infra   # run the server backed by Redis Streams + Postgres
```

`cmd/hermes` selects backends at startup: with `HERMES_REDIS_ADDR` and `HERMES_PG_DSN` set it
uses Redis Streams + Postgres (multi-process-capable); otherwise the in-memory backends. The
integration tests (`test/integration`) skip automatically when those env vars are absent.

## Layout

```
cmd/hermes/      all-in-one runnable server (in-memory backends)
cmd/ingest/      standalone HTTP ingest service shape
internal/
  broker/        Broker interface + memory/ (Redis-Streams-semantics) impl
  worker/        delivery engine: idempotency, retry, DLQ, rate-limit, failover
  dispatch/      event fan-out to per-channel partition streams
  store/         event log, outbox, delivery history, prefs, templates, feed projection
  idempotency/   dedup keys (effectively-once)
  provider/      Provider interface + mock w/ injectable failure + breaker-guarded Set
  breaker/ ratelimit/ retry/ obs/   reliability + observability primitives
deploy/          docker-compose (postgres, redis, prometheus, grafana), prometheus config
test/chaos/      no-loss / no-duplicate assertion under randomized crashes
docs/DESIGN.md   architecture, guarantees, data model, build plan, interview notes
```

## Roadmap

- [x] Redis Streams `broker.Broker` adapter (`internal/broker/redisstream`) + integration tests
- [x] Redis idempotency store (`internal/idempotency/redisidem`) for cross-process dedup
- [x] Postgres `store.Store` adapter — event log, transactional outbox, projections (`internal/store/postgres`)
- [ ] Real provider adapters (SendGrid / Twilio / FCM) behind the existing `Provider` interface
- [ ] Kafka adapter as the second `Broker` implementation (native partition ordering)
- [ ] OpenTelemetry tracing + Grafana dashboards
- [ ] Load benchmark on real infra (throughput, p50/p95/p99) + published results

The core engineering and the Redis/Postgres adapters are complete and covered by tests; the
remaining items are additional adapters behind interfaces that already exist.

## License

MIT — see [LICENSE](LICENSE).
