# Hermes — Design & Build Plan

An event-driven notification system engineered around the *hard* parts of asynchronous
backend work. The goal is not "send an email when something happens" — it is to demonstrate
**delivery guarantees, idempotency, dead-letter handling, retries, fan-out, ordering,
backpressure, and observability** at a level that generates 45–60 minutes of technical
interview discussion and reads as real infrastructure.

---

## 1. Goals & non-goals

**Goals**
- At-least-once delivery with **idempotent consumers** → *effectively-once* processing.
- Fan-out of one event to multiple channels (email, SMS, push, in-app) per user preferences.
- Survive worker/broker crashes under sustained load with **zero message loss** and **no
  duplicate side effects** beyond the idempotency guarantee — *proven* by a chaos harness.
- First-class observability: throughput, end-to-end latency percentiles, queue lag, DLQ rate.
- A documented load benchmark (msgs/sec, p50/p95/p99), in the honest-measurement spirit of
  HydraCache.

**Non-goals (explicitly cut to stay focused)**
- A polished end-user UI. A minimal dashboard for the in-app channel + Grafana is enough.
- Real paid provider accounts. Providers are **simulated** with injectable latency/failure so
  failover and retry logic is exercised without cost. (Swapping in a real SendGrid/Twilio
  adapter is a 1-file change and is documented, not required.)
- Multi-region / geo-replication. Out of scope; mentioned as a "what I'd do next".

---

## 2. What this proves (and how it differs from my other projects)

This fills the one genuine gap in my portfolio: **event-driven / message-queue / async-worker
architecture.** HydraCache is a from-scratch distributed store (AP). CodeVanta is *synchronous*
real-time collaboration (WebSocket/CRDT). Hermes is **asynchronous messaging at scale** — a
different discipline entirely.

**Differentiation from CodeVanta (critical — must not read as "another WebSocket app"):**
CodeVanta is about *synchronous, low-latency, human-in-the-loop* edit sync. Hermes is about
*asynchronous, decoupled, machine-to-machine* delivery with durability guarantees. The
WebSocket in Hermes is just *one* of four delivery channels and is the least important part;
the story is the broker, the workers, and the guarantees. Framing everywhere should say
"queue / worker fleet / delivery guarantee," never "real-time collaboration."

---

## 3. Architecture

### 3.1 Components

| Component | Responsibility |
|---|---|
| **Ingest API** | Accepts events over HTTP. Validates, assigns an event id, persists to the event log, enqueues via the outbox. Returns fast (202). |
| **Outbox relay** | Reads unpublished rows from the Postgres outbox and publishes them to the broker. Guarantees the DB-write and the enqueue don't diverge. |
| **Dispatcher** | Consumes events, loads the recipient's channel **preferences** + **templates**, and fans out one *delivery task* per (user, channel). Applies quiet-hours and dedup. |
| **Channel workers** | One consumer-group pool per channel (email/SMS/push/in-app). Render → call provider adapter → record outcome → ack / retry / DLQ. |
| **In-app gateway** | WebSocket server for the in-app channel; also serves the per-user feed built from read projections. |
| **Scheduler** | Handles delayed / scheduled sends (e.g. "remind in 24h") via a time-ordered delay queue. |
| **Provider adapters** | Pluggable per-vendor senders behind a `Provider` interface, each with a circuit breaker. |

### 3.2 End-to-end data flow

```
                    ┌────────────┐
  event  ─HTTP─▶    │ Ingest API │ ── write event + outbox row (1 Postgres txn) ─▶ [Postgres]
                    └────────────┘
                                                                                     │
                    ┌──────────────┐   poll unpublished outbox rows                  │
                    │ Outbox relay │ ◀───────────────────────────────────────────────┘
                    └──────┬───────┘
                           │ XADD  (at-least-once publish)
                           ▼
                    ┌──────────────┐  events stream (consumer group)
                    │   Dispatcher │  load prefs + template, fan-out
                    └──────┬───────┘
             per-(user,channel) delivery tasks
        ┌──────────────┬──────────┴───────┬──────────────┐
        ▼              ▼                   ▼              ▼
   email stream    sms stream         push stream    in-app stream
        │              │                   │              │
   ┌────┴───┐     ┌────┴───┐          ┌────┴───┐    ┌─────┴────┐
   │ workers│     │ workers│          │ workers│    │ workers  │
   └────┬───┘     └────┬───┘          └────┬───┘    └────┬─────┘
        │ provider adapter (circuit breaker) + idempotent send │
        ▼                                                      ▼
   [record delivery attempt/status]                    [WebSocket push + feed projection]
        │
        └── exhausted retries ─▶ dead-letter stream ─▶ (replay tool / manual)
```

### 3.3 Key design decisions

**Broker: Redis Streams (primary), behind a `Broker` interface, with Kafka documented as the
scale alternative.**
- *Rationale:* Redis Streams gives consumer groups with **explicit** `XACK`, `XPENDING`,
  `XAUTOCLAIM`. That forces me to *hand-build* the reliability layer (claim stuck messages,
  count deliveries, move to DLQ, apply backoff) instead of getting it for free — which is
  exactly what keeps this from being a broker wrapper. It's also trivial to run locally
  (already needed for idempotency/rate-limit state) and adds no ops overhead.
- *Alternatives:* **Kafka** — best name recognition, native per-partition ordering and
  retention, but heavier to run and more "batteries included," which weakens the "I built the
  guarantees" story. **RabbitMQ** — excellent native DLX/routing but again hides the mechanics.
  The `Broker` interface means I can show a Kafka implementation as a second adapter and speak
  credibly to the trade-off in interviews.

**Event-sourced core.** The event log and delivery-attempt history are **append-only**; current
state (delivery status, in-app feed, unread counts) is a **projection** rebuilt from the log.
This absorbs ~70% of the transactional-integrity skillset (idempotency, replay, projections)
and makes "replay everything after a bad deploy" a real, demoable capability.

**Transactional outbox for publish reliability.** We cannot atomically write to Postgres *and*
`XADD` to Redis (no distributed txn). So Ingest writes the event **and** an `outbox` row in one
Postgres transaction; the Outbox relay publishes rows and marks them published. Publication is
at-least-once (a crash between publish and mark → republish), deduped downstream by event id.

**Sharded streams for per-user ordering.** A single consumer group parallelises across
consumers, which breaks ordering. To preserve **per-user order** where it matters, delivery
tasks are hashed to one of N partition streams (`deliver:email:{0..N-1}`) and each partition is
consumed by exactly one worker — the same model as a Kafka partition. Ordering is per-user, not
global (a deliberate ordering-vs-throughput trade-off).

### 3.4 Scale targets to design against
- Ingest: ~**2,000 events/sec** on a laptop; fan-out ratio ~3 channels ⇒ ~6,000 delivery tasks/sec.
- End-to-end delivery latency budget: **p99 < 500 ms** with healthy providers.
- Consumer lag alert threshold: **> 5,000** pending per stream.
- Zero message loss / zero double side-effect across **≥ 50,000 tasks** during a chaos run.

---

## 4. Delivery guarantees & correctness core *(the heart — where depth lives)*

1. **Delivery semantics = at-least-once + idempotent consumers.** True end-to-end exactly-once
   is **impossible** here: the provider call and the local `XACK` are two separate operations
   with no shared transaction, so a crash between them forces a redelivery. We embrace
   at-least-once and make *processing* effectively-once via idempotency. Be ready to say this
   sentence in an interview verbatim — it's the #1 thing that separates signal from wrapper.

2. **Idempotency keys.** Each delivery task carries a deterministic key
   `hash(event_id, user_id, channel)`. Before sending, the worker does an atomic
   `SET key state=inflight NX EX <ttl>` in Redis. Terminal outcomes flip it to `sent`/`failed`.
   A redelivery that sees `sent` acks immediately and does nothing. Where the provider supports
   it, the *same* key is passed as the provider's idempotency token so even a duplicate network
   send is deduped provider-side.

3. **Ack / offset handling.** Workers `XREADGROUP` → process → `XACK` **only after** a terminal
   outcome is durably recorded. Crash before `XACK` ⇒ the message remains in the PEL and is
   reclaimed by `XAUTOCLAIM` after an idle threshold ⇒ redelivery (safe, thanks to idempotency).

4. **Retries.** Exponential backoff with **jitter** (`base * 2^attempt ± rand`), capped, with a
   **per-error-class policy**: transient (timeout, 5xx, breaker-open) = retry; terminal
   (invalid address, 4xx) = straight to DLQ, no retries wasted. Attempt count travels with the
   task; a re-enqueue to a *delay stream* implements the wait without blocking a worker.

5. **Dead-letter queue.** After `maxAttempts`, the task is moved to `dlq:<channel>` with the full
   error trail. A **replay tool** re-injects DLQ items (all, or filtered) after a fix — and a DLQ
   spike is a first-class alert.

6. **Poison messages** (un-parseable / render failures) skip retries and DLQ immediately with a
   captured payload, so one bad message can't wedge a partition.

7. **Backpressure.** Consumers are **pull-based** (`XREADGROUP COUNT=n`) so a slow worker simply
   pulls less; streams are bounded (`XADD MAXLEN~`) and rising lag triggers autoscaling of
   worker goroutines up to a cap. No unbounded in-memory buffering.

8. **Rate limiting, three dimensions.** Per-user (don't spam a person), per-channel, and
   per-provider quota (respect a vendor's TPS). Token-bucket in Redis (reuse the CAS idea from
   HydraCache). A throttled task is re-scheduled, not dropped.

9. **Provider failover.** Each channel has ordered providers, each wrapped in a **circuit
   breaker** (closed → open on error threshold → half-open probe). Breaker-open = instant
   failover to the next provider; all-open = retry/DLQ path.

---

## 5. Data model (Postgres)

```sql
-- Append-only event log (source of truth)
CREATE TABLE events (
  id             UUID PRIMARY KEY,
  type           TEXT NOT NULL,             -- e.g. 'order.shipped'
  payload        JSONB NOT NULL,
  dedup_key      TEXT,                      -- optional caller-supplied idempotency
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_events_dedup ON events(dedup_key) WHERE dedup_key IS NOT NULL;

-- Transactional outbox (written in the same txn as the event)
CREATE TABLE outbox (
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id       UUID NOT NULL REFERENCES events(id),
  published_at   TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

-- Per-(user,channel) delivery attempt history (append-only)
CREATE TABLE delivery_attempts (
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  idempotency_key TEXT NOT NULL,            -- hash(event_id,user_id,channel)
  event_id       UUID NOT NULL,
  user_id        UUID NOT NULL,
  channel        TEXT NOT NULL,
  provider       TEXT,
  attempt_no     INT NOT NULL,
  status         TEXT NOT NULL,             -- inflight|sent|failed|dead
  error          TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_attempts_key ON delivery_attempts(idempotency_key);

-- Templates (versioned)
CREATE TABLE templates (
  id             UUID PRIMARY KEY,
  name           TEXT NOT NULL,
  channel        TEXT NOT NULL,
  version        INT  NOT NULL,
  body           TEXT NOT NULL,             -- with {{placeholders}}
  UNIQUE(name, channel, version)
);

-- User channel preferences + quiet hours
CREATE TABLE preferences (
  user_id        UUID NOT NULL,
  channel        TEXT NOT NULL,
  enabled        BOOLEAN NOT NULL DEFAULT true,
  quiet_start    TIME,                      -- local quiet window
  quiet_end      TIME,
  tz             TEXT NOT NULL DEFAULT 'UTC',
  PRIMARY KEY(user_id, channel)
);

-- Read projection: in-app feed (rebuilt from delivery_attempts)
CREATE TABLE inapp_feed (
  user_id        UUID NOT NULL,
  event_id       UUID NOT NULL,
  body           TEXT NOT NULL,
  read           BOOLEAN NOT NULL DEFAULT false,
  created_at     TIMESTAMPTZ NOT NULL,
  PRIMARY KEY(user_id, event_id)
);
```

Idempotency keys and rate-limiter/dedup state live in **Redis** (fast, TTL'd), with Postgres as
the durable audit trail.

---

## 6. Observability & the chaos/load harness

- **Metrics (Prometheus):** ingest/delivery throughput, end-to-end latency p50/p95/p99, per-stream
  consumer lag, DLQ rate, retry rate, dedup hits, per-provider success rate + breaker state.
- **Tracing:** an OpenTelemetry trace/correlation id is generated at ingest and threaded through
  every log line and span to delivery — so one notification is followable end-to-end.
- **Grafana dashboards:** pipeline throughput, latency heatmap, lag per stream, DLQ/retry, provider health.
- **Chaos + load harness (the credibility centerpiece):** a `k6`/Go load driver pushes sustained
  traffic while a chaos script randomly SIGKILLs workers and the broker container. Success
  criterion, asserted automatically: **every accepted event results in exactly one effective
  delivery per enabled channel** (count sent side-effects against a ledger), i.e. no loss and no
  duplicate side-effect — with results and a root-cause writeup committed to `/docs`.

---

## 7. Depth checklist — the anti-wrapper bar

Every item below is a thing an interviewer can probe; missing them is what makes a project read
as a wrapper.

- [ ] **At-least-once + idempotent consumer** with a real Redis idempotency key covering the
      crash-after-send window. *Why: the single most important correctness property.*
- [ ] **Ack only after durable outcome**, with `XAUTOCLAIM` reclaim of crashed in-flight msgs.
      *Why: proves no-loss on worker crash.*
- [ ] **Transactional outbox.** *Why: proves you understand you can't 2-phase-commit PG+Redis.*
- [ ] **DLQ + working replay tool.** *Why: operational maturity, not just happy path.*
- [ ] **Per-error-class retry** (retryable vs terminal) with backoff+jitter. *Why: naive retry
      storms are an instant red flag.*
- [ ] **Per-user ordering via sharded streams**, with the ordering-vs-throughput trade-off
      articulated. *Why: shows you understand partitioning.*
- [ ] **Backpressure** via bounded pull + lag-driven scaling. *Why: separates toy from system.*
- [ ] **Circuit-breaker provider failover.** *Why: real delivery infra is multi-vendor.*
- [ ] **Chaos test that asserts no-loss/no-dup under killed processes.** *Why: this is the
      HydraCache-tier evidence that makes claims believable.*
- [ ] **Metrics + traceable single-notification path.** *Why: "how would you debug a stuck
      notification?" has a real answer.*

---

## 8. Build plan (~8 weeks, ~15–20 hrs/wk)

Principle: **thin vertical slice first, then layer depth.** Always keep it demoable.

| Week | Theme | Deliverables | Milestone |
|---|---|---|---|
| **1** | Vertical slice | Ingest API (persist event), Redis Streams `Broker` iface + impl, one dispatcher, one **mock email worker**, delivery_attempts table | `POST /events` → a "sent" row appears end-to-end |
| **2** | Guarantees v1 | Idempotency keys, ack-after-outcome, `XAUTOCLAIM` reclaim; kill a worker mid-send and show no double-send | Crash a worker → still exactly one effective send |
| **3** | Retries + DLQ | Backoff+jitter, per-error-class policy, delay stream, `dlq:*` + replay CLI | Failing provider → retries → DLQ → replay works |
| **4** | Fan-out + prefs | Dispatcher fan-out to N channels, preferences + quiet hours, templates, all four channel workers (mock providers) | One event → email+sms+push+in-app per prefs |
| **5** | Ordering + backpressure | Sharded partition streams, one-consumer-per-partition, bounded streams, lag-driven worker scaling | Per-user order preserved under load |
| **6** | Rate limit + failover | 3-dimension token buckets, multi-provider circuit-breaker failover | Throttling + automatic vendor failover demoed |
| **7** | Observability + in-app | Prometheus metrics, OTel tracing, Grafana dashboards, WebSocket gateway + feed projection | Trace one notification end-to-end in Grafana |
| **8** | Chaos + benchmark | Load driver, chaos harness, no-loss/no-dup assertion, benchmark numbers + root-cause docs, README | Committed benchmark + "0 lost / 0 dup across 50k" |

**If behind, cut in this order:** push channel → scheduler → Kafka second adapter → in-app UI
polish. **Never cut:** idempotency, ack-after-outcome, DLQ, or the chaos test — those *are* the project.

---

## 9. Interview talking points (trade-offs to defend)

- **At-least-once vs exactly-once** — why exactly-once end-to-end is impossible across a 3rd-party
  provider, and how idempotent consumers get you effectively-once.
- **Redis Streams vs Kafka vs RabbitMQ** — ops cost vs native ordering/retention vs how much
  reliability you build yourself; why the `Broker` interface makes it swappable.
- **Ordering vs throughput** — global order (1 consumer) vs per-key order (sharded partitions) vs
  unordered (max parallelism).
- **Outbox vs dual-write** — why writing to DB and broker separately loses messages, and how the
  outbox fixes it at the cost of a relay + eventual publish.
- **Push vs pull consumers / backpressure** — why pull naturally applies backpressure.
- **Where idempotency state lives** — Redis TTL window vs Postgres durability, and the dedup
  accuracy vs storage-cost trade-off.

## 10. Resume bullets (fill in real numbers after week 8)

- *Built an event-driven notification platform in Go (Redis Streams, Postgres, Docker) delivering
  to 4 channels with **at-least-once + idempotent consumers**, DLQ-backed retries with
  backoff/jitter, and 3-dimension rate limiting; sustained **~X tasks/sec at p99 < Y ms**.*
- *Engineered no-loss delivery via a transactional outbox, ack-after-durable-outcome, and
  `XAUTOCLAIM` crash recovery; a chaos harness that SIGKILLs workers/broker under load proved
  **0 lost and 0 duplicate side-effects across 50k+ tasks**.*
- *Added per-user ordering through sharded partition streams and circuit-breaker multi-provider
  failover; full Prometheus/OpenTelemetry observability with end-to-end trace correlation.*

---

## 11. Repo layout

```
cmd/
  ingest/        # HTTP ingest API + outbox writer
  relay/         # outbox → broker relay
  dispatcher/    # fan-out to channel streams
  worker/        # channel worker (flag-selected channel)
  gateway/       # in-app WebSocket + feed API
  dlq/           # DLQ inspect/replay CLI
internal/
  broker/        # Broker interface + redisstream/ impl (+ kafka/ later)
  model/         # Event, DeliveryTask, enums
  store/         # Postgres access, outbox, projections
  idempotency/   # Redis idempotency keys
  ratelimit/     # token buckets
  retry/         # backoff + error classification
  breaker/       # circuit breaker
  provider/      # Provider interface + mock/ (+ real adapters)
  obs/           # metrics, tracing, logging
deploy/          # docker-compose, prometheus, grafana dashboards
test/
  load/          # k6/Go load driver
  chaos/         # kill/revive harness + no-loss assertion
docs/            # this file, benchmark results, RCA writeups
```
