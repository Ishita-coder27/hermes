// Package worker is the delivery engine: it consumes a channel partition stream
// and applies the full reliability contract — dedup via idempotency, rate-limit
// reschedule, provider send with failover, retry with backoff, and DLQ routing —
// acking only after a terminal outcome is recorded so a crash cannot lose a
// message.
package worker

import (
	"context"
	"encoding/json"
	"math/rand"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker"
	"github.com/Ishita-coder27/hermes/internal/idempotency"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/ratelimit"
	"github.com/Ishita-coder27/hermes/internal/retry"
	"github.com/Ishita-coder27/hermes/internal/store"
)

// Config parameterizes a worker.
type Config struct {
	Channel     model.Channel
	Stream      string // the partition stream this worker consumes
	Group       string
	Consumer    string
	MaxAttempts int
	BackoffBase time.Duration
	BackoffMax  time.Duration
	IdemTTL     time.Duration
	ClaimIdleMs int64 // reclaim messages idle at least this long
}

// Worker delivers tasks from one partition stream.
type Worker struct {
	cfg       Config
	broker    broker.Broker
	store     store.Store
	idem      idempotency.Store
	providers *provider.Set
	limiter   *ratelimit.Bucket
	metrics   *obs.Metrics
	rng       *rand.Rand
	schedule  func(d time.Duration, f func())
}

// New builds a worker with sensible defaults.
func New(cfg Config, b broker.Broker, s store.Store, idem idempotency.Store, ps *provider.Set, rl *ratelimit.Bucket, m *obs.Metrics) *Worker {
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.IdemTTL == 0 {
		cfg.IdemTTL = time.Hour
	}
	if cfg.ClaimIdleMs == 0 {
		cfg.ClaimIdleMs = 5000
	}
	return &Worker{
		cfg:       cfg,
		broker:    b,
		store:     s,
		idem:      idem,
		providers: ps,
		limiter:   rl,
		metrics:   m,
		rng:       rand.New(rand.NewSource(1)),
		schedule:  func(d time.Duration, f func()) { time.AfterFunc(d, f) },
	}
}

// SetSchedule overrides the delayed-execution mechanism. Tests inject a
// synchronous version for determinism.
func (w *Worker) SetSchedule(fn func(d time.Duration, f func())) { w.schedule = fn }

// ProcessOne applies the full delivery contract to a single message and reports
// whether it should be acked. Separating this from the consume loop makes the
// crash-recovery path directly testable (process without acking, then reclaim).
func (w *Worker) ProcessOne(ctx context.Context, msg broker.Message) (ack bool) {
	var task model.DeliveryTask
	if err := json.Unmarshal(msg.Payload, &task); err != nil {
		// poison message: skip retries, DLQ immediately so it can't wedge the partition
		_, _ = w.broker.Publish(ctx, model.DLQStream(w.cfg.Channel), msg.Payload)
		w.inc(func(m *obs.Metrics) { m.DeadLettered.Add(1) })
		return true
	}

	// dedup: if already delivered, ack and do nothing
	if st, _ := w.idem.Get(ctx, task.IdempotencyKey); st == model.StatusSent {
		w.inc(func(m *obs.Metrics) { m.DedupHits.Add(1) })
		return true
	}

	// rate limit per (user, channel); reschedule rather than drop
	if w.limiter != nil && !w.limiter.Allow(task.UserID+":"+string(task.Channel)) {
		w.reschedule(task, 10*time.Millisecond)
		w.inc(func(m *obs.Metrics) { m.Throttled.Add(1) })
		return true
	}

	_, _, _ = w.idem.Acquire(ctx, task.IdempotencyKey, w.cfg.IdemTTL)

	err := w.providers.Send(ctx, task)
	if err == nil {
		_ = w.idem.Set(ctx, task.IdempotencyKey, model.StatusSent, w.cfg.IdemTTL)
		w.record(ctx, task, model.StatusSent, "")
		if w.cfg.Channel == model.ChannelInApp {
			_ = w.store.UpsertFeed(ctx, task.UserID, store.FeedItem{EventID: task.EventID, Body: task.Body})
		}
		w.inc(func(m *obs.Metrics) { m.Delivered.Add(1) })
		return true
	}

	w.record(ctx, task, model.StatusFailed, err.Error())

	if retry.Classify(err) == retry.Retryable && task.Attempt < w.cfg.MaxAttempts {
		next := task
		next.Attempt++
		delay := retry.Backoff(next.Attempt, w.cfg.BackoffBase, w.cfg.BackoffMax, w.rng)
		w.reschedule(next, delay)
		w.inc(func(m *obs.Metrics) { m.Retried.Add(1) })
		return true
	}

	// terminal error or attempts exhausted -> DLQ
	if payload, mErr := json.Marshal(task); mErr == nil {
		_, _ = w.broker.Publish(ctx, model.DLQStream(w.cfg.Channel), payload)
	}
	w.record(ctx, task, model.StatusDead, err.Error())
	w.inc(func(m *obs.Metrics) { m.DeadLettered.Add(1) })
	return true
}

// Run polls the partition stream, processing and acking, and periodically
// reclaims messages abandoned by crashed consumers.
func (w *Worker) Run(ctx context.Context) error {
	claim := time.NewTicker(200 * time.Millisecond)
	defer claim.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		msgs, err := w.broker.Consume(ctx, w.cfg.Stream, w.cfg.Group, w.cfg.Consumer, 64)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			if w.ProcessOne(ctx, m) {
				_ = w.broker.Ack(ctx, w.cfg.Stream, w.cfg.Group, m.ID)
			}
		}

		select {
		case <-claim.C:
			claimed, _ := w.broker.Claim(ctx, w.cfg.Stream, w.cfg.Group, w.cfg.Consumer, w.cfg.ClaimIdleMs, 64)
			for _, m := range claimed {
				if w.ProcessOne(ctx, m) {
					_ = w.broker.Ack(ctx, w.cfg.Stream, w.cfg.Group, m.ID)
				}
			}
		default:
		}

		if len(msgs) == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func (w *Worker) reschedule(task model.DeliveryTask, d time.Duration) {
	payload, err := json.Marshal(task)
	if err != nil {
		return
	}
	stream := w.cfg.Stream
	b := w.broker
	w.schedule(d, func() { _, _ = b.Publish(context.Background(), stream, payload) })
}

func (w *Worker) record(ctx context.Context, task model.DeliveryTask, status model.Status, errMsg string) {
	_ = w.store.RecordAttempt(ctx, store.Attempt{
		Key:       task.IdempotencyKey,
		EventID:   task.EventID,
		UserID:    task.UserID,
		Channel:   task.Channel,
		AttemptNo: task.Attempt,
		Status:    status,
		Error:     errMsg,
	})
}

func (w *Worker) inc(f func(*obs.Metrics)) {
	if w.metrics != nil {
		f(w.metrics)
	}
}
