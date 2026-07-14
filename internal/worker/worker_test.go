package worker_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker/memory"
	"github.com/Ishita-coder27/hermes/internal/idempotency"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/ratelimit"
	"github.com/Ishita-coder27/hermes/internal/store"
	"github.com/Ishita-coder27/hermes/internal/worker"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

type rig struct {
	b      *memory.Broker
	st     *store.Memory
	idem   *idempotency.Memory
	m      *obs.Metrics
	w      *worker.Worker
	stream string
	group  string
	cons   string
}

func newRig(ch model.Channel, set *provider.Set, rl *ratelimit.Bucket) *rig {
	b := memory.New()
	st := store.NewMemory()
	idem := idempotency.NewMemory()
	m := obs.NewMetrics()
	stream := model.DeliveryStream(ch, 0)
	cfg := worker.Config{
		Channel: ch, Stream: stream, Group: "g", Consumer: "c1",
		MaxAttempts: 3, BackoffBase: 0, BackoffMax: 0,
	}
	w := worker.New(cfg, b, st, idem, set, rl, m)
	return &rig{b: b, st: st, idem: idem, m: m, w: w, stream: stream, group: "g", cons: "c1"}
}

func (r *rig) publish(t *testing.T, task model.DeliveryTask) {
	t.Helper()
	p, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.b.Publish(context.Background(), r.stream, p); err != nil {
		t.Fatal(err)
	}
}

// drain consumes and processes (with ack) until the delivery stream is empty.
func (r *rig) drain(ctx context.Context) {
	for i := 0; i < 10000; i++ {
		msgs, _ := r.b.Consume(ctx, r.stream, r.group, r.cons, 64)
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if r.w.ProcessOne(ctx, m) {
				_ = r.b.Ack(ctx, r.stream, r.group, m.ID)
			}
		}
	}
}

func task(ev, user string, ch model.Channel) model.DeliveryTask {
	return model.DeliveryTask{
		IdempotencyKey: model.IdempotencyKey(ev, user, ch),
		EventID:        ev, UserID: user, Channel: ch, Attempt: 1, Body: "hello",
	}
}

func TestDeliverySuccess(t *testing.T) {
	ctx := context.Background()
	mock := provider.NewMock("email")
	r := newRig(model.ChannelInApp, provider.NewSet(3, time.Minute, mock), nil)
	r.publish(t, task("e1", "u1", model.ChannelInApp))

	r.w.SetSchedule(func(_ time.Duration, f func()) { f() })
	r.drain(ctx)

	if r.m.Delivered.Load() != 1 {
		t.Fatalf("want 1 delivered, got %d", r.m.Delivered.Load())
	}
	if mock.SideEffects() != 1 {
		t.Fatalf("want 1 side effect, got %d", mock.SideEffects())
	}
	feed, _ := r.st.Feed(ctx, "u1")
	if len(feed) != 1 {
		t.Fatalf("in-app feed should have 1 item, got %d", len(feed))
	}
}

func TestCrashNoDuplicateSideEffect(t *testing.T) {
	ctx := context.Background()
	mock := provider.NewMock("email")
	r := newRig(model.ChannelEmail, provider.NewSet(3, time.Minute, mock), nil)
	r.publish(t, task("e1", "u1", model.ChannelEmail))

	// consume + process, but simulate a crash by NOT acking
	msgs, _ := r.b.Consume(ctx, r.stream, r.group, r.cons, 1)
	if len(msgs) != 1 {
		t.Fatalf("want 1 msg, got %d", len(msgs))
	}
	_ = r.w.ProcessOne(ctx, msgs[0]) // side effect happened; ack "lost"
	if r.b.Pending(r.stream, r.group) != 1 {
		t.Fatal("message should still be pending after simulated crash")
	}

	// another consumer reclaims the abandoned message and reprocesses it
	claimed, _ := r.b.Claim(ctx, r.stream, r.group, "c2", 0, 10)
	if len(claimed) != 1 {
		t.Fatalf("want 1 reclaimed, got %d", len(claimed))
	}
	if r.w.ProcessOne(ctx, claimed[0]) {
		_ = r.b.Ack(ctx, r.stream, r.group, claimed[0].ID)
	}

	if mock.SideEffects() != 1 {
		t.Fatalf("redelivery must not double the side effect: got %d", mock.SideEffects())
	}
	if r.m.DedupHits.Load() < 1 {
		t.Fatal("redelivery should have registered a dedup hit")
	}
}

func TestRetryThenDLQ(t *testing.T) {
	ctx := context.Background()
	// always fails transiently; high breaker threshold so it never short-circuits
	mock := provider.NewMock("email").WithFailFirst(100, "transient")
	r := newRig(model.ChannelEmail, provider.NewSet(1000, time.Minute, mock), nil)
	r.w.SetSchedule(func(_ time.Duration, f func()) { f() }) // immediate retries
	r.publish(t, task("e1", "u1", model.ChannelEmail))

	r.drain(ctx)

	if got := r.b.Len(model.DLQStream(model.ChannelEmail)); got != 1 {
		t.Fatalf("want 1 message in DLQ, got %d", got)
	}
	if r.m.Retried.Load() != 2 { // attempts 1->2->3, then DLQ
		t.Fatalf("want 2 retries, got %d", r.m.Retried.Load())
	}
	if r.m.DeadLettered.Load() != 1 {
		t.Fatalf("want 1 dead-lettered, got %d", r.m.DeadLettered.Load())
	}
	if r.m.Delivered.Load() != 0 {
		t.Fatalf("nothing should have been delivered, got %d", r.m.Delivered.Load())
	}
}

func TestTerminalErrorStraightToDLQ(t *testing.T) {
	ctx := context.Background()
	mock := provider.NewMock("email").WithFailFirst(1, "terminal")
	r := newRig(model.ChannelEmail, provider.NewSet(3, time.Minute, mock), nil)
	r.w.SetSchedule(func(_ time.Duration, f func()) { f() })
	r.publish(t, task("e1", "u1", model.ChannelEmail))

	r.drain(ctx)

	if got := r.b.Len(model.DLQStream(model.ChannelEmail)); got != 1 {
		t.Fatalf("want 1 in DLQ, got %d", got)
	}
	if r.m.Retried.Load() != 0 {
		t.Fatalf("terminal error must not be retried, got %d retries", r.m.Retried.Load())
	}
	if r.m.DeadLettered.Load() != 1 {
		t.Fatalf("want 1 dead-lettered, got %d", r.m.DeadLettered.Load())
	}
}

func TestRateLimitReschedulesNotDrops(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	mock := provider.NewMock("sms")
	rl := ratelimit.New(1, 1) // 1 token/sec, burst 1
	rl.SetNow(clk.Now)
	r := newRig(model.ChannelSMS, provider.NewSet(3, time.Minute, mock), rl)

	// deferred scheduler: collect rescheduled work so the test controls timing
	var deferred []func()
	r.w.SetSchedule(func(_ time.Duration, f func()) { deferred = append(deferred, f) })

	// two tasks for the same (user, channel): burst allows 1, the other throttles
	r.publish(t, task("e1", "u1", model.ChannelSMS))
	r.publish(t, task("e2", "u1", model.ChannelSMS))
	r.drain(ctx)

	if r.m.Delivered.Load() != 1 {
		t.Fatalf("burst 1 should deliver exactly 1, got %d", r.m.Delivered.Load())
	}
	if r.m.Throttled.Load() != 1 {
		t.Fatalf("one task should have been throttled, got %d", r.m.Throttled.Load())
	}
	if mock.SideEffects() != 1 {
		t.Fatalf("throttled task must not have been delivered yet, got %d", mock.SideEffects())
	}

	// time passes, token refills, rescheduled task runs and is delivered
	clk.Advance(2 * time.Second)
	for _, f := range deferred {
		f()
	}
	r.drain(ctx)

	if r.m.Delivered.Load() != 2 {
		t.Fatalf("throttled task should deliver after refill, got %d", r.m.Delivered.Load())
	}
	if mock.SideEffects() != 2 {
		t.Fatalf("want 2 distinct side effects after refill, got %d", mock.SideEffects())
	}
}
