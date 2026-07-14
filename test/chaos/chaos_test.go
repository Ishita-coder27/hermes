// Package chaos exercises the full pipeline under randomized worker crashes and
// asserts the core guarantee: every accepted event produces exactly one
// effective delivery per channel — no loss, no duplicate side effect — even when
// consumers die mid-flight and messages must be reclaimed and reprocessed.
package chaos

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker/memory"
	"github.com/Ishita-coder27/hermes/internal/dispatch"
	"github.com/Ishita-coder27/hermes/internal/idempotency"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/store"
	"github.com/Ishita-coder27/hermes/internal/worker"
)

func TestNoLossNoDuplicateUnderChaos(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(42))

	const (
		numEvents = 500
		numUsers  = 25
		channel   = model.ChannelEmail
	)

	b := memory.New()
	st := store.NewMemory()
	st.SetDefaults(store.Preference{Channel: channel, Enabled: true}) // single channel keeps the ledger exact
	idem := idempotency.NewMemory()
	m := obs.NewMetrics()

	mock := provider.NewMock("email-primary")
	set := provider.NewSet(1000, time.Minute, mock)

	stream := model.DeliveryStream(channel, 0)
	const group, consumer = "g", "c1"
	w := worker.New(worker.Config{
		Channel: channel, Stream: stream, Group: group, Consumer: consumer, MaxAttempts: 3,
	}, b, st, idem, set, nil, m)
	w.SetSchedule(func(_ time.Duration, f func()) { f() })

	// fan out N events
	disp := &dispatch.Dispatcher{Broker: b, Store: st, Partitions: 1, Metrics: m}
	for i := 0; i < numEvents; i++ {
		ev := model.Event{
			ID:     "e" + itoa(i),
			Type:   "order.shipped",
			UserID: "u" + itoa(rng.Intn(numUsers)),
		}
		if err := disp.Dispatch(ctx, ev); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
	}
	if b.Len(stream) != numEvents {
		t.Fatalf("want %d tasks queued, got %d", numEvents, b.Len(stream))
	}

	// process with random crashes, then reclaim-and-recover until fully drained
	for iter := 0; iter < 100000; iter++ {
		msgs, _ := b.Consume(ctx, stream, group, consumer, 32)
		for _, msg := range msgs {
			switch rng.Intn(3) {
			case 0:
				// crash BEFORE processing: neither process nor ack
			case 1:
				// crash AFTER processing: side effect happens, ack lost
				_ = w.ProcessOne(ctx, msg)
			default:
				// normal: process and ack
				if w.ProcessOne(ctx, msg) {
					_ = b.Ack(ctx, stream, group, msg.ID)
				}
			}
		}

		// recovery pass: reclaim abandoned messages and process them cleanly
		claimed, _ := b.Claim(ctx, stream, group, "recover", 0, 64)
		for _, msg := range claimed {
			if w.ProcessOne(ctx, msg) {
				_ = b.Ack(ctx, stream, group, msg.ID)
			}
		}

		if len(msgs) == 0 && b.Pending(stream, group) == 0 {
			break
		}
	}

	if got := mock.SideEffects(); got != numEvents {
		t.Fatalf("NO-LOSS/NO-DUP violated: want %d unique deliveries, got %d", numEvents, got)
	}
	if got := m.DeadLettered.Load(); got != 0 {
		t.Fatalf("healthy provider should never dead-letter, got %d", got)
	}
	if got := b.Pending(stream, group); got != 0 {
		t.Fatalf("all messages must be acked at the end, %d still pending", got)
	}
	t.Logf("chaos ok: %d events, %d unique deliveries, %d provider calls, %d dedup hits",
		numEvents, mock.SideEffects(), mock.Calls(), m.DedupHits.Load())
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
