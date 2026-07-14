// Package integration exercises the real Redis Streams broker and Postgres store
// adapters. It runs only when HERMES_REDIS_ADDR and HERMES_PG_DSN are set (via
// `make up`); otherwise it skips, so the default `go test ./...` needs no infra.
package integration

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Ishita-coder27/hermes/internal/broker/redisstream"
	"github.com/Ishita-coder27/hermes/internal/idempotency/redisidem"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/store"
	pg "github.com/Ishita-coder27/hermes/internal/store/postgres"
	"github.com/Ishita-coder27/hermes/internal/worker"
)

func envOrSkip(t *testing.T) (string, string) {
	addr := os.Getenv("HERMES_REDIS_ADDR")
	dsn := os.Getenv("HERMES_PG_DSN")
	if addr == "" || dsn == "" {
		t.Skip("set HERMES_REDIS_ADDR and HERMES_PG_DSN (make up) to run integration tests")
	}
	return addr, dsn
}

func uniq() string { return strconv.FormatInt(time.Now().UnixNano(), 36) }

func TestRedisBrokerRoundTrip(t *testing.T) {
	addr, _ := envOrSkip(t)
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	b := redisstream.NewFromClient(rdb)

	stream := "itest:" + uniq()
	const group = "g"
	if _, err := b.Publish(ctx, stream, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish(ctx, stream, []byte("b")); err != nil {
		t.Fatal(err)
	}

	msgs, err := b.Consume(ctx, stream, group, "c1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("want 2 consumed, got %d", len(msgs))
	}
	if err := b.Ack(ctx, stream, group, msgs[0].ID); err != nil {
		t.Fatal(err)
	}

	claimed, err := b.Claim(ctx, stream, group, "c2", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 {
		t.Fatalf("want 1 reclaimed (the unacked one), got %d", len(claimed))
	}
	if claimed[0].Deliveries < 2 {
		t.Fatalf("reclaimed delivery count should be >= 2, got %d", claimed[0].Deliveries)
	}
}

func TestPipelineRealBackends(t *testing.T) {
	addr, dsn := envOrSkip(t)
	ctx := context.Background()

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	b := redisstream.NewFromClient(rdb)
	idem := redisidem.NewFromClient(rdb)

	st, err := pg.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	user := "itest-user-" + uniq()
	if err := st.SeedPreference(ctx, user, store.Preference{Channel: model.ChannelEmail, Enabled: true}); err != nil {
		t.Fatal(err)
	}

	m := obs.NewMetrics()
	mock := provider.NewMock("email")
	set := provider.NewSet(1000, time.Minute, mock)

	stream := model.DeliveryStream(model.ChannelEmail, 0) + ":" + uniq()
	group := "w-" + uniq()
	w := worker.New(worker.Config{
		Channel: model.ChannelEmail, Stream: stream, Group: group, Consumer: "c1", MaxAttempts: 3,
	}, b, st, idem, set, nil, m)
	w.SetSchedule(func(_ time.Duration, f func()) { f() })

	pub := func(eventID string) model.DeliveryTask {
		task := model.DeliveryTask{
			IdempotencyKey: model.IdempotencyKey(eventID, user, model.ChannelEmail),
			EventID:        eventID, UserID: user, Channel: model.ChannelEmail, Attempt: 1, Body: "hello",
		}
		payload, _ := json.Marshal(task)
		if _, err := b.Publish(ctx, stream, payload); err != nil {
			t.Fatal(err)
		}
		return task
	}

	// 1) happy path: deliver once, persist a 'sent' attempt, set idempotency state
	t1 := pub("e-" + uniq())
	msgs, _ := b.Consume(ctx, stream, group, "c1", 10)
	if len(msgs) != 1 {
		t.Fatalf("want 1 msg, got %d", len(msgs))
	}
	if w.ProcessOne(ctx, msgs[0]) {
		_ = b.Ack(ctx, stream, group, msgs[0].ID)
	}
	if mock.SideEffects() != 1 {
		t.Fatalf("want 1 delivery, got %d", mock.SideEffects())
	}
	if s, _ := idem.Get(ctx, t1.IdempotencyKey); s != model.StatusSent {
		t.Fatalf("idempotency state should be sent, got %q", s)
	}

	// 2) crash + redelivery: process without ack, reclaim, reprocess -> deduped
	pub("e-" + uniq())
	msgs2, _ := b.Consume(ctx, stream, group, "c1", 10)
	if len(msgs2) != 1 {
		t.Fatalf("want 1 msg, got %d", len(msgs2))
	}
	_ = w.ProcessOne(ctx, msgs2[0]) // side effect happens; ack "lost"
	claimed, _ := b.Claim(ctx, stream, group, "c2", 0, 10)
	if len(claimed) != 1 {
		t.Fatalf("want 1 reclaimed, got %d", len(claimed))
	}
	if w.ProcessOne(ctx, claimed[0]) {
		_ = b.Ack(ctx, stream, group, claimed[0].ID)
	}
	if mock.SideEffects() != 2 {
		t.Fatalf("redelivery must not duplicate: want 2 side effects, got %d", mock.SideEffects())
	}
	if m.DedupHits.Load() < 1 {
		t.Fatal("expected a dedup hit on redelivery")
	}

	// 3) persistence check: a 'sent' attempt row exists in Postgres
	found := false
	for _, a := range st.Attempts(ctx) {
		if a.Key == t1.IdempotencyKey && a.Status == model.StatusSent {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected a persisted 'sent' delivery attempt in postgres")
	}
}
