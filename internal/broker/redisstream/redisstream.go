// Package redisstream implements broker.Broker on Redis Streams. It maps the
// Hermes contract onto XADD / XREADGROUP / XACK / XAUTOCLAIM and mirrors exactly
// the semantics of the in-memory broker: consumer groups own delivered-but-
// unacked messages in a pending-entries list, and Claim reclaims idle ones with
// an incremented delivery count.
package redisstream

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Ishita-coder27/hermes/internal/broker"
)

const payloadField = "p"

// Broker is a Redis-Streams-backed broker.
type Broker struct {
	rdb *redis.Client
}

// New builds a Broker from a Redis address (e.g. "localhost:6379").
func New(addr string) *Broker {
	return &Broker{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

// NewFromClient wraps an existing client (useful for tests).
func NewFromClient(c *redis.Client) *Broker { return &Broker{rdb: c} }

var _ broker.Broker = (*Broker)(nil)

// Ping verifies connectivity.
func (b *Broker) Ping(ctx context.Context) error { return b.rdb.Ping(ctx).Err() }

// Publish appends a payload via XADD and returns the entry id.
func (b *Broker) Publish(ctx context.Context, stream string, payload []byte) (string, error) {
	return b.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]any{payloadField: payload},
	}).Result()
}

// ensureGroup creates the consumer group at the stream head, tolerating BUSYGROUP.
func (b *Broker) ensureGroup(ctx context.Context, stream, group string) error {
	err := b.rdb.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// Consume reads up to n new messages via XREADGROUP (">"), placing them in the
// group PEL until Ack'd or reclaimed.
func (b *Broker) Consume(ctx context.Context, stream, group, consumer string, n int) ([]broker.Message, error) {
	if err := b.ensureGroup(ctx, stream, group); err != nil {
		return nil, err
	}
	res, err := b.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  []string{stream, ">"},
		Count:    int64(n),
		Block:    -1, // non-blocking
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, err
	}
	var out []broker.Message
	for _, s := range res {
		for _, m := range s.Messages {
			out = append(out, broker.Message{ID: m.ID, Payload: payloadOf(m), Deliveries: 1})
		}
	}
	return out, nil
}

// Ack acknowledges a message via XACK.
func (b *Broker) Ack(ctx context.Context, stream, group, id string) error {
	return b.rdb.XAck(ctx, stream, group, id).Err()
}

// Claim reclaims up to n messages idle at least minIdleMs via XAUTOCLAIM. The
// returned delivery count reflects Redis' own redelivery counter.
func (b *Broker) Claim(ctx context.Context, stream, group, consumer string, minIdleMs int64, n int) ([]broker.Message, error) {
	if err := b.ensureGroup(ctx, stream, group); err != nil {
		return nil, err
	}
	msgs, _, err := b.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   stream,
		Group:    group,
		Consumer: consumer,
		MinIdle:  time.Duration(minIdleMs) * time.Millisecond,
		Start:    "0",
		Count:    int64(n),
	}).Result()
	if err != nil {
		return nil, err
	}
	var out []broker.Message
	for _, m := range msgs {
		deliveries := deliveryCount(ctx, b.rdb, stream, group, m.ID)
		out = append(out, broker.Message{ID: m.ID, Payload: payloadOf(m), Deliveries: deliveries})
	}
	return out, nil
}

// Close closes the underlying client.
func (b *Broker) Close() error { return b.rdb.Close() }

func payloadOf(m redis.XMessage) []byte {
	if v, ok := m.Values[payloadField]; ok {
		if s, ok := v.(string); ok {
			return []byte(s)
		}
	}
	return nil
}

// deliveryCount looks up how many times a pending entry has been delivered so
// DLQ decisions can use it; falls back to 2 (a reclaim always means >= 2).
func deliveryCount(ctx context.Context, rdb *redis.Client, stream, group, id string) int {
	pend, err := rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: stream,
		Group:  group,
		Start:  id,
		End:    id,
		Count:  1,
	}).Result()
	if err == nil && len(pend) == 1 {
		return int(pend[0].RetryCount)
	}
	return 2
}
