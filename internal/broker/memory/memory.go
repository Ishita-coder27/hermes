// Package memory is an in-process Broker that faithfully models Redis Streams
// consumer-group semantics: monotonic entry ids, per-group cursors, a
// pending-entries list (PEL) of delivered-but-unacked messages, delivery
// counts, and idle-based reclaim (the analogue of XAUTOCLAIM). It lets the full
// pipeline and its crash-recovery guarantees be tested without external infra;
// the Redis adapter implements the identical contract.
package memory

import (
	"context"
	"sync"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker"
)

type entry struct {
	id      string
	payload []byte
}

type pending struct {
	entry       entry
	consumer    string
	deliveries  int
	deliveredAt time.Time
}

type group struct {
	cursor int                 // index into stream.entries of next new message
	pel    map[string]*pending // unacked messages owned by consumers
}

type stream struct {
	entries []entry
	groups  map[string]*group
}

// Broker is a thread-safe in-memory message broker.
type Broker struct {
	mu      sync.Mutex
	streams map[string]*stream
	seq     int64
	now     func() time.Time
}

// New builds an empty in-memory broker.
func New() *Broker {
	return &Broker{
		streams: make(map[string]*stream),
		now:     time.Now,
	}
}

var _ broker.Broker = (*Broker)(nil)

func (b *Broker) streamLocked(name string) *stream {
	s := b.streams[name]
	if s == nil {
		s = &stream{groups: make(map[string]*group)}
		b.streams[name] = s
	}
	return s
}

func (b *Broker) groupLocked(s *stream, name string) *group {
	g := s.groups[name]
	if g == nil {
		g = &group{pel: make(map[string]*pending)}
		s.groups[name] = g
	}
	return g
}

// Publish appends payload and returns its monotonic id.
func (b *Broker) Publish(_ context.Context, streamName string, payload []byte) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	id := itoa64(b.seq) + "-0"
	s := b.streamLocked(streamName)
	// copy payload so callers can reuse their buffer
	cp := make([]byte, len(payload))
	copy(cp, payload)
	s.entries = append(s.entries, entry{id: id, payload: cp})
	return id, nil
}

// Consume delivers up to n new messages to consumer within group, moving them
// into the group's PEL (delivery count 1) until Ack'd or reclaimed.
func (b *Broker) Consume(_ context.Context, streamName, groupName, consumer string, n int) ([]broker.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.streamLocked(streamName)
	g := b.groupLocked(s, groupName)

	var out []broker.Message
	for g.cursor < len(s.entries) && len(out) < n {
		e := s.entries[g.cursor]
		g.cursor++
		g.pel[e.id] = &pending{entry: e, consumer: consumer, deliveries: 1, deliveredAt: b.now()}
		out = append(out, broker.Message{ID: e.id, Payload: e.payload, Deliveries: 1})
	}
	return out, nil
}

// Ack removes a message from the group's PEL.
func (b *Broker) Ack(_ context.Context, streamName, groupName, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.streamLocked(streamName)
	g := b.groupLocked(s, groupName)
	delete(g.pel, id)
	return nil
}

// Claim reassigns up to n PEL messages idle at least minIdleMs to consumer,
// incrementing their delivery count. This is how a message owned by a crashed
// consumer gets redelivered.
func (b *Broker) Claim(_ context.Context, streamName, groupName, consumer string, minIdleMs int64, n int) ([]broker.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.streamLocked(streamName)
	g := b.groupLocked(s, groupName)

	now := b.now()
	var out []broker.Message
	for _, p := range g.pel {
		if len(out) >= n {
			break
		}
		if now.Sub(p.deliveredAt).Milliseconds() >= minIdleMs {
			p.consumer = consumer
			p.deliveries++
			p.deliveredAt = now
			out = append(out, broker.Message{ID: p.entry.id, Payload: p.entry.payload, Deliveries: p.deliveries})
		}
	}
	return out, nil
}

// Len returns the number of entries in a stream (test/inspection helper).
func (b *Broker) Len(streamName string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.streams[streamName]
	if s == nil {
		return 0
	}
	return len(s.entries)
}

// Pending returns the PEL size for a stream/group (test/inspection helper).
func (b *Broker) Pending(streamName, groupName string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.streams[streamName]
	if s == nil {
		return 0
	}
	g := s.groups[groupName]
	if g == nil {
		return 0
	}
	return len(g.pel)
}

// Close is a no-op for the in-memory broker.
func (b *Broker) Close() error { return nil }

func itoa64(n int64) string {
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
