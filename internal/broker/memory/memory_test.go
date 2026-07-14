package memory_test

import (
	"context"
	"testing"

	"github.com/Ishita-coder27/hermes/internal/broker/memory"
)

func TestConsumeAckClaim(t *testing.T) {
	ctx := context.Background()
	b := memory.New()
	const s, g = "s", "g"

	for i := 0; i < 3; i++ {
		if _, err := b.Publish(ctx, s, []byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}

	msgs, _ := b.Consume(ctx, s, g, "c1", 2)
	if len(msgs) != 2 {
		t.Fatalf("want 2 consumed, got %d", len(msgs))
	}
	if b.Pending(s, g) != 2 {
		t.Fatalf("want 2 pending, got %d", b.Pending(s, g))
	}

	// ack the first
	if err := b.Ack(ctx, s, g, msgs[0].ID); err != nil {
		t.Fatal(err)
	}
	if b.Pending(s, g) != 1 {
		t.Fatalf("want 1 pending after ack, got %d", b.Pending(s, g))
	}

	// the third message is still new
	more, _ := b.Consume(ctx, s, g, "c1", 10)
	if len(more) != 1 {
		t.Fatalf("want 1 remaining new msg, got %d", len(more))
	}

	// reclaim everything idle >= 0ms to a new consumer; delivery count grows
	claimed, _ := b.Claim(ctx, s, g, "c2", 0, 10)
	if len(claimed) != 2 { // msgs[1] (never acked) + the third just consumed
		t.Fatalf("want 2 reclaimed, got %d", len(claimed))
	}
	for _, m := range claimed {
		if m.Deliveries < 2 {
			t.Fatalf("reclaimed msg should have delivery count >= 2, got %d", m.Deliveries)
		}
	}
}
