package ratelimit_test

import (
	"sync"
	"testing"
	"time"

	"github.com/Ishita-coder27/hermes/internal/ratelimit"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func TestBucketBurstThenRefill(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	b := ratelimit.New(1, 2) // 1 token/sec, burst 2
	b.SetNow(clk.Now)

	if !b.Allow("u") || !b.Allow("u") {
		t.Fatal("burst of 2 should be allowed")
	}
	if b.Allow("u") {
		t.Fatal("third call should be throttled (bucket empty)")
	}

	clk.Advance(time.Second) // refill 1 token
	if !b.Allow("u") {
		t.Fatal("should allow after 1s refill")
	}
	if b.Allow("u") {
		t.Fatal("only one token refilled; second should throttle")
	}

	// independent keys have independent buckets
	if !b.Allow("other") {
		t.Fatal("distinct key should have its own bucket")
	}
}
