package breaker_test

import (
	"sync"
	"testing"
	"time"

	"github.com/Ishita-coder27/hermes/internal/breaker"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func TestBreakerOpensAndRecovers(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	b := breaker.New(2, 100*time.Millisecond)
	b.SetNow(clk.Now)

	if !b.Allow() {
		t.Fatal("fresh breaker should allow")
	}
	b.RecordFailure() // 1 consecutive, still closed
	if b.State() != breaker.Closed {
		t.Fatalf("want closed after 1 failure, got %s", b.State())
	}
	b.RecordFailure() // 2 -> open
	if b.State() != breaker.Open {
		t.Fatalf("want open after threshold, got %s", b.State())
	}
	if b.Allow() {
		t.Fatal("open breaker should reject within cooldown")
	}

	clk.Advance(150 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("breaker should allow a half-open probe after cooldown")
	}
	if b.State() != breaker.HalfOpen {
		t.Fatalf("want half-open, got %s", b.State())
	}

	// a failed probe re-opens
	b.RecordFailure()
	if b.State() != breaker.Open {
		t.Fatalf("failed probe should re-open, got %s", b.State())
	}

	// after cooldown, a successful probe closes it
	clk.Advance(150 * time.Millisecond)
	b.Allow()
	b.RecordSuccess()
	if b.State() != breaker.Closed {
		t.Fatalf("success should close breaker, got %s", b.State())
	}
}
