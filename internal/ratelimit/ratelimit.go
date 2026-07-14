// Package ratelimit is a token-bucket limiter keyed by an arbitrary string,
// used for per-user, per-channel, and per-provider limits.
package ratelimit

import (
	"sync"
	"time"
)

// Bucket is a set of token buckets sharing a rate/burst, keyed by string.
// Safe for concurrent use.
type Bucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens map[string]float64
	last   map[string]time.Time
	now    func() time.Time
}

// New builds a limiter allowing ratePerSec sustained with the given burst.
func New(ratePerSec, burst float64) *Bucket {
	return &Bucket{
		rate:   ratePerSec,
		burst:  burst,
		tokens: make(map[string]float64),
		last:   make(map[string]time.Time),
		now:    time.Now,
	}
}

// Allow consumes one token for key, refilling by elapsed time first. Returns
// false when the bucket is empty (caller should reschedule, not drop).
func (b *Bucket) Allow(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	last, seen := b.last[key]
	if !seen {
		b.tokens[key] = b.burst
		last = now
	}
	elapsed := now.Sub(last).Seconds()
	b.tokens[key] = min(b.burst, b.tokens[key]+elapsed*b.rate)
	b.last[key] = now

	if b.tokens[key] >= 1 {
		b.tokens[key]--
		return true
	}
	return false
}

// SetNow overrides the clock. Used for deterministic tests and time simulation.
func (b *Bucket) SetNow(fn func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.now = fn
}
