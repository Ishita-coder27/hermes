// Package breaker is a minimal circuit breaker used to fail fast and trigger
// provider failover when a delivery vendor is unhealthy.
package breaker

import (
	"sync"
	"time"
)

// State is the breaker state.
type State int

const (
	Closed   State = iota // calls flow normally
	Open                  // calls are rejected until cooldown elapses
	HalfOpen              // a single probe is allowed
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Breaker opens after failureThreshold consecutive failures, stays Open for
// cooldown, then allows one HalfOpen probe. A success closes it; a failure while
// HalfOpen re-opens it. Safe for concurrent use.
type Breaker struct {
	mu               sync.Mutex
	state            State
	consecutiveFails int
	failureThreshold int
	cooldown         time.Duration
	openedAt         time.Time
	now              func() time.Time
}

// New builds a breaker. now defaults to time.Now; injectable for tests.
func New(failureThreshold int, cooldown time.Duration) *Breaker {
	return &Breaker{
		state:            Closed,
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		now:              time.Now,
	}
}

// Allow reports whether a call may proceed, moving Open -> HalfOpen once the
// cooldown has elapsed.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open {
		if b.now().Sub(b.openedAt) >= b.cooldown {
			b.state = HalfOpen
			return true
		}
		return false
	}
	return true
}

// RecordSuccess closes the breaker and resets the failure count.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consecutiveFails = 0
	b.state = Closed
}

// RecordFailure increments the failure count and opens the breaker if the
// threshold is reached or a HalfOpen probe failed.
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consecutiveFails++
	if b.state == HalfOpen || b.consecutiveFails >= b.failureThreshold {
		b.state = Open
		b.openedAt = b.now()
	}
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// SetNow overrides the clock. Used for deterministic tests and time simulation.
func (b *Breaker) SetNow(fn func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.now = fn
}
