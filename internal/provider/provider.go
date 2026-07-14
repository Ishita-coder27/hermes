// Package provider abstracts a delivery vendor (email/SMS/push gateway) and
// provides a mock implementation plus a breaker-guarded failover Set.
package provider

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Ishita-coder27/hermes/internal/breaker"
	"github.com/Ishita-coder27/hermes/internal/model"
)

// Provider sends a rendered delivery task to an external channel.
type Provider interface {
	Name() string
	// Send delivers the task. It must be idempotent with respect to
	// task.IdempotencyKey: a duplicate send of the same key must not produce a
	// second real side effect (mirrors a real provider's idempotency token).
	Send(ctx context.Context, task model.DeliveryTask) error
}

// SendError distinguishes transient from terminal failures for the retry policy.
type SendError struct {
	Msg       string
	Transient bool
}

func (e *SendError) Error() string   { return e.Msg }
func (e *SendError) Retryable() bool { return e.Transient }

// ErrTerminal / ErrTransient constructors.
func Terminal(msg string) error  { return &SendError{Msg: msg, Transient: false} }
func Transient(msg string) error { return &SendError{Msg: msg, Transient: true} }

// ErrAllProvidersDown is returned by a Set when every provider's breaker is open.
var ErrAllProvidersDown = &SendError{Msg: "all providers unavailable", Transient: true}

// guarded pairs a provider with its circuit breaker.
type guarded struct {
	p  Provider
	cb *breaker.Breaker
}

// Set tries providers in order, skipping any whose breaker is open, giving
// automatic vendor failover.
type Set struct {
	providers []guarded
}

// NewSet wraps each provider in a breaker (threshold failures -> open, cooldown).
func NewSet(threshold int, cooldown time.Duration, ps ...Provider) *Set {
	s := &Set{}
	for _, p := range ps {
		s.providers = append(s.providers, guarded{p: p, cb: breaker.New(threshold, cooldown)})
	}
	return s
}

// Send attempts delivery across providers with failover. It returns nil on the
// first success, a terminal error immediately (no point trying other vendors for
// an invalid recipient), or a transient error if all vendors are exhausted/open.
func (s *Set) Send(ctx context.Context, task model.DeliveryTask) error {
	allOpen := true
	for _, g := range s.providers {
		if !g.cb.Allow() {
			continue
		}
		allOpen = false
		err := g.p.Send(ctx, task)
		if err == nil {
			g.cb.RecordSuccess()
			return nil
		}
		var se *SendError
		if errors.As(err, &se) && !se.Transient {
			// terminal (e.g. invalid address): don't burn other providers
			g.cb.RecordSuccess() // provider is healthy; the input was bad
			return err
		}
		g.cb.RecordFailure()
	}
	if allOpen {
		return ErrAllProvidersDown
	}
	return Transient("all providers failed")
}

// BreakerStates exposes each provider's breaker state for metrics/inspection.
func (s *Set) BreakerStates() map[string]string {
	out := make(map[string]string, len(s.providers))
	for _, g := range s.providers {
		out[g.p.Name()] = g.cb.State().String()
	}
	return out
}

// Mock is a configurable in-memory Provider. It records the idempotency keys it
// has "delivered" so tests can assert exactly-one side effect per key even under
// redelivery (modeling provider-side idempotency).
type Mock struct {
	name string

	mu        sync.Mutex
	delivered map[string]int // idempotency key -> real side-effect count
	calls     int

	// behavior knobs
	failFirst int    // fail the first N calls transiently
	failMode  string // "transient" | "terminal" | ""
	latency   time.Duration
}

// NewMock builds a healthy mock provider.
func NewMock(name string) *Mock {
	return &Mock{name: name, delivered: make(map[string]int)}
}

// WithFailFirst makes the first n Send calls fail with the given mode
// ("transient" or "terminal").
func (m *Mock) WithFailFirst(n int, mode string) *Mock {
	m.failFirst = n
	m.failMode = mode
	return m
}

// WithLatency injects per-send latency.
func (m *Mock) WithLatency(d time.Duration) *Mock { m.latency = d; return m }

func (m *Mock) Name() string { return m.name }

// Send records the delivery. Duplicate idempotency keys do NOT increment the
// real side-effect count (provider-side dedup), which is what lets end-to-end
// no-duplicate assertions hold under at-least-once redelivery.
func (m *Mock) Send(_ context.Context, task model.DeliveryTask) error {
	if m.latency > 0 {
		time.Sleep(m.latency)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.failFirst > 0 {
		m.failFirst--
		if m.failMode == "terminal" {
			return Terminal("mock terminal failure: " + m.name)
		}
		return Transient("mock transient failure: " + m.name)
	}
	if _, seen := m.delivered[task.IdempotencyKey]; !seen {
		m.delivered[task.IdempotencyKey] = 0
	}
	m.delivered[task.IdempotencyKey]++
	return nil
}

// SideEffects returns the number of distinct idempotency keys delivered (the
// count of real, deduped deliveries).
func (m *Mock) SideEffects() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.delivered)
}

// DuplicateSends returns how many keys were sent more than once at the provider
// boundary (should be 0 if upstream idempotency is working perfectly, but may be
// >0 under crash windows — the provider dedup keeps side effects at 1 regardless).
func (m *Mock) DuplicateSends() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	dup := 0
	for _, c := range m.delivered {
		if c > 1 {
			dup += c - 1
		}
	}
	return dup
}

// Calls returns total Send invocations including failures.
func (m *Mock) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}
