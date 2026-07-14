// Package idempotency tracks the state of each logical delivery so a redelivered
// message is not processed twice. Backed by Redis in production (SET NX EX);
// an in-memory store with TTL is provided for tests and single-process runs.
package idempotency

import (
	"context"
	"sync"
	"time"

	"github.com/Ishita-coder27/hermes/internal/model"
)

// Store records per-key delivery state.
type Store interface {
	// Acquire attempts to claim key in the "inflight" state. It returns
	// acquired=true if the caller now owns processing, or false with the
	// existing state if the key was already set (dedup hit).
	Acquire(ctx context.Context, key string, ttl time.Duration) (acquired bool, existing model.Status, err error)
	// Set overwrites the terminal state for key.
	Set(ctx context.Context, key string, state model.Status, ttl time.Duration) error
	// Get returns the current state (empty string if absent).
	Get(ctx context.Context, key string) (model.Status, error)
}

type record struct {
	state   model.Status
	expires time.Time
}

// Memory is an in-process idempotency Store with lazy TTL expiry.
type Memory struct {
	mu  sync.Mutex
	m   map[string]record
	now func() time.Time
}

// NewMemory builds an in-memory idempotency store.
func NewMemory() *Memory {
	return &Memory{m: make(map[string]record), now: time.Now}
}

var _ Store = (*Memory)(nil)

func (s *Memory) liveLocked(key string) (record, bool) {
	r, ok := s.m[key]
	if !ok {
		return record{}, false
	}
	if s.now().After(r.expires) {
		delete(s.m, key)
		return record{}, false
	}
	return r, true
}

// Acquire claims key as inflight if absent.
func (s *Memory) Acquire(_ context.Context, key string, ttl time.Duration) (bool, model.Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.liveLocked(key); ok {
		return false, r.state, nil
	}
	s.m[key] = record{state: model.StatusInflight, expires: s.now().Add(ttl)}
	return true, model.StatusInflight, nil
}

// Set overwrites the state for key.
func (s *Memory) Set(_ context.Context, key string, state model.Status, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[key] = record{state: state, expires: s.now().Add(ttl)}
	return nil
}

// Get returns the current state.
func (s *Memory) Get(_ context.Context, key string) (model.Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.liveLocked(key); ok {
		return r.state, nil
	}
	return "", nil
}
