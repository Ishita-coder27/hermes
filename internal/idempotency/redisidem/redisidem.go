// Package redisidem implements idempotency.Store on Redis so the dedup state is
// shared across worker processes (SET NX EX to acquire, GET/SET for state).
package redisidem

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Ishita-coder27/hermes/internal/idempotency"
	"github.com/Ishita-coder27/hermes/internal/model"
)

const prefix = "idem:"

// Store is a Redis-backed idempotency store.
type Store struct {
	rdb *redis.Client
}

// New builds a Store from a Redis address.
func New(addr string) *Store {
	return &Store{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

// NewFromClient wraps an existing client.
func NewFromClient(c *redis.Client) *Store { return &Store{rdb: c} }

var _ idempotency.Store = (*Store)(nil)

// Acquire claims the key in the inflight state via SET NX; if it already exists,
// returns the current state (dedup hit).
func (s *Store) Acquire(ctx context.Context, key string, ttl time.Duration) (bool, model.Status, error) {
	ok, err := s.rdb.SetNX(ctx, prefix+key, string(model.StatusInflight), ttl).Result()
	if err != nil {
		return false, "", err
	}
	if ok {
		return true, model.StatusInflight, nil
	}
	st, err := s.Get(ctx, key)
	return false, st, err
}

// Set overwrites the state for key.
func (s *Store) Set(ctx context.Context, key string, state model.Status, ttl time.Duration) error {
	return s.rdb.Set(ctx, prefix+key, string(state), ttl).Err()
}

// Get returns the current state ("" if absent).
func (s *Store) Get(ctx context.Context, key string) (model.Status, error) {
	v, err := s.rdb.Get(ctx, prefix+key).Result()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return model.Status(v), nil
}

// Close closes the client.
func (s *Store) Close() error { return s.rdb.Close() }
