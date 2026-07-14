// Package store is the persistence layer: the append-only event log, the
// transactional outbox, delivery-attempt history, user preferences, templates,
// and the in-app feed read projection. The in-memory implementation is used for
// tests and single-process runs; a Postgres implementation satisfies the same
// interface for production.
package store

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Ishita-coder27/hermes/internal/model"
)

// OutboxRow is an unpublished event awaiting relay to the broker.
type OutboxRow struct {
	ID    int64
	Event model.Event
}

// Preference is a user's setting for one channel.
type Preference struct {
	Channel    model.Channel
	Enabled    bool
	QuietStart string // "HH:MM" 24h local, or "" for none
	QuietEnd   string
}

// Attempt is one row of delivery history.
type Attempt struct {
	Key       string
	EventID   string
	UserID    string
	Channel   model.Channel
	Provider  string
	AttemptNo int
	Status    model.Status
	Error     string
	At        time.Time
}

// FeedItem is one entry in a user's in-app feed projection.
type FeedItem struct {
	EventID string
	Body    string
	Read    bool
	At      time.Time
}

// Store is the persistence contract.
type Store interface {
	// AppendEvent writes the event and an outbox row in one transaction.
	AppendEvent(ctx context.Context, ev model.Event) (outboxID int64, err error)
	FetchUnpublished(ctx context.Context, limit int) ([]OutboxRow, error)
	MarkPublished(ctx context.Context, id int64) error
	Preferences(ctx context.Context, userID string) ([]Preference, error)
	Render(ctx context.Context, eventType string, ch model.Channel, payload map[string]any) (string, error)
	RecordAttempt(ctx context.Context, a Attempt) error
	UpsertFeed(ctx context.Context, userID string, item FeedItem) error
	Feed(ctx context.Context, userID string) ([]FeedItem, error)
	Attempts(ctx context.Context) []Attempt
}

// Memory is an in-process Store.
type Memory struct {
	mu        sync.Mutex
	seq       int64
	outbox    map[int64]*OutboxRow
	prefs     map[string][]Preference
	templates map[string]string // key: type|channel
	attempts  []Attempt
	feed      map[string][]FeedItem
	defaults  []Preference
	now       func() time.Time
}

// NewMemory builds an in-memory store with a default preference set (email +
// in-app enabled) applied to users without explicit preferences.
func NewMemory() *Memory {
	return &Memory{
		outbox:    make(map[int64]*OutboxRow),
		prefs:     make(map[string][]Preference),
		templates: make(map[string]string),
		feed:      make(map[string][]FeedItem),
		defaults: []Preference{
			{Channel: model.ChannelEmail, Enabled: true},
			{Channel: model.ChannelInApp, Enabled: true},
		},
		now: time.Now,
	}
}

var _ Store = (*Memory)(nil)

// SeedPreference sets a user's preferences (replacing defaults for that user).
func (m *Memory) SeedPreference(userID string, prefs ...Preference) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prefs[userID] = prefs
}

// SeedTemplate registers a body template for (eventType, channel). Placeholders
// like {{name}} are substituted from the event payload at render time.
func (m *Memory) SeedTemplate(eventType string, ch model.Channel, body string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.templates[eventType+"|"+string(ch)] = body
}

// SetDefaults overrides the default preference set for users without explicit prefs.
func (m *Memory) SetDefaults(prefs ...Preference) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.defaults = prefs
}

func (m *Memory) AppendEvent(_ context.Context, ev model.Event) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	id := m.seq
	m.outbox[id] = &OutboxRow{ID: id, Event: ev}
	return id, nil
}

func (m *Memory) FetchUnpublished(_ context.Context, limit int) ([]OutboxRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []OutboxRow
	// deterministic order by id
	for id := int64(1); id <= m.seq && len(out) < limit; id++ {
		if r, ok := m.outbox[id]; ok {
			out = append(out, *r)
		}
	}
	return out, nil
}

func (m *Memory) MarkPublished(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.outbox, id)
	return nil
}

func (m *Memory) Preferences(_ context.Context, userID string) ([]Preference, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.prefs[userID]; ok {
		return append([]Preference(nil), p...), nil
	}
	return append([]Preference(nil), m.defaults...), nil
}

func (m *Memory) Render(_ context.Context, eventType string, ch model.Channel, payload map[string]any) (string, error) {
	m.mu.Lock()
	tmpl, ok := m.templates[eventType+"|"+string(ch)]
	m.mu.Unlock()
	if !ok {
		return fmt.Sprintf("[%s] notification: %s", ch, eventType), nil
	}
	out := tmpl
	for k, v := range payload {
		out = strings.ReplaceAll(out, "{{"+k+"}}", fmt.Sprint(v))
	}
	return out, nil
}

func (m *Memory) RecordAttempt(_ context.Context, a Attempt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a.At.IsZero() {
		a.At = m.now().UTC()
	}
	m.attempts = append(m.attempts, a)
	return nil
}

func (m *Memory) UpsertFeed(_ context.Context, userID string, item FeedItem) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if item.At.IsZero() {
		item.At = m.now().UTC()
	}
	for _, existing := range m.feed[userID] {
		if existing.EventID == item.EventID {
			return nil // already present (idempotent projection)
		}
	}
	m.feed[userID] = append(m.feed[userID], item)
	return nil
}

func (m *Memory) Feed(_ context.Context, userID string) ([]FeedItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]FeedItem(nil), m.feed[userID]...), nil
}

func (m *Memory) Attempts(_ context.Context) []Attempt {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Attempt(nil), m.attempts...)
}
