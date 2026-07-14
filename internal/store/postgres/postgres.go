// Package postgres implements store.Store on PostgreSQL via pgx. AppendEvent
// writes the event and its outbox row in one transaction (the outbox pattern);
// the in-app feed is a projection kept idempotent with ON CONFLICT DO NOTHING.
package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/store"
)

//go:embed schema.sql
var schema string

// Store is a Postgres-backed store.Store.
type Store struct {
	pool     *pgxpool.Pool
	defaults []store.Preference
}

// New connects to Postgres using a DSN and applies the schema.
func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &Store{
		pool: pool,
		defaults: []store.Preference{
			{Channel: model.ChannelEmail, Enabled: true},
			{Channel: model.ChannelInApp, Enabled: true},
		},
	}, nil
}

var _ store.Store = (*Store)(nil)

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// SetDefaults overrides the default preference set for users without rows.
func (s *Store) SetDefaults(prefs ...store.Preference) { s.defaults = prefs }

// SeedTemplate upserts a template.
func (s *Store) SeedTemplate(ctx context.Context, eventType string, ch model.Channel, body string) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO templates(event_type, channel, body) VALUES ($1,$2,$3)
		 ON CONFLICT (event_type, channel) DO UPDATE SET body = EXCLUDED.body`,
		eventType, string(ch), body)
	return err
}

// SeedPreference upserts a user preference.
func (s *Store) SeedPreference(ctx context.Context, userID string, p store.Preference) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO preferences(user_id, channel, enabled, quiet_start, quiet_end)
		 VALUES ($1,$2,$3,$4,$5)
		 ON CONFLICT (user_id, channel) DO UPDATE
		 SET enabled = EXCLUDED.enabled, quiet_start = EXCLUDED.quiet_start, quiet_end = EXCLUDED.quiet_end`,
		userID, string(p.Channel), p.Enabled, p.QuietStart, p.QuietEnd)
	return err
}

// AppendEvent writes the event and an outbox row in a single transaction.
func (s *Store) AppendEvent(ctx context.Context, ev model.Event) (int64, error) {
	payload, err := json.Marshal(ev.Payload)
	if err != nil {
		return 0, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var dedup any
	if ev.DedupKey != "" {
		dedup = ev.DedupKey
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO events(id, type, user_id, payload, dedup_key, created_at)
		 VALUES ($1,$2,$3,$4,$5,$6)`,
		ev.ID, ev.Type, ev.UserID, payload, dedup, ev.CreatedAt); err != nil {
		return 0, err
	}
	var outboxID int64
	if err := tx.QueryRow(ctx,
		`INSERT INTO outbox(event_id) VALUES ($1) RETURNING id`, ev.ID).Scan(&outboxID); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return outboxID, nil
}

// FetchUnpublished returns unpublished outbox rows joined to their events.
func (s *Store) FetchUnpublished(ctx context.Context, limit int) ([]store.OutboxRow, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT o.id, e.id, e.type, e.user_id, e.payload, COALESCE(e.dedup_key,''), e.created_at
		 FROM outbox o JOIN events e ON e.id = o.event_id
		 WHERE o.published_at IS NULL
		 ORDER BY o.id ASC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []store.OutboxRow
	for rows.Next() {
		var r store.OutboxRow
		var payload []byte
		if err := rows.Scan(&r.ID, &r.Event.ID, &r.Event.Type, &r.Event.UserID, &payload, &r.Event.DedupKey, &r.Event.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(payload, &r.Event.Payload)
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkPublished stamps an outbox row as published.
func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = $1`, id)
	return err
}

// Preferences returns a user's prefs, or the defaults if none are set.
func (s *Store) Preferences(ctx context.Context, userID string) ([]store.Preference, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT channel, enabled, quiet_start, quiet_end FROM preferences WHERE user_id = $1`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []store.Preference
	for rows.Next() {
		var p store.Preference
		var ch string
		if err := rows.Scan(&ch, &p.Enabled, &p.QuietStart, &p.QuietEnd); err != nil {
			return nil, err
		}
		p.Channel = model.Channel(ch)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return append([]store.Preference(nil), s.defaults...), nil
	}
	return out, nil
}

// Render substitutes payload placeholders into the template for (type, channel).
func (s *Store) Render(ctx context.Context, eventType string, ch model.Channel, payload map[string]any) (string, error) {
	var body string
	err := s.pool.QueryRow(ctx,
		`SELECT body FROM templates WHERE event_type = $1 AND channel = $2`,
		eventType, string(ch)).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Sprintf("[%s] notification: %s", ch, eventType), nil
	}
	if err != nil {
		return "", err
	}
	for k, v := range payload {
		body = strings.ReplaceAll(body, "{{"+k+"}}", fmt.Sprint(v))
	}
	return body, nil
}

// RecordAttempt appends a delivery-attempt row.
func (s *Store) RecordAttempt(ctx context.Context, a store.Attempt) error {
	if a.At.IsZero() {
		a.At = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO delivery_attempts(idempotency_key, event_id, user_id, channel, provider, attempt_no, status, error, created_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		a.Key, a.EventID, a.UserID, string(a.Channel), a.Provider, a.AttemptNo, string(a.Status), a.Error, a.At)
	return err
}

// UpsertFeed inserts an in-app feed item idempotently.
func (s *Store) UpsertFeed(ctx context.Context, userID string, item store.FeedItem) error {
	if item.At.IsZero() {
		item.At = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO inapp_feed(user_id, event_id, body, read, created_at)
		 VALUES ($1,$2,$3,$4,$5)
		 ON CONFLICT (user_id, event_id) DO NOTHING`,
		userID, item.EventID, item.Body, item.Read, item.At)
	return err
}

// Feed returns a user's in-app feed newest-first.
func (s *Store) Feed(ctx context.Context, userID string) ([]store.FeedItem, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT event_id, body, read, created_at FROM inapp_feed WHERE user_id = $1 ORDER BY created_at DESC`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []store.FeedItem
	for rows.Next() {
		var it store.FeedItem
		if err := rows.Scan(&it.EventID, &it.Body, &it.Read, &it.At); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// Attempts returns all delivery attempts (audit/inspection).
func (s *Store) Attempts(ctx context.Context) []store.Attempt {
	rows, err := s.pool.Query(ctx,
		`SELECT idempotency_key, event_id, user_id, channel, COALESCE(provider,''), attempt_no, status, COALESCE(error,''), created_at
		 FROM delivery_attempts ORDER BY id ASC`)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var out []store.Attempt
	for rows.Next() {
		var a store.Attempt
		var ch, st string
		if err := rows.Scan(&a.Key, &a.EventID, &a.UserID, &ch, &a.Provider, &a.AttemptNo, &st, &a.Error, &a.At); err != nil {
			return out
		}
		a.Channel = model.Channel(ch)
		a.Status = model.Status(st)
		out = append(out, a)
	}
	return out
}
