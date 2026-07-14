CREATE TABLE IF NOT EXISTS events (
  id         TEXT PRIMARY KEY,
  type       TEXT NOT NULL,
  user_id    TEXT NOT NULL,
  payload    JSONB NOT NULL DEFAULT '{}'::jsonb,
  dedup_key  TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_events_dedup ON events(dedup_key) WHERE dedup_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS outbox (
  id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id     TEXT NOT NULL REFERENCES events(id),
  published_at TIMESTAMPTZ,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS delivery_attempts (
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  idempotency_key TEXT NOT NULL,
  event_id        TEXT NOT NULL,
  user_id         TEXT NOT NULL,
  channel         TEXT NOT NULL,
  provider        TEXT,
  attempt_no      INT NOT NULL,
  status          TEXT NOT NULL,
  error           TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_attempts_key ON delivery_attempts(idempotency_key);

CREATE TABLE IF NOT EXISTS templates (
  event_type TEXT NOT NULL,
  channel    TEXT NOT NULL,
  body       TEXT NOT NULL,
  PRIMARY KEY (event_type, channel)
);

CREATE TABLE IF NOT EXISTS preferences (
  user_id     TEXT NOT NULL,
  channel     TEXT NOT NULL,
  enabled     BOOLEAN NOT NULL DEFAULT true,
  quiet_start TEXT NOT NULL DEFAULT '',
  quiet_end   TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (user_id, channel)
);

CREATE TABLE IF NOT EXISTS inapp_feed (
  user_id    TEXT NOT NULL,
  event_id   TEXT NOT NULL,
  body       TEXT NOT NULL,
  read       BOOLEAN NOT NULL DEFAULT false,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, event_id)
);
