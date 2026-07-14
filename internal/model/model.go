// Package model holds the core domain types shared across Hermes services.
package model

import "time"

// Channel is a delivery destination type.
type Channel string

const (
	ChannelEmail Channel = "email"
	ChannelSMS   Channel = "sms"
	ChannelPush  Channel = "push"
	ChannelInApp Channel = "inapp"
)

// Status is the lifecycle state of a delivery attempt.
type Status string

const (
	StatusInflight Status = "inflight"
	StatusSent     Status = "sent"
	StatusFailed   Status = "failed"
	StatusDead     Status = "dead"
)

// Event is an append-only fact accepted by the ingest API. It is the source of
// truth; everything downstream is derived from it.
type Event struct {
	ID        string         `json:"id"`
	Type      string         `json:"type"`
	UserID    string         `json:"user_id"`
	Payload   map[string]any `json:"payload"`
	DedupKey  string         `json:"dedup_key,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
}

// DeliveryTask is one (user, channel) unit of work fanned out from an Event.
type DeliveryTask struct {
	IdempotencyKey string  `json:"idempotency_key"`
	EventID        string  `json:"event_id"`
	UserID         string  `json:"user_id"`
	Channel        Channel `json:"channel"`
	Attempt        int     `json:"attempt"`
	Body           string  `json:"body"`
}
