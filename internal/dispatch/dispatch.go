// Package dispatch fans out one event into per-(user, channel) delivery tasks,
// applying preferences and quiet hours, and publishes them onto per-channel
// partition streams (hashed by user for per-user ordering).
package dispatch

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/store"
)

// Dispatcher performs fan-out.
type Dispatcher struct {
	Broker     broker.Broker
	Store      store.Store
	Partitions int
	Metrics    *obs.Metrics
	// Now supplies the current time for quiet-hours checks; defaults to time.Now.
	Now func() time.Time
}

// Dispatch fans an event out to all enabled, non-quiet channels for the user.
func (d *Dispatcher) Dispatch(ctx context.Context, ev model.Event) error {
	parts := d.Partitions
	if parts < 1 {
		parts = 1
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}

	prefs, err := d.Store.Preferences(ctx, ev.UserID)
	if err != nil {
		return err
	}
	part := int(hashString(ev.UserID) % uint32(parts))

	for _, p := range prefs {
		if !p.Enabled || inQuietHours(now(), p.QuietStart, p.QuietEnd) {
			continue
		}
		body, err := d.Store.Render(ctx, ev.Type, p.Channel, ev.Payload)
		if err != nil {
			return err
		}
		task := model.DeliveryTask{
			IdempotencyKey: model.IdempotencyKey(ev.ID, ev.UserID, p.Channel),
			EventID:        ev.ID,
			UserID:         ev.UserID,
			Channel:        p.Channel,
			Attempt:        1,
			Body:           body,
		}
		payload, err := json.Marshal(task)
		if err != nil {
			return err
		}
		if _, err := d.Broker.Publish(ctx, model.DeliveryStream(p.Channel, part), payload); err != nil {
			return err
		}
		if d.Metrics != nil {
			d.Metrics.TasksDispatched.Add(1)
		}
	}
	return nil
}

// Run consumes the events stream and dispatches each event, acking on success.
func (d *Dispatcher) Run(ctx context.Context, group, consumer string) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		msgs, err := d.Broker.Consume(ctx, model.StreamEvents, group, consumer, 64)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			var ev model.Event
			if err := json.Unmarshal(m.Payload, &ev); err != nil {
				_ = d.Broker.Ack(ctx, model.StreamEvents, group, m.ID) // poison; drop
				continue
			}
			if err := d.Dispatch(ctx, ev); err == nil {
				_ = d.Broker.Ack(ctx, model.StreamEvents, group, m.ID)
			}
		}
		if len(msgs) == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func hashString(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// inQuietHours reports whether now's local clock falls in [start,end) given
// "HH:MM" bounds. Empty bounds mean no quiet hours. Handles windows that wrap
// past midnight.
func inQuietHours(now time.Time, start, end string) bool {
	if start == "" || end == "" {
		return false
	}
	cur := now.Hour()*60 + now.Minute()
	s := parseHM(start)
	e := parseHM(end)
	if s < 0 || e < 0 {
		return false
	}
	if s <= e {
		return cur >= s && cur < e
	}
	// wraps midnight, e.g. 22:00-07:00
	return cur >= s || cur < e
}

func parseHM(s string) int {
	if len(s) != 5 || s[2] != ':' {
		return -1
	}
	h := int(s[0]-'0')*10 + int(s[1]-'0')
	m := int(s[3]-'0')*10 + int(s[4]-'0')
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return -1
	}
	return h*60 + m
}
