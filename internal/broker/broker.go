// Package broker abstracts the underlying message transport so it can be
// swapped (Redis Streams today, Kafka later) without touching producers or
// workers. Keeping this an interface is a deliberate design choice: it forces
// the reliability logic (ack, claim, DLQ) to live in Hermes rather than leaking
// broker specifics into the workers.
package broker

import "context"

// Message is a broker envelope with the metadata Hermes needs to make
// at-least-once + idempotent delivery decisions.
type Message struct {
	// ID is the broker-assigned entry id (e.g. a Redis stream entry id).
	ID string
	// Payload is the serialized DeliveryTask (or Event).
	Payload []byte
	// Deliveries is how many times this message has been delivered; used to
	// decide when to route to the dead-letter queue.
	Deliveries int
}

// Broker is the transport contract implemented per backend.
type Broker interface {
	// Publish appends a payload to a stream/topic and returns its id.
	Publish(ctx context.Context, stream string, payload []byte) (string, error)

	// Consume reads up to n messages for a consumer group + consumer name.
	// Unacked messages remain owned by the consumer (its pending list) until
	// Ack'd or reclaimed via Claim.
	Consume(ctx context.Context, stream, group, consumer string, n int) ([]Message, error)

	// Ack marks a message as successfully processed. Called only after a
	// terminal outcome has been durably recorded.
	Ack(ctx context.Context, stream, group, id string) error

	// Claim reclaims messages idle longer than minIdleMs for crash recovery,
	// so a message owned by a dead consumer is redelivered.
	Claim(ctx context.Context, stream, group, consumer string, minIdleMs int64, n int) ([]Message, error)

	// Close releases underlying resources.
	Close() error
}
