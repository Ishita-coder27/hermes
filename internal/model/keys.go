package model

// IdempotencyKey is the deterministic dedup key for a (event, user, channel)
// tuple. The same logical delivery always maps to the same key, so a redelivery
// after a crash is recognized and not sent twice.
func IdempotencyKey(eventID, userID string, ch Channel) string {
	return eventID + ":" + userID + ":" + string(ch)
}

// Stream names.
const (
	StreamEvents = "events"
)

// DeliveryStream returns the partition stream name for a channel. Delivery
// tasks are hashed to one of n partitions to preserve per-user ordering while
// still parallelising across users.
func DeliveryStream(ch Channel, partition int) string {
	return "deliver:" + string(ch) + ":" + itoa(partition)
}

// DLQStream is the dead-letter stream for a channel.
func DLQStream(ch Channel) string {
	return "dlq:" + string(ch)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
