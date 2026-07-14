// Package retry implements the retry policy: error classification (retryable vs
// terminal) and exponential backoff with full jitter.
package retry

import (
	"math"
	"math/rand"
	"time"
)

// Class categorizes an error for retry decisions.
type Class int

const (
	// Terminal errors must not be retried (e.g. invalid address, 4xx). They go
	// straight to the DLQ so retry budget isn't wasted.
	Terminal Class = iota
	// Retryable errors are transient (timeout, 5xx, breaker-open) and may be
	// retried with backoff up to a max attempt count.
	Retryable
)

// Retryabler is implemented by errors that know whether they are transient.
type Retryabler interface{ Retryable() bool }

// Classify applies the retryable-vs-terminal policy. An error that implements
// Retryabler is trusted; any other non-nil error defaults to Retryable
// (fail-safe: better to retry a transient we didn't classify than to drop it).
func Classify(err error) Class {
	if err == nil {
		return Terminal
	}
	if r, ok := err.(Retryabler); ok {
		if r.Retryable() {
			return Retryable
		}
		return Terminal
	}
	return Retryable
}

// Backoff returns the wait before the given 1-based attempt using exponential
// growth (base * 2^(attempt-1)) capped at max, with full jitter in [0, d].
func Backoff(attempt int, base, max time.Duration, rng *rand.Rand) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := float64(base) * math.Pow(2, float64(attempt-1))
	if d > float64(max) {
		d = float64(max)
	}
	if rng == nil {
		return time.Duration(d)
	}
	return time.Duration(rng.Float64() * d)
}
