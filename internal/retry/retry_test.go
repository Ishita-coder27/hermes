package retry_test

import (
	"errors"
	"testing"
	"time"

	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/retry"
)

func TestClassify(t *testing.T) {
	if got := retry.Classify(provider.Terminal("bad address")); got != retry.Terminal {
		t.Fatalf("terminal error should classify Terminal, got %v", got)
	}
	if got := retry.Classify(provider.Transient("timeout")); got != retry.Retryable {
		t.Fatalf("transient error should classify Retryable, got %v", got)
	}
	if got := retry.Classify(errors.New("unknown")); got != retry.Retryable {
		t.Fatalf("unclassified error should default Retryable, got %v", got)
	}
}

func TestBackoffCapAndJitter(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second

	// nil rng => deterministic, no jitter
	if got := retry.Backoff(1, base, max, nil); got != base {
		t.Fatalf("attempt 1 should equal base, got %v", got)
	}
	if got := retry.Backoff(10, base, max, nil); got != max {
		t.Fatalf("large attempt should cap at max, got %v", got)
	}
}
