// Package obs holds observability: a minimal metrics registry that exposes
// counters in Prometheus text exposition format (no external dependency), so a
// Prometheus server can scrape /metrics directly.
package obs

import (
	"net/http"
	"strconv"
	"sync/atomic"
)

// Metrics is the set of pipeline counters.
type Metrics struct {
	EventsIngested  atomic.Int64
	TasksDispatched atomic.Int64
	Delivered       atomic.Int64
	Retried         atomic.Int64
	DeadLettered    atomic.Int64
	DedupHits       atomic.Int64
	Throttled       atomic.Int64
}

// NewMetrics returns a zeroed registry.
func NewMetrics() *Metrics { return &Metrics{} }

type metricLine struct {
	name string
	help string
	val  int64
}

func (m *Metrics) snapshot() []metricLine {
	return []metricLine{
		{"hermes_events_ingested_total", "Events accepted by the ingest API", m.EventsIngested.Load()},
		{"hermes_tasks_dispatched_total", "Delivery tasks fanned out", m.TasksDispatched.Load()},
		{"hermes_delivered_total", "Deliveries completed", m.Delivered.Load()},
		{"hermes_retried_total", "Delivery attempts rescheduled for retry", m.Retried.Load()},
		{"hermes_dead_lettered_total", "Tasks sent to the DLQ", m.DeadLettered.Load()},
		{"hermes_dedup_hits_total", "Redeliveries short-circuited by idempotency", m.DedupHits.Load()},
		{"hermes_throttled_total", "Tasks rescheduled due to rate limiting", m.Throttled.Load()},
	}
}

// Handler serves the metrics in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		for _, ln := range m.snapshot() {
			_, _ = w.Write([]byte("# HELP " + ln.name + " " + ln.help + "\n"))
			_, _ = w.Write([]byte("# TYPE " + ln.name + " counter\n"))
			_, _ = w.Write([]byte(ln.name + " " + strconv.FormatInt(ln.val, 10) + "\n"))
		}
	})
}
