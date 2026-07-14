// Command hermes runs the whole pipeline in a single process using the
// in-memory backends: ingest API -> transactional outbox -> relay -> events
// stream -> dispatcher fan-out -> per-channel workers -> delivery. It is the
// zero-dependency way to see the system end to end (no Docker required). The
// same wiring runs against Redis/Postgres by swapping the interface impls.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Ishita-coder27/hermes/internal/broker"
	"github.com/Ishita-coder27/hermes/internal/broker/memory"
	"github.com/Ishita-coder27/hermes/internal/dispatch"
	"github.com/Ishita-coder27/hermes/internal/idempotency"
	"github.com/Ishita-coder27/hermes/internal/model"
	"github.com/Ishita-coder27/hermes/internal/obs"
	"github.com/Ishita-coder27/hermes/internal/provider"
	"github.com/Ishita-coder27/hermes/internal/store"
	"github.com/Ishita-coder27/hermes/internal/worker"
)

const partitions = 1

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := memory.New()
	st := store.NewMemory()
	idem := idempotency.NewMemory()
	m := obs.NewMetrics()

	st.SeedTemplate("order.shipped", model.ChannelEmail, "Hi {{name}}, your order {{order}} shipped!")
	st.SeedTemplate("order.shipped", model.ChannelInApp, "Order {{order}} shipped")

	channels := []model.Channel{model.ChannelEmail, model.ChannelInApp}

	disp := &dispatch.Dispatcher{Broker: b, Store: st, Partitions: partitions, Metrics: m}
	go func() { _ = disp.Run(ctx, "dispatch", "d1") }()
	go relay(ctx, b, st)

	for _, ch := range channels {
		set := provider.NewSet(3, 5*time.Second,
			provider.NewMock(string(ch)+"-primary"),
			provider.NewMock(string(ch)+"-backup"),
		)
		for p := 0; p < partitions; p++ {
			wk := worker.New(worker.Config{
				Channel:     ch,
				Stream:      model.DeliveryStream(ch, p),
				Group:       "w-" + string(ch),
				Consumer:    "c" + itoa(p),
				MaxAttempts: 5,
				BackoffBase: 50 * time.Millisecond,
				BackoffMax:  2 * time.Second,
			}, b, st, idem, set, nil, m)
			go func() { _ = wk.Run(ctx) }()
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.Handle("/metrics", m.Handler())
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) { ingest(w, r, st, m) })
	mux.HandleFunc("/feed", func(w http.ResponseWriter, r *http.Request) { feed(w, r, st) })

	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Println("hermes listening on :8080  (POST /events, GET /feed?user=, GET /metrics)")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	cancel()
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	_ = srv.Shutdown(sctx)
	log.Println("hermes stopped")
}

// relay publishes unpublished outbox rows to the events stream (the outbox
// pattern: DB write and broker publish can't share a transaction, so a relay
// bridges them with at-least-once publication, deduped downstream by event id).
func relay(ctx context.Context, b broker.Broker, st store.Store) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rows, _ := st.FetchUnpublished(ctx, 128)
			for _, row := range rows {
				payload, err := json.Marshal(row.Event)
				if err != nil {
					continue
				}
				if _, err := b.Publish(ctx, model.StreamEvents, payload); err == nil {
					_ = st.MarkPublished(ctx, row.ID)
				}
			}
		}
	}
}

func ingest(w http.ResponseWriter, r *http.Request, st store.Store, m *obs.Metrics) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var ev model.Event
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if ev.Type == "" || ev.UserID == "" {
		http.Error(w, "type and user_id are required", http.StatusBadRequest)
		return
	}
	if ev.ID == "" {
		ev.ID = newID()
	}
	ev.CreatedAt = time.Now().UTC()
	if _, err := st.AppendEvent(r.Context(), ev); err != nil {
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	m.EventsIngested.Add(1)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted", "id": ev.ID})
}

func feed(w http.ResponseWriter, r *http.Request, st store.Store) {
	user := r.URL.Query().Get("user")
	if user == "" {
		http.Error(w, "user query param required", http.StatusBadRequest)
		return
	}
	items, _ := st.Feed(r.Context(), user)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(items)
}

func newID() string {
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
