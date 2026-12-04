package loadgen

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestSummarize(t *testing.T) {
	if (Summarize(nil) != Percentiles{}) {
		t.Fatal("empty sample")
	}
	var s []time.Duration
	for i := 100; i >= 1; i-- { // unsorted input
		s = append(s, time.Duration(i)*time.Millisecond)
	}
	p := Summarize(s)
	if p.N != 100 || p.P50 != 50*time.Millisecond || p.P95 != 95*time.Millisecond || p.P99 != 99*time.Millisecond || p.Max != 100*time.Millisecond {
		t.Fatalf("percentiles = %+v", p)
	}
	if s[0] != 100*time.Millisecond {
		t.Fatal("input reordered")
	}
	if one := Summarize([]time.Duration{7}); one.P50 != 7 || one.P99 != 7 {
		t.Fatalf("single = %+v", one)
	}
}

// fakeAPI accepts orders and finishes each after it has been polled twice:
// every third is cancelled, the rest complete, 40ms after creation.
type fakeAPI struct {
	mu     sync.Mutex
	orders map[uuid.UUID]*Order
	polls  map[uuid.UUID]int
	done   int
	posts  atomic.Int32
	keys   sync.Map
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/orders":
		if _, dup := f.keys.LoadOrStore(r.Header.Get("Idempotency-Key"), true); dup {
			http.Error(w, "duplicate key", http.StatusConflict)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["payment_token"] != "tok_visa" {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		n := f.posts.Add(1)
		o := &Order{ID: uuid.New(), Status: "PENDING", CreatedAt: time.Now()}
		if n == 5 { // one rejected order
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		f.orders[o.ID] = o
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(o)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/orders/"):
		id, _ := uuid.Parse(strings.TrimPrefix(r.URL.Path, "/v1/orders/"))
		o, ok := f.orders[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		f.polls[id]++
		if f.polls[id] >= 2 && !o.terminal() {
			f.done++
			o.Status = "COMPLETED"
			if f.done%3 == 0 {
				o.Status = "CANCELLED"
			}
			o.UpdatedAt = o.CreatedAt.Add(40 * time.Millisecond)
		}
		_ = json.NewEncoder(w).Encode(o)
	default:
		http.NotFound(w, r)
	}
}

func TestRun(t *testing.T) {
	api := &fakeAPI{orders: map[uuid.UUID]*Order{}, polls: map[uuid.UUID]int{}}
	srv := httptest.NewServer(api)
	defer srv.Close()

	rep, err := Run(context.Background(), Config{API: srv.URL, Orders: 30, Concurrency: 4, Poll: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Placed != 29 || rep.PlaceErrors != 1 || rep.Unfinished != 0 {
		t.Fatalf("report = %+v", rep)
	}
	if rep.Outcomes["COMPLETED"]+rep.Outcomes["CANCELLED"] != 29 || rep.Outcomes["CANCELLED"] == 0 {
		t.Fatalf("outcomes = %v", rep.Outcomes)
	}
	if rep.EndToEnd.P50 != 40*time.Millisecond || rep.EndToEnd.N != 29 || rep.PlaceLat.N != 29 {
		t.Fatalf("latency = %+v / %+v", rep.EndToEnd, rep.PlaceLat)
	}
	if rep.Throughput <= 0 || rep.PlaceRate <= 0 {
		t.Fatalf("rates = %v %v", rep.Throughput, rep.PlaceRate)
	}
	md := rep.Markdown()
	for _, want := range []string{"| orders placed | 29 (1 errors) |", "end-to-end p50 / p95 / p99 / max | 40.0 ms"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown lacks %q:\n%s", want, md)
		}
	}
}

func TestRunRateAndTimeout(t *testing.T) {
	// Orders never finish: Run reports them as unfinished after the timeout.
	stuck := http.NewServeMux()
	stuck.HandleFunc("POST /v1/orders", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(Order{ID: uuid.New(), Status: "PENDING", CreatedAt: time.Now()})
	})
	stuck.HandleFunc("GET /v1/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(Order{ID: uuid.MustParse(r.PathValue("id")), Status: "RESERVED"})
	})
	srv := httptest.NewServer(stuck)
	defer srv.Close()
	start := time.Now()
	rep, err := Run(context.Background(), Config{API: srv.URL, Orders: 5, Rate: 100, Timeout: 100 * time.Millisecond, Poll: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Unfinished != 5 || rep.EndToEnd.N != 0 {
		t.Fatalf("report = %+v", rep)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatal("rate limit not applied (5 orders at 100/s take at least 40ms)")
	}

	if _, err := Run(context.Background(), Config{API: srv.URL}); err == nil {
		t.Fatal("zero orders accepted")
	}
	down := httptest.NewServer(http.NotFoundHandler())
	defer down.Close()
	if _, err := Run(context.Background(), Config{API: down.URL, Orders: 3}); err == nil {
		t.Fatal("run with every placement failing should error")
	}
}
