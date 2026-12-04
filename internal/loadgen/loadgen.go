// Package loadgen drives the order API with concurrent orders and measures
// end-to-end saga latency and throughput.
//
// End-to-end latency is taken from the order's own timestamps (created_at
// to the updated_at of its terminal transition, both written by Postgres in
// the order service), so the client's polling interval does not distort it.
package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Config describes one load run.
type Config struct {
	API         string        // order service base URL
	Orders      int           // how many orders to place
	Concurrency int           // concurrent placing (and polling) workers
	Rate        float64       // orders per second across workers; 0 = as fast as possible
	Token       string        // payment token
	SKU         string        // item SKU
	Country     string        // ship country
	Timeout     time.Duration // how long to wait for every order to finish
	Poll        time.Duration // status poll interval
	Client      *http.Client
}

func (c *Config) defaults() {
	if c.Concurrency <= 0 {
		c.Concurrency = 16
	}
	if c.Token == "" {
		c.Token = "tok_visa"
	}
	if c.SKU == "" {
		c.SKU = "SKU-STICKER"
	}
	if c.Country == "" {
		c.Country = "US"
	}
	if c.Timeout <= 0 {
		c.Timeout = 5 * time.Minute
	}
	if c.Poll <= 0 {
		c.Poll = 200 * time.Millisecond
	}
	if c.Client == nil {
		c.Client = &http.Client{Timeout: 10 * time.Second}
	}
}

// Order is the part of the order resource the generator reads.
type Order struct {
	ID        uuid.UUID `json:"id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (o Order) terminal() bool { return o.Status == "COMPLETED" || o.Status == "CANCELLED" }

// Report summarises a run.
type Report struct {
	Placed      int                    `json:"placed"`
	PlaceErrors int                    `json:"place_errors"`
	Outcomes    map[string]int         `json:"outcomes"`
	Unfinished  int                    `json:"unfinished"`
	PlaceLat    Percentiles            `json:"place_latency"`
	EndToEnd    Percentiles            `json:"end_to_end_latency"`
	PlaceRate   float64                `json:"place_rate_per_sec"`
	Throughput  float64                `json:"throughput_per_sec"` // orders finished per second, first create to last finish
	Wall        time.Duration          `json:"wall"`
	ByOutcome   map[string]Percentiles `json:"end_to_end_by_outcome"`
}

// Percentiles of a latency sample.
type Percentiles struct {
	N   int           `json:"n"`
	P50 time.Duration `json:"p50"`
	P95 time.Duration `json:"p95"`
	P99 time.Duration `json:"p99"`
	Max time.Duration `json:"max"`
}

// Summarize computes nearest-rank percentiles (input order is not changed).
func Summarize(sample []time.Duration) Percentiles {
	if len(sample) == 0 {
		return Percentiles{}
	}
	s := slices.Clone(sample)
	slices.Sort(s)
	rank := func(p float64) time.Duration {
		i := int(math.Ceil(p*float64(len(s)))) - 1
		return s[max(0, min(i, len(s)-1))]
	}
	return Percentiles{N: len(s), P50: rank(0.50), P95: rank(0.95), P99: rank(0.99), Max: s[len(s)-1]}
}

// Run places cfg.Orders orders, waits for all of them to finish (or
// cfg.Timeout) and reports.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	cfg.defaults()
	if cfg.Orders <= 0 {
		return nil, errors.New("orders must be positive")
	}
	start := time.Now()
	ids, placeLat, placeErrs, err := placeAll(ctx, cfg)
	if err != nil {
		return nil, err
	}
	placeWall := time.Since(start)
	final, err := waitAll(ctx, cfg, ids)
	if err != nil {
		return nil, err
	}
	rep := &Report{
		Placed: len(ids), PlaceErrors: placeErrs, Outcomes: map[string]int{}, ByOutcome: map[string]Percentiles{},
		PlaceLat: Summarize(placeLat), Wall: time.Since(start),
	}
	if placeWall > 0 {
		rep.PlaceRate = float64(len(ids)) / placeWall.Seconds()
	}
	var e2e []time.Duration
	byOutcome := map[string][]time.Duration{}
	var first, last time.Time
	for _, o := range final {
		if !o.terminal() {
			rep.Unfinished++
			continue
		}
		rep.Outcomes[o.Status]++
		d := o.UpdatedAt.Sub(o.CreatedAt)
		e2e = append(e2e, d)
		byOutcome[o.Status] = append(byOutcome[o.Status], d)
		if first.IsZero() || o.CreatedAt.Before(first) {
			first = o.CreatedAt
		}
		if o.UpdatedAt.After(last) {
			last = o.UpdatedAt
		}
	}
	rep.EndToEnd = Summarize(e2e)
	for k, v := range byOutcome {
		rep.ByOutcome[k] = Summarize(v)
	}
	if span := last.Sub(first); span > 0 {
		rep.Throughput = float64(len(e2e)) / span.Seconds()
	}
	return rep, nil
}

func placeAll(ctx context.Context, cfg Config) ([]uuid.UUID, []time.Duration, int, error) {
	jobs := make(chan int)
	var mu sync.Mutex
	var ids []uuid.UUID
	var lat []time.Duration
	errs := 0
	var wg sync.WaitGroup
	for range cfg.Concurrency {
		wg.Go(func() {
			for i := range jobs {
				t0 := time.Now()
				id, err := place(ctx, cfg, i)
				d := time.Since(t0)
				mu.Lock()
				if err != nil {
					errs++
				} else {
					ids = append(ids, id)
					lat = append(lat, d)
				}
				mu.Unlock()
			}
		})
	}
	var tick *time.Ticker
	if cfg.Rate > 0 {
		tick = time.NewTicker(time.Duration(float64(time.Second) / cfg.Rate))
		defer tick.Stop()
	}
feed:
	for i := range cfg.Orders {
		if tick != nil {
			select {
			case <-ctx.Done():
				break feed
			case <-tick.C:
			}
		}
		select {
		case <-ctx.Done():
			break feed
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()
	if len(ids) == 0 && errs > 0 {
		return nil, nil, errs, fmt.Errorf("all %d orders failed to place", errs)
	}
	return ids, lat, errs, ctx.Err()
}

func place(ctx context.Context, cfg Config, i int) (uuid.UUID, error) {
	body, _ := json.Marshal(map[string]any{
		"customer_id": fmt.Sprintf("load-%d", i%100), "currency": "USD", "ship_country": cfg.Country, "payment_token": cfg.Token,
		"items": []map[string]any{{"sku": cfg.SKU, "quantity": 1, "unit_price_cents": 499}},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.API+"/v1/orders", bytes.NewReader(body))
	if err != nil {
		return uuid.Nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := cfg.Client.Do(req)
	if err != nil {
		return uuid.Nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return uuid.Nil, fmt.Errorf("place order: %s: %s", resp.Status, b)
	}
	var o Order
	if err := json.NewDecoder(resp.Body).Decode(&o); err != nil {
		return uuid.Nil, err
	}
	return o.ID, nil
}

func get(ctx context.Context, cfg Config, id uuid.UUID) (Order, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.API+"/v1/orders/"+id.String(), nil)
	if err != nil {
		return Order{}, err
	}
	resp, err := cfg.Client.Do(req)
	if err != nil {
		return Order{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Order{}, fmt.Errorf("get order %s: %s", id, resp.Status)
	}
	var o Order
	return o, json.NewDecoder(resp.Body).Decode(&o)
}

// waitAll polls until every order is terminal or cfg.Timeout passes, and
// returns the last state seen for each.
func waitAll(ctx context.Context, cfg Config, ids []uuid.UUID) ([]Order, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	final := make(map[uuid.UUID]Order, len(ids))
	open := slices.Clone(ids)
	for len(open) > 0 {
		var mu sync.Mutex
		var still []uuid.UUID
		jobs := make(chan uuid.UUID)
		var wg sync.WaitGroup
		for range cfg.Concurrency {
			wg.Go(func() {
				for id := range jobs {
					o, err := get(ctx, cfg, id)
					mu.Lock()
					if err == nil {
						final[id] = o
					}
					if err != nil || !o.terminal() {
						still = append(still, id)
					}
					mu.Unlock()
				}
			})
		}
		for _, id := range open {
			jobs <- id
		}
		close(jobs)
		wg.Wait()
		open = still
		if len(open) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			// Report what finished; the rest count as unfinished.
			out := make([]Order, 0, len(ids))
			for _, id := range ids {
				out = append(out, final[id])
			}
			return out, nil
		case <-time.After(cfg.Poll):
		}
	}
	out := make([]Order, 0, len(ids))
	for _, id := range ids {
		out = append(out, final[id])
	}
	return out, nil
}

// Markdown renders the report as a table for the README.
func (r *Report) Markdown() string {
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }
	var b bytes.Buffer
	fmt.Fprintf(&b, "| metric | value |\n|---|---|\n")
	fmt.Fprintf(&b, "| orders placed | %d (%d errors) |\n", r.Placed, r.PlaceErrors)
	fmt.Fprintf(&b, "| outcomes | %d completed, %d cancelled, %d unfinished |\n", r.Outcomes["COMPLETED"], r.Outcomes["CANCELLED"], r.Unfinished)
	fmt.Fprintf(&b, "| API accept rate | %.0f orders/s |\n", r.PlaceRate)
	fmt.Fprintf(&b, "| saga throughput | %.0f orders/s |\n", r.Throughput)
	fmt.Fprintf(&b, "| POST /v1/orders p50 / p95 / p99 | %s / %s / %s |\n", ms(r.PlaceLat.P50), ms(r.PlaceLat.P95), ms(r.PlaceLat.P99))
	fmt.Fprintf(&b, "| end-to-end p50 / p95 / p99 / max | %s / %s / %s / %s |\n", ms(r.EndToEnd.P50), ms(r.EndToEnd.P95), ms(r.EndToEnd.P99), ms(r.EndToEnd.Max))
	return b.String()
}
