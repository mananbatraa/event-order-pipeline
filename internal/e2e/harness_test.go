// Package e2e runs the whole pipeline in-process (every service's consumers
// and relays, the order API and the DLQ recorder) against an embedded NATS
// JetStream server and a real Postgres database.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/inventory"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/shipping"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

type options struct {
	gatewayFailureRate float64
	carrierFailureRate float64
	maxAttempts        int
	duplicateEvery     bool // publish every outbox message twice, bypassing broker dedup
	deadlines          orders.Deadlines
	scanInterval       time.Duration
	// slowOrders makes every message of roughly a quarter of the orders
	// (chosen by order id) fail transiently this many times before it is
	// handled, so those orders' steps take far longer than the others'.
	slowOrders int
	breakers   bool // guard the gateway and the carrier with circuit breakers
	// breakerRatio is the failure ratio that opens them (default 0.5).
	breakerRatio float64
	workers      int // consumer workers per service (default 4)
	// clockOffset is added to the clock the consumers check command
	// deadlines against. Far behind, no command ever expires and only the
	// tombstones stand between a late command and a cancelled order.
	clockOffset time.Duration
}

// faults makes handlers fail transiently for chosen message types, so a
// test can push a specific command into the DLQ.
type faults struct {
	mu       sync.Mutex
	types    map[string]bool
	slow     int
	attempts map[uuid.UUID]int
}

func (f *faults) fail(types ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range types {
		f.types[t] = true
	}
}

func (f *faults) heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.types)
}

func (f *faults) wrap(h consumer.Handler) consumer.Handler {
	return func(ctx context.Context, env messaging.Envelope) error {
		f.mu.Lock()
		failing := f.types[env.Type]
		if f.slow > 0 && env.OrderID[0]%4 == 0 && f.attempts[env.ID] < f.slow {
			f.attempts[env.ID]++
			failing = true
		}
		f.mu.Unlock()
		if failing {
			return fmt.Errorf("injected fault for %s", env.Type)
		}
		return h(ctx, env)
	}
}

type pipeline struct {
	t       *testing.T
	pool    *pgxpool.Pool
	nats    *testutil.NATS
	api     *httptest.Server
	gateway *payment.FakeGateway
	carrier *shipping.FakeCarrier
	dlq     *dlq.Store
	store   *orders.Store
	faults  *faults
	metrics *metrics.Metrics
	// afterPlace, if set, runs in placeRandom's goroutine right after
	// order i is placed (while its saga is under way).
	afterPlace func(i int, o *orders.Order)
}

// duplicatingPublisher simulates at-least-once redelivery: every message is
// published twice under different broker ids, so only consumer inboxes can
// stop the duplicate.
type duplicatingPublisher struct{ inner messaging.Publisher }

func (d duplicatingPublisher) Publish(ctx context.Context, subject, msgID string, data []byte, h map[string]string) error {
	if err := d.inner.Publish(ctx, subject, msgID, data, h); err != nil {
		return err
	}
	return d.inner.Publish(ctx, subject, msgID+":dup", data, h)
}

func start(t *testing.T, o options) *pipeline {
	t.Helper()
	if o.maxAttempts == 0 {
		o.maxAttempts = 4
	}
	if o.workers == 0 {
		o.workers = 4
	}
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		log = slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}

	p := &pipeline{
		t: t, pool: pool, nats: ns,
		gateway: payment.NewFakeGateway(o.gatewayFailureRate, 0, 500_000),
		carrier: shipping.NewFakeCarrier(o.carrierFailureRate, []string{"AQ"}),
		store:   &orders.Store{Pool: pool, Deadlines: o.deadlines},
		faults:  &faults{types: map[string]bool{}, slow: o.slowOrders, attempts: map[uuid.UUID]int{}},
		metrics: metrics.New(),
	}
	m := p.metrics
	hooks := orders.Hooks{Placed: m.Placed, Transition: m.Transition, Finished: m.Finished, TimedOut: m.TimedOut, CancelRequested: m.CancelRequested}
	p.store.Hooks = hooks
	var pub outbox.Publisher = messaging.Publisher{JS: ns.JS}
	if o.duplicateEvery {
		pub = duplicatingPublisher{inner: messaging.Publisher{JS: ns.JS}}
	}
	p.dlq = &dlq.Store{Pool: pool, Publisher: messaging.Publisher{JS: ns.JS}}

	var gatewayBreaker, carrierBreaker *breaker.Breaker
	if o.breakers {
		cfg := breaker.Config{FailureRatio: o.breakerRatio, OpenMin: 50 * time.Millisecond, OpenMax: 200 * time.Millisecond}
		cfg.IsFailure, cfg.OnChange = payment.IsOutage, m.BreakerHook("payment-gateway")
		gatewayBreaker = breaker.New(cfg)
		cfg.IsFailure, cfg.OnChange = shipping.IsOutage, m.BreakerHook("carrier")
		carrierBreaker = breaker.New(cfg)
	}
	runner := func(name string, filters []string, h consumer.Handler, b *breaker.Breaker) func(context.Context) error {
		r := &consumer.Runner{
			JS: ns.JS, Name: name, FilterSubjects: filters, Handler: p.faults.wrap(h), MaxAttempts: o.maxAttempts,
			Backoff: consumer.Backoff{Base: 5 * time.Millisecond, Max: 50 * time.Millisecond}, HandlerTimeout: 5 * time.Second, Logger: log, Workers: o.workers, Breaker: b,
			Now:       func() time.Time { return time.Now().Add(o.clockOffset) },
			OnOutcome: m.ConsumerHook(name),
		}
		return r.Run
	}
	relay := func(schema string) func(context.Context) error {
		r := &outbox.Relay{Pool: pool, Schema: schema, Publisher: pub, PollInterval: 100 * time.Millisecond, Logger: log, OnPublished: m.RelayHook(schema)}
		return r.Run
	}
	orch := &orders.Orchestrator{Pool: pool, Store: p.store, Deadlines: o.deadlines, Logger: log, Hooks: hooks}
	scanInterval := o.scanInterval
	if scanInterval == 0 {
		scanInterval = 50 * time.Millisecond
	}
	scanner := &orders.TimeoutScanner{Pool: pool, Deadlines: o.deadlines, Interval: scanInterval, Logger: log, Hooks: hooks}
	inv := &inventory.Service{Pool: pool, Logger: log}
	pay := &payment.Service{Pool: pool, Gateway: payment.GuardedGateway{Gateway: p.gateway, Breaker: gatewayBreaker}, Logger: log}
	ship := &shipping.Service{Pool: pool, Carrier: shipping.GuardedCarrier{Carrier: p.carrier, Breaker: carrierBreaker}, Logger: log}
	rec := &dlq.Recorder{Pool: pool, JS: ns.JS, Logger: log}

	comps := []func(context.Context) error{
		relay(orders.Schema), relay(inventory.Schema), relay(payment.Schema), relay(shipping.Schema),
		runner(orders.SagaConsumer, orders.SagaSubjects, orch.Handle, nil),
		runner(inventory.Consumer, inventory.Subjects, inv.Handle, nil),
		runner(payment.Consumer, payment.Subjects, pay.Handle, gatewayBreaker),
		runner(shipping.Consumer, shipping.Subjects, ship.Handle, carrierBreaker),
		rec.Run, scanner.Run,
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, c := range comps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c(ctx); err != nil {
				t.Errorf("component: %v", err)
			}
		}()
	}

	mux := http.NewServeMux()
	(&orders.API{Store: p.store, Logger: log}).Register(mux)
	testutil.Spans() // record traces (shared by all tests; filtered by trace id)
	p.api = httptest.NewServer(app.Trace(mux))
	t.Cleanup(func() {
		p.api.Close()
		cancel()
		wg.Wait()
	})
	return p
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(b []byte) (int, error) {
	w.t.Log(string(bytes.TrimSpace(b)))
	return len(b), nil
}

func orderReq(token, country string, items ...orders.Item) orders.PlaceOrderRequest {
	if len(items) == 0 {
		items = []orders.Item{{SKU: "SKU-MOUSE", Quantity: 2, UnitPriceCents: 2500}, {SKU: "SKU-KEYBOARD", Quantity: 1, UnitPriceCents: 7500}}
	}
	return orders.PlaceOrderRequest{CustomerID: "cust-42", Currency: "USD", ShipCountry: country, PaymentToken: token, Items: items}
}

// do sends a JSON request to the order API and decodes the response.
func (p *pipeline) do(method, path string, body any, headers map[string]string, out any) int {
	p.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, p.api.URL+path, r)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			p.t.Fatalf("decode %s %s: %v", method, path, err)
		}
	}
	return resp.StatusCode
}

func (p *pipeline) place(req orders.PlaceOrderRequest) *orders.Order {
	p.t.Helper()
	var o orders.Order
	if code := p.do(http.MethodPost, "/v1/orders", req, nil, &o); code != http.StatusCreated {
		p.t.Fatalf("place order: status %d", code)
	}
	return &o
}

func (p *pipeline) waitStatus(id uuid.UUID, want saga.Status) *orders.Order {
	p.t.Helper()
	var o *orders.Order
	testutil.Eventually(p.t, 20*time.Second, "order "+id.String()+" reaches "+string(want), func() bool {
		var err error
		o, err = p.store.Get(context.Background(), id)
		if err != nil {
			p.t.Fatal(err)
		}
		if o.Status.Terminal() && o.Status != want {
			p.t.Fatalf("order ended %s (%s), want %s", o.Status, o.FailureReason, want)
		}
		return o.Status == want
	})
	return o
}

func (p *pipeline) stock(sku string) (available, reserved int) {
	p.t.Helper()
	if err := p.pool.QueryRow(context.Background(), "SELECT available, reserved FROM inventory.stock WHERE sku = $1", sku).Scan(&available, &reserved); err != nil {
		p.t.Fatal(err)
	}
	return
}

func (p *pipeline) scalar(sql string, args ...any) int {
	p.t.Helper()
	var n int
	if err := p.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		p.t.Fatal(err)
	}
	return n
}

func historyPath(o *orders.Order) []string {
	var out []string
	for _, h := range o.History {
		if h.FromStatus == nil || *h.FromStatus != h.ToStatus {
			out = append(out, h.ToStatus)
		}
	}
	return out
}
