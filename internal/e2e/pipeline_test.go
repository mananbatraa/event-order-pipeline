package e2e

import (
	"context"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestHappyPathCompletesOrder(t *testing.T) {
	p := start(t, options{})
	o := p.place(orderReq(payment.TokenOK, "US"))
	if o.Status != saga.Pending || o.TotalCents != 12500 {
		t.Fatalf("placed order: %+v", o)
	}
	o = p.waitStatus(o.ID, saga.Completed)
	if got := historyPath(o); !slices.Equal(got, []string{"PENDING", "RESERVED", "PAID", "COMPLETED"}) {
		t.Fatalf("history = %v", got)
	}
	if a, r := p.stock("SKU-MOUSE"); a != 998 || r != 2 {
		t.Fatalf("mouse stock = %d/%d", a, r)
	}
	if n := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'captured' AND amount_cents = 12500", o.ID); n != 1 {
		t.Fatal("payment not captured")
	}
	if n := p.scalar("SELECT count(*) FROM shipping.shipments WHERE order_id = $1 AND status = 'scheduled' AND tracking_number LIKE 'TRK%'", o.ID); n != 1 {
		t.Fatal("shipment not scheduled")
	}
	// Lifecycle events are published for downstream consumers.
	testutil.Eventually(t, 5*time.Second, "order.completed published", func() bool {
		return p.scalar("SELECT count(*) FROM orders.outbox WHERE subject = 'evt.order.completed' AND published_at IS NOT NULL") == 1
	})

	// The metrics saw the same story.
	m := p.metrics
	if v := promtest.ToFloat64(m.OrdersPlaced); v != 1 {
		t.Errorf("orders placed = %v", v)
	}
	for _, tr := range [][3]string{
		{"PENDING", "RESERVED", messaging.EvtInventoryReserved},
		{"RESERVED", "PAID", messaging.EvtPaymentSucceeded},
		{"PAID", "COMPLETED", messaging.EvtShipmentScheduled},
	} {
		if v := promtest.ToFloat64(m.SagaTransitions.WithLabelValues(tr[0], tr[1], tr[2])); v != 1 {
			t.Errorf("transition %v counted %v times", tr, v)
		}
	}
	if n := promtest.CollectAndCount(m.OrderDuration); n != 1 {
		t.Errorf("order duration series = %d", n)
	}
	if v := promtest.ToFloat64(m.ConsumerMessages.WithLabelValues("payment", messaging.CmdChargePayment, "acked")); v != 1 {
		t.Errorf("payment acks = %v", v)
	}
}

func TestOutOfStockCancelsWithoutCharging(t *testing.T) {
	p := start(t, options{})
	o := p.place(orderReq(payment.TokenOK, "US", orders.Item{SKU: "SKU-RARE", Quantity: 2, UnitPriceCents: 100}, orders.Item{SKU: "SKU-MOUSE", Quantity: 1, UnitPriceCents: 100}))
	o = p.waitStatus(o.ID, saga.Cancelled)
	if !strings.Contains(o.FailureReason, "insufficient_stock: SKU-RARE") {
		t.Fatalf("reason = %q", o.FailureReason)
	}
	if a, r := p.stock("SKU-MOUSE"); a != 1000 || r != 0 {
		t.Fatalf("partial reservation leaked: mouse %d/%d", a, r)
	}
	if n := p.scalar("SELECT count(*) FROM payments.payments"); n != 0 {
		t.Fatal("payment attempted for rejected order")
	}

	o = p.place(orderReq(payment.TokenOK, "US", orders.Item{SKU: "SKU-NOPE", Quantity: 1}))
	o = p.waitStatus(o.ID, saga.Cancelled)
	if !strings.Contains(o.FailureReason, "unknown_sku") {
		t.Fatalf("reason = %q", o.FailureReason)
	}
}

func TestPaymentDeclineReleasesStock(t *testing.T) {
	p := start(t, options{})
	o := p.place(orderReq(payment.TokenDeclined, "US"))
	o = p.waitStatus(o.ID, saga.Cancelled)
	if got := historyPath(o); !slices.Equal(got, []string{"PENDING", "RESERVED", "COMPENSATING", "CANCELLED"}) {
		t.Fatalf("history = %v", got)
	}
	if o.FailureReason != "payment declined: card_declined" {
		t.Fatalf("reason = %q", o.FailureReason)
	}
	if a, r := p.stock("SKU-MOUSE"); a != 1000 || r != 0 {
		t.Fatalf("stock not released: %d/%d", a, r)
	}
	if n := p.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id = $1 AND status = 'released'", o.ID); n != 1 {
		t.Fatal("reservation not released")
	}
}

func TestShippingFailureRefundsAndReleases(t *testing.T) {
	p := start(t, options{})
	o := p.place(orderReq(payment.TokenOK, "AQ"))
	o = p.waitStatus(o.ID, saga.Cancelled)
	if got := historyPath(o); !slices.Equal(got, []string{"PENDING", "RESERVED", "PAID", "COMPENSATING", "CANCELLED"}) {
		t.Fatalf("history = %v", got)
	}
	if !strings.Contains(o.FailureReason, "no carrier serves AQ") {
		t.Fatalf("reason = %q", o.FailureReason)
	}
	if n := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'refunded'", o.ID); n != 1 {
		t.Fatal("payment not refunded")
	}
	if a, r := p.stock("SKU-KEYBOARD"); a != 500 || r != 0 {
		t.Fatalf("stock not released: %d/%d", a, r)
	}
	if len(o.PendingCompensations) != 0 {
		t.Fatalf("pending compensations left: %v", o.PendingCompensations)
	}
}

func TestOrderAPI(t *testing.T) {
	p := start(t, options{})
	req := orderReq(payment.TokenOK, "US")
	hdr := map[string]string{"Idempotency-Key": "checkout-123"}

	var first, second orders.Order
	if code := p.do(http.MethodPost, "/v1/orders", req, hdr, &first); code != http.StatusCreated {
		t.Fatalf("first: %d", code)
	}
	if code := p.do(http.MethodPost, "/v1/orders", req, hdr, &second); code != http.StatusOK || second.ID != first.ID {
		t.Fatalf("retry: %d %s vs %s", code, second.ID, first.ID)
	}
	other := req
	other.Items = []orders.Item{{SKU: "SKU-MOUSE", Quantity: 9, UnitPriceCents: 1}}
	if code := p.do(http.MethodPost, "/v1/orders", other, hdr, nil); code != http.StatusConflict {
		t.Fatalf("key reuse with different body: %d", code)
	}
	if n := p.scalar("SELECT count(*) FROM orders.orders"); n != 1 {
		t.Fatalf("orders = %d", n)
	}

	var verr struct {
		Error   string   `json:"error"`
		Details []string `json:"details"`
	}
	if code := p.do(http.MethodPost, "/v1/orders", orders.PlaceOrderRequest{}, nil, &verr); code != http.StatusUnprocessableEntity || len(verr.Details) < 4 {
		t.Fatalf("validation: %d %+v", code, verr)
	}
	if code := p.do(http.MethodPost, "/v1/orders", map[string]any{"bogus": 1}, nil, nil); code != http.StatusBadRequest {
		t.Fatalf("unknown field: %d", code)
	}
	if code := p.do(http.MethodGet, "/v1/orders/not-a-uuid", nil, nil, nil); code != http.StatusBadRequest {
		t.Fatalf("bad id: %d", code)
	}
	if code := p.do(http.MethodGet, "/v1/orders/00000000-0000-0000-0000-000000000001", nil, nil, nil); code != http.StatusNotFound {
		t.Fatalf("missing: %d", code)
	}

	p.waitStatus(first.ID, saga.Completed)
	var got orders.Order
	if code := p.do(http.MethodGet, "/v1/orders/"+first.ID.String(), nil, nil, &got); code != http.StatusOK || len(got.History) < 4 || len(got.Items) != 2 {
		t.Fatalf("get: %d %+v", code, got)
	}
	var list struct{ Orders []orders.Order }
	if code := p.do(http.MethodGet, "/v1/orders?status=COMPLETED&limit=10", nil, nil, &list); code != http.StatusOK || len(list.Orders) != 1 {
		t.Fatalf("list: %d %d", code, len(list.Orders))
	}
	if code := p.do(http.MethodGet, "/v1/orders?status=NOPE", nil, nil, nil); code != http.StatusBadRequest {
		t.Fatalf("bad status filter: %d", code)
	}
	var stats struct {
		OrdersByStatus map[string]int `json:"orders_by_status"`
	}
	if code := p.do(http.MethodGet, "/v1/stats", nil, nil, &stats); code != http.StatusOK || stats.OrdersByStatus["COMPLETED"] != 1 || stats.OrdersByStatus["PENDING"] != 0 {
		t.Fatalf("stats: %d %+v", code, stats)
	}
}

func TestGatewayOutageDeadLettersThenReplayCompletes(t *testing.T) {
	p := start(t, options{maxAttempts: 3})
	p.gateway.SetFailureRate(1) // outage
	o := p.place(orderReq(payment.TokenOK, "US"))

	var dead []*dlq.DeadLetter
	testutil.Eventually(t, 10*time.Second, "charge dead-lettered and recorded", func() bool {
		var err error
		dead, err = p.dlq.List(context.Background(), dlq.Filter{Status: dlq.StatusPending})
		if err != nil {
			t.Fatal(err)
		}
		return len(dead) == 1
	})
	d := dead[0]
	if d.Consumer != "payment" || d.OriginalSubject != "cmd.payment.charge" || d.Attempts != 3 || !strings.Contains(d.Error, "unavailable") {
		t.Fatalf("dead letter = %+v", d)
	}
	if cur, _ := p.store.Get(context.Background(), o.ID); cur.Status != saga.Reserved {
		t.Fatalf("order should wait in RESERVED, is %s", cur.Status)
	}

	p.gateway.SetFailureRate(0) // outage over
	replayed, err := p.dlq.Replay(context.Background(), d.ID)
	if err != nil || replayed.Status != dlq.StatusReplayed || replayed.ReplayCount != 1 {
		t.Fatalf("replay: %+v %v", replayed, err)
	}
	if _, err := p.dlq.Replay(context.Background(), d.ID); err == nil {
		t.Fatal("second replay of the same dead letter allowed")
	}
	p.waitStatus(o.ID, saga.Completed)
	counts, _ := p.dlq.Counts(context.Background())
	if counts[dlq.StatusPending] != 0 || counts[dlq.StatusReplayed] != 1 {
		t.Fatalf("dlq counts = %v", counts)
	}
}

func TestDiscardDeadLetter(t *testing.T) {
	p := start(t, options{maxAttempts: 2})
	o := p.place(orderReq(payment.TokenGatewayDown, "US"))
	var id int64
	testutil.Eventually(t, 10*time.Second, "dead letter recorded", func() bool {
		l, _ := p.dlq.List(context.Background(), dlq.Filter{Consumer: "payment"})
		if len(l) == 1 {
			id = l[0].ID
		}
		return len(l) == 1
	})
	if err := p.dlq.Discard(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if err := p.dlq.Discard(context.Background(), id); err == nil {
		t.Fatal("discarding twice succeeded")
	}
	if err := p.dlq.Discard(context.Background(), 999999); err == nil {
		t.Fatal("discarding a missing dead letter succeeded")
	}
	if cur, _ := p.store.Get(context.Background(), o.ID); cur.Status != saga.Reserved {
		t.Fatalf("status = %s", cur.Status)
	}
}

// TestChaos runs many concurrent orders through flaky dependencies with every
// message delivered twice, then checks the system-wide invariants.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test is slow")
	}
	p := start(t, options{gatewayFailureRate: 0.3, carrierFailureRate: 0.3, maxAttempts: 30, duplicateEvery: true})
	checkChaos(t, p)
}

// The same chaos with breakers that open and probe all the time (a 30%
// failure rate is well above their 25% threshold here): holding messages
// must not break an invariant either.
func TestChaosWithBreakers(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test is slow")
	}
	p := start(t, options{gatewayFailureRate: 0.3, carrierFailureRate: 0.3, maxAttempts: 30, duplicateEvery: true, breakers: true, breakerRatio: 0.25})
	checkChaos(t, p)
	if v := promtest.ToFloat64(p.metrics.BreakerChanges.WithLabelValues("payment-gateway", "open")); v == 0 {
		t.Error("the gateway breaker never opened; the test is not exercising it")
	}
}

func checkChaos(t *testing.T, p *pipeline) {
	t.Helper()
	const n = 60
	p.placeRandom(n, 7)
	p.checkInvariants(n)
	// Duplicates were delivered and absorbed by the inboxes: each saga
	// transition happened once even though every reply arrived twice.
	dupes := p.scalar("SELECT count(*) FROM orders.order_history WHERE detail LIKE 'ignored:%'")
	transitions := p.scalar("SELECT count(*) FROM orders.order_history WHERE detail IS NULL OR detail NOT LIKE 'ignored:%'")
	if dupes != 0 {
		t.Errorf("%d duplicate replies reached the state machine; the inbox should stop them", dupes)
	}
	if transitions < n*2 {
		t.Errorf("only %d transitions for %d orders", transitions, n)
	}
}

// placeRandom places n random orders concurrently (deterministic per seed)
// and waits until every order is terminal.
func (p *pipeline) placeRandom(n int, seed uint64) []*orders.Order {
	p.t.Helper()
	rng := rand.New(rand.NewPCG(seed, 11)) //nolint:gosec // deterministic test
	skus := []string{"SKU-KEYBOARD", "SKU-MOUSE", "SKU-MONITOR", "SKU-LAPTOP", "SKU-HEADSET", "SKU-RARE"}
	tokens := []string{payment.TokenOK, payment.TokenOK, payment.TokenOK, payment.TokenDeclined}
	countries := []string{"US", "DE", "IN", "AQ"}

	reqs := make([]orders.PlaceOrderRequest, n)
	for i := range reqs {
		perm := rng.Perm(len(skus))[:1+rng.IntN(3)]
		var items []orders.Item
		for _, k := range perm {
			items = append(items, orders.Item{SKU: skus[k], Quantity: 1 + rng.IntN(3), UnitPriceCents: int64(100 + rng.IntN(5000))})
		}
		reqs[i] = orderReq(tokens[rng.IntN(len(tokens))], countries[rng.IntN(len(countries))], items...)
	}
	placed := make([]*orders.Order, n)
	var wg sync.WaitGroup
	for i := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			placed[i] = p.place(reqs[i])
			if p.afterPlace != nil {
				p.afterPlace(i, placed[i])
			}
		}()
	}
	wg.Wait()

	testutil.Eventually(p.t, 60*time.Second, "all orders terminal", func() bool {
		return p.scalar("SELECT count(*) FROM orders.orders WHERE status NOT IN ('COMPLETED', 'CANCELLED')") == 0
	})
	return placed
}

// checkInvariants verifies, once every order is terminal, that stock is
// conserved and that every order's participants agree with its outcome.
func (p *pipeline) checkInvariants(n int) {
	t := p.t
	t.Helper()
	completed := p.scalar("SELECT count(*) FROM orders.orders WHERE status = 'COMPLETED'")
	cancelled := p.scalar("SELECT count(*) FROM orders.orders WHERE status = 'CANCELLED'")
	t.Logf("completed=%d cancelled=%d gateway_calls=%d", completed, cancelled, p.gateway.Calls())
	if completed == 0 || cancelled == 0 || completed+cancelled != n {
		t.Fatalf("completed=%d cancelled=%d", completed, cancelled)
	}

	// Stock is conserved and "reserved" equals what live reservations hold.
	initial := map[string]int{"SKU-KEYBOARD": 500, "SKU-MOUSE": 1000, "SKU-MONITOR": 200, "SKU-LAPTOP": 100, "SKU-HEADSET": 300, "SKU-RARE": 1}
	for sku, init := range initial {
		a, r := p.stock(sku)
		if a+r != init {
			t.Errorf("%s: available %d + reserved %d != %d", sku, a, r, init)
		}
		held := p.scalar(`SELECT COALESCE(sum((i->>'quantity')::int), 0) FROM inventory.reservations, jsonb_array_elements(items) i
			WHERE status = 'reserved' AND i->>'sku' = $1`, sku)
		if held != r {
			t.Errorf("%s: reserved column %d != live reservations %d", sku, r, held)
		}
	}
	// Every completed order holds its stock, money and shipment; no
	// cancelled order holds any of them.
	checks := map[string]string{
		"completed order without captured payment": `SELECT count(*) FROM orders.orders o WHERE status = 'COMPLETED'
			AND NOT EXISTS (SELECT 1 FROM payments.payments p WHERE p.order_id = o.id AND p.status = 'captured')`,
		"cancelled order still charged": `SELECT count(*) FROM orders.orders o JOIN payments.payments p ON p.order_id = o.id
			WHERE o.status = 'CANCELLED' AND p.status = 'captured'`,
		"cancelled order still holds stock": `SELECT count(*) FROM orders.orders o JOIN inventory.reservations r ON r.order_id = o.id
			WHERE o.status = 'CANCELLED' AND r.status = 'reserved'`,
		"cancelled order still shipped": `SELECT count(*) FROM orders.orders o JOIN shipping.shipments s ON s.order_id = o.id
			WHERE o.status = 'CANCELLED' AND s.status = 'scheduled'`,
		"completed order without reservation": `SELECT count(*) FROM orders.orders o WHERE status = 'COMPLETED'
			AND NOT EXISTS (SELECT 1 FROM inventory.reservations r WHERE r.order_id = o.id AND r.status = 'reserved')`,
		"completed order without shipment": `SELECT count(*) FROM orders.orders o WHERE status = 'COMPLETED'
			AND NOT EXISTS (SELECT 1 FROM shipping.shipments s WHERE s.order_id = o.id AND s.status = 'scheduled')`,
		"terminal order with a deadline": `SELECT count(*) FROM orders.orders WHERE status IN ('COMPLETED', 'CANCELLED') AND deadline_at IS NOT NULL`,
		"orders shipped to AQ":           `SELECT count(*) FROM orders.orders WHERE status = 'COMPLETED' AND ship_country = 'AQ'`,
		"dead letters":                   `SELECT count(*) FROM ops.dead_letters`,
	}
	for name, sql := range checks {
		if c := p.scalar(sql); c != 0 {
			t.Errorf("%s: %d", name, c)
		}
	}
}
