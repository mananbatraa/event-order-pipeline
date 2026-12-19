package metrics_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	dbtest "github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestHooks(t *testing.T) {
	m := metrics.New()
	m.ConsumerHook("payment")("cmd.payment.charge", consumer.Acked, 20*time.Millisecond)
	m.ConsumerHook("payment")("cmd.payment.charge", consumer.Retried, time.Millisecond)
	m.RelayHook("orders")(3)
	m.PrunerHook("inventory")(1000)
	m.PrunerHook("inventory")(250)
	m.Placed()
	m.Transition(saga.Pending, saga.Reserved, "evt.inventory.reserved")
	m.Finished(saga.Completed, 1500*time.Millisecond)
	m.TimedOut(saga.Paid)

	checks := map[string]float64{
		"acked":       testutil.ToFloat64(m.ConsumerMessages.WithLabelValues("payment", "cmd.payment.charge", "acked")),
		"retried":     testutil.ToFloat64(m.ConsumerMessages.WithLabelValues("payment", "cmd.payment.charge", "retried")),
		"published":   testutil.ToFloat64(m.OutboxPublished.WithLabelValues("orders")),
		"pruned":      testutil.ToFloat64(m.InboxPruned.WithLabelValues("inventory")),
		"placed":      testutil.ToFloat64(m.OrdersPlaced),
		"transitions": testutil.ToFloat64(m.SagaTransitions.WithLabelValues("PENDING", "RESERVED", "evt.inventory.reserved")),
		"timeouts":    testutil.ToFloat64(m.SagaTimeouts.WithLabelValues("PAID")),
	}
	want := map[string]float64{"acked": 1, "retried": 1, "published": 3, "pruned": 1250, "placed": 1, "transitions": 1, "timeouts": 1}
	for k, v := range want {
		if checks[k] != v {
			t.Errorf("%s = %v, want %v", k, checks[k], v)
		}
	}
	if n := testutil.CollectAndCount(m.OrderDuration); n != 1 {
		t.Errorf("order duration series = %d", n)
	}
}

func TestInstrumentUsesRoutePattern(t *testing.T) {
	m := metrics.New()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/orders/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	mux.Handle("GET /metrics", m.Handler())
	srv := httptest.NewServer(m.Instrument(mux))
	defer srv.Close()
	for _, p := range []string{"/v1/orders/" + uuid.NewString(), "/v1/orders/" + uuid.NewString(), "/nope"} {
		resp, err := http.Get(srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if v := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("GET /v1/orders/{id}", "404")); v != 2 {
		t.Errorf("route-labelled requests = %v, want 2 (one series for every id)", v)
	}
	if v := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("unmatched", "404")); v != 1 {
		t.Errorf("unmatched = %v", v)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, name := range []string{"eop_http_requests_total", "go_goroutines", "process_cpu_seconds_total"} {
		if !strings.Contains(string(body), name) {
			t.Errorf("/metrics lacks %s", name)
		}
	}
}

func TestDBCollector(t *testing.T) {
	pool := dbtest.NewDB(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO orders.outbox (message_id, subject, body, created_at) VALUES
		($1, 'cmd.x', '\x7b7d', now() - interval '30 seconds'), ($2, 'cmd.x', '\x7b7d', now())`, uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders (id, customer_id, status, total_cents, currency, ship_country, payment_token, deadline_at)
		VALUES ($1, 'c', 'RESERVED', 1, 'USD', 'US', 't', now() - interval '1 second'),
		       ($2, 'c', 'COMPLETED', 1, 'USD', 'US', 't', NULL)`, uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	// An older completed order must not count as in flight.
	if _, err := pool.Exec(ctx, `UPDATE orders.orders SET created_at = now() - interval '90 seconds' WHERE status = 'RESERVED';
		UPDATE orders.orders SET created_at = now() - interval '1 hour' WHERE status = 'COMPLETED'`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ops.dead_letters (dlq_stream_seq, consumer, original_subject, body, error, attempts)
		VALUES (1, 'payment', 'cmd.payment.charge', '\x7b7d', 'boom', 5)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO payments.inbox (consumer, message_id, message_type, processed_at) VALUES
		('payment', $1, 'cmd.payment.charge', now() - interval '2 days'), ('payment', $2, 'cmd.payment.charge', now())`, uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	c := &metrics.DBCollector{Pool: pool, OutboxSchemas: []string{"orders", "inventory", "bad schema!"},
		InboxSchemas: []string{"payments", "shipping", "bad schema!"}, Orders: true, DeadLetters: true}
	want := `
# HELP eop_dead_letters Recorded dead letters by status (pending, replayed, discarded).
# TYPE eop_dead_letters gauge
eop_dead_letters{status="discarded"} 0
eop_dead_letters{status="pending"} 1
eop_dead_letters{status="replayed"} 0
# HELP eop_orders Orders by saga status.
# TYPE eop_orders gauge
eop_orders{status="CANCELLED"} 0
eop_orders{status="COMPENSATING"} 0
eop_orders{status="COMPLETED"} 1
eop_orders{status="PAID"} 0
eop_orders{status="PENDING"} 0
eop_orders{status="RESERVED"} 1
# HELP eop_orders_overdue Non-terminal orders whose deadline has passed but which the timeout scanner has not handled yet.
# TYPE eop_orders_overdue gauge
eop_orders_overdue 1
# HELP eop_outbox_pending Outbox rows not yet published.
# TYPE eop_outbox_pending gauge
eop_outbox_pending{schema="inventory"} 0
eop_outbox_pending{schema="orders"} 2
# HELP eop_db_scrape_error 1 if reading database-backed metrics failed during this scrape.
# TYPE eop_db_scrape_error gauge
eop_db_scrape_error 0
`
	if err := testutil.CollectAndCompare(c, strings.NewReader(want),
		"eop_dead_letters", "eop_orders", "eop_orders_overdue", "eop_outbox_pending", "eop_db_scrape_error"); err != nil {
		t.Fatal(err)
	}
	// The in-flight gauge reports the oldest non-terminal order's age.
	inflight, err := testutil.CollectAndFormat(c, expfmt.TypeTextPlain, "eop_orders_oldest_inflight_seconds")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(inflight), "eop_orders_oldest_inflight_seconds 9") {
		t.Fatalf("in-flight gauge:\n%s", inflight)
	}

	// The relay lag gauge reports the oldest pending row's age.
	ages, err := testutil.CollectAndFormat(c, expfmt.TypeTextPlain, "eop_outbox_oldest_pending_seconds")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(ages), `eop_outbox_oldest_pending_seconds{schema="inventory"} 0`) ||
		!strings.Contains(string(ages), `eop_outbox_oldest_pending_seconds{schema="orders"} 3`) {
		t.Fatalf("lag gauge:\n%s", ages)
	}

	// The inbox gauge reports the oldest processed-message row's age (0 when empty).
	inboxAges, err := testutil.CollectAndFormat(c, expfmt.TypeTextPlain, "eop_inbox_oldest_seconds")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(inboxAges), `eop_inbox_oldest_seconds{schema="shipping"} 0`) ||
		!strings.Contains(string(inboxAges), `eop_inbox_oldest_seconds{schema="payments"} 172800`) ||
		strings.Contains(string(inboxAges), "bad schema") {
		t.Fatalf("inbox age gauge:\n%s", inboxAges)
	}

	pool.Close() // a broken database is reported, not panicked on
	if err := testutil.CollectAndCompare(c, strings.NewReader(`
# HELP eop_db_scrape_error 1 if reading database-backed metrics failed during this scrape.
# TYPE eop_db_scrape_error gauge
eop_db_scrape_error 1
`), "eop_db_scrape_error"); err != nil {
		t.Fatal(err)
	}
}
