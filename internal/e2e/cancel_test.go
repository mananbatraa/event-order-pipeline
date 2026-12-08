package e2e

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// The shipment booking keeps failing, so the order waits in PAID; the
// customer cancels. The saga stops, the cancellation joins the order's
// trace, and once the carrier recovers the order ends CANCELLED holding no
// stock, no money and no shipment, whichever of the late booking and its
// cancellation the shipping service handles first.
func TestCustomerCancelInPaid(t *testing.T) {
	p := start(t, options{maxAttempts: 1000})
	p.faults.fail(messaging.CmdScheduleShipment)
	before, _ := p.stock("SKU-MOUSE")
	o := p.place(orderReq(payment.TokenOK, "US"))
	p.waitStatus(o.ID, saga.Paid)

	var got orders.Order
	code := p.do(http.MethodPost, "/v1/orders/"+o.ID.String()+"/cancel", map[string]string{"reason": "ordered the wrong size"}, nil, &got)
	if code != http.StatusAccepted {
		t.Fatalf("cancel: status %d", code)
	}
	if got.Status != saga.Compensating || got.FailureReason != "cancelled by customer: ordered the wrong size" ||
		len(got.PendingCompensations) != 3 {
		t.Fatalf("cancel response %+v", got)
	}
	p.faults.heal()

	final := p.waitStatus(o.ID, saga.Cancelled)
	if final.FailureReason != "cancelled by customer: ordered the wrong size" || final.Timeouts != 0 {
		t.Fatalf("cancelled order %+v", final)
	}
	if path := historyPath(final); strings.Join(path, ",") != "PENDING,RESERVED,PAID,COMPENSATING,CANCELLED" {
		t.Errorf("history path %v", path)
	}
	if after, reserved := p.stock("SKU-MOUSE"); after != before || reserved != 0 {
		t.Errorf("stock %d (reserved %d), want %d", after, reserved, before)
	}
	if n := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'refunded'", o.ID); n != 1 {
		t.Error("payment not refunded")
	}
	testutil.Eventually(t, 10*time.Second, "late booking settled", func() bool {
		return p.scalar("SELECT count(*) FROM shipping.shipments WHERE order_id = $1 AND status = 'cancelled'", o.ID) == 1
	})
	if v := promtest.ToFloat64(p.metrics.CancelRequests.WithLabelValues("accepted")); v != 1 {
		t.Errorf("accepted cancel metric = %v", v)
	}
	if v := promtest.ToFloat64(p.metrics.SagaTransitions.WithLabelValues("PAID", "COMPENSATING", saga.CancelRequested)); v != 1 {
		t.Errorf("cancel transition metric = %v", v)
	}

	// The cancellation is part of the order's trace: "order cancel" is a
	// child inside it that links to the customer's request, and the
	// compensations it sent are traced under it.
	p.waitSpans(o.TraceID, "order cancel", "publish "+messaging.CmdCancelShipment, "process "+messaging.CmdRefundPayment)
	var cancelSpan trace.SpanID
	for _, s := range testutil.SpansInTrace(o.TraceID) {
		if s.Name() != "order cancel" {
			continue
		}
		cancelSpan = s.SpanContext().SpanID()
		if testutil.SpanAttr(s, "order.cancel_result") != "accepted" || testutil.SpanAttr(s, "saga.from") != "PAID" {
			t.Errorf("cancel span attributes %v", s.Attributes())
		}
		if len(s.Links()) != 1 || s.Links()[0].SpanContext.TraceID().String() == o.TraceID {
			t.Errorf("cancel span links %+v, want one link to the cancel request's trace", s.Links())
		}
	}
	for _, s := range testutil.SpansInTrace(o.TraceID) {
		if strings.HasPrefix(s.Name(), "publish cmd.") && s.Parent().SpanID() == cancelSpan {
			return
		}
	}
	t.Error("no compensation publish under the cancel span")
}

// The charge keeps failing transiently, so the order waits in RESERVED;
// the customer cancels. The refund the cancel sends voids the charge (or
// refunds it, if the charge got through first), so no money is taken.
func TestCustomerCancelInReserved(t *testing.T) {
	p := start(t, options{maxAttempts: 1000})
	p.faults.fail(messaging.CmdChargePayment)
	before, _ := p.stock("SKU-MOUSE")
	o := p.place(orderReq(payment.TokenOK, "US"))
	p.waitStatus(o.ID, saga.Reserved)

	var got orders.Order
	if code := p.do(http.MethodPost, "/v1/orders/"+o.ID.String()+"/cancel", nil, nil, &got); code != http.StatusAccepted {
		t.Fatalf("cancel: status %d", code)
	}
	if got.FailureReason != saga.CancelledByCustomer {
		t.Fatalf("reason %q", got.FailureReason)
	}
	p.faults.heal()
	p.waitStatus(o.ID, saga.Cancelled)
	if after, reserved := p.stock("SKU-MOUSE"); after != before || reserved != 0 {
		t.Errorf("stock %d (reserved %d), want %d", after, reserved, before)
	}
	testutil.Eventually(t, 10*time.Second, "late charge settled", func() bool {
		return p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status IN ('voided', 'refunded')", o.ID) == 1
	})
	if n := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'captured'", o.ID); n != 0 {
		t.Error("money taken for a cancelled order")
	}
	if p.scalar("SELECT count(*) FROM shipping.shipments WHERE order_id = $1", o.ID) != 0 {
		t.Error("a cancelled order was shipped")
	}
}

// The API's answers for every other case.
func TestCancelAPI(t *testing.T) {
	p := start(t, options{})
	done := p.place(orderReq(payment.TokenOK, "US"))
	p.waitStatus(done.ID, saga.Completed)
	declined := p.place(orderReq(payment.TokenDeclined, "US"))
	p.waitStatus(declined.ID, saga.Cancelled)

	cases := []struct {
		name string
		id   string
		body any
		want int
	}{
		{"completed order", done.ID.String(), nil, http.StatusConflict},
		{"already cancelled", declined.ID.String(), nil, http.StatusOK},
		{"unknown order", uuid.NewString(), nil, http.StatusNotFound},
		{"bad id", "not-a-uuid", nil, http.StatusBadRequest},
		{"reason too long", declined.ID.String(), map[string]string{"reason": strings.Repeat("x", orders.MaxCancelReasonLen+1)}, http.StatusUnprocessableEntity},
		{"control characters", declined.ID.String(), map[string]string{"reason": "a\x00b"}, http.StatusUnprocessableEntity},
		{"unknown field", declined.ID.String(), map[string]string{"why": "x"}, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out map[string]any
			if code := p.do(http.MethodPost, "/v1/orders/"+tc.id+"/cancel", tc.body, nil, &out); code != tc.want {
				t.Fatalf("status %d, want %d (%v)", code, tc.want, out)
			}
		})
	}
	var o orders.Order
	p.do(http.MethodGet, "/v1/orders/"+declined.ID.String(), nil, nil, &o)
	if o.FailureReason != "payment declined: card_declined" {
		t.Errorf("a no-op cancel changed the reason to %q", o.FailureReason)
	}
	if v := promtest.ToFloat64(p.metrics.CancelRequests.WithLabelValues("refused")); v != 1 {
		t.Errorf("refused metric = %v", v)
	}
	if v := promtest.ToFloat64(p.metrics.CancelRequests.WithLabelValues("already_cancelling")); v != 1 {
		t.Errorf("already_cancelling metric = %v", v)
	}
}

// TestChaosWithCustomerCancels runs the chaos workload while customers
// cancel half of the orders at random moments, so cancellations race every
// saga step, retries, duplicate deliveries and late replies. On top of the
// usual invariants, every accepted cancellation must end CANCELLED with the
// customer's reason, and only COMPLETED orders may refuse one.
func TestChaosWithCustomerCancels(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test is slow")
	}
	p := start(t, options{gatewayFailureRate: 0.3, carrierFailureRate: 0.3, maxAttempts: 40, duplicateEvery: true, slowOrders: 3})
	var mu sync.Mutex
	outcome := map[uuid.UUID]int{}
	p.afterPlace = func(i int, o *orders.Order) {
		if i%2 == 1 {
			return
		}
		time.Sleep(time.Duration(i*37%600) * time.Millisecond) // 0-0.6 s: anywhere in the saga, or after it
		var out map[string]any
		code := p.do(http.MethodPost, "/v1/orders/"+o.ID.String()+"/cancel", map[string]string{"reason": "chaos"}, nil, &out)
		mu.Lock()
		outcome[o.ID] = code
		mu.Unlock()
	}
	const n = 60
	p.placeRandom(n, 21)
	p.checkInvariants(n)

	counts := map[int]int{}
	for id, code := range outcome {
		counts[code]++
		o, err := p.store.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		switch code {
		case http.StatusAccepted:
			if o.Status != saga.Cancelled || o.FailureReason != "cancelled by customer: chaos" {
				t.Errorf("accepted cancel of %s ended %s (%q)", id, o.Status, o.FailureReason)
			}
		case http.StatusConflict:
			if o.Status != saga.Completed {
				t.Errorf("refused cancel of %s, which ended %s", id, o.Status)
			}
		case http.StatusOK:
			if o.Status != saga.Cancelled {
				t.Errorf("no-op cancel of %s, which ended %s", id, o.Status)
			}
		default:
			t.Errorf("cancel of %s: status %d", id, code)
		}
	}
	from := map[string]int{}
	rows, err := p.pool.Query(context.Background(), "SELECT from_status, count(*) FROM orders.order_history WHERE event_type = $1 GROUP BY 1", saga.CancelRequested)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var st string
		var c int
		if err := rows.Scan(&st, &c); err != nil {
			t.Fatal(err)
		}
		from[st] = c
	}
	rows.Close()
	t.Logf("cancel responses: %v; cancels by state: %v", counts, from)
	if counts[http.StatusAccepted] == 0 || len(from) < 3 {
		t.Fatal("cancellations did not land across the saga; the test is not racing it")
	}
}
