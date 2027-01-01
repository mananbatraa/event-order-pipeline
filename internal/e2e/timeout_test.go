package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// short deadlines so stuck orders time out quickly; the consumer backoff in
// the harness is a few milliseconds, so healthy steps finish well inside.
var fast = orders.Deadlines{Step: 700 * time.Millisecond, Compensation: 500 * time.Millisecond}

// clockBehind makes participants miss every command deadline, so the tests
// below exercise what protects an order even then: the tombstones.
const clockBehind = -time.Hour

// deadLetter waits for the single pending dead letter on subject.
func (p *pipeline) deadLetter(subject string) *dlq.DeadLetter {
	p.t.Helper()
	var d *dlq.DeadLetter
	testutil.Eventually(p.t, 10*time.Second, subject+" dead-lettered", func() bool {
		l, err := p.dlq.List(context.Background(), dlq.Filter{Status: dlq.StatusPending})
		if err != nil {
			p.t.Fatal(err)
		}
		for _, x := range l {
			if x.OriginalSubject == subject {
				d = x
				return true
			}
		}
		return false
	})
	return d
}

// replayAndSettle replays a dead letter and waits until the participant has
// processed it (its inbox has the message).
func (p *pipeline) replayAndSettle(d *dlq.DeadLetter, schema, consumerName string) {
	p.t.Helper()
	if _, err := p.dlq.Replay(context.Background(), d.ID); err != nil {
		p.t.Fatal(err)
	}
	testutil.Eventually(p.t, 10*time.Second, "replayed message processed", func() bool {
		return p.scalar("SELECT count(*) FROM "+schema+".inbox WHERE consumer = $1 AND message_id = $2", consumerName, *d.MessageID) == 1
	})
}

func (p *pipeline) historyHas(id uuid.UUID, eventType string) int {
	p.t.Helper()
	return p.scalar("SELECT count(*) FROM orders.order_history WHERE order_id = $1 AND event_type = $2", id, eventType)
}

// A reserve command stuck in the DLQ: the saga gives up, release leaves a
// tombstone, and the replayed reserve is refused instead of leaking stock.
func TestTimeoutInPendingTombstonesLateReserve(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast, clockOffset: clockBehind})
	p.faults.fail(messaging.CmdReserveInventory)
	before, _ := p.stock("SKU-MOUSE")
	o := p.place(orderReq(payment.TokenOK, "US"))
	d := p.deadLetter(messaging.CmdReserveInventory)

	got := p.waitStatus(o.ID, saga.Cancelled)
	if got.FailureReason != "timed out in PENDING waiting for inventory" || got.Timeouts != 1 || got.DeadlineAt != nil {
		t.Fatalf("cancelled order = %+v", got)
	}
	p.faults.heal()
	p.replayAndSettle(d, "inventory", "inventory")

	if after, _ := p.stock("SKU-MOUSE"); after != before {
		t.Fatalf("late reserve took stock: %d -> %d", before, after)
	}
	if st := p.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id = $1 AND status = 'released'", o.ID); st != 1 {
		t.Fatal("no released tombstone")
	}
	testutil.Eventually(t, 5*time.Second, "late rejection reached the saga and was ignored", func() bool {
		return p.historyHas(o.ID, messaging.EvtInventoryRejected) == 1
	})
	if cur, _ := p.store.Get(context.Background(), o.ID); cur.Status != saga.Cancelled {
		t.Fatalf("status changed to %s", cur.Status)
	}
}

// A charge stuck in the DLQ: the timeout voids it at the gateway, so the
// replayed charge cannot take money for a cancelled order.
func TestTimeoutInReservedVoidsLateCharge(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast, clockOffset: clockBehind})
	before, _ := p.stock("SKU-MOUSE")
	o := p.place(orderReq(payment.TokenGatewayDown, "US"))
	d := p.deadLetter(messaging.CmdChargePayment)

	got := p.waitStatus(o.ID, saga.Cancelled)
	if got.FailureReason != "timed out in RESERVED waiting for payment" {
		t.Fatalf("reason = %q", got.FailureReason)
	}
	if after, _ := p.stock("SKU-MOUSE"); after != before {
		t.Fatalf("stock not released: %d -> %d", before, after)
	}
	p.replayAndSettle(d, "payments", "payment")
	if st := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'voided'", o.ID); st != 1 {
		t.Fatal("payment not voided")
	}
	if cur, _ := p.store.Get(context.Background(), o.ID); cur.Status != saga.Cancelled {
		t.Fatalf("status changed to %s", cur.Status)
	}
}

// A booking stuck in the DLQ: the PAID timeout cancels the booking, refunds
// and releases; the replayed booking request is refused.
func TestTimeoutInPaidCancelsShipmentAndRefunds(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast, clockOffset: clockBehind})
	p.faults.fail(messaging.CmdScheduleShipment)
	before, _ := p.stock("SKU-MOUSE")
	o := p.place(orderReq(payment.TokenOK, "US"))
	d := p.deadLetter(messaging.CmdScheduleShipment)

	got := p.waitStatus(o.ID, saga.Cancelled)
	if got.FailureReason != "timed out in PAID waiting for shipping" {
		t.Fatalf("reason = %q", got.FailureReason)
	}
	if v := promtest.ToFloat64(p.metrics.SagaTimeouts.WithLabelValues("PAID")); v != 1 {
		t.Errorf("PAID timeouts metric = %v", v)
	}
	if n := p.scalar("SELECT count(*) FROM payments.payments WHERE order_id = $1 AND status = 'refunded'", o.ID); n != 1 {
		t.Fatal("payment not refunded")
	}
	if after, _ := p.stock("SKU-MOUSE"); after != before {
		t.Fatalf("stock not released: %d -> %d", before, after)
	}
	p.faults.heal()
	p.replayAndSettle(d, "shipping", "shipping")
	if n := p.scalar("SELECT count(*) FROM shipping.shipments WHERE order_id = $1 AND status = 'cancelled'", o.ID); n != 1 {
		t.Fatal("no cancelled shipment tombstone")
	}
}

// A compensation that keeps failing is re-sent on every compensation
// deadline until it succeeds; the order never finishes half-compensated.
func TestCompensationIsRetriedUntilItSucceeds(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast})
	p.faults.fail(messaging.CmdReleaseInventory)
	o := p.place(orderReq(payment.TokenDeclined, "US"))
	p.deadLetter(messaging.CmdReleaseInventory)

	testutil.Eventually(t, 10*time.Second, "release re-sent by the compensation deadline", func() bool {
		cur, _ := p.store.Get(context.Background(), o.ID)
		return cur.Status == saga.Compensating && cur.Timeouts >= 2
	})
	p.faults.heal()
	got := p.waitStatus(o.ID, saga.Cancelled)
	if got.FailureReason != "payment declined: card_declined" {
		t.Fatalf("reason = %q (the original failure must survive retries)", got.FailureReason)
	}
	if n := p.historyHas(o.ID, saga.Timeout); n < 2 {
		t.Fatalf("history has %d timeouts", n)
	}
	a, r := p.stock("SKU-MOUSE")
	if r != 0 || a != 1000 {
		t.Fatalf("stock = %d/%d", a, r)
	}
}

// TestChaosWithDeadlines runs the chaos workload with deadlines short enough
// that many orders time out while their messages are still being retried,
// so late replies race compensations. The invariants must still hold.
func TestChaosWithDeadlines(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test is slow")
	}
	// The result must not depend on whether participants drop late commands
	// (clocks agree) or handle them (clocks behind).
	for name, offset := range map[string]time.Duration{"clocks agree": 0, "participants' clocks behind": clockBehind} {
		t.Run(name, func(t *testing.T) {
			p := start(t, options{
				gatewayFailureRate: 0.3, carrierFailureRate: 0.3, maxAttempts: 40, duplicateEvery: true,
				deadlines:    orders.Deadlines{Step: 400 * time.Millisecond, Compensation: 300 * time.Millisecond},
				scanInterval: 10 * time.Millisecond, slowOrders: 15, clockOffset: offset,
			})
			const n = 60
			p.placeRandom(n, 13)
			// Let late replies drain so the participants' final state is settled.
			testutil.Eventually(t, 20*time.Second, "outboxes drained", func() bool {
				return p.scalar(`SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL) +
					(SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL) +
					(SELECT count(*) FROM payments.outbox WHERE published_at IS NULL) +
					(SELECT count(*) FROM shipping.outbox WHERE published_at IS NULL)`) == 0
			})
			time.Sleep(500 * time.Millisecond)
			p.checkInvariants(n)
			timedOut := p.scalar("SELECT count(DISTINCT order_id) FROM orders.order_history WHERE event_type = $1", saga.Timeout)
			t.Logf("orders that timed out at least once: %d", timedOut)
			if timedOut == 0 {
				t.Fatal("no order timed out; the test is not exercising deadlines")
			}
		})
	}
}
