package e2e

import (
	"context"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// The payment gateway goes down while orders keep coming. Without a breaker
// every charge burns its attempts and waits in the DLQ for an operator; with
// one, the charges wait and every order completes once the gateway is back.
func TestGatewayOutage(t *testing.T) {
	const n = 40
	for _, tc := range []struct {
		name     string
		breakers bool
	}{{"without breaker", false}, {"with breaker", true}} {
		t.Run(tc.name, func(t *testing.T) {
			// 10 attempts: the breaker opens on the 10th failure at the
			// latest, so not even one message can run out of them first.
			p := start(t, options{maxAttempts: 10, breakers: tc.breakers})
			p.gateway.SetFailureRate(1)
			placed := make([]*orders.Order, n)
			for i := range placed {
				placed[i] = p.place(orderReq(payment.TokenOK, "US", orders.Item{SKU: "SKU-MOUSE", Quantity: 1, UnitPriceCents: 100}))
			}
			testutil.Eventually(t, 10*time.Second, "all orders reach payment", func() bool {
				return p.scalar("SELECT count(*) FROM orders.orders WHERE status = 'RESERVED'") == n
			})
			deadLetters := func() int { return p.scalar("SELECT count(*) FROM ops.dead_letters") }
			if !tc.breakers {
				testutil.Eventually(t, 20*time.Second, "every charge dead-lettered", func() bool { return deadLetters() == n })
				if c := p.gateway.Calls(); c != n*10 {
					t.Errorf("gateway calls = %d, want every attempt of every order", c)
				}
				return
			}

			time.Sleep(2 * time.Second) // far longer than 10 attempts take
			calls := p.gateway.Calls()
			t.Logf("gateway calls during the outage: %d", calls)
			if calls > 40 {
				t.Errorf("%d calls reached the gateway during the outage", calls)
			}
			p.gateway.SetFailureRate(0)
			for _, o := range placed {
				p.waitStatus(o.ID, saga.Completed)
			}
			if d := deadLetters(); d != 0 {
				t.Errorf("%d dead letters", d)
			}
			if c := p.scalar("SELECT count(*) FROM payments.payments WHERE status = 'captured'"); c != n {
				t.Errorf("captured payments = %d", c)
			}
		})
	}
}

// Deadlines pass while the gateway is down: the orders compensate, and the
// held charges and refunds settle, in whatever order, without keeping money.
// Participants drop the charges the saga gave up on, so the customers are not
// even charged. If a participant's clock runs behind it may still charge, and
// the refund makes up for it.
func TestGatewayOutageLongerThanDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset time.Duration
	}{{"clocks agree", 0}, {"participants' clocks behind", clockBehind}} {
		t.Run(tc.name, func(t *testing.T) {
			p := start(t, options{maxAttempts: 10, breakers: true, clockOffset: tc.offset,
				deadlines: orders.Deadlines{Step: 500 * time.Millisecond, Compensation: 400 * time.Millisecond}})
			before, _ := p.stock("SKU-MOUSE")
			p.gateway.SetFailureRate(1)
			var placed []*orders.Order
			for range 12 {
				placed = append(placed, p.place(orderReq(payment.TokenOK, "US")))
			}
			testutil.Eventually(t, 10*time.Second, "every order timed out waiting for payment", func() bool {
				return p.scalar("SELECT count(*) FROM orders.orders WHERE status = 'COMPENSATING'") == len(placed)
			})
			p.gateway.SetFailureRate(0)
			for _, o := range placed {
				p.waitStatus(o.ID, saga.Cancelled)
			}
			testutil.Eventually(t, 10*time.Second, "no money kept", func() bool {
				return p.scalar("SELECT count(*) FROM payments.payments WHERE status NOT IN ('refunded', 'voided')") == 0
			})
			refunded := p.scalar("SELECT count(*) FROM payments.payments WHERE status = 'refunded'")
			t.Logf("%d of %d customers were charged and refunded", refunded, len(placed))
			if tc.offset == 0 {
				if refunded != 0 {
					t.Errorf("%d charges went through for orders already given up on", refunded)
				}
				testutil.Eventually(t, 5*time.Second, "every held charge expired", func() bool {
					return promtest.ToFloat64(p.metrics.ConsumerMessages.WithLabelValues("payment", messaging.CmdChargePayment, "expired")) == float64(len(placed))
				})
			}
			if d := p.scalar("SELECT count(*) FROM ops.dead_letters"); d != 0 {
				t.Errorf("%d dead letters", d)
			}
			if after, reserved := p.stock("SKU-MOUSE"); after != before || reserved != 0 {
				t.Errorf("stock %d -> %d, reserved %d", before, after, reserved)
			}
		})
	}
}

// Replaying a dead-lettered charge after the saga gave up drops it: nothing
// is charged, answered or dead-lettered again.
func TestReplayOfExpiredCommand(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast})
	o := p.place(orderReq(payment.TokenGatewayDown, "US"))
	d := p.deadLetter(messaging.CmdChargePayment)
	p.waitStatus(o.ID, saga.Cancelled)
	calls := p.gateway.Calls()
	if _, err := p.dlq.Replay(context.Background(), d.ID); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, 5*time.Second, "replay dropped as expired", func() bool {
		return promtest.ToFloat64(p.metrics.ConsumerMessages.WithLabelValues("payment", messaging.CmdChargePayment, "expired")) == 1
	})
	if c := p.gateway.Calls(); c != calls {
		t.Errorf("the replay called the gateway (%d -> %d calls)", calls, c)
	}
	if n := p.historyHas(o.ID, messaging.EvtPaymentFailed); n != 0 {
		t.Errorf("the replay was answered %d times", n)
	}
}
