package orders

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestDeadlinesFor(t *testing.T) {
	var zero Deadlines
	if zero.For(saga.Pending) != DefaultStepTimeout || zero.For(saga.Compensating) != DefaultCompensationTimeout {
		t.Error("defaults not applied")
	}
	d := Deadlines{Step: time.Second, Compensation: 2 * time.Second}
	for _, s := range []saga.Status{saga.Pending, saga.Reserved, saga.Paid} {
		if d.For(s) != time.Second {
			t.Errorf("%s: %s", s, d.For(s))
		}
	}
	if d.For(saga.Compensating) != 2*time.Second || d.For(saga.Completed) != 0 || d.For(saga.Cancelled) != 0 {
		t.Error("compensating/terminal deadlines wrong")
	}
	if d.deadline(saga.Completed) != nil {
		t.Error("terminal orders must have no deadline")
	}
}

func req() PlaceOrderRequest {
	return PlaceOrderRequest{CustomerID: "c", Currency: "USD", ShipCountry: "US", PaymentToken: "tok_visa",
		Items: []Item{{SKU: "SKU-MOUSE", Quantity: 1, UnitPriceCents: 100}}}
}

func setStatus(t *testing.T, s *Store, id uuid.UUID, st saga.Status, pending []string, deadline any) {
	t.Helper()
	if _, err := s.Pool.Exec(context.Background(), `UPDATE orders.orders SET status = $2, pending_compensations = $3,
		failure_reason = CASE WHEN $2 = 'COMPENSATING' THEN 'original failure' END, deadline_at = $4 WHERE id = $1`,
		id, st, pending, deadline); err != nil {
		t.Fatal(err)
	}
}

func TestTimeoutScanner(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	store := &Store{Pool: pool, Deadlines: Deadlines{Step: time.Hour}}
	place := func() *Order {
		o, _, err := store.PlaceOrder(ctx, req(), "")
		if err != nil {
			t.Fatal(err)
		}
		if o.DeadlineAt == nil || time.Until(*o.DeadlineAt) < 59*time.Minute {
			t.Fatalf("new order deadline = %v", o.DeadlineAt)
		}
		return o
	}
	past := time.Now().Add(-time.Second)
	pending, reserved, paid, comp, fresh, done := place(), place(), place(), place(), place(), place()
	setStatus(t, store, pending.ID, saga.Pending, []string{}, past)
	setStatus(t, store, reserved.ID, saga.Reserved, []string{}, past)
	setStatus(t, store, paid.ID, saga.Paid, []string{}, past)
	setStatus(t, store, comp.ID, saga.Compensating, []string{"refund_payment"}, past)
	setStatus(t, store, done.ID, saga.Completed, []string{}, past) // terminal: never timed out

	var timedOut []saga.Status
	sc := &TimeoutScanner{Pool: pool, Deadlines: Deadlines{Step: time.Hour, Compensation: time.Minute}, BatchSize: 2, Logger: slog.New(slog.DiscardHandler),
		Hooks: Hooks{TimedOut: func(s saga.Status) { timedOut = append(timedOut, s) }}}
	total := 0
	for {
		n, err := sc.ScanOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if n > 2 {
			t.Fatalf("batch of %d exceeds BatchSize", n)
		}
		total += n
	}
	if total != 4 || len(timedOut) != 4 {
		t.Fatalf("timed out %d orders (%v), want 4", total, timedOut)
	}

	want := map[uuid.UUID]struct {
		status  saga.Status
		pending []string
		cmds    []string
		reason  string
	}{
		pending.ID:  {saga.Compensating, []string{"release_inventory"}, []string{messaging.CmdReleaseInventory}, "timed out in PENDING waiting for inventory"},
		reserved.ID: {saga.Compensating, []string{"refund_payment", "release_inventory"}, []string{messaging.CmdRefundPayment, messaging.CmdReleaseInventory}, "timed out in RESERVED waiting for payment"},
		paid.ID: {saga.Compensating, []string{"cancel_shipment", "refund_payment", "release_inventory"},
			[]string{messaging.CmdCancelShipment, messaging.CmdRefundPayment, messaging.CmdReleaseInventory}, "timed out in PAID waiting for shipping"},
		comp.ID: {saga.Compensating, []string{"refund_payment"}, []string{messaging.CmdRefundPayment}, "original failure"},
	}
	for id, w := range want {
		o, err := store.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if o.Status != w.status || o.FailureReason != w.reason || o.Timeouts != 1 || len(o.PendingCompensations) != len(w.pending) {
			t.Errorf("%s: %+v", id, o)
		}
		if o.DeadlineAt == nil || time.Until(*o.DeadlineAt) > time.Minute || time.Until(*o.DeadlineAt) < 50*time.Second {
			t.Errorf("%s: new deadline %v should be the compensation deadline", id, o.DeadlineAt)
		}
		last := o.History[len(o.History)-1]
		if last.EventType != saga.Timeout || last.MessageID != nil {
			t.Errorf("%s: last history entry %+v", id, last)
		}
		var cmds []string
		rows, _ := pool.Query(ctx, "SELECT subject FROM orders.outbox WHERE subject LIKE 'cmd.%' AND convert_from(body, 'UTF8') LIKE '%' || $1 || '%' AND subject <> 'cmd.inventory.reserve' ORDER BY id", id.String())
		for rows.Next() {
			var s string
			_ = rows.Scan(&s)
			cmds = append(cmds, s)
		}
		rows.Close()
		if len(cmds) != len(w.cmds) {
			t.Errorf("%s: commands %v, want %v", id, cmds, w.cmds)
			continue
		}
		for i := range cmds {
			if cmds[i] != w.cmds[i] {
				t.Errorf("%s: commands %v, want %v", id, cmds, w.cmds)
			}
		}
	}
	for _, id := range []uuid.UUID{fresh.ID, done.ID} {
		o, _ := store.Get(ctx, id)
		if o.Timeouts != 0 {
			t.Errorf("%s (%s) was timed out", id, o.Status)
		}
	}
}

func TestTimeoutScannerRunStopsOnCancel(t *testing.T) {
	sc := &TimeoutScanner{Pool: testutil.NewDB(t), Interval: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- sc.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// Every forward command carries the deadline stored on the order, so a
// participant drops it exactly when the scanner is due to compensate it.
// Nothing else may expire: a compensation dropped for being late would leave
// stock or money held.
func TestCommandsCarryTheOrderDeadline(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	dl := Deadlines{Step: time.Hour, Compensation: time.Minute}
	store := &Store{Pool: pool, Deadlines: dl}
	orch := &Orchestrator{Pool: pool, Store: store, Deadlines: dl, Logger: slog.New(slog.DiscardHandler)}
	o, _, err := store.PlaceOrder(ctx, req(), "")
	if err != nil {
		t.Fatal(err)
	}
	sent := func(subject string) messaging.Envelope {
		t.Helper()
		var body []byte
		if err := pool.QueryRow(ctx, "SELECT body FROM orders.outbox WHERE subject = $1", subject).Scan(&body); err != nil {
			t.Fatalf("%s: %v", subject, err)
		}
		env, err := messaging.Decode(body)
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	apply := func(event string) {
		t.Helper()
		env, err := messaging.New(event, o.ID, map[string]string{})
		if err != nil {
			t.Fatal(err)
		}
		if err := orch.Handle(ctx, env); err != nil {
			t.Fatal(err)
		}
	}
	for _, step := range []struct{ event, command string }{
		{"", messaging.CmdReserveInventory},
		{messaging.EvtInventoryReserved, messaging.CmdChargePayment},
		{messaging.EvtPaymentSucceeded, messaging.CmdScheduleShipment},
	} {
		if step.event != "" {
			apply(step.event)
		}
		cur, err := store.Get(ctx, o.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got := sent(step.command).Deadline; got == nil || !got.Equal(*cur.DeadlineAt) {
			t.Errorf("%s deadline %v, want the order's %v", step.command, got, cur.DeadlineAt)
		}
	}
	apply(messaging.EvtShipmentFailed)
	for _, typ := range []string{messaging.EvtOrderCreated, messaging.CmdRefundPayment, messaging.CmdReleaseInventory} {
		if d := sent(typ).Deadline; d != nil {
			t.Errorf("%s must never expire, has deadline %v", typ, d)
		}
	}
}
