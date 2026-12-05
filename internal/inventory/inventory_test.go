package inventory

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func newService(t *testing.T) *Service {
	t.Helper()
	return &Service{Pool: testutil.NewDB(t)}
}

func command(t *testing.T, typ string, orderID uuid.UUID, data any) messaging.Envelope {
	t.Helper()
	env, err := messaging.New(typ, orderID, data)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func reserveCmd(t *testing.T, orderID uuid.UUID, items ...messaging.OrderItem) messaging.Envelope {
	t.Helper()
	return command(t, messaging.CmdReserveInventory, orderID, messaging.ReserveInventory{Items: items})
}

func releaseCmd(t *testing.T, orderID uuid.UUID) messaging.Envelope {
	t.Helper()
	return command(t, messaging.CmdReleaseInventory, orderID, messaging.ReleaseInventory{Reason: "test"})
}

func item(sku string, qty int) messaging.OrderItem {
	return messaging.OrderItem{SKU: sku, Quantity: qty, UnitPriceCents: 100}
}

// lastReply returns the subject and envelope of the newest outbox message for orderID.
func (s *Service) lastReply(t *testing.T, orderID uuid.UUID) (string, messaging.Envelope) {
	t.Helper()
	var subject string
	var body []byte
	if err := s.Pool.QueryRow(context.Background(),
		"SELECT subject, body FROM inventory.outbox WHERE convert_from(body, 'UTF8')::jsonb->>'order_id' = $1 ORDER BY id DESC LIMIT 1",
		orderID.String()).Scan(&subject, &body); err != nil {
		t.Fatal(err)
	}
	env, err := messaging.Decode(body)
	if err != nil {
		t.Fatal(err)
	}
	return subject, env
}

func (s *Service) level(t *testing.T, sku string) Level {
	t.Helper()
	var l Level
	if err := s.Pool.QueryRow(context.Background(),
		"SELECT sku, available, reserved FROM inventory.stock WHERE sku = $1", sku).Scan(&l.SKU, &l.Available, &l.Reserved); err != nil {
		t.Fatal(err)
	}
	return l
}

func (s *Service) mustHandle(t *testing.T, env messaging.Envelope) {
	t.Helper()
	if err := s.Handle(context.Background(), env); err != nil {
		t.Fatalf("handle %s: %v", env.Type, err)
	}
}

func TestReserveTakesStockAndReplies(t *testing.T) {
	s := newService(t)
	id := uuid.New()
	kb, mouse := s.level(t, "SKU-KEYBOARD"), s.level(t, "SKU-MOUSE")

	cmd := reserveCmd(t, id, item("SKU-MOUSE", 2), item("SKU-KEYBOARD", 1))
	s.mustHandle(t, cmd)

	subj, reply := s.lastReply(t, id)
	if subj != messaging.EvtInventoryReserved {
		t.Fatalf("reply %s", subj)
	}
	if reply.CausationID == nil || *reply.CausationID != cmd.ID || reply.OrderID != id {
		t.Fatalf("reply not caused by the command: %+v", reply)
	}
	if got := s.level(t, "SKU-KEYBOARD"); got.Available != kb.Available-1 || got.Reserved != kb.Reserved+1 {
		t.Fatalf("keyboard %+v (was %+v)", got, kb)
	}
	if got := s.level(t, "SKU-MOUSE"); got.Available != mouse.Available-2 || got.Reserved != mouse.Reserved+2 {
		t.Fatalf("mouse %+v (was %+v)", got, mouse)
	}
}

func TestReserveIsIdempotentPerOrder(t *testing.T) {
	s := newService(t)
	id := uuid.New()
	before := s.level(t, "SKU-MONITOR")

	s.mustHandle(t, reserveCmd(t, id, item("SKU-MONITOR", 3)))
	// The same command again, with a new message id (as after a DLQ replay or a
	// saga re-send): the inbox cannot de-duplicate it, the reservation row must.
	s.mustHandle(t, reserveCmd(t, id, item("SKU-MONITOR", 3)))

	if subj, _ := s.lastReply(t, id); subj != messaging.EvtInventoryReserved {
		t.Fatalf("second reply %s", subj)
	}
	if got := s.level(t, "SKU-MONITOR"); got.Available != before.Available-3 || got.Reserved != before.Reserved+3 {
		t.Fatalf("stock taken twice: %+v (was %+v)", got, before)
	}
}

func TestReserveDuplicateMessageHandledOnce(t *testing.T) {
	s := newService(t)
	id := uuid.New()
	before := s.level(t, "SKU-HEADSET")
	cmd := reserveCmd(t, id, item("SKU-HEADSET", 1))
	s.mustHandle(t, cmd)
	s.mustHandle(t, cmd)

	var replies int
	if err := s.Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM inventory.outbox WHERE convert_from(body, 'UTF8')::jsonb->>'order_id' = $1", id.String()).Scan(&replies); err != nil {
		t.Fatal(err)
	}
	if replies != 1 {
		t.Fatalf("%d replies for one redelivered message", replies)
	}
	if got := s.level(t, "SKU-HEADSET"); got.Available != before.Available-1 {
		t.Fatalf("headset %+v (was %+v)", got, before)
	}
}

func TestReserveRejectsWithoutPartialHold(t *testing.T) {
	tests := []struct {
		name   string
		items  []messaging.OrderItem
		reason string
		sku    string
	}{
		{"insufficient stock", []messaging.OrderItem{item("SKU-LAPTOP", 1), item("SKU-RARE", 2)}, ReasonInsufficientStock, "SKU-RARE"},
		{"unknown sku", []messaging.OrderItem{item("SKU-LAPTOP", 1), item("SKU-NOPE", 1)}, ReasonUnknownSKU, "SKU-NOPE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newService(t)
			id := uuid.New()
			laptop := s.level(t, "SKU-LAPTOP")

			s.mustHandle(t, reserveCmd(t, id, tc.items...))

			subj, env := s.lastReply(t, id)
			var rej messaging.InventoryRejected
			if err := env.DecodeData(&rej); err != nil {
				t.Fatal(err)
			}
			if subj != messaging.EvtInventoryRejected || rej.SKU != tc.sku || rej.Reason != tc.reason+": "+tc.sku {
				t.Fatalf("reply %s %+v", subj, rej)
			}
			// SKU-LAPTOP sorts before the failing line, so it was decremented
			// first and must have been rolled back with the savepoint.
			if got := s.level(t, "SKU-LAPTOP"); got != laptop {
				t.Fatalf("partial reservation kept: %+v (was %+v)", got, laptop)
			}

			// A re-sent command gets the recorded rejection, even if stock
			// has appeared since: the saga has already acted on it.
			if _, err := s.Pool.Exec(context.Background(),
				"INSERT INTO inventory.stock (sku, available) VALUES ('SKU-NOPE', 100) ON CONFLICT (sku) DO UPDATE SET available = 100"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Pool.Exec(context.Background(), "UPDATE inventory.stock SET available = 100 WHERE sku = 'SKU-RARE'"); err != nil {
				t.Fatal(err)
			}
			s.mustHandle(t, reserveCmd(t, id, tc.items...))
			if subj, _ := s.lastReply(t, id); subj != messaging.EvtInventoryRejected {
				t.Fatalf("re-sent command replied %s", subj)
			}
		})
	}
}

func TestReleaseReturnsStockOnce(t *testing.T) {
	s := newService(t)
	id := uuid.New()
	before := s.level(t, "SKU-KEYBOARD")
	s.mustHandle(t, reserveCmd(t, id, item("SKU-KEYBOARD", 4)))

	for i, wantReleased := range []bool{true, false} {
		s.mustHandle(t, releaseCmd(t, id))
		subj, env := s.lastReply(t, id)
		var rel messaging.InventoryReleased
		if err := env.DecodeData(&rel); err != nil {
			t.Fatal(err)
		}
		if subj != messaging.EvtInventoryReleased || rel.Released != wantReleased {
			t.Fatalf("release %d: %s %+v", i+1, subj, rel)
		}
		if got := s.level(t, "SKU-KEYBOARD"); got != before {
			t.Fatalf("release %d: stock %+v, want %+v", i+1, got, before)
		}
	}
}

func TestReleaseBeforeReserveLeavesTombstone(t *testing.T) {
	s := newService(t)
	id := uuid.New()
	before := s.level(t, "SKU-MOUSE")

	s.mustHandle(t, releaseCmd(t, id))
	subj, env := s.lastReply(t, id)
	var rel messaging.InventoryReleased
	_ = env.DecodeData(&rel)
	if subj != messaging.EvtInventoryReleased || rel.Released {
		t.Fatalf("release reply %s %+v", subj, rel)
	}

	// The reserve arrives late: it must not hold stock for a cancelled order.
	s.mustHandle(t, reserveCmd(t, id, item("SKU-MOUSE", 5)))
	subj, env = s.lastReply(t, id)
	var rej messaging.InventoryRejected
	_ = env.DecodeData(&rej)
	if subj != messaging.EvtInventoryRejected || rej.Reason != ReasonOrderCancelled {
		t.Fatalf("late reserve reply %s %+v", subj, rej)
	}
	if got := s.level(t, "SKU-MOUSE"); got != before {
		t.Fatalf("late reserve took stock: %+v (was %+v)", got, before)
	}
}

func TestReservePermanentErrors(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	tests := map[string]messaging.Envelope{
		"zero quantity":     reserveCmd(t, uuid.New(), item("SKU-MOUSE", 0)),
		"negative quantity": reserveCmd(t, uuid.New(), item("SKU-MOUSE", -2)),
		"unknown command":   command(t, messaging.CmdChargePayment, uuid.New(), messaging.ChargePayment{}),
		"undecodable data":  {ID: uuid.New(), Type: messaging.CmdReserveInventory, OrderID: uuid.New(), Data: []byte(`{"items":"x"}`)},
	}
	before := s.level(t, "SKU-MOUSE")
	for name, env := range tests {
		t.Run(name, func(t *testing.T) {
			err := s.Handle(ctx, env)
			if !consumer.IsPermanent(err) {
				t.Fatalf("err = %v, want permanent", err)
			}
		})
	}
	if got := s.level(t, "SKU-MOUSE"); got != before {
		t.Fatalf("stock changed: %+v (was %+v)", got, before)
	}
}

// Many orders race for overlapping SKUs listed in different orders. Stock
// must never oversell and the transactions must not deadlock (SKU-ordered
// locking): every handler call succeeds.
func TestConcurrentReservationsNeverOversell(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	if _, err := s.Pool.Exec(ctx, "UPDATE inventory.stock SET available = 7 WHERE sku IN ('SKU-LAPTOP', 'SKU-MONITOR')"); err != nil {
		t.Fatal(err)
	}

	const orders = 20
	ids := make([]uuid.UUID, orders)
	var wg sync.WaitGroup
	errs := make(chan error, orders)
	for i := range orders {
		ids[i] = uuid.New()
		items := []messaging.OrderItem{item("SKU-LAPTOP", 1), item("SKU-MONITOR", 1)}
		if i%2 == 1 {
			items[0], items[1] = items[1], items[0]
		}
		cmd := reserveCmd(t, ids[i], items...)
		wg.Go(func() {
			if err := s.Handle(ctx, cmd); err != nil {
				errs <- fmt.Errorf("order %d: %w", i, err)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	reserved := 0
	for _, id := range ids {
		switch subj, _ := s.lastReply(t, id); subj {
		case messaging.EvtInventoryReserved:
			reserved++
		case messaging.EvtInventoryRejected:
		default:
			t.Fatalf("unexpected reply %s", subj)
		}
	}
	if reserved != 7 {
		t.Fatalf("%d orders reserved, want exactly 7", reserved)
	}
	for _, sku := range []string{"SKU-LAPTOP", "SKU-MONITOR"} {
		if got := s.level(t, sku); got.Available != 0 || got.Reserved != 7 {
			t.Fatalf("%s %+v", sku, got)
		}
	}
}
