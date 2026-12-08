package orders

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// compensationCommands lists the compensating commands enqueued for id, in
// outbox order.
func compensationCommands(t *testing.T, s *Store, id uuid.UUID) []string {
	t.Helper()
	rows, err := s.Pool.Query(context.Background(), `SELECT subject FROM orders.outbox
		WHERE subject IN ($2, $3, $4) AND convert_from(body, 'UTF8') LIKE '%' || $1 || '%' ORDER BY id`,
		id.String(), messaging.CmdCancelShipment, messaging.CmdRefundPayment, messaging.CmdReleaseInventory)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

func TestCancel(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	var results []string
	var transitions []string
	store := &Store{Pool: pool, Deadlines: Deadlines{Step: time.Hour, Compensation: time.Minute}, Hooks: Hooks{
		CancelRequested: func(r string) { results = append(results, r) },
		Transition: func(from, to saga.Status, ev string) {
			transitions = append(transitions, string(from)+">"+string(to)+":"+ev)
		},
	}}
	place := func(st saga.Status, pending []string) *Order {
		o, _, err := store.PlaceOrder(ctx, req(), "")
		if err != nil {
			t.Fatal(err)
		}
		setStatus(t, store, o.ID, st, pending, time.Now().Add(time.Hour))
		return o
	}

	cases := []struct {
		name    string
		status  saga.Status
		reason  string
		pending []string
		cmds    []string
		wantMsg string
	}{
		{"pending", saga.Pending, "", []string{"release_inventory"},
			[]string{messaging.CmdReleaseInventory}, "cancelled by customer"},
		{"reserved", saga.Reserved, "found it cheaper", []string{"refund_payment", "release_inventory"},
			[]string{messaging.CmdRefundPayment, messaging.CmdReleaseInventory}, "cancelled by customer: found it cheaper"},
		{"paid", saga.Paid, "", []string{"cancel_shipment", "refund_payment", "release_inventory"},
			[]string{messaging.CmdCancelShipment, messaging.CmdRefundPayment, messaging.CmdReleaseInventory}, "cancelled by customer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results, transitions = nil, nil
			o := place(tc.status, []string{})
			got, res, err := store.Cancel(ctx, o.ID, tc.reason)
			if err != nil || res != CancelAccepted {
				t.Fatalf("Cancel = %v, %v", res, err)
			}
			if got.Status != saga.Compensating || got.FailureReason != tc.wantMsg || !slices.Equal(got.PendingCompensations, tc.pending) {
				t.Fatalf("order after cancel = %+v", got)
			}
			if got.DeadlineAt == nil || time.Until(*got.DeadlineAt) > time.Minute {
				t.Errorf("deadline %v should be the compensation deadline", got.DeadlineAt)
			}
			last := got.History[len(got.History)-1]
			if last.EventType != saga.CancelRequested || last.ToStatus != string(saga.Compensating) || last.Detail != tc.wantMsg {
				t.Errorf("last history entry %+v", last)
			}
			if cmds := compensationCommands(t, store, o.ID); !slices.Equal(cmds, tc.cmds) {
				t.Errorf("commands %v, want %v", cmds, tc.cmds)
			}
			if !slices.Equal(results, []string{"accepted"}) {
				t.Errorf("cancel hook %v", results)
			}
			if want := string(tc.status) + ">COMPENSATING:" + saga.CancelRequested; !slices.Equal(transitions, []string{want}) {
				t.Errorf("transition hook %v, want %s", transitions, want)
			}

			// A second request changes nothing and sends nothing.
			again, res, err := store.Cancel(ctx, o.ID, "again")
			if err != nil || res != CancelAlreadyCancelling || again.Status != saga.Compensating || again.FailureReason != tc.wantMsg {
				t.Fatalf("second Cancel = %v, %v, %+v", res, err, again)
			}
			if cmds := compensationCommands(t, store, o.ID); len(cmds) != len(tc.cmds) {
				t.Errorf("second cancel enqueued more commands: %v", cmds)
			}
			if h := again.History[len(again.History)-1]; h.EventType != saga.CancelRequested || h.Detail != "ignored: order is already being cancelled" {
				t.Errorf("ignored request not recorded: %+v", h)
			}
		})
	}

	t.Run("compensating keeps the original failure", func(t *testing.T) {
		o := place(saga.Compensating, []string{"release_inventory"})
		got, res, err := store.Cancel(ctx, o.ID, "")
		if err != nil || res != CancelAlreadyCancelling || got.FailureReason != "original failure" {
			t.Fatalf("Cancel = %v, %v, %+v", res, err, got)
		}
		if cmds := compensationCommands(t, store, o.ID); len(cmds) != 0 {
			t.Errorf("commands %v", cmds)
		}
	})
	t.Run("cancelled is a no-op", func(t *testing.T) {
		o := place(saga.Cancelled, []string{})
		if _, res, err := store.Cancel(ctx, o.ID, ""); err != nil || res != CancelAlreadyCancelling {
			t.Fatalf("Cancel = %v, %v", res, err)
		}
	})
	t.Run("completed is refused", func(t *testing.T) {
		results = nil
		o := place(saga.Completed, []string{})
		got, res, err := store.Cancel(ctx, o.ID, "")
		if !errors.Is(err, ErrNotCancellable) || res != CancelRefused || got == nil || got.Status != saga.Completed {
			t.Fatalf("Cancel = %v, %v, %+v", res, err, got)
		}
		if h := got.History[len(got.History)-1]; h.Detail != "ignored: order already COMPLETED" {
			t.Errorf("refusal not recorded: %+v", h)
		}
		if !slices.Equal(results, []string{"refused"}) {
			t.Errorf("cancel hook %v", results)
		}
	})
	t.Run("unknown order", func(t *testing.T) {
		if _, _, err := store.Cancel(ctx, uuid.New(), ""); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v", err)
		}
	})
}

// Concurrent cancellations of one order serialize on the row lock: exactly
// one is accepted and the compensations are enqueued once.
func TestCancelConcurrent(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	store := &Store{Pool: pool}
	o, _, err := store.PlaceOrder(ctx, req(), "")
	if err != nil {
		t.Fatal(err)
	}
	setStatus(t, store, o.ID, saga.Paid, []string{}, time.Now().Add(time.Hour))

	const n = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[CancelResult]int{}
	for range n {
		wg.Go(func() {
			_, res, err := store.Cancel(ctx, o.ID, "")
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got[res]++
			mu.Unlock()
		})
	}
	wg.Wait()
	if got[CancelAccepted] != 1 || got[CancelAlreadyCancelling] != n-1 {
		t.Fatalf("results %v", got)
	}
	if cmds := compensationCommands(t, store, o.ID); len(cmds) != 3 {
		t.Fatalf("commands %v, want one set of three", cmds)
	}
}
