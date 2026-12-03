package saga

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
)

func TestStart(t *testing.T) {
	d := Start()
	if d.Next.Status != Pending || !slices.Equal(d.Commands, []Command{SendReserve}) {
		t.Fatalf("Start() = %+v", d)
	}
}

func TestApplyTransitions(t *testing.T) {
	tests := []struct {
		name     string
		from     State
		ev       Event
		want     State
		commands []Command
		ignored  bool
	}{
		{"reserved", State{Status: Pending}, Event{Type: messaging.EvtInventoryReserved},
			State{Status: Reserved}, []Command{SendCharge}, false},
		{"rejected", State{Status: Pending}, Event{Type: messaging.EvtInventoryRejected, Reason: "insufficient_stock: SKU-A"},
			State{Status: Cancelled, Reason: "insufficient_stock: SKU-A"}, []Command{EmitCancel}, false},
		{"rejected default reason", State{Status: Pending}, Event{Type: messaging.EvtInventoryRejected},
			State{Status: Cancelled, Reason: "inventory rejected"}, []Command{EmitCancel}, false},
		{"paid", State{Status: Reserved}, Event{Type: messaging.EvtPaymentSucceeded},
			State{Status: Paid}, []Command{SendShip}, false},
		{"payment failed releases stock", State{Status: Reserved}, Event{Type: messaging.EvtPaymentFailed, Reason: "declined"},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "declined"}, []Command{SendRelease}, false},
		{"completed", State{Status: Paid}, Event{Type: messaging.EvtShipmentScheduled},
			State{Status: Completed}, []Command{EmitComplete}, false},
		{"shipping failed refunds and releases", State{Status: Paid}, Event{Type: messaging.EvtShipmentFailed, Reason: "no carrier"},
			State{Status: Compensating, Pending: []Compensation{RefundPayment, ReleaseInventory}, Reason: "no carrier"},
			[]Command{SendRefund, SendRelease}, false},
		{"one of two compensations done", State{Status: Compensating, Pending: []Compensation{RefundPayment, ReleaseInventory}, Reason: "r"},
			Event{Type: messaging.EvtPaymentRefunded},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "r"}, nil, false},
		{"last compensation cancels", State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "r"},
			Event{Type: messaging.EvtInventoryReleased},
			State{Status: Cancelled, Reason: "r"}, []Command{EmitCancel}, false},

		{"duplicate reply ignored", State{Status: Reserved}, Event{Type: messaging.EvtInventoryReserved},
			State{Status: Reserved}, nil, true},
		{"late reply after cancel ignored", State{Status: Cancelled, Reason: "x"}, Event{Type: messaging.EvtPaymentSucceeded},
			State{Status: Cancelled, Reason: "x"}, nil, true},
		{"completed is terminal", State{Status: Completed}, Event{Type: messaging.EvtShipmentFailed},
			State{Status: Completed}, nil, true},
		{"compensation not awaited ignored", State{Status: Compensating, Pending: []Compensation{ReleaseInventory}},
			Event{Type: messaging.EvtPaymentRefunded},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}}, nil, true},
		{"out of order event ignored", State{Status: Pending}, Event{Type: messaging.EvtShipmentScheduled},
			State{Status: Pending}, nil, true},
		{"unknown event ignored", State{Status: Paid}, Event{Type: "evt.unknown"},
			State{Status: Paid}, nil, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := Apply(tc.from, tc.ev)
			if d.Ignored != tc.ignored {
				t.Fatalf("Ignored = %v, want %v (%s)", d.Ignored, tc.ignored, d.Why)
			}
			if d.Ignored && d.Why == "" {
				t.Error("ignored decision has no reason")
			}
			if d.Next.Status != tc.want.Status || d.Next.Reason != tc.want.Reason || !slices.Equal(d.Next.Pending, tc.want.Pending) {
				t.Errorf("Next = %+v, want %+v", d.Next, tc.want)
			}
			if !slices.Equal(d.Commands, tc.commands) {
				t.Errorf("Commands = %v, want %v", d.Commands, tc.commands)
			}
		})
	}
}

func TestApplyDoesNotMutateInput(t *testing.T) {
	pending := []Compensation{RefundPayment, ReleaseInventory}
	s := State{Status: Compensating, Pending: pending}
	Apply(s, Event{Type: messaging.EvtPaymentRefunded})
	if !slices.Equal(pending, []Compensation{RefundPayment, ReleaseInventory}) {
		t.Fatalf("input slice mutated: %v", pending)
	}
}

func TestStatusHelpers(t *testing.T) {
	for _, s := range AllStatuses {
		if !s.Valid() {
			t.Errorf("%s not valid", s)
		}
	}
	if Status("NOPE").Valid() {
		t.Error("unknown status valid")
	}
	if !Completed.Terminal() || !Cancelled.Terminal() || Compensating.Terminal() || Pending.Terminal() {
		t.Error("Terminal() wrong")
	}
}

// TestSagaProperties simulates thousands of sagas against random participant
// behaviour, including duplicate and stale replies delivered at random times,
// and checks the saga's safety and liveness properties.
func TestSagaProperties(t *testing.T) {
	replies := map[Command][2]string{ // success, failure
		SendReserve: {messaging.EvtInventoryReserved, messaging.EvtInventoryRejected},
		SendCharge:  {messaging.EvtPaymentSucceeded, messaging.EvtPaymentFailed},
		SendShip:    {messaging.EvtShipmentScheduled, messaging.EvtShipmentFailed},
		SendRelease: {messaging.EvtInventoryReleased, messaging.EvtInventoryReleased},
		SendRefund:  {messaging.EvtPaymentRefunded, messaging.EvtPaymentRefunded},
	}
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // deterministic test
	for i := range 5000 {
		d := Start()
		state := d.Next
		queue := slices.Clone(d.Commands)
		var delivered []Event
		sent := map[Command]int{}
		reached := map[Status]bool{state.Status: true}
		for steps := 0; len(queue) > 0; steps++ {
			if steps > 100 {
				t.Fatalf("saga %d did not terminate: %+v", i, state)
			}
			// Pick a command (participants may answer in any order).
			k := rng.IntN(len(queue))
			cmd := queue[k]
			queue = slices.Delete(queue, k, k+1)
			if cmd == EmitComplete || cmd == EmitCancel {
				continue
			}
			sent[cmd]++
			r := replies[cmd]
			ev := Event{Type: r[0]}
			if rng.IntN(3) == 0 {
				ev = Event{Type: r[1], Reason: "random failure"}
			}
			events := []Event{ev}
			// Inject a duplicate of something already delivered.
			if len(delivered) > 0 && rng.IntN(4) == 0 {
				events = append(events, delivered[rng.IntN(len(delivered))])
			}
			for _, e := range events {
				prev := state
				d := Apply(state, e)
				if d.Ignored {
					if d.Next.Status != prev.Status || len(d.Commands) != 0 {
						t.Fatalf("ignored event changed state or sent commands")
					}
					continue
				}
				if prev.Status.Terminal() {
					t.Fatalf("terminal state %s changed", prev.Status)
				}
				state = d.Next
				reached[state.Status] = true
				queue = append(queue, d.Commands...)
				delivered = append(delivered, e)
			}
		}
		if !state.Status.Terminal() {
			t.Fatalf("saga %d stuck in %+v", i, state)
		}
		if state.Status == Completed && (sent[SendRelease] > 0 || sent[SendRefund] > 0) {
			t.Fatalf("completed saga %d ran compensations", i)
		}
		if state.Status == Cancelled {
			if reached[Reserved] && sent[SendRelease] != 1 {
				t.Fatalf("saga %d reserved stock but sent %d releases", i, sent[SendRelease])
			}
			if reached[Paid] && sent[SendRefund] != 1 {
				t.Fatalf("saga %d took payment but sent %d refunds", i, sent[SendRefund])
			}
			if !reached[Paid] && sent[SendRefund] != 0 {
				t.Fatalf("saga %d refunded without a payment", i)
			}
			if state.Reason == "" {
				t.Fatalf("cancelled saga %d has no reason", i)
			}
		}
		for c, n := range sent {
			if n > 1 {
				t.Fatalf("saga %d sent %s %d times", i, c, n)
			}
		}
	}
}
