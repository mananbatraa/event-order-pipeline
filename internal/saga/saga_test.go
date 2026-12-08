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

		{"shipment cancelled confirms compensation", State{Status: Compensating, Pending: []Compensation{CancelShipment, ReleaseInventory}, Reason: "r"},
			Event{Type: messaging.EvtShipmentCancelled},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "r"}, nil, false},

		{"timeout in pending releases", State{Status: Pending}, Event{Type: Timeout},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "timed out in PENDING waiting for inventory"},
			[]Command{SendRelease}, false},
		{"timeout in reserved refunds and releases", State{Status: Reserved}, Event{Type: Timeout},
			State{Status: Compensating, Pending: []Compensation{RefundPayment, ReleaseInventory}, Reason: "timed out in RESERVED waiting for payment"},
			[]Command{SendRefund, SendRelease}, false},
		{"timeout in paid undoes everything", State{Status: Paid}, Event{Type: Timeout},
			State{Status: Compensating, Pending: []Compensation{CancelShipment, RefundPayment, ReleaseInventory}, Reason: "timed out in PAID waiting for shipping"},
			[]Command{SendCancel, SendRefund, SendRelease}, false},
		{"timeout in compensating re-sends outstanding", State{Status: Compensating, Pending: []Compensation{RefundPayment}, Reason: "r"},
			Event{Type: Timeout},
			State{Status: Compensating, Pending: []Compensation{RefundPayment}, Reason: "r"}, []Command{SendRefund}, false},
		{"timeout after completion ignored", State{Status: Completed}, Event{Type: Timeout},
			State{Status: Completed}, nil, true},
		{"late success after timeout ignored", State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "t"},
			Event{Type: messaging.EvtInventoryReserved},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "t"}, nil, true},

		{"cancel in pending releases", State{Status: Pending}, Event{Type: CancelRequested},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "cancelled by customer"},
			[]Command{SendRelease}, false},
		{"cancel in reserved refunds and releases", State{Status: Reserved}, Event{Type: CancelRequested, Reason: "changed my mind"},
			State{Status: Compensating, Pending: []Compensation{RefundPayment, ReleaseInventory}, Reason: "cancelled by customer: changed my mind"},
			[]Command{SendRefund, SendRelease}, false},
		{"cancel in paid undoes everything", State{Status: Paid}, Event{Type: CancelRequested},
			State{Status: Compensating, Pending: []Compensation{CancelShipment, RefundPayment, ReleaseInventory}, Reason: "cancelled by customer"},
			[]Command{SendCancel, SendRefund, SendRelease}, false},
		{"cancel while compensating ignored", State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "declined"},
			Event{Type: CancelRequested},
			State{Status: Compensating, Pending: []Compensation{ReleaseInventory}, Reason: "declined"}, nil, true},
		{"cancel after completion ignored", State{Status: Completed}, Event{Type: CancelRequested},
			State{Status: Completed}, nil, true},
		{"cancel after cancellation ignored", State{Status: Cancelled, Reason: "x"}, Event{Type: CancelRequested},
			State{Status: Cancelled, Reason: "x"}, nil, true},
		{"late shipment after cancel ignored", State{Status: Compensating, Pending: []Compensation{CancelShipment, RefundPayment, ReleaseInventory}, Reason: "cancelled by customer"},
			Event{Type: messaging.EvtShipmentScheduled},
			State{Status: Compensating, Pending: []Compensation{CancelShipment, RefundPayment, ReleaseInventory}, Reason: "cancelled by customer"}, nil, true},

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

func TestTimeoutRetryFlag(t *testing.T) {
	if d := Apply(State{Status: Compensating, Pending: []Compensation{ReleaseInventory}}, Event{Type: Timeout}); !d.Retry {
		t.Error("compensating timeout should be a retry")
	}
	if d := Apply(State{Status: Pending}, Event{Type: Timeout}); d.Retry {
		t.Error("forward timeout is a transition, not a retry")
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

// participants models the three services' business state for one order,
// including the tombstones that make a late forward command lose against a
// compensation that already ran.
type participants struct {
	inventory string // "", reserved, rejected, released
	payment   string // "", captured, declined, refunded, voided
	shipping  string // "", scheduled, failed, cancelled
}

// handle runs cmd against the participants and returns the reply event.
// fail decides a fresh forward step's business outcome.
func (p *participants) handle(cmd Command, fail bool) Event {
	switch cmd {
	case SendReserve:
		if p.inventory == "" {
			p.inventory = map[bool]string{false: "reserved", true: "rejected"}[fail]
		}
		if p.inventory == "reserved" {
			return Event{Type: messaging.EvtInventoryReserved}
		}
		return Event{Type: messaging.EvtInventoryRejected, Reason: "rejected"}
	case SendRelease:
		if p.inventory == "" || p.inventory == "reserved" {
			p.inventory = "released"
		}
		return Event{Type: messaging.EvtInventoryReleased}
	case SendCharge:
		if p.payment == "" {
			p.payment = map[bool]string{false: "captured", true: "declined"}[fail]
		}
		if p.payment == "captured" || p.payment == "refunded" {
			return Event{Type: messaging.EvtPaymentSucceeded}
		}
		return Event{Type: messaging.EvtPaymentFailed, Reason: "declined"}
	case SendRefund:
		switch p.payment {
		case "":
			p.payment = "voided"
		case "captured":
			p.payment = "refunded"
		}
		return Event{Type: messaging.EvtPaymentRefunded}
	case SendShip:
		if p.shipping == "" {
			p.shipping = map[bool]string{false: "scheduled", true: "failed"}[fail]
		}
		if p.shipping == "scheduled" {
			return Event{Type: messaging.EvtShipmentScheduled}
		}
		return Event{Type: messaging.EvtShipmentFailed, Reason: "failed"}
	case SendCancel:
		if p.shipping == "" || p.shipping == "scheduled" {
			p.shipping = "cancelled"
		}
		return Event{Type: messaging.EvtShipmentCancelled}
	}
	panic("unknown command " + string(cmd))
}

// TestSagaTimeoutProperties simulates sagas whose commands and replies are
// delayed arbitrarily (as if stuck in retries or parked in the DLQ and
// replayed later) while deadlines fire at random. Whatever the interleaving,
// every saga must finish, and a cancelled order must hold no stock, no money
// and no shipment, while a completed one holds all three.
func TestSagaTimeoutProperties(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11)) //nolint:gosec // deterministic test
	type msg struct {
		cmd   Command
		reply *Event // nil until the participant has processed cmd
	}
	for i := range 5000 {
		d := Start()
		state := d.Next
		var p participants
		var inflight []msg
		send := func(cmds []Command) {
			for _, c := range cmds {
				if c != EmitComplete && c != EmitCancel {
					inflight = append(inflight, msg{cmd: c})
				}
			}
		}
		send(d.Commands)
		timeouts := 0
		for steps := 0; ; steps++ {
			if steps > 1000 {
				t.Fatalf("saga %d did not settle: %+v %+v", i, state, p)
			}
			if len(inflight) == 0 {
				if state.Status.Terminal() {
					break
				}
				// Nothing in flight and not finished: only the deadline can help.
				d := Apply(state, Event{Type: Timeout})
				timeouts++
				state = d.Next
				send(d.Commands)
				continue
			}
			// Deadlines fire at random while messages are still in flight.
			if !state.Status.Terminal() && rng.IntN(8) == 0 {
				d := Apply(state, Event{Type: Timeout})
				timeouts++
				state = d.Next
				send(d.Commands)
				continue
			}
			k := rng.IntN(len(inflight))
			m := inflight[k]
			inflight = slices.Delete(inflight, k, k+1)
			if m.reply == nil {
				ev := p.handle(m.cmd, rng.IntN(4) == 0)
				inflight = append(inflight, msg{cmd: m.cmd, reply: &ev})
				continue
			}
			d := Apply(state, *m.reply)
			if d.Ignored {
				continue
			}
			state = d.Next
			send(d.Commands)
		}
		switch state.Status {
		case Completed:
			if p.inventory != "reserved" || p.payment != "captured" || p.shipping != "scheduled" {
				t.Fatalf("saga %d completed with participants %+v", i, p)
			}
		case Cancelled:
			if p.inventory == "reserved" || p.payment == "captured" || p.shipping == "scheduled" {
				t.Fatalf("saga %d cancelled but participants still hold %+v (reason %q, %d timeouts)", i, p, state.Reason, timeouts)
			}
			if state.Reason == "" {
				t.Fatalf("cancelled saga %d has no reason", i)
			}
		default:
			t.Fatalf("saga %d ended in %s", i, state.Status)
		}
	}
}

// TestSagaCancelProperties is TestSagaTimeoutProperties with customers
// cancelling at random moments as well: while the step in flight is still
// queued, after the participant did it but before its reply arrived, and
// while late replies race the compensations. An order whose cancellation was
// accepted must end CANCELLED with nothing held; a refused cancellation
// leaves the saga untouched.
func TestSagaCancelProperties(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5)) //nolint:gosec // deterministic test
	type msg struct {
		cmd   Command
		reply *Event
	}
	accepted, refused := 0, 0
	for i := range 5000 {
		d := Start()
		state := d.Next
		var p participants
		var inflight []msg
		send := func(cmds []Command) {
			for _, c := range cmds {
				if c != EmitComplete && c != EmitCancel {
					inflight = append(inflight, msg{cmd: c})
				}
			}
		}
		send(d.Commands)
		cancelAccepted := false
		for steps := 0; ; steps++ {
			if steps > 1000 {
				t.Fatalf("saga %d did not settle: %+v %+v", i, state, p)
			}
			if rng.IntN(6) == 0 {
				prev := state
				d := Apply(state, Event{Type: CancelRequested, Reason: "changed my mind"})
				if d.Ignored {
					refused++
					if d.Next.Status != prev.Status || len(d.Commands) != 0 {
						t.Fatalf("refused cancel changed saga %d", i)
					}
					if !prev.Status.Terminal() && prev.Status != Compensating {
						t.Fatalf("saga %d refused a cancel in %s", i, prev.Status)
					}
				} else {
					accepted++
					cancelAccepted = true
					state = d.Next
					send(d.Commands)
				}
				continue
			}
			if len(inflight) == 0 {
				if state.Status.Terminal() {
					break
				}
				d := Apply(state, Event{Type: Timeout})
				state = d.Next
				send(d.Commands)
				continue
			}
			k := rng.IntN(len(inflight))
			m := inflight[k]
			inflight = slices.Delete(inflight, k, k+1)
			if m.reply == nil {
				ev := p.handle(m.cmd, rng.IntN(6) == 0)
				inflight = append(inflight, msg{cmd: m.cmd, reply: &ev})
				continue
			}
			d := Apply(state, *m.reply)
			if d.Ignored {
				continue
			}
			state = d.Next
			send(d.Commands)
		}
		switch state.Status {
		case Completed:
			if cancelAccepted {
				t.Fatalf("saga %d completed after accepting a cancel", i)
			}
			if p.inventory != "reserved" || p.payment != "captured" || p.shipping != "scheduled" {
				t.Fatalf("saga %d completed with participants %+v", i, p)
			}
		case Cancelled:
			if p.inventory == "reserved" || p.payment == "captured" || p.shipping == "scheduled" {
				t.Fatalf("saga %d cancelled but participants still hold %+v (reason %q)", i, p, state.Reason)
			}
			if cancelAccepted && state.Reason != "cancelled by customer: changed my mind" {
				t.Fatalf("saga %d reason %q after an accepted cancel", i, state.Reason)
			}
		default:
			t.Fatalf("saga %d ended in %s", i, state.Status)
		}
	}
	if accepted == 0 || refused == 0 {
		t.Fatalf("accepted %d, refused %d: both paths must be exercised", accepted, refused)
	}
}
