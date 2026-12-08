// Package saga is the order saga's state machine. It is pure: given the
// current state and an incoming event it decides the next state and which
// commands to send. The orchestrator persists the decision and enqueues the
// commands in one transaction.
//
//	PENDING --inventory.reserved--> RESERVED --payment.succeeded--> PAID --shipping.scheduled--> COMPLETED
//	   |                               |                              |
//	   | inventory.rejected            | payment.failed               | shipping.failed
//	   v                               v                              v
//	CANCELLED <--all confirmed-- COMPENSATING {release} / {refund, release}
//
// Every non-terminal state also has a deadline. When it passes, the timeout
// scanner applies a Timeout event: a forward step gives up and compensates
// everything that may have happened (a late reply could still be in flight,
// so the compensations cover the step being waited for too), and a stuck
// COMPENSATING state re-sends its outstanding compensations.
//
// A customer can cancel an order that has not completed. CancelRequested
// works like a forward-step timeout: the saga stops where it is and
// compensates every step that may have happened, including the one in
// flight. A COMPLETED order cannot be cancelled (it shipped), and an order
// already COMPENSATING or CANCELLED is on its way out, so the request has
// nothing to do.
package saga

import (
	"fmt"
	"slices"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
)

// Status is the order's saga state.
type Status string

// Statuses.
const (
	Pending      Status = "PENDING"
	Reserved     Status = "RESERVED"
	Paid         Status = "PAID"
	Completed    Status = "COMPLETED"
	Compensating Status = "COMPENSATING"
	Cancelled    Status = "CANCELLED"
)

// AllStatuses lists every status in flow order.
var AllStatuses = []Status{Pending, Reserved, Paid, Completed, Compensating, Cancelled}

// Terminal reports whether no further transitions happen.
func (s Status) Terminal() bool { return s == Completed || s == Cancelled }

// Valid reports whether s is a known status.
func (s Status) Valid() bool { return slices.Contains(AllStatuses, s) }

// Compensation is an undo step the saga waits for.
type Compensation string

// Compensations.
const (
	ReleaseInventory Compensation = "release_inventory"
	RefundPayment    Compensation = "refund_payment"
	CancelShipment   Compensation = "cancel_shipment"
)

// Command is a step the orchestrator must send.
type Command string

// Commands map one-to-one onto command subjects.
const (
	SendReserve  Command = messaging.CmdReserveInventory
	SendCharge   Command = messaging.CmdChargePayment
	SendShip     Command = messaging.CmdScheduleShipment
	SendRelease  Command = messaging.CmdReleaseInventory
	SendRefund   Command = messaging.CmdRefundPayment
	SendCancel   Command = messaging.CmdCancelShipment
	EmitComplete Command = messaging.EvtOrderCompleted
	EmitCancel   Command = messaging.EvtOrderCancelled
)

// State is the persisted saga state of one order.
type State struct {
	Status  Status
	Pending []Compensation // outstanding compensations while COMPENSATING
	Reason  string         // why the order failed, once it has
}

// Event is an incoming participant reply.
type Event struct {
	Type   string // a messaging.Evt* subject
	Reason string // failure reason for *.rejected / *.failed events
}

// Decision is the result of applying an event.
type Decision struct {
	Next     State
	Commands []Command
	// Ignored is true when the event does not apply to the current state:
	// a duplicate, a late reply, or a replay of an old message. The
	// orchestrator records it in history and changes nothing.
	Ignored bool
	Why     string // why the event was ignored
	// Retry is true when a timeout re-sends outstanding compensations
	// without changing state.
	Retry bool
}

// Timeout is the event type the timeout scanner applies when an order's
// deadline passes. It is not a broker subject: the scanner applies it
// directly in the order service's database.
const Timeout = "saga.timeout"

// CancelRequested is the event type the order API applies when a customer
// cancels an order. Like Timeout it is not a broker subject: the API applies
// it in the order service's database, under the same row lock the
// orchestrator takes, so it never interleaves with a participant reply.
const CancelRequested = "order.cancel_requested"

// CancelledByCustomer is the failure reason of a customer cancellation; a
// reason given by the customer is appended after a colon.
const CancelledByCustomer = "cancelled by customer"

// compensate maps each compensation to the command that performs it.
var compensate = map[Compensation]Command{
	ReleaseInventory: SendRelease,
	RefundPayment:    SendRefund,
	CancelShipment:   SendCancel,
}

// startCompensating moves to COMPENSATING with the given undo steps.
func startCompensating(reason string, steps ...Compensation) Decision {
	cmds := make([]Command, len(steps))
	for i, c := range steps {
		cmds[i] = compensate[c]
	}
	return Decision{Next: State{Status: Compensating, Pending: steps, Reason: reason}, Commands: cmds}
}

// Start is the decision for a newly placed order.
func Start() Decision {
	return Decision{Next: State{Status: Pending}, Commands: []Command{SendReserve}}
}

// Apply decides how state s reacts to ev.
func Apply(s State, ev Event) Decision {
	ignore := func(why string) Decision { return Decision{Next: s, Ignored: true, Why: why} }
	if s.Status.Terminal() {
		return ignore(fmt.Sprintf("order already %s", s.Status))
	}
	if ev.Type == Timeout {
		return timeout(s)
	}
	if ev.Type == CancelRequested {
		return cancel(s, ev.Reason)
	}
	switch s.Status {
	case Pending:
		switch ev.Type {
		case messaging.EvtInventoryReserved:
			return Decision{Next: State{Status: Reserved}, Commands: []Command{SendCharge}}
		case messaging.EvtInventoryRejected:
			return Decision{Next: State{Status: Cancelled, Reason: reason(ev, "inventory rejected")}, Commands: []Command{EmitCancel}}
		}
	case Reserved:
		switch ev.Type {
		case messaging.EvtPaymentSucceeded:
			return Decision{Next: State{Status: Paid}, Commands: []Command{SendShip}}
		case messaging.EvtPaymentFailed:
			return startCompensating(reason(ev, "payment failed"), ReleaseInventory)
		}
	case Paid:
		switch ev.Type {
		case messaging.EvtShipmentScheduled:
			return Decision{Next: State{Status: Completed}, Commands: []Command{EmitComplete}}
		case messaging.EvtShipmentFailed:
			return startCompensating(reason(ev, "shipping failed"), RefundPayment, ReleaseInventory)
		}
	case Compensating:
		var done Compensation
		switch ev.Type {
		case messaging.EvtInventoryReleased:
			done = ReleaseInventory
		case messaging.EvtPaymentRefunded:
			done = RefundPayment
		case messaging.EvtShipmentCancelled:
			done = CancelShipment
		}
		if done != "" && slices.Contains(s.Pending, done) {
			rest := slices.DeleteFunc(slices.Clone(s.Pending), func(c Compensation) bool { return c == done })
			if len(rest) == 0 {
				return Decision{Next: State{Status: Cancelled, Reason: s.Reason}, Commands: []Command{EmitCancel}}
			}
			return Decision{Next: State{Status: Compensating, Pending: rest, Reason: s.Reason}}
		}
	}
	return ignore(fmt.Sprintf("%s does not apply in %s", ev.Type, s.Status))
}

// timeout decides what an expired deadline does in state s (non-terminal).
// A forward step's command may still be processed after the saga gives up
// (it could be sitting in a retry backoff or the DLQ), so the compensations
// include the step being waited for; every participant treats an undo for
// something it never did as a tombstone that refuses the late command.
func timeout(s State) Decision {
	why := fmt.Sprintf("timed out in %s", s.Status)
	if undo, waitingFor := inFlightUndo(s.Status); undo != nil {
		return startCompensating(why+" waiting for "+waitingFor, undo...)
	}
	switch s.Status {
	case Compensating:
		// Compensations cannot be abandoned: re-send what is outstanding
		// (every compensation is idempotent) and wait again.
		cmds := make([]Command, len(s.Pending))
		for i, c := range s.Pending {
			cmds[i] = compensate[c]
		}
		return Decision{Next: State{Status: Compensating, Pending: slices.Clone(s.Pending), Reason: s.Reason}, Commands: cmds, Retry: true}
	}
	return Decision{Next: s, Ignored: true, Why: fmt.Sprintf("no timeout rule for %s", s.Status)}
}

// inFlightUndo returns the compensations that undo every step an order in
// forward state st may have taken, including the step it is waiting for,
// and the participant it is waiting for. It returns nil for other states.
func inFlightUndo(st Status) (undo []Compensation, waitingFor string) {
	switch st {
	case Pending:
		return []Compensation{ReleaseInventory}, "inventory"
	case Reserved:
		return []Compensation{RefundPayment, ReleaseInventory}, "payment"
	case Paid:
		return []Compensation{CancelShipment, RefundPayment, ReleaseInventory}, "shipping"
	}
	return nil, ""
}

// cancel decides what a customer's cancellation does in state s
// (non-terminal). The step in flight may still complete after the saga
// gives up, exactly as after a timeout, so the same compensations apply.
func cancel(s State, customerReason string) Decision {
	if s.Status == Compensating {
		return Decision{Next: s, Ignored: true, Why: "order is already being cancelled"}
	}
	undo, _ := inFlightUndo(s.Status)
	if undo == nil {
		return Decision{Next: s, Ignored: true, Why: fmt.Sprintf("cannot cancel in %s", s.Status)}
	}
	why := CancelledByCustomer
	if customerReason != "" {
		why += ": " + customerReason
	}
	return startCompensating(why, undo...)
}

func reason(ev Event, def string) string {
	if ev.Reason != "" {
		return ev.Reason
	}
	return def
}
