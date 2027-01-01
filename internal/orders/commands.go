package orders

import (
	"fmt"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
)

// BuildCommands turns saga commands into envelopes carrying the order data
// each participant needs, all caused by cause.
//
// Forward commands carry the order's deadline: once it passes, the timeout
// scanner compensates the step whether or not it happened, so a participant
// may drop the command without answering. Compensations and events carry none;
// they must be handled however late they are.
func BuildCommands(o *Order, cmds []saga.Command, cause messaging.Envelope) ([]messaging.Envelope, error) {
	out := make([]messaging.Envelope, 0, len(cmds))
	for _, c := range cmds {
		var data any
		switch c {
		case saga.SendReserve:
			data = messaging.ReserveInventory{Items: o.MessageItems()}
		case saga.SendCharge:
			data = messaging.ChargePayment{CustomerID: o.CustomerID, AmountCents: o.TotalCents, Currency: o.Currency, PaymentToken: o.PaymentToken}
		case saga.SendShip:
			data = messaging.ScheduleShipment{Country: o.ShipCountry, Items: o.MessageItems()}
		case saga.SendRelease:
			data = messaging.ReleaseInventory{Reason: o.FailureReason}
		case saga.SendRefund:
			data = messaging.RefundPayment{Reason: o.FailureReason}
		case saga.SendCancel:
			data = messaging.CancelShipment{Reason: o.FailureReason}
		case saga.EmitComplete, saga.EmitCancel:
			data = messaging.OrderFinished{Status: string(o.Status), Reason: o.FailureReason}
		default:
			return nil, fmt.Errorf("unknown saga command %q", c)
		}
		env, err := cause.Reply(string(c), data)
		if err != nil {
			return nil, err
		}
		switch c {
		case saga.SendReserve, saga.SendCharge, saga.SendShip:
			env.Deadline = o.DeadlineAt
		}
		out = append(out, env)
	}
	return out, nil
}
