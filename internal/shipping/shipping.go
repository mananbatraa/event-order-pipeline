// Package shipping is the shipping participant: it books a carrier for paid
// orders, and cancels a booking when the saga gives up on an order that
// timed out waiting for shipping.
package shipping

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
)

// Schema and consumer name.
const (
	Schema   = "shipping"
	Consumer = "shipping"
)

// Subjects consumed.
var Subjects = []string{"cmd.shipping.>"}

// Service handles shipping commands.
type Service struct {
	Pool    *pgxpool.Pool
	Carrier Carrier
	Logger  *slog.Logger
}

// Handle is the consumer.Handler.
func (s *Service) Handle(ctx context.Context, env messaging.Envelope) error {
	switch env.Type {
	case messaging.CmdScheduleShipment:
		return s.schedule(ctx, env)
	case messaging.CmdCancelShipment:
		return s.cancel(ctx, env)
	default:
		return consumer.Permanent(fmt.Errorf("shipping cannot handle %s", env.Type))
	}
}

// ReasonOrderCancelled is the failure reason of a booking request that
// arrives after the saga already gave up on the order.
const ReasonOrderCancelled = "order cancelled before shipping"

func bookingKey(orderID uuid.UUID) string { return "ship:" + orderID.String() }

func (s *Service) schedule(ctx context.Context, env messaging.Envelope) error {
	if seen, err := inbox.Seen(ctx, s.Pool, Schema, Consumer, env); err != nil || seen {
		return err
	}
	var cmd messaging.ScheduleShipment
	if err := env.DecodeData(&cmd); err != nil {
		return consumer.Permanent(err)
	}
	units := 0
	for _, it := range cmd.Items {
		units += it.Quantity
	}
	booking, err := s.Carrier.Book(ctx, bookingKey(env.OrderID), cmd.Country, units)
	var unserviceable *UnserviceableError
	cancelled := errors.Is(err, ErrBookingCancelled)
	if err != nil && !errors.As(err, &unserviceable) && !cancelled {
		return err // transient
	}
	_, err = inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error {
		var id uuid.UUID
		var status, carrier, tracking, reason string
		err := tx.QueryRow(ctx, `SELECT id, status, COALESCE(carrier, ''), COALESCE(tracking_number, ''), COALESCE(failure_reason, '')
			FROM shipping.shipments WHERE order_id = $1 FOR UPDATE`, env.OrderID).Scan(&id, &status, &carrier, &tracking, &reason)
		switch {
		case err == nil: // already decided: repeat the outcome
		case errors.Is(err, pgx.ErrNoRows):
			id = uuid.New()
			switch {
			case cancelled:
				status, reason = "cancelled", ReasonOrderCancelled
			case unserviceable != nil:
				status, reason = "failed", unserviceable.Error()
			default:
				status, carrier, tracking = "scheduled", booking.Carrier, booking.TrackingNumber
			}
			if _, err := tx.Exec(ctx, `INSERT INTO shipping.shipments (id, order_id, country, status, carrier, tracking_number, failure_reason)
				VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), NULLIF($7, ''))`,
				id, env.OrderID, cmd.Country, status, carrier, tracking, reason); err != nil {
				return err
			}
		default:
			return err
		}
		var out messaging.Envelope
		switch status {
		case "failed":
			out, err = env.Reply(messaging.EvtShipmentFailed, messaging.ShipmentFailed{Reason: "shipping failed: " + reason})
		case "cancelled":
			out, err = env.Reply(messaging.EvtShipmentFailed, messaging.ShipmentFailed{Reason: ReasonOrderCancelled})
		default:
			out, err = env.Reply(messaging.EvtShipmentScheduled, messaging.ShipmentScheduled{ShipmentID: id, Carrier: carrier, TrackingNumber: tracking})
		}
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, Schema, out)
	})
	return err
}

// cancel undoes a booking. With no booking recorded, the booking request may
// still be in flight, so the carrier key is cancelled too and a 'cancelled'
// tombstone refuses any late schedule command.
func (s *Service) cancel(ctx context.Context, env messaging.Envelope) error {
	if seen, err := inbox.Seen(ctx, s.Pool, Schema, Consumer, env); err != nil || seen {
		return err
	}
	var cmd messaging.CancelShipment
	if err := env.DecodeData(&cmd); err != nil {
		return consumer.Permanent(err)
	}
	hadBooking, err := s.Carrier.Cancel(ctx, bookingKey(env.OrderID))
	if err != nil {
		return err // transient
	}
	_, err = inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error {
		var status string
		err := tx.QueryRow(ctx, "SELECT status FROM shipping.shipments WHERE order_id = $1 FOR UPDATE", env.OrderID).Scan(&status)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			if _, err := tx.Exec(ctx, `INSERT INTO shipping.shipments (id, order_id, country, status, failure_reason)
				VALUES ($1, $2, '', 'cancelled', $3)`, uuid.New(), env.OrderID, "cancelled: "+cmd.Reason); err != nil {
				return err
			}
		case err != nil:
			return err
		case status == "scheduled":
			if _, err := tx.Exec(ctx, "UPDATE shipping.shipments SET status = 'cancelled', failure_reason = $2 WHERE order_id = $1",
				env.OrderID, "cancelled: "+cmd.Reason); err != nil {
				return err
			}
		}
		out, err := env.Reply(messaging.EvtShipmentCancelled, messaging.ShipmentCancelled{Cancelled: hadBooking || status == "scheduled"})
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, Schema, out)
	})
	return err
}
