// Package shipping is the shipping participant: it books a carrier for paid
// orders. Shipping has no compensation of its own; it is the saga's last
// step (the "pivot"), so a failure here triggers refund and release.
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
	if env.Type != messaging.CmdScheduleShipment {
		return consumer.Permanent(fmt.Errorf("shipping cannot handle %s", env.Type))
	}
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
	booking, err := s.Carrier.Book(ctx, "ship:"+env.OrderID.String(), cmd.Country, units)
	var unserviceable *UnserviceableError
	if err != nil && !errors.As(err, &unserviceable) {
		return err // transient
	}
	_, err = inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error {
		var id uuid.UUID
		var status, carrier, tracking, reason string
		err := tx.QueryRow(ctx, `SELECT id, status, COALESCE(carrier, ''), COALESCE(tracking_number, ''), COALESCE(failure_reason, '')
			FROM shipping.shipments WHERE order_id = $1`, env.OrderID).Scan(&id, &status, &carrier, &tracking, &reason)
		switch {
		case err == nil: // already decided: repeat the outcome
		case errors.Is(err, pgx.ErrNoRows):
			id = uuid.New()
			if unserviceable != nil {
				status, reason = "failed", unserviceable.Error()
			} else {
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
		if status == "failed" {
			out, err = env.Reply(messaging.EvtShipmentFailed, messaging.ShipmentFailed{Reason: "shipping failed: " + reason})
		} else {
			out, err = env.Reply(messaging.EvtShipmentScheduled, messaging.ShipmentScheduled{ShipmentID: id, Carrier: carrier, TrackingNumber: tracking})
		}
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, Schema, out)
	})
	return err
}
