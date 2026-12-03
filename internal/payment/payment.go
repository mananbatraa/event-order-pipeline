// Package payment is the payment participant: it charges the order total
// through a gateway and refunds it as a compensation.
package payment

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
	Schema   = "payments"
	Consumer = "payment"
)

// Subjects consumed.
var Subjects = []string{"cmd.payment.>"}

// Service handles payment commands.
//
// The gateway call happens before the database transaction (never hold a
// transaction open across a network call to a third party). That is safe
// because the gateway is idempotent on the order id: if the process dies
// after charging but before committing, the redelivered command charges
// "again" with the same key and gets the same result back.
type Service struct {
	Pool    *pgxpool.Pool
	Gateway Gateway
	Logger  *slog.Logger
}

// Handle is the consumer.Handler.
func (s *Service) Handle(ctx context.Context, env messaging.Envelope) error {
	if seen, err := inbox.Seen(ctx, s.Pool, Schema, Consumer, env); err != nil {
		return err
	} else if seen {
		return nil
	}
	switch env.Type {
	case messaging.CmdChargePayment:
		var cmd messaging.ChargePayment
		if err := env.DecodeData(&cmd); err != nil {
			return consumer.Permanent(err)
		}
		return s.charge(ctx, env, cmd)
	case messaging.CmdRefundPayment:
		return s.refund(ctx, env)
	default:
		return consumer.Permanent(fmt.Errorf("payment cannot handle %s", env.Type))
	}
}

type record struct {
	id      uuid.UUID
	status  string
	ref     string
	amount  int64
	decline string
}

func (s *Service) find(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, orderID uuid.UUID, lock bool) (*record, error) {
	sql := "SELECT id, status, COALESCE(gateway_ref, ''), amount_cents, COALESCE(decline_reason, '') FROM payments.payments WHERE order_id = $1"
	if lock {
		sql += " FOR UPDATE"
	}
	var r record
	err := q.QueryRow(ctx, sql, orderID).Scan(&r.id, &r.status, &r.ref, &r.amount, &r.decline)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Service) charge(ctx context.Context, env messaging.Envelope, cmd messaging.ChargePayment) error {
	existing, err := s.find(ctx, s.Pool, env.OrderID, false)
	if err != nil {
		return err
	}
	var ref string
	var declined *DeclinedError
	if existing == nil {
		ref, err = s.Gateway.Charge(ctx, ChargeRequest{
			IdempotencyKey: "charge:" + env.OrderID.String(),
			AmountCents:    cmd.AmountCents,
			Currency:       cmd.Currency,
			Token:          cmd.PaymentToken,
		})
		if err != nil && !errors.As(err, &declined) {
			return err // transient: retried with backoff
		}
	}
	_, err = inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error {
		if existing != nil {
			// Already settled for this order: repeat the recorded outcome.
			if existing.status == "declined" {
				return reply(ctx, tx, env, messaging.EvtPaymentFailed, messaging.PaymentFailed{Reason: existing.decline})
			}
			return reply(ctx, tx, env, messaging.EvtPaymentSucceeded, messaging.PaymentSucceeded{PaymentID: existing.id, GatewayRef: existing.ref, AmountCents: existing.amount})
		}
		id := uuid.New()
		if declined != nil {
			if _, err := tx.Exec(ctx, `INSERT INTO payments.payments (id, order_id, amount_cents, currency, status, decline_reason)
				VALUES ($1, $2, $3, $4, 'declined', $5)`, id, env.OrderID, cmd.AmountCents, cmd.Currency, declined.Reason); err != nil {
				return err
			}
			return reply(ctx, tx, env, messaging.EvtPaymentFailed, messaging.PaymentFailed{Reason: "payment declined: " + declined.Reason})
		}
		if _, err := tx.Exec(ctx, `INSERT INTO payments.payments (id, order_id, amount_cents, currency, status, gateway_ref)
			VALUES ($1, $2, $3, $4, 'captured', $5)`, id, env.OrderID, cmd.AmountCents, cmd.Currency, ref); err != nil {
			return err
		}
		return reply(ctx, tx, env, messaging.EvtPaymentSucceeded, messaging.PaymentSucceeded{PaymentID: id, GatewayRef: ref, AmountCents: cmd.AmountCents})
	})
	return err
}

func (s *Service) refund(ctx context.Context, env messaging.Envelope) error {
	existing, err := s.find(ctx, s.Pool, env.OrderID, false)
	if err != nil {
		return err
	}
	if existing != nil && existing.status == "captured" {
		if err := s.Gateway.Refund(ctx, "refund:"+env.OrderID.String(), existing.ref, existing.amount); err != nil {
			return err
		}
	}
	_, err = inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error {
		p, err := s.find(ctx, tx, env.OrderID, true)
		if err != nil {
			return err
		}
		if p == nil || p.status == "declined" {
			return reply(ctx, tx, env, messaging.EvtPaymentRefunded, messaging.PaymentRefunded{Refunded: false})
		}
		if p.status == "captured" {
			if _, err := tx.Exec(ctx, "UPDATE payments.payments SET status = 'refunded', updated_at = now() WHERE id = $1", p.id); err != nil {
				return err
			}
		}
		return reply(ctx, tx, env, messaging.EvtPaymentRefunded, messaging.PaymentRefunded{Refunded: true, AmountCents: p.amount})
	})
	return err
}

func reply(ctx context.Context, tx pgx.Tx, cause messaging.Envelope, typ string, data any) error {
	env, err := cause.Reply(typ, data)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, Schema, env)
}
