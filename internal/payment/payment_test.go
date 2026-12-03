package payment

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func command(t *testing.T, typ string, orderID uuid.UUID, data any) messaging.Envelope {
	t.Helper()
	env, err := messaging.New(typ, orderID, data)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// lastReply returns the type and payload of the newest outbox message.
func lastReply(t *testing.T, s *Service) (string, messaging.Envelope) {
	t.Helper()
	var subject string
	var body []byte
	if err := s.Pool.QueryRow(context.Background(), "SELECT subject, body FROM payments.outbox ORDER BY id DESC LIMIT 1").Scan(&subject, &body); err != nil {
		t.Fatal(err)
	}
	env, err := messaging.Decode(body)
	if err != nil {
		t.Fatal(err)
	}
	return subject, env
}

func (s *Service) statusOf(t *testing.T, orderID uuid.UUID) string {
	t.Helper()
	var st string
	if err := s.Pool.QueryRow(context.Background(), "SELECT status FROM payments.payments WHERE order_id = $1", orderID).Scan(&st); err != nil {
		t.Fatal(err)
	}
	return st
}

var charge = messaging.ChargePayment{CustomerID: "c", AmountCents: 1234, Currency: "USD", PaymentToken: TokenOK}

func TestRefundBeforeChargeVoids(t *testing.T) {
	s := &Service{Pool: testutil.NewDB(t), Gateway: NewFakeGateway(0, 0, 0)}
	ctx := context.Background()
	id := uuid.New()

	if err := s.Handle(ctx, command(t, messaging.CmdRefundPayment, id, messaging.RefundPayment{Reason: "timeout"})); err != nil {
		t.Fatal(err)
	}
	subj, env := lastReply(t, s)
	var refunded messaging.PaymentRefunded
	_ = env.DecodeData(&refunded)
	if subj != messaging.EvtPaymentRefunded || refunded.Refunded {
		t.Fatalf("reply %s %+v", subj, refunded)
	}
	if st := s.statusOf(t, id); st != "voided" {
		t.Fatalf("status = %s", st)
	}

	// The late charge is refused without reaching the gateway.
	calls := s.Gateway.(*FakeGateway).Calls()
	if err := s.Handle(ctx, command(t, messaging.CmdChargePayment, id, charge)); err != nil {
		t.Fatal(err)
	}
	if subj, _ := lastReply(t, s); subj != messaging.EvtPaymentFailed {
		t.Fatalf("late charge replied %s", subj)
	}
	if got := s.Gateway.(*FakeGateway).Calls(); got != calls {
		t.Fatalf("late charge called the gateway (%d -> %d calls)", calls, got)
	}
	if st := s.statusOf(t, id); st != "voided" {
		t.Fatalf("status = %s", st)
	}
}

// The gateway captured money but the service never recorded it (it crashed
// before committing, and the charge is now parked in the DLQ). The refund
// finds the capture through Void and refunds it.
func TestRefundFindsUnrecordedCapture(t *testing.T) {
	g := NewFakeGateway(0, 0, 0)
	s := &Service{Pool: testutil.NewDB(t), Gateway: g}
	ctx := context.Background()
	id := uuid.New()
	ref, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: chargeKey(id), AmountCents: 1234, Token: TokenOK})
	if err != nil {
		t.Fatal(err)
	}

	if err := s.Handle(ctx, command(t, messaging.CmdRefundPayment, id, messaging.RefundPayment{})); err != nil {
		t.Fatal(err)
	}
	_, env := lastReply(t, s)
	var refunded messaging.PaymentRefunded
	_ = env.DecodeData(&refunded)
	if !refunded.Refunded || refunded.AmountCents != 1234 {
		t.Fatalf("refund reply %+v", refunded)
	}
	var st, gotRef string
	if err := s.Pool.QueryRow(ctx, "SELECT status, gateway_ref FROM payments.payments WHERE order_id = $1", id).Scan(&st, &gotRef); err != nil {
		t.Fatal(err)
	}
	if st != "refunded" || gotRef != ref || !g.refunds[refundKey(id)] {
		t.Fatalf("status %s ref %s gateway refunded %v", st, gotRef, g.refunds[refundKey(id)])
	}

	// The replayed charge repeats the recorded outcome; it does not charge again.
	if err := s.Handle(ctx, command(t, messaging.CmdChargePayment, id, charge)); err != nil {
		t.Fatal(err)
	}
	if st := s.statusOf(t, id); st != "refunded" {
		t.Fatalf("status = %s", st)
	}
}

func TestChargeThenRefund(t *testing.T) {
	g := NewFakeGateway(0, 0, 0)
	s := &Service{Pool: testutil.NewDB(t), Gateway: g}
	ctx := context.Background()
	id := uuid.New()
	if err := s.Handle(ctx, command(t, messaging.CmdChargePayment, id, charge)); err != nil {
		t.Fatal(err)
	}
	if st := s.statusOf(t, id); st != "captured" {
		t.Fatalf("status = %s", st)
	}
	refund := command(t, messaging.CmdRefundPayment, id, messaging.RefundPayment{})
	for range 2 { // a redelivered refund is absorbed by the inbox
		if err := s.Handle(ctx, refund); err != nil {
			t.Fatal(err)
		}
	}
	if st := s.statusOf(t, id); st != "refunded" {
		t.Fatalf("status = %s", st)
	}
	var replies int
	_ = s.Pool.QueryRow(ctx, "SELECT count(*) FROM payments.outbox WHERE subject = $1", messaging.EvtPaymentRefunded).Scan(&replies)
	if replies != 1 {
		t.Fatalf("%d refund replies", replies)
	}
}
