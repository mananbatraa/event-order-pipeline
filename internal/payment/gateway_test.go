package payment

import (
	"context"
	"errors"
	"testing"
)

func TestFakeGatewayChargeOutcomes(t *testing.T) {
	g := NewFakeGateway(0, 0, 10_000)
	ctx := context.Background()
	ref, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "a", AmountCents: 100, Token: TokenOK})
	if err != nil || ref == "" {
		t.Fatalf("ok charge: %q %v", ref, err)
	}
	ref2, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "a", AmountCents: 999, Token: TokenDeclined})
	if err != nil || ref2 != ref {
		t.Fatalf("idempotent replay returned %q %v, want %q", ref2, err, ref)
	}
	var d *DeclinedError
	for token, reason := range map[string]string{TokenDeclined: "card_declined", TokenInsufficientFunds: "insufficient_funds"} {
		if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: token, AmountCents: 1, Token: token}); !errors.As(err, &d) || d.Reason != reason {
			t.Errorf("%s: %v", token, err)
		}
	}
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "big", AmountCents: 10_001, Token: TokenOK}); !errors.As(err, &d) {
		t.Errorf("over limit: %v", err)
	}
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "down", Token: TokenGatewayDown}); !errors.Is(err, ErrGatewayUnavailable) {
		t.Errorf("gateway down: %v", err)
	}
}

func TestFakeGatewayTransientFailuresAreNotRemembered(t *testing.T) {
	g := NewFakeGateway(1, 0, 0)
	ctx := context.Background()
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "k", Token: TokenOK}); !errors.Is(err, ErrGatewayUnavailable) {
		t.Fatalf("want transient failure, got %v", err)
	}
	if err := g.Refund(ctx, "r", "ref", 1); !errors.Is(err, ErrGatewayUnavailable) {
		t.Fatalf("want transient refund failure, got %v", err)
	}
	g.SetFailureRate(0)
	if g.FailureRate() != 0 {
		t.Fatal("SetFailureRate")
	}
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "k", Token: TokenOK}); err != nil {
		t.Fatalf("retry after outage: %v", err)
	}
	if err := g.Refund(ctx, "r", "ref", 1); err != nil {
		t.Fatal(err)
	}
	g.SetFailureRate(1)
	if err := g.Refund(ctx, "r", "ref", 1); err != nil {
		t.Fatalf("completed refund must stay idempotent: %v", err)
	}
	if g.Calls() != 5 {
		t.Fatalf("Calls = %d", g.Calls())
	}
}

func TestFakeGatewayHonoursContext(t *testing.T) {
	g := NewFakeGateway(0, 1e9, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "x"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestFakeGatewayVoid(t *testing.T) {
	g := NewFakeGateway(0, 0, 0)
	ctx := context.Background()

	// Void before the charge: the late charge is declined.
	if c, err := g.Void(ctx, "early"); err != nil || c.Ref != "" {
		t.Fatalf("void unknown key: %+v %v", c, err)
	}
	var d *DeclinedError
	if _, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "early", AmountCents: 100, Token: TokenOK}); !errors.As(err, &d) || d.Reason != ReasonVoided {
		t.Fatalf("charge after void: %v", err)
	}

	// Void after the charge: the capture is reported so it can be refunded.
	ref, err := g.Charge(ctx, ChargeRequest{IdempotencyKey: "late", AmountCents: 250, Token: TokenOK})
	if err != nil {
		t.Fatal(err)
	}
	if c, err := g.Void(ctx, "late"); err != nil || c.Ref != ref || c.AmountCents != 250 {
		t.Fatalf("void captured charge = %+v %v, want ref %s", c, err, ref)
	}

	// Voiding a declined charge reports nothing to refund.
	_, _ = g.Charge(ctx, ChargeRequest{IdempotencyKey: "declined", Token: TokenDeclined})
	if c, err := g.Void(ctx, "declined"); err != nil || c.Ref != "" {
		t.Fatalf("void declined: %+v %v", c, err)
	}

	if _, err := NewFakeGateway(1, 0, 0).Void(ctx, "k"); !errors.Is(err, ErrGatewayUnavailable) {
		t.Fatalf("transient void failure: %v", err)
	}
}
