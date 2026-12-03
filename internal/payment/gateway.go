package payment

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ChargeRequest asks the gateway to capture money.
type ChargeRequest struct {
	IdempotencyKey string
	AmountCents    int64
	Currency       string
	Token          string
}

// DeclinedError is a business decline: retrying will not change it.
type DeclinedError struct{ Reason string }

func (e *DeclinedError) Error() string { return "declined: " + e.Reason }

// ErrGatewayUnavailable is a transient infrastructure failure.
var ErrGatewayUnavailable = errors.New("payment gateway unavailable")

// Gateway is a payment provider. Charge and Refund must be idempotent on
// IdempotencyKey, like real providers (Stripe, Adyen) are: the service calls
// them again whenever a message is redelivered.
type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ref string, err error)
	Refund(ctx context.Context, idempotencyKey, ref string, amountCents int64) error
	// Void cancels the charge with the given idempotency key, like
	// cancelling a payment intent. If it was never made, any later Charge
	// with that key is declined, so a charge still in flight cannot capture
	// money for an order that was already given up on. If it was already
	// captured, Void returns the capture (Ref != "") and the caller refunds.
	Void(ctx context.Context, chargeKey string) (Capture, error)
}

// Capture identifies captured money.
type Capture struct {
	Ref         string
	AmountCents int64
}

// ReasonVoided is the decline reason of a charge attempted after a void.
const ReasonVoided = "voided"

// Test tokens understood by FakeGateway.
const (
	TokenOK                = "tok_visa"
	TokenDeclined          = "tok_declined"
	TokenInsufficientFunds = "tok_insufficient_funds"
	TokenGatewayDown       = "tok_gateway_down" // always transient: ends in the DLQ
)

// FakeGateway simulates a provider with idempotency, random transient
// failures and decline rules. It is safe for concurrent use.
type FakeGateway struct {
	mu          sync.Mutex
	failureRate float64
	latency     time.Duration
	limitCents  int64
	charges     map[string]chargeResult
	refunds     map[string]bool
	rnd         func() float64
	calls       int
}

type chargeResult struct {
	ref    string
	amount int64
	err    error
}

// NewFakeGateway returns a gateway failing transiently with probability
// failureRate and declining charges above limitCents.
func NewFakeGateway(failureRate float64, latency time.Duration, limitCents int64) *FakeGateway {
	return &FakeGateway{
		failureRate: failureRate,
		latency:     latency,
		limitCents:  limitCents,
		charges:     map[string]chargeResult{},
		refunds:     map[string]bool{},
		rnd:         rand.Float64, //nolint:gosec // simulation only
	}
}

// SetFailureRate changes the transient failure probability at runtime (the
// payment service exposes it on an admin endpoint for demos).
func (g *FakeGateway) SetFailureRate(r float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failureRate = r
}

// FailureRate returns the current transient failure probability.
func (g *FakeGateway) FailureRate() float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failureRate
}

// Calls returns how many requests reached the gateway.
func (g *FakeGateway) Calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

func (g *FakeGateway) wait(ctx context.Context) error {
	if g.latency <= 0 {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(g.latency):
		return nil
	}
}

// Charge implements Gateway.
func (g *FakeGateway) Charge(ctx context.Context, req ChargeRequest) (string, error) {
	if err := g.wait(ctx); err != nil {
		return "", err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	if res, ok := g.charges[req.IdempotencyKey]; ok {
		return res.ref, res.err
	}
	if req.Token == TokenGatewayDown || g.rnd() < g.failureRate {
		return "", ErrGatewayUnavailable // transient: not remembered
	}
	var res chargeResult
	switch {
	case req.Token == TokenDeclined:
		res.err = &DeclinedError{Reason: "card_declined"}
	case req.Token == TokenInsufficientFunds:
		res.err = &DeclinedError{Reason: "insufficient_funds"}
	case g.limitCents > 0 && req.AmountCents > g.limitCents:
		res.err = &DeclinedError{Reason: fmt.Sprintf("amount_over_limit (%d > %d)", req.AmountCents, g.limitCents)}
	default:
		res.ref, res.amount = "ch_"+uuid.NewString()[:13], req.AmountCents
	}
	g.charges[req.IdempotencyKey] = res
	return res.ref, res.err
}

// Refund implements Gateway.
func (g *FakeGateway) Refund(ctx context.Context, idempotencyKey, _ string, _ int64) error {
	if err := g.wait(ctx); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	if g.refunds[idempotencyKey] {
		return nil
	}
	if g.rnd() < g.failureRate {
		return ErrGatewayUnavailable
	}
	g.refunds[idempotencyKey] = true
	return nil
}

// Void implements Gateway.
func (g *FakeGateway) Void(ctx context.Context, chargeKey string) (Capture, error) {
	if err := g.wait(ctx); err != nil {
		return Capture{}, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	if res, ok := g.charges[chargeKey]; ok {
		if res.err == nil {
			return Capture{Ref: res.ref, AmountCents: res.amount}, nil
		}
		return Capture{}, nil // declined or already voided
	}
	if g.rnd() < g.failureRate {
		return Capture{}, ErrGatewayUnavailable
	}
	g.charges[chargeKey] = chargeResult{err: &DeclinedError{Reason: ReasonVoided}}
	return Capture{}, nil
}
