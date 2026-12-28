package payment

import (
	"context"
	"errors"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
)

// IsOutage reports whether a gateway error means the gateway is unhealthy. A
// decline is an answer, so it is not.
func IsOutage(err error) bool {
	var declined *DeclinedError
	return err != nil && !errors.As(err, &declined)
}

// GuardedGateway reports every call's result to a circuit breaker.
type GuardedGateway struct {
	Gateway Gateway
	Breaker *breaker.Breaker
}

// Charge implements Gateway.
func (g GuardedGateway) Charge(ctx context.Context, req ChargeRequest) (ref string, err error) {
	err = g.Breaker.Do(ctx, func(ctx context.Context) error {
		ref, err = g.Gateway.Charge(ctx, req)
		return err
	})
	return ref, err
}

// Refund implements Gateway.
func (g GuardedGateway) Refund(ctx context.Context, idempotencyKey, ref string, amountCents int64) error {
	return g.Breaker.Do(ctx, func(ctx context.Context) error {
		return g.Gateway.Refund(ctx, idempotencyKey, ref, amountCents)
	})
}

// Void implements Gateway.
func (g GuardedGateway) Void(ctx context.Context, chargeKey string) (c Capture, err error) {
	err = g.Breaker.Do(ctx, func(ctx context.Context) error {
		c, err = g.Gateway.Void(ctx, chargeKey)
		return err
	})
	return c, err
}
