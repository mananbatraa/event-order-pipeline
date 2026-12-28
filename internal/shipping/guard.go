package shipping

import (
	"context"
	"errors"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
)

// IsOutage reports whether a carrier error means the carrier API is
// unhealthy. "We do not ship there" and "that booking was cancelled" are
// answers, so they are not.
func IsOutage(err error) bool {
	var unserviceable *UnserviceableError
	return err != nil && !errors.As(err, &unserviceable) && !errors.Is(err, ErrBookingCancelled)
}

// GuardedCarrier reports every call's result to a circuit breaker.
type GuardedCarrier struct {
	Carrier Carrier
	Breaker *breaker.Breaker
}

// Book implements Carrier.
func (g GuardedCarrier) Book(ctx context.Context, key, country string, units int) (b Booking, err error) {
	err = g.Breaker.Do(ctx, func(ctx context.Context) error {
		b, err = g.Carrier.Book(ctx, key, country, units)
		return err
	})
	return b, err
}

// Cancel implements Carrier.
func (g GuardedCarrier) Cancel(ctx context.Context, key string) (cancelled bool, err error) {
	err = g.Breaker.Do(ctx, func(ctx context.Context) error {
		cancelled, err = g.Carrier.Cancel(ctx, key)
		return err
	})
	return cancelled, err
}
