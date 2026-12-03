package shipping

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"
)

// UnserviceableError is a business failure: no carrier ships there.
type UnserviceableError struct{ Country string }

func (e *UnserviceableError) Error() string {
	return fmt.Sprintf("no carrier serves %s", e.Country)
}

// ErrCarrierUnavailable is a transient failure.
var ErrCarrierUnavailable = errors.New("carrier API unavailable")

// Booking is a confirmed shipment.
type Booking struct {
	Carrier        string
	TrackingNumber string
}

// Carrier books shipments. Book must be idempotent on key.
type Carrier interface {
	Book(ctx context.Context, key, country string, units int) (Booking, error)
}

// FakeCarrier simulates a carrier aggregator.
type FakeCarrier struct {
	mu            sync.Mutex
	failureRate   float64
	unserviceable []string
	bookings      map[string]Booking
	rnd           func() float64
}

// NewFakeCarrier returns a carrier that fails transiently with probability
// failureRate and refuses the given country codes.
func NewFakeCarrier(failureRate float64, unserviceable []string) *FakeCarrier {
	up := make([]string, len(unserviceable))
	for i, c := range unserviceable {
		up[i] = strings.ToUpper(c)
	}
	return &FakeCarrier{failureRate: failureRate, unserviceable: up, bookings: map[string]Booking{}, rnd: rand.Float64} //nolint:gosec // simulation only
}

// SetFailureRate changes the transient failure probability.
func (c *FakeCarrier) SetFailureRate(r float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failureRate = r
}

// Book implements Carrier.
func (c *FakeCarrier) Book(ctx context.Context, key, country string, units int) (Booking, error) {
	if err := ctx.Err(); err != nil {
		return Booking{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, ok := c.bookings[key]; ok {
		return b, nil
	}
	if slices.Contains(c.unserviceable, strings.ToUpper(country)) {
		return Booking{}, &UnserviceableError{Country: country}
	}
	if c.rnd() < c.failureRate {
		return Booking{}, ErrCarrierUnavailable
	}
	carrier := "ground"
	if units > 10 {
		carrier = "freight"
	}
	b := Booking{Carrier: carrier, TrackingNumber: "TRK" + strings.ToUpper(strings.ReplaceAll(uuid.NewString(), "-", "")[:12])}
	c.bookings[key] = b
	return b, nil
}
