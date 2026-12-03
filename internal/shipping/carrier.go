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

// ErrBookingCancelled means the booking key was cancelled before it was
// booked: a business outcome, not retried.
var ErrBookingCancelled = errors.New("booking cancelled")

// Carrier books shipments. Book must be idempotent on key.
type Carrier interface {
	Book(ctx context.Context, key, country string, units int) (Booking, error)
	// Cancel cancels the booking with key, returning whether one existed.
	// Either way, a later Book with key fails with ErrBookingCancelled.
	Cancel(ctx context.Context, key string) (cancelled bool, err error)
}

// FakeCarrier simulates a carrier aggregator.
type FakeCarrier struct {
	mu            sync.Mutex
	failureRate   float64
	unserviceable []string
	bookings      map[string]Booking
	cancelled     map[string]bool // key -> whether a booking existed
	rnd           func() float64
}

// NewFakeCarrier returns a carrier that fails transiently with probability
// failureRate and refuses the given country codes.
func NewFakeCarrier(failureRate float64, unserviceable []string) *FakeCarrier {
	up := make([]string, len(unserviceable))
	for i, c := range unserviceable {
		up[i] = strings.ToUpper(c)
	}
	return &FakeCarrier{failureRate: failureRate, unserviceable: up, bookings: map[string]Booking{}, cancelled: map[string]bool{}, rnd: rand.Float64} //nolint:gosec // simulation only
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
	if _, ok := c.cancelled[key]; ok {
		return Booking{}, ErrBookingCancelled
	}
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

// Cancel implements Carrier.
func (c *FakeCarrier) Cancel(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if booked, ok := c.cancelled[key]; ok {
		return booked, nil // idempotent
	}
	if c.rnd() < c.failureRate {
		return false, ErrCarrierUnavailable
	}
	_, booked := c.bookings[key]
	delete(c.bookings, key)
	c.cancelled[key] = booked
	return booked, nil
}
