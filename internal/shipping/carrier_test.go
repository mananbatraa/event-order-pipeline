package shipping

import (
	"context"
	"errors"
	"testing"
)

func TestFakeCarrier(t *testing.T) {
	c := NewFakeCarrier(0, []string{"aq"})
	ctx := context.Background()
	b, err := c.Book(ctx, "k1", "US", 2)
	if err != nil || b.Carrier != "ground" || len(b.TrackingNumber) != 15 {
		t.Fatalf("book: %+v %v", b, err)
	}
	again, _ := c.Book(ctx, "k1", "US", 2)
	if again != b {
		t.Fatal("booking not idempotent")
	}
	if b, _ := c.Book(ctx, "k2", "DE", 50); b.Carrier != "freight" {
		t.Fatalf("bulk carrier = %s", b.Carrier)
	}
	var u *UnserviceableError
	if _, err := c.Book(ctx, "k3", "AQ", 1); !errors.As(err, &u) || u.Country != "AQ" {
		t.Fatalf("unserviceable: %v", err)
	}
	c.SetFailureRate(1)
	if _, err := c.Book(ctx, "k4", "US", 1); !errors.Is(err, ErrCarrierUnavailable) {
		t.Fatalf("transient: %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Book(cctx, "k5", "US", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx: %v", err)
	}
}

func TestFakeCarrierCancel(t *testing.T) {
	c := NewFakeCarrier(0, nil)
	ctx := context.Background()
	if _, err := c.Book(ctx, "booked", "US", 1); err != nil {
		t.Fatal(err)
	}
	if had, err := c.Cancel(ctx, "booked"); err != nil || !had {
		t.Fatalf("cancel existing booking: %v %v", had, err)
	}
	if had, err := c.Cancel(ctx, "booked"); err != nil || !had {
		t.Fatalf("cancel is not idempotent: %v %v", had, err)
	}
	if _, err := c.Book(ctx, "booked", "US", 1); !errors.Is(err, ErrBookingCancelled) {
		t.Fatalf("booking a cancelled key: %v", err)
	}
	// Cancelling first blocks a booking that arrives later.
	if had, err := c.Cancel(ctx, "late"); err != nil || had {
		t.Fatalf("cancel unknown key: %v %v", had, err)
	}
	if _, err := c.Book(ctx, "late", "US", 1); !errors.Is(err, ErrBookingCancelled) {
		t.Fatalf("late booking after cancel: %v", err)
	}
	flaky := NewFakeCarrier(1, nil)
	if _, err := flaky.Cancel(ctx, "x"); !errors.Is(err, ErrCarrierUnavailable) {
		t.Fatalf("transient cancel failure: %v", err)
	}
}
