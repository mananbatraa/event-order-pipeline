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
