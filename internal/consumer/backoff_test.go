package consumer

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestBackoffGrowsAndCaps(t *testing.T) {
	lo := Backoff{Base: 100 * time.Millisecond, Max: time.Second, Rand: func() float64 { return 0 }}
	hi := Backoff{Base: 100 * time.Millisecond, Max: time.Second, Rand: func() float64 { return 0.999999 }}
	cases := []struct {
		attempt int
		full    time.Duration
	}{{0, 100 * time.Millisecond}, {1, 100 * time.Millisecond}, {2, 200 * time.Millisecond}, {3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond}, {5, time.Second}, {50, time.Second}}
	for _, c := range cases {
		if got := lo.Delay(c.attempt); got != c.full/2 {
			t.Errorf("attempt %d min = %v, want %v", c.attempt, got, c.full/2)
		}
		if got := hi.Delay(c.attempt); got > c.full || got < c.full-time.Millisecond {
			t.Errorf("attempt %d max = %v, want ~%v", c.attempt, got, c.full)
		}
	}
}

func TestBackoffDefaultsAndJitterRange(t *testing.T) {
	b := Backoff{}
	for i := 1; i < 200; i++ {
		d := b.Delay(3)
		if d < time.Second || d > 2*time.Second {
			t.Fatalf("default delay %v outside [1s, 2s]", d)
		}
	}
	if d := (Backoff{Base: time.Second, Max: time.Millisecond, Rand: func() float64 { return 0 }}).Delay(9); d != 500*time.Millisecond {
		t.Fatalf("max below base should clamp to base: %v", d)
	}
}

func TestPermanent(t *testing.T) {
	base := errors.New("boom")
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) != nil")
	}
	p := Permanent(base)
	if !IsPermanent(p) || !errors.Is(p, base) {
		t.Fatal("Permanent does not wrap")
	}
	if !IsPermanent(fmt.Errorf("ctx: %w", p)) {
		t.Fatal("wrapped permanent not detected")
	}
	if IsPermanent(base) {
		t.Fatal("plain error is permanent")
	}
}
