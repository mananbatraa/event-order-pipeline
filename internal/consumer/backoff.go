package consumer

import (
	"math/rand/v2"
	"time"
)

// Backoff computes the redelivery delay for a failed attempt: exponential
// growth from Base, capped at Max, with "equal jitter" (half fixed, half
// random) so retries from many messages do not synchronise.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
	// Rand returns a float in [0,1); nil uses math/rand/v2.
	Rand func() float64
}

// Delay returns the delay after the given 1-based attempt.
func (b Backoff) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base, maxD := b.Base, b.Max
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if maxD <= 0 {
		maxD = 30 * time.Second
	}
	if maxD < base {
		maxD = base
	}
	d := base
	for i := 1; i < attempt && d < maxD; i++ {
		d *= 2
	}
	if d > maxD {
		d = maxD
	}
	r := b.Rand
	if r == nil {
		r = rand.Float64 //nolint:gosec // jitter does not need crypto randomness
	}
	half := d / 2
	return half + time.Duration(r()*float64(d-half))
}
