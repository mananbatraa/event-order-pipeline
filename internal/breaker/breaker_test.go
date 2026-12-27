package breaker_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
)

var (
	errDown     = errors.New("down")
	errDeclined = errors.New("declined")
)

func fail(context.Context) error { return errDown }
func ok(context.Context) error   { return nil }

// work acquires, makes one call and releases, like the consumer does.
func work(t *testing.T, b *breaker.Breaker, call func(context.Context) error) (blamed bool) {
	t.Helper()
	p, err := b.Acquire(t.Context())
	if err != nil {
		t.Error(err)
		return false
	}
	defer p.Release()
	_ = b.Do(breaker.NewContext(t.Context(), p), call)
	return p.Blamed()
}

func trip(t *testing.T, b *breaker.Breaker, calls int) {
	t.Helper()
	for range calls {
		work(t, b, fail)
	}
	if b.State() != breaker.Open {
		t.Fatalf("state after %d failures = %s", calls, b.State())
	}
}

func TestOpensAtFailureRatioOverWindow(t *testing.T) {
	b := breaker.New(breaker.Config{Window: 10, MinCalls: 4, FailureRatio: 0.5, OpenMin: time.Hour})
	for i := range 3 {
		if work(t, b, fail) {
			t.Fatalf("failure %d blamed on the dependency before the breaker opened", i+1)
		}
	}
	if b.State() != breaker.Closed {
		t.Fatal("opened below MinCalls")
	}
	if !work(t, b, fail) || b.State() != breaker.Open {
		t.Fatalf("4th failure: state %s, want open and the failure blamed on the dependency", b.State())
	}

	// Old results leave the window: 4 failures in 10 calls never open it, and
	// a healthy stretch forgets them.
	b = breaker.New(breaker.Config{Window: 10, MinCalls: 10, FailureRatio: 0.5, OpenMin: time.Hour})
	for range 5 {
		for _, call := range []func(context.Context) error{ok, ok, ok, fail, fail} {
			work(t, b, call)
		}
	}
	for range 10 {
		work(t, b, ok)
	}
	for range 4 {
		work(t, b, fail)
	}
	if b.State() != breaker.Closed {
		t.Fatal("opened at 40% failures")
	}
	work(t, b, fail)
	if b.State() != breaker.Open {
		t.Fatal("still closed at 50% failures")
	}
}

func TestOnlyOutagesCount(t *testing.T) {
	b := breaker.New(breaker.Config{Window: 4, MinCalls: 2, OpenMin: time.Hour,
		IsFailure: func(err error) bool { return !errors.Is(err, errDeclined) }})
	for range 10 {
		work(t, b, func(context.Context) error { return errDeclined })
		work(t, b, func(context.Context) error { return context.Canceled })
	}
	if b.State() != breaker.Closed {
		t.Fatal("business answers or cancelled calls opened the breaker")
	}
	for range 2 {
		work(t, b, func(context.Context) error { return context.DeadlineExceeded })
	}
	if b.State() != breaker.Open {
		t.Fatal("timeouts did not open the breaker")
	}
}

func TestProbesBackOffThenClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var changes []string
		b := breaker.New(breaker.Config{MinCalls: 2, OpenMin: time.Second, OpenMax: 3 * time.Second, CloseAfter: 2,
			OnChange: func(from, to breaker.State) { changes = append(changes, from.String()+">"+to.String()) }})
		trip(t, b, 2)
		// Each failed probe doubles the wait, up to OpenMax.
		for _, want := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
			start := time.Now()
			if !work(t, b, fail) {
				t.Fatal("failed probe not blamed on the dependency")
			}
			if got := time.Since(start); got != want {
				t.Fatalf("waited %s for the probe, want %s", got, want)
			}
		}
		changes = nil
		start := time.Now()
		work(t, b, ok)
		if b.State() != breaker.HalfOpen {
			t.Fatalf("state after one good probe = %s", b.State())
		}
		work(t, b, ok)
		if b.State() != breaker.Closed || time.Since(start) != 3*time.Second {
			t.Fatalf("state %s after %s", b.State(), time.Since(start))
		}
		if want := []string{"open>half_open", "half_open>closed"}; !slices.Equal(changes, want) {
			t.Fatalf("transitions = %v", changes)
		}
		// A new outage starts from the short interval again.
		trip(t, b, 2)
		start = time.Now()
		work(t, b, ok)
		if got := time.Since(start); got != time.Second {
			t.Fatalf("second outage waited %s", got)
		}
	})
}

// While half-open, waiters probe one at a time in arrival order; the rest go
// through together once it closes.
func TestOneProbeAtATimeInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker.New(breaker.Config{MinCalls: 1, OpenMin: time.Second, CloseAfter: 2})
		trip(t, b, 1)
		var mu sync.Mutex
		var order []int
		var running, peak atomic.Int32
		start := time.Now()
		done := make([]time.Duration, 5)
		var wg sync.WaitGroup
		for i := range done {
			wg.Go(func() {
				work(t, b, func(context.Context) error {
					peak.Store(max(peak.Load(), running.Add(1)))
					mu.Lock()
					order = append(order, i)
					mu.Unlock()
					time.Sleep(100 * time.Millisecond)
					running.Add(-1)
					return nil
				})
				done[i] = time.Since(start)
			})
			synctest.Wait() // arrive in order
		}
		time.Sleep(1150 * time.Millisecond)
		if peak.Load() != 1 {
			t.Fatalf("%d probes at once", peak.Load())
		}
		wg.Wait()
		if order[0] != 0 || order[1] != 1 {
			t.Fatalf("probe order = %v", order)
		}
		want := []time.Duration{1100, 1200, 1300, 1300, 1300}
		for i, w := range want {
			if done[i] != w*time.Millisecond {
				t.Fatalf("finish times = %v", done)
			}
		}
	})
}

// A probe that ends without calling the dependency (a duplicate message)
// proves nothing, but must give its slot back.
func TestProbeWithoutCallPassesTheSlotOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker.New(breaker.Config{MinCalls: 1, OpenMin: time.Second, CloseAfter: 1})
		trip(t, b, 1)
		p, err := b.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		p.Release()
		p.Release() // harmless
		if b.State() != breaker.HalfOpen {
			t.Fatalf("state = %s", b.State())
		}
		work(t, b, ok)
		if b.State() != breaker.Closed {
			t.Fatalf("state = %s", b.State())
		}
	})
}

func TestAcquireGivesUpWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker.New(breaker.Config{MinCalls: 1, OpenMin: time.Minute, CloseAfter: 1})
		trip(t, b, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := b.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
		// The abandoned waiter must not swallow the probe slot.
		work(t, b, ok)
		if b.State() != breaker.Closed {
			t.Fatalf("state = %s", b.State())
		}
	})
}

// A call that started before the outage and fails after it ended must not
// count against the recovered dependency.
func TestStaleResultsAreIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker.New(breaker.Config{MinCalls: 1, OpenMin: time.Second, CloseAfter: 1})
		slow := make(chan bool)
		go func() {
			slow <- work(t, b, func(context.Context) error { time.Sleep(10 * time.Second); return errDown })
		}()
		synctest.Wait()
		trip(t, b, 1)
		work(t, b, ok)
		if blamed := <-slow; blamed || b.State() != breaker.Closed {
			t.Fatalf("stale failure: blamed=%v state=%s", blamed, b.State())
		}
	})
}

func TestNilBreakerIsAlwaysClosed(t *testing.T) {
	var b *breaker.Breaker
	for range 50 {
		if work(t, b, fail) {
			t.Fatal("nil breaker blamed the dependency")
		}
	}
	if b.State() != breaker.Closed {
		t.Fatal("nil breaker not closed")
	}
}
