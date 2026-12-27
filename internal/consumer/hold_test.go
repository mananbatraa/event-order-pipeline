package consumer_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func count(out []consumer.Outcome, want consumer.Outcome) int {
	n := 0
	for _, o := range out {
		if o == want {
			n++
		}
	}
	return n
}

// Messages that wait behind slow ones for longer than AckWait keep their ack
// deadline, so each is delivered once and none loses an attempt to waiting.
func TestQueuedMessagesAreNotRedelivered(t *testing.T) {
	const n = 12
	h := newHarnessRunner(t, &consumer.Runner{MaxAttempts: 2, AckWait: 300 * time.Millisecond,
		Handler: func(context.Context, messaging.Envelope) error { time.Sleep(100 * time.Millisecond); return nil }})
	for i := range n {
		h.publishFor(uuid.New(), i)
	}
	testutil.Eventually(t, 10*time.Second, "all handled", func() bool { return len(h.outcomes()) >= n })
	time.Sleep(500 * time.Millisecond) // a redelivery would show up now
	if out := h.outcomes(); len(out) != n || count(out, consumer.Acked) != n {
		t.Fatalf("%d messages took %d deliveries: %v", n, len(out), out)
	}
}

// During an outage longer than AckWait and than every retry together, no
// message is dead-lettered and the dependency sees a trickle of probes.
func TestOutageHoldsMessages(t *testing.T) {
	for _, workers := range []int{1, 4} {
		// MaxAttempts exceeds the failures that can be counted before the
		// breaker opens, so any dead letter means a held delivery counted.
		const n, minCalls, maxAttempts = 30, 4, 4
		var down atomic.Bool
		var calls atomic.Int32
		down.Store(true)
		b := breaker.New(breaker.Config{MinCalls: minCalls, OpenMin: 40 * time.Millisecond, OpenMax: 100 * time.Millisecond})
		var mu sync.Mutex
		handled := map[uuid.UUID]int{}
		h := newHarnessRunner(t, &consumer.Runner{MaxAttempts: maxAttempts, Workers: workers, Breaker: b, AckWait: 400 * time.Millisecond,
			Handler: func(ctx context.Context, env messaging.Envelope) error {
				err := b.Do(ctx, func(context.Context) error {
					calls.Add(1)
					if down.Load() {
						return errors.New("connection refused")
					}
					return nil
				})
				if err == nil {
					mu.Lock()
					handled[env.OrderID]++
					mu.Unlock()
				}
				return err
			}})
		for i := range n {
			h.publishFor(uuid.New(), i)
		}
		time.Sleep(1500 * time.Millisecond)
		if c := calls.Load(); c > 40 {
			t.Errorf("workers=%d: %d calls reached the dependency while it was down", workers, c)
		}
		if b.State() == breaker.Closed {
			t.Errorf("workers=%d: breaker closed during the outage", workers)
		}
		down.Store(false)
		testutil.Eventually(t, 10*time.Second, "backlog handled after the outage", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(handled) == n
		})
		testutil.Eventually(t, 2*time.Second, "all acked", func() bool { return count(h.outcomes(), consumer.Acked) >= n })
		out := h.outcomes()
		if dl := count(out, consumer.DeadLettered); dl != 0 {
			t.Errorf("workers=%d: %d messages dead-lettered", workers, dl)
		}
		if acked, held := count(out, consumer.Acked), count(out, consumer.Held); acked != n || held < 3 {
			t.Errorf("workers=%d: acked=%d held=%d", workers, acked, held)
		}
	}
}

// One message that always fails must neither keep the breaker open once the
// dependency is back, nor escape the DLQ.
func TestPoisonMessageCannotKeepTheBreakerOpen(t *testing.T) {
	poison := uuid.New()
	var down atomic.Bool
	down.Store(true)
	b := breaker.New(breaker.Config{Window: 20, MinCalls: 4, OpenMin: 20 * time.Millisecond, OpenMax: 50 * time.Millisecond})
	h := newHarnessRunner(t, &consumer.Runner{MaxAttempts: 6, Workers: 1, Breaker: b,
		Handler: func(ctx context.Context, env messaging.Envelope) error {
			return b.Do(ctx, func(context.Context) error {
				if down.Load() || env.OrderID == poison {
					return errors.New("unavailable")
				}
				return nil
			})
		}})
	h.publishFor(poison, 0)
	for i := range 20 {
		h.publishFor(uuid.New(), i)
	}
	testutil.Eventually(t, 5*time.Second, "breaker open", func() bool { return b.State() == breaker.Open })
	down.Store(false)
	testutil.Eventually(t, 10*time.Second, "healthy messages acked", func() bool { return count(h.outcomes(), consumer.Acked) == 20 })
	// Traffic keeps coming, so the poison message fails on its own account.
	stop := time.Now().Add(10 * time.Second)
	for i := 0; count(h.outcomes(), consumer.DeadLettered) == 0; i++ {
		if time.Now().After(stop) {
			t.Fatalf("poison message never dead-lettered; breaker %s", b.State())
		}
		h.publishFor(uuid.New(), i)
		time.Sleep(10 * time.Millisecond)
	}
	env, err := messaging.Decode(h.dlqMessage().Data())
	if err != nil || env.OrderID != poison {
		t.Fatalf("dead letter is for %s (%v), want the poison message", env.OrderID, err)
	}
}
