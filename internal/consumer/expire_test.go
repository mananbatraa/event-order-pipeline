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

// publishUntil publishes a message that expires at deadline (zero: never).
func (h *harness) publishUntil(deadline time.Time) messaging.Envelope {
	h.t.Helper()
	env, err := messaging.New("cmd.test.do", uuid.New(), map[string]int{"n": 1})
	if err != nil {
		h.t.Fatal(err)
	}
	if !deadline.IsZero() {
		env.Deadline = &deadline
	}
	b, _ := env.Marshal()
	h.publish(env.Type, b)
	return env
}

func (h *harness) deadLetters() uint64 {
	h.t.Helper()
	s, err := h.ns.JS.Stream(context.Background(), messaging.DLQStream)
	if err != nil {
		h.t.Fatal(err)
	}
	info, err := s.Info(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	return info.State.Msgs
}

func TestExpiredMessageIsDropped(t *testing.T) {
	var mu sync.Mutex
	handled := map[uuid.UUID]bool{}
	h := newHarness(t, 3, func(_ context.Context, env messaging.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		handled[env.ID] = true
		return nil
	})
	late := h.publishUntil(time.Now().Add(-time.Millisecond))
	inTime := h.publishUntil(time.Now().Add(time.Minute))
	never := h.publishUntil(time.Time{})
	testutil.Eventually(t, 5*time.Second, "all settled", func() bool { return len(h.outcomes()) == 3 })
	mu.Lock()
	defer mu.Unlock()
	if handled[late.ID] || !handled[inTime.ID] || !handled[never.ID] {
		t.Errorf("handled: late=%v in time=%v no deadline=%v", handled[late.ID], handled[inTime.ID], handled[never.ID])
	}
	if out := h.outcomes(); out[0] != consumer.Expired {
		t.Errorf("outcomes = %v, want the first expired", out)
	}
	if n := h.deadLetters(); n != 0 {
		t.Errorf("%d dead letters", n)
	}
}

// A message whose deadline passes during its last attempt is dropped rather
// than left in the DLQ, where a replay could do nothing with it. A permanent
// error is a bug to look at, so it is dead-lettered regardless.
func TestDeadlinePassesDuringLastAttempt(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want consumer.Outcome
		dead uint64
	}{
		{"transient", errors.New("timeout"), consumer.Expired, 0},
		{"permanent", consumer.Permanent(errors.New("bad payload")), consumer.DeadLettered, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			h := newHarness(t, 1, func(_ context.Context, env messaging.Envelope) error {
				calls.Add(1)
				time.Sleep(time.Until(*env.Deadline) + time.Millisecond)
				return tc.err
			})
			h.publishUntil(time.Now().Add(300 * time.Millisecond))
			testutil.Eventually(t, 5*time.Second, "settled", func() bool { return len(h.outcomes()) > 0 })
			if out := h.outcomes(); len(out) != 1 || out[0] != tc.want || calls.Load() != 1 {
				t.Errorf("outcomes %v after %d calls, want [%s] after 1", out, calls.Load(), tc.want)
			}
			if n := h.deadLetters(); n != tc.dead {
				t.Errorf("%d dead letters, want %d", n, tc.dead)
			}
		})
	}
}

// Messages that expire while the breaker holds them never reach the
// dependency, and do not delay the ones that are still worth doing: they
// hand their probe on at once.
func TestHeldMessagesExpire(t *testing.T) {
	const n = 30
	var down atomic.Bool
	down.Store(true)
	var late atomic.Int32 // calls made for an expired message
	b := breaker.New(breaker.Config{MinCalls: 4, OpenMin: 50 * time.Millisecond, OpenMax: 100 * time.Millisecond})
	h := newHarnessRunner(t, &consumer.Runner{MaxAttempts: 10, Workers: 2, Breaker: b,
		Handler: func(ctx context.Context, env messaging.Envelope) error {
			return b.Do(ctx, func(context.Context) error {
				if down.Load() {
					return errors.New("connection refused")
				}
				if env.Deadline != nil {
					late.Add(1)
				}
				return nil
			})
		}})
	deadline := time.Now().Add(700 * time.Millisecond)
	for range n {
		h.publishUntil(deadline)
	}
	testutil.Eventually(t, 5*time.Second, "breaker open", func() bool { return b.State() == breaker.Open })
	for range 3 {
		h.publishUntil(time.Time{})
	}
	time.Sleep(time.Until(deadline) + 10*time.Millisecond)
	down.Store(false)
	testutil.Eventually(t, 5*time.Second, "backlog settled", func() bool {
		out := h.outcomes()
		return count(out, consumer.Expired) == n && count(out, consumer.Acked) == 3
	})
	if c := late.Load(); c != 0 {
		t.Errorf("%d expired messages reached the dependency", c)
	}
	if s := b.State(); s != breaker.Closed {
		t.Errorf("breaker %s after the backlog, want closed", s)
	}
}
