package consumer_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

type harness struct {
	t   *testing.T
	ns  *testutil.NATS
	pub messaging.Publisher
	mu  sync.Mutex
	out []consumer.Outcome
}

func newHarness(t *testing.T, maxAttempts int, h consumer.Handler) *harness {
	t.Helper()
	ns := testutil.StartNATS(t)
	hs := &harness{t: t, ns: ns, pub: messaging.Publisher{JS: ns.JS}}
	r := &consumer.Runner{
		JS: ns.JS, Name: "test", FilterSubjects: []string{"cmd.test.>"}, Handler: h, MaxAttempts: maxAttempts,
		Backoff: consumer.Backoff{Base: 10 * time.Millisecond, Max: 40 * time.Millisecond}, HandlerTimeout: time.Second,
		OnOutcome: func(_ string, o consumer.Outcome, _ time.Duration) {
			hs.mu.Lock()
			hs.out = append(hs.out, o)
			hs.mu.Unlock()
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("runner: %v", err)
		}
	})
	return hs
}

func (h *harness) publish(subject string, data []byte) {
	h.t.Helper()
	if err := h.pub.Publish(context.Background(), subject, uuid.NewString(), data, nil); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) publishEnv() messaging.Envelope {
	h.t.Helper()
	env, err := messaging.New("cmd.test.do", uuid.New(), map[string]int{"n": 1})
	if err != nil {
		h.t.Fatal(err)
	}
	b, _ := env.Marshal()
	if err := h.pub.Publish(context.Background(), env.Type, env.ID.String(), b, map[string]string{"X-Trace": "abc"}); err != nil {
		h.t.Fatal(err)
	}
	return env
}

func (h *harness) outcomes() []consumer.Outcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]consumer.Outcome(nil), h.out...)
}

// dlqMessage fetches the next message from the DLQ stream.
func (h *harness) dlqMessage() jetstream.Msg {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cons, err := h.ns.JS.CreateOrUpdateConsumer(ctx, messaging.DLQStream, jetstream.ConsumerConfig{Durable: "peek", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		h.t.Fatal(err)
	}
	batch, err := cons.Fetch(1, jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		h.t.Fatal(err)
	}
	for m := range batch.Messages() {
		_ = m.Ack()
		return m
	}
	h.t.Fatal("no DLQ message")
	return nil
}

func TestAckOnSuccess(t *testing.T) {
	got := make(chan messaging.Envelope, 1)
	h := newHarness(t, 3, func(_ context.Context, env messaging.Envelope) error { got <- env; return nil })
	sent := h.publishEnv()
	select {
	case env := <-got:
		if env.ID != sent.ID {
			t.Fatalf("got %s want %s", env.ID, sent.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	testutil.Eventually(t, 2*time.Second, "acked", func() bool { o := h.outcomes(); return len(o) == 1 && o[0] == consumer.Acked })
}

func TestRetriesTransientErrorsThenSucceeds(t *testing.T) {
	var calls atomic.Int32
	h := newHarness(t, 5, func(context.Context, messaging.Envelope) error {
		if calls.Add(1) < 3 {
			return errors.New("flaky")
		}
		return nil
	})
	h.publishEnv()
	testutil.Eventually(t, 5*time.Second, "third attempt acks", func() bool {
		o := h.outcomes()
		return len(o) == 3 && o[0] == consumer.Retried && o[1] == consumer.Retried && o[2] == consumer.Acked
	})
}

func TestDeadLettersAfterMaxAttempts(t *testing.T) {
	var calls atomic.Int32
	h := newHarness(t, 3, func(context.Context, messaging.Envelope) error {
		calls.Add(1)
		return errors.New("database on fire")
	})
	sent := h.publishEnv()
	m := h.dlqMessage()
	if calls.Load() != 3 {
		t.Fatalf("handler called %d times, want 3", calls.Load())
	}
	hdr := m.Headers()
	if m.Subject() != "dlq.test" || hdr.Get(messaging.HeaderDLQSubject) != "cmd.test.do" || hdr.Get(messaging.HeaderDLQAttempts) != "3" ||
		hdr.Get(messaging.HeaderDLQError) != "database on fire" || hdr.Get(messaging.HeaderDLQConsumer) != "test" || hdr.Get("X-Trace") != "abc" {
		t.Fatalf("dlq message: subject=%s headers=%v", m.Subject(), hdr)
	}
	env, err := messaging.Decode(m.Data())
	if err != nil || env.ID != sent.ID {
		t.Fatalf("dlq body not the original: %v", err)
	}
	testutil.Eventually(t, 2*time.Second, "outcomes", func() bool {
		o := h.outcomes()
		return len(o) == 3 && o[2] == consumer.DeadLettered
	})
}

func TestPermanentErrorSkipsRetries(t *testing.T) {
	var calls atomic.Int32
	h := newHarness(t, 10, func(context.Context, messaging.Envelope) error {
		calls.Add(1)
		return consumer.Permanent(errors.New("unknown order"))
	})
	h.publishEnv()
	m := h.dlqMessage()
	if calls.Load() != 1 || m.Headers().Get(messaging.HeaderDLQAttempts) != "1" {
		t.Fatalf("calls=%d attempts=%s", calls.Load(), m.Headers().Get(messaging.HeaderDLQAttempts))
	}
}

func TestPoisonMessagesAreDeadLettered(t *testing.T) {
	var calls atomic.Int32
	h := newHarness(t, 10, func(_ context.Context, env messaging.Envelope) error {
		calls.Add(1)
		if env.Type == "cmd.test.panic" {
			panic("nil map")
		}
		return nil
	})
	h.publish("cmd.test.garbage", []byte("not json"))
	m := h.dlqMessage()
	if string(m.Data()) != "not json" || calls.Load() != 0 {
		t.Fatalf("garbage: data=%q calls=%d", m.Data(), calls.Load())
	}

	env, _ := messaging.New("cmd.test.panic", uuid.New(), struct{}{})
	b, _ := env.Marshal()
	h.publish("cmd.test.panic", b)
	testutil.Eventually(t, 5*time.Second, "panic dead-lettered", func() bool {
		n := 0
		for _, o := range h.outcomes() {
			if o == consumer.DeadLettered {
				n++
			}
		}
		return n == 2
	})
	if calls.Load() != 1 {
		t.Fatalf("panicking handler retried: %d calls", calls.Load())
	}
}
