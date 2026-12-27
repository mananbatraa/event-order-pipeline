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
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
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
	return newHarnessWorkers(t, maxAttempts, 1, h)
}

func newHarnessWorkers(t *testing.T, maxAttempts, workers int, h consumer.Handler) *harness {
	t.Helper()
	return newHarnessRunner(t, &consumer.Runner{Handler: h, MaxAttempts: maxAttempts, Workers: workers})
}

// newHarnessRunner starts r, filling in what every test shares.
func newHarnessRunner(t *testing.T, r *consumer.Runner) *harness {
	t.Helper()
	ns := testutil.StartNATS(t)
	hs := &harness{t: t, ns: ns, pub: messaging.Publisher{JS: ns.JS}}
	r.JS, r.Name, r.FilterSubjects = ns.JS, "test", []string{"cmd.test.>"}
	r.Backoff = consumer.Backoff{Base: 10 * time.Millisecond, Max: 40 * time.Millisecond}
	r.HandlerTimeout = time.Second
	r.OnOutcome = func(_ string, o consumer.Outcome, _ time.Duration) {
		hs.mu.Lock()
		hs.out = append(hs.out, o)
		hs.mu.Unlock()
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

func (h *harness) publishFor(orderID uuid.UUID, n int) {
	h.t.Helper()
	env, err := messaging.New("cmd.test.do", orderID, map[string]int{"n": n})
	if err != nil {
		h.t.Fatal(err)
	}
	b, _ := env.Marshal()
	if err := h.pub.Publish(context.Background(), env.Type, env.ID.String(), b, nil); err != nil {
		h.t.Fatal(err)
	}
}

func TestShard(t *testing.T) {
	id := uuid.New()
	env, _ := messaging.New("cmd.test.do", id, nil)
	b, _ := env.Marshal()
	first := consumer.Shard(b, 8)
	if first < 0 || first >= 8 {
		t.Fatalf("shard %d out of range", first)
	}
	other, _ := messaging.New("evt.test.done", id, map[string]int{"x": 1})
	ob, _ := other.Marshal()
	if consumer.Shard(ob, 8) != first {
		t.Fatal("messages of one order landed on different shards")
	}
	if consumer.Shard([]byte("not json"), 8) != 0 || consumer.Shard(b, 1) != 0 {
		t.Fatal("fallback shard should be 0")
	}
	seen := map[int]bool{}
	for range 200 {
		e, _ := messaging.New("cmd.test.do", uuid.New(), nil)
		eb, _ := e.Marshal()
		seen[consumer.Shard(eb, 8)] = true
	}
	if len(seen) != 8 {
		t.Fatalf("200 orders used only %d of 8 shards", len(seen))
	}
}

// With workers, different orders are handled in parallel while one order's
// messages keep their delivery order.
func TestWorkersParallelAcrossOrdersSerialWithinOrder(t *testing.T) {
	const workers, orders, perOrder = 4, 8, 5
	var mu sync.Mutex
	seq := map[uuid.UUID][]int{}
	var inFlight, peak atomic.Int32
	h := newHarnessWorkers(t, 3, workers, func(_ context.Context, env messaging.Envelope) error {
		n := inFlight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		inFlight.Add(-1)
		var body struct{ N int }
		_ = env.DecodeData(&body)
		mu.Lock()
		seq[env.OrderID] = append(seq[env.OrderID], body.N)
		mu.Unlock()
		return nil
	})
	ids := make([]uuid.UUID, orders)
	for i := range ids {
		ids[i] = uuid.New()
	}
	for n := range perOrder {
		for _, id := range ids {
			h.publishFor(id, n)
		}
	}
	testutil.Eventually(t, 10*time.Second, "all handled", func() bool { return len(h.outcomes()) == orders*perOrder })
	mu.Lock()
	defer mu.Unlock()
	for id, got := range seq {
		for i, n := range got {
			if n != i {
				t.Fatalf("order %s handled out of order: %v", id, got)
			}
		}
	}
	if peak.Load() < 2 {
		t.Fatalf("peak concurrency %d: workers did not run in parallel", peak.Load())
	}
	if peak.Load() > workers {
		t.Fatalf("peak concurrency %d exceeds %d workers", peak.Load(), workers)
	}
}

// The process span is a child of the span whose context the message
// carries, and the handler runs inside it.
func TestProcessSpanContinuesProducerTrace(t *testing.T) {
	testutil.Spans()
	inHandler := make(chan trace.SpanContext, 1)
	h := newHarness(t, 3, func(ctx context.Context, _ messaging.Envelope) error {
		inHandler <- trace.SpanContextFromContext(ctx)
		return nil
	})
	ctx, producer := tracing.Tracer().Start(context.Background(), "producer")
	env, _ := messaging.New("cmd.test.do", uuid.New(), map[string]string{})
	body, _ := env.Marshal()
	if err := h.pub.Publish(ctx, "cmd.test.do", env.ID.String(), body, tracing.Inject(ctx)); err != nil {
		t.Fatal(err)
	}
	producer.End()

	var got trace.SpanContext
	select {
	case got = <-inHandler:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	if got.TraceID() != producer.SpanContext().TraceID() {
		t.Fatalf("handler trace %s, want %s", got.TraceID(), producer.SpanContext().TraceID())
	}
	testutil.Eventually(t, 5*time.Second, "process span recorded", func() bool {
		for _, s := range testutil.SpansInTrace(got.TraceID().String()) {
			if s.Name() == "process cmd.test.do" && s.SpanContext().SpanID() == got.SpanID() {
				return s.Parent().SpanID() == producer.SpanContext().SpanID() && s.SpanKind() == trace.SpanKindConsumer &&
					testutil.SpanAttr(s, "consumer.outcome") == "acked" && testutil.SpanAttr(s, "order.id") == env.OrderID.String()
			}
		}
		return false
	})
}
