package outbox_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

type headerPublisher struct {
	mu      sync.Mutex
	headers map[string]map[string]string
}

func (p *headerPublisher) Publish(_ context.Context, _, msgID string, _ []byte, h map[string]string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.headers[msgID] = h
	return nil
}

// The trace context of the transaction that enqueued a message survives the
// asynchronous hop: the relay's publish span is its child, and the message
// carries the publish span's context.
func TestRelayContinuesTheEnqueuingTrace(t *testing.T) {
	spans := testutil.Spans()
	pool := testutil.NewDB(t)
	ctx, parent := tracing.Tracer().Start(context.Background(), "place order")
	env, _ := messaging.New("evt.order.created", uuid.New(), map[string]string{"k": "v"})
	untraced, _ := messaging.New("evt.order.created", uuid.New(), map[string]string{"k": "v"})

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(ctx, tx, "orders", env); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(context.Background(), tx, "orders", untraced); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	parent.End()

	pub := &headerPublisher{headers: map[string]map[string]string{}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub}
	if n, err := r.RelayBatch(context.Background()); err != nil || n != 2 {
		t.Fatalf("relay: n=%d err=%v", n, err)
	}

	traceID := parent.SpanContext().TraceID().String()
	var publish trace.SpanContext
	for _, s := range testutil.SpansInTrace(traceID) {
		if s.Name() == "publish evt.order.created" {
			if s.Parent().SpanID() != parent.SpanContext().SpanID() || s.SpanKind() != trace.SpanKindProducer {
				t.Fatalf("publish span parent/kind = %v/%v", s.Parent().SpanID(), s.SpanKind())
			}
			if testutil.SpanAttr(s, "messaging.message.id") != env.ID.String() {
				t.Fatalf("message id attr = %q", testutil.SpanAttr(s, "messaging.message.id"))
			}
			publish = s.SpanContext()
		}
	}
	if !publish.IsValid() {
		t.Fatalf("no publish span in trace %s (%d spans recorded)", traceID, len(spans.Ended()))
	}
	got := trace.SpanContextFromContext(tracing.Extract(context.Background(), pub.headers[env.ID.String()]))
	if got.SpanID() != publish.SpanID() {
		t.Fatalf("message carries span %s, want publish span %s", got.SpanID(), publish.SpanID())
	}
	// A message enqueued without a trace starts its own at publish time.
	if tid := tracing.TraceID(pub.headers[untraced.ID.String()]); tid == "" || tid == traceID {
		t.Fatalf("untraced message trace = %q", tid)
	}
}
