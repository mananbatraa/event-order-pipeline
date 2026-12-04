package e2e

import (
	"context"
	"slices"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// waitSpans waits until the order's trace holds every wanted span name and
// returns the names seen.
func (p *pipeline) waitSpans(traceID string, want ...string) []string {
	p.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var names []string
		for _, s := range testutil.SpansInTrace(traceID) {
			names = append(names, s.Name())
		}
		missing := slices.DeleteFunc(slices.Clone(want), func(w string) bool { return slices.Contains(names, w) })
		if len(missing) == 0 {
			return names
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("trace %s is missing spans %v; has %v", traceID, missing, names)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A whole saga is one trace: the API request, every outbox publish and every
// consumer's processing across all four services share the order's trace id,
// and each span has a parent inside the trace (no orphans).
func TestOrderSagaIsOneTrace(t *testing.T) {
	p := start(t, options{})
	o := p.place(orderReq(payment.TokenOK, "US"))
	if len(o.TraceID) != 32 {
		t.Fatalf("order trace id = %q", o.TraceID)
	}
	p.waitStatus(o.ID, saga.Completed)

	p.waitSpans(o.TraceID,
		"POST /v1/orders",
		"publish "+messaging.EvtOrderCreated,
		"publish "+messaging.CmdReserveInventory, "process "+messaging.CmdReserveInventory,
		"publish "+messaging.EvtInventoryReserved, "process "+messaging.EvtInventoryReserved,
		"publish "+messaging.CmdChargePayment, "process "+messaging.CmdChargePayment,
		"process "+messaging.EvtPaymentSucceeded,
		"process "+messaging.CmdScheduleShipment,
		"process "+messaging.EvtShipmentScheduled,
	)

	spans := testutil.SpansInTrace(o.TraceID)
	ids := map[trace.SpanID]bool{}
	var root int
	for _, s := range spans {
		ids[s.SpanContext().SpanID()] = true
	}
	for _, s := range spans {
		if !s.Parent().IsValid() {
			root++
			if s.Name() != "POST /v1/orders" || s.SpanKind() != trace.SpanKindServer {
				t.Errorf("root span %q kind %v", s.Name(), s.SpanKind())
			}
			continue
		}
		if !ids[s.Parent().SpanID()] {
			t.Errorf("span %q has a parent outside the trace", s.Name())
		}
		if s.SpanKind() == trace.SpanKindConsumer && testutil.SpanAttr(s, "order.id") != o.ID.String() {
			t.Errorf("span %q order.id = %q", s.Name(), testutil.SpanAttr(s, "order.id"))
		}
	}
	if root != 1 {
		t.Fatalf("trace has %d root spans, want 1", root)
	}
}

// A saga timeout fires from the background scanner, yet joins the order's
// trace, and the compensation it sends is traced under it.
func TestTimeoutJoinsOrderTrace(t *testing.T) {
	p := start(t, options{maxAttempts: 2, deadlines: fast})
	p.faults.fail(messaging.CmdReserveInventory)
	o := p.place(orderReq(payment.TokenOK, "US"))
	p.waitStatus(o.ID, saga.Cancelled)

	p.waitSpans(o.TraceID, "saga timeout PENDING", "publish "+messaging.CmdReleaseInventory, "process "+messaging.CmdReleaseInventory)
	var timeoutSpan trace.SpanID
	for _, s := range testutil.SpansInTrace(o.TraceID) {
		if s.Name() == "saga timeout PENDING" {
			timeoutSpan = s.SpanContext().SpanID()
			if testutil.SpanAttr(s, "saga.to") != string(saga.Compensating) && testutil.SpanAttr(s, "saga.to") != string(saga.Cancelled) {
				t.Errorf("saga.to = %q", testutil.SpanAttr(s, "saga.to"))
			}
		}
	}
	for _, s := range testutil.SpansInTrace(o.TraceID) {
		if s.Name() == "publish "+messaging.CmdReleaseInventory && s.Parent().SpanID() != timeoutSpan {
			t.Errorf("release publish parent %s, want timeout span %s", s.Parent().SpanID(), timeoutSpan)
		}
	}
	// The dead-lettered reserve keeps its trace context in the DLQ record.
	d := p.deadLetter(messaging.CmdReserveInventory)
	if got := d.Headers["Traceparent"] + d.Headers["traceparent"]; got == "" {
		t.Fatalf("dead letter lost trace context: %v", d.Headers)
	}
}

// A DLQ replay joins the order's trace: the "dlq replay" span is a child of
// the span that published the failed message, links to the operator request
// that asked for the replay, and the replayed processing (and the rest of the
// saga it unblocks) is traced under it.
func TestDLQReplayJoinsOrderTrace(t *testing.T) {
	p := start(t, options{maxAttempts: 2})
	p.gateway.SetFailureRate(1)
	o := p.place(orderReq(payment.TokenOK, "US"))
	d := p.deadLetter(messaging.CmdChargePayment)
	p.gateway.SetFailureRate(0)

	opCtx, op := tracing.Tracer().Start(context.Background(), "operator replay request")
	if _, err := p.dlq.Replay(opCtx, d.ID); err != nil {
		t.Fatal(err)
	}
	op.End()
	p.waitStatus(o.ID, saga.Completed)
	p.waitSpans(o.TraceID, "dlq replay", "process "+messaging.CmdScheduleShipment)

	spans := testutil.SpansInTrace(o.TraceID)
	byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	var replay sdktrace.ReadOnlySpan
	for _, s := range spans {
		byID[s.SpanContext().SpanID()] = s
		if s.Name() == "dlq replay" {
			replay = s
		}
	}
	if parent, ok := byID[replay.Parent().SpanID()]; !ok || parent.Name() != "publish "+messaging.CmdChargePayment {
		t.Errorf("dlq replay parent = %v, want the original charge publish span", replay.Parent().SpanID())
	}
	if l := replay.Links(); len(l) != 1 || l[0].SpanContext.SpanID() != op.SpanContext().SpanID() {
		t.Errorf("dlq replay links = %+v, want the operator span", l)
	}
	if testutil.SpanAttr(replay, "order.id") != o.ID.String() || testutil.SpanAttr(replay, "dlq.consumer") != "payment" ||
		testutil.SpanAttr(replay, "dlq.replay_count") != "1" {
		t.Errorf("dlq replay attributes = %v", replay.Attributes())
	}
	var succeeded bool
	for _, s := range spans {
		if s.Name() == "process "+messaging.CmdChargePayment && s.Parent().SpanID() == replay.SpanContext().SpanID() {
			succeeded = testutil.SpanAttr(s, "consumer.outcome") == string(consumer.Acked)
		}
	}
	if !succeeded {
		t.Error("no successful charge processing span under the dlq replay span")
	}
	// The operator's own trace holds only its span: the replay was not
	// mis-parented into it.
	if got := testutil.SpansInTrace(op.SpanContext().TraceID().String()); len(got) != 1 {
		t.Errorf("operator trace has %d spans, want 1", len(got))
	}
}
