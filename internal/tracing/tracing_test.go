package tracing_test

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

func newTracer(t *testing.T, ratio float64) (trace.Tracer, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := tracing.NewProvider(tracing.Config{ServiceName: "svc", SampleRatio: ratio}, sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp.Tracer("test"), rec
}

func TestInjectExtractRoundTrip(t *testing.T) {
	tr, _ := newTracer(t, 1)
	ctx, span := tr.Start(context.Background(), "parent")
	defer span.End()

	h := tracing.Inject(ctx)
	if h["traceparent"] == "" {
		t.Fatalf("no traceparent in %v", h)
	}
	got := trace.SpanContextFromContext(tracing.Extract(context.Background(), h))
	want := span.SpanContext()
	if got.TraceID() != want.TraceID() || got.SpanID() != want.SpanID() || !got.IsRemote() {
		t.Fatalf("extracted %v, want remote %v", got, want)
	}
	if tracing.TraceID(h) != want.TraceID().String() {
		t.Fatalf("TraceID = %q", tracing.TraceID(h))
	}

	nh := nats.Header{}
	for k, v := range h {
		nh.Set(k, v)
	}
	if got := trace.SpanContextFromContext(tracing.ExtractNATS(context.Background(), nh)); got.TraceID() != want.TraceID() {
		t.Fatalf("NATS extract got trace %s", got.TraceID())
	}
}

func TestNoTraceContext(t *testing.T) {
	ctx := context.Background()
	if h := tracing.Inject(ctx); h != nil {
		t.Fatalf("Inject without span = %v", h)
	}
	if tracing.TraceID(nil) != "" || tracing.TraceID(map[string]string{"traceparent": "garbage"}) != "" {
		t.Fatal("TraceID of missing/invalid context should be empty")
	}
	if tracing.Extract(ctx, nil) != ctx || tracing.ExtractNATS(ctx, nil) != ctx {
		t.Fatal("extract from empty headers should return ctx unchanged")
	}
}

func TestMergeReplacesStaleContextWithoutMutatingBase(t *testing.T) {
	tr, _ := newTracer(t, 1)
	ctx, span := tr.Start(context.Background(), "a")
	defer span.End()
	base := map[string]string{"traceparent": "00-11111111111111111111111111111111-2222222222222222-01", "x-other": "keep"}
	out := tracing.Merge(ctx, base)
	if out["x-other"] != "keep" || tracing.TraceID(out) != span.SpanContext().TraceID().String() {
		t.Fatalf("merge = %v", out)
	}
	if base["traceparent"] != "00-11111111111111111111111111111111-2222222222222222-01" {
		t.Fatal("base was modified")
	}
	if got := tracing.Merge(context.Background(), base); got["traceparent"] != base["traceparent"] {
		t.Fatal("merge without span should return base")
	}
}

func TestChildrenFollowParentSamplingDecision(t *testing.T) {
	tr, rec := newTracer(t, 1e-9) // effectively never samples new roots
	sampledParent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, Remote: true,
	})
	_, child := tr.Start(trace.ContextWithRemoteSpanContext(context.Background(), sampledParent), "child")
	child.End()
	_, root := tr.Start(context.Background(), "root")
	root.End()
	ended := rec.Ended()
	if len(ended) != 1 || ended[0].Name() != "child" {
		t.Fatalf("want only the child of a sampled parent recorded, got %d spans", len(ended))
	}
	if ended[0].Parent().SpanID() != sampledParent.SpanID() {
		t.Fatal("child not parented to the remote span")
	}
}

func TestEndRecordsError(t *testing.T) {
	tr, rec := newTracer(t, 1)
	_, s := tr.Start(context.Background(), "fails")
	tracing.End(s, errors.New("boom"))
	_, ok := tr.Start(context.Background(), "ok")
	tracing.End(ok, nil)
	ended := rec.Ended()
	if ended[0].Status().Code != codes.Error || ended[0].Status().Description != "boom" || len(ended[0].Events()) == 0 {
		t.Fatalf("error span status = %v", ended[0].Status())
	}
	if ended[1].Status().Code != codes.Unset {
		t.Fatalf("ok span status = %v", ended[1].Status())
	}
}

func TestSetupWithoutEndpointOnlyPropagates(t *testing.T) {
	shutdown, err := tracing.Setup(context.Background(), tracing.Config{ServiceName: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestSetupWithEndpoint(t *testing.T) {
	for _, ep := range []string{"localhost:4318", "http://localhost:4318/", "http://localhost:4318/v1/traces"} {
		shutdown, err := tracing.Setup(context.Background(), tracing.Config{ServiceName: "svc", Endpoint: ep})
		if err != nil {
			t.Fatalf("%s: %v", ep, err)
		}
		if got := tracing.EndpointURL(ep); got != "http://localhost:4318/v1/traces" {
			t.Fatalf("EndpointURL(%q) = %q", ep, got)
		}
		_ = shutdown(context.Background())
	}
}

// Headers that went through NATS come back as "Traceparent"; after
// CanonicalHeaders the propagator finds them, and other keys are untouched.
func TestCanonicalHeaders(t *testing.T) {
	tr, _ := newTracer(t, 1)
	ctx, span := tr.Start(context.Background(), "x")
	defer span.End()
	tc := tracing.Inject(ctx)
	h := map[string]string{"Traceparent": tc["traceparent"], "X-Dlq-Error": "boom"}
	if tracing.TraceID(h) != "" {
		t.Fatal("expected the capitalised key to be missed before canonicalising")
	}
	c := tracing.CanonicalHeaders(h)
	if got := tracing.TraceID(c); got != span.SpanContext().TraceID().String() {
		t.Fatalf("trace id = %q", got)
	}
	if c["X-Dlq-Error"] != "boom" || len(c) != 2 {
		t.Fatalf("headers = %v", c)
	}
}
