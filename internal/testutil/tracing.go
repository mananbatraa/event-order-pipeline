package testutil

import (
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

var (
	spansOnce sync.Once
	spans     *tracetest.SpanRecorder
)

// Spans installs (once per test binary) a global tracer provider that samples
// everything into an in-memory recorder, and returns the recorder. Tests run
// in parallel share it, so filter what it holds by trace id.
func Spans() *tracetest.SpanRecorder {
	spansOnce.Do(func() {
		spans = tracetest.NewSpanRecorder()
		otel.SetTextMapPropagator(tracing.Propagator)
		otel.SetTracerProvider(tracing.NewProvider(tracing.Config{ServiceName: "test"}, sdktrace.WithSpanProcessor(spans)))
	})
	return spans
}

// SpansInTrace returns the ended spans of one trace.
func SpansInTrace(traceID string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range Spans().Ended() {
		if s.SpanContext().TraceID().String() == traceID {
			out = append(out, s)
		}
	}
	return out
}

// SpanAttr returns a span's string attribute, or "".
func SpanAttr(s sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range s.Attributes() {
		if kv.Key == attribute.Key(key) {
			return kv.Value.String()
		}
	}
	return ""
}
