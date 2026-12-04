// Package tracing wires OpenTelemetry tracing through the pipeline.
//
// One order is one trace: the HTTP request that places it starts the trace,
// and the W3C trace context then rides along with every message the saga
// produces. It is stored in the outbox row's headers inside the business
// transaction (so it survives the asynchronous hop to the relay), copied to
// the NATS message headers by the relay's publish span, extracted by the
// consumer's process span, and injected again into whatever the handler
// enqueues. The order row keeps the context of the request that created it,
// so the timeout scanner can attach saga timeouts to the same trace.
package tracing

import (
	"context"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// InstrumentationName names the tracer used by every package here.
const InstrumentationName = "github.com/mananbatraa/event-order-pipeline"

// Propagator is the W3C trace-context + baggage propagator used for message
// headers. It is fixed (not read from the global) so propagation works the
// same whether or not Setup ran.
var Propagator propagation.TextMapPropagator = propagation.NewCompositeTextMapPropagator(
	propagation.TraceContext{}, propagation.Baggage{})

// Tracer returns the pipeline's tracer from the global provider.
func Tracer() trace.Tracer { return otel.Tracer(InstrumentationName) }

// Config selects where spans go.
type Config struct {
	ServiceName string
	// Endpoint is the OTLP/HTTP endpoint (e.g. http://jaeger:4318). Empty
	// disables export: spans are not recorded, but trace context is still
	// propagated, so a downstream service with tracing on keeps the trace.
	Endpoint string
	// SampleRatio is the fraction of new traces sampled (0..1). Child spans
	// follow their parent's decision, so an order is traced whole or not at
	// all.
	SampleRatio float64
}

// Setup installs the global propagator and, when cfg.Endpoint is set, an SDK
// tracer provider exporting over OTLP/HTTP in batches. The returned function
// flushes and shuts the provider down.
func Setup(ctx context.Context, cfg Config) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(Propagator)
	if cfg.Endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(EndpointURL(cfg.Endpoint)))
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	tp := NewProvider(cfg, sdktrace.WithBatcher(exp))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// NewProvider builds a tracer provider for cfg with extra options (an
// exporter, or a span recorder in tests).
func NewProvider(cfg Config, opts ...sdktrace.TracerProviderOption) *sdktrace.TracerProvider {
	ratio := cfg.SampleRatio
	if ratio <= 0 || ratio > 1 {
		ratio = 1
	}
	res := resource.NewSchemaless(semconv.ServiceName(cfg.ServiceName))
	base := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	}
	return sdktrace.NewTracerProvider(append(base, opts...)...)
}

// EndpointURL accepts "host:port" or a URL and returns the traces URL.
func EndpointURL(e string) string {
	if !strings.Contains(e, "://") {
		e = "http://" + e
	}
	e = strings.TrimSuffix(e, "/")
	if !strings.HasSuffix(e, "/v1/traces") {
		e += "/v1/traces"
	}
	return e
}

// Inject returns ctx's trace context as headers, or nil when ctx carries no
// valid span context.
func Inject(ctx context.Context) map[string]string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return nil
	}
	c := propagation.MapCarrier{}
	Propagator.Inject(ctx, c)
	return c
}

// Extract returns ctx with the remote span context found in headers (if any).
func Extract(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	return Propagator.Extract(ctx, propagation.MapCarrier(headers))
}

// ExtractNATS is Extract for NATS message headers.
func ExtractNATS(ctx context.Context, h nats.Header) context.Context {
	if len(h) == 0 {
		return ctx
	}
	return Propagator.Extract(ctx, natsCarrier(h))
}

// Merge returns base with ctx's trace context set (replacing any stale one).
// base is not modified.
func Merge(ctx context.Context, base map[string]string) map[string]string {
	tc := Inject(ctx)
	if len(tc) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(tc))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range tc {
		out[k] = v
	}
	return out
}

// CanonicalHeaders returns headers with the W3C propagation keys
// ("traceparent", "tracestate", "baggage") in the lower case the propagator
// looks up. Headers that went through NATS come back canonicalised as
// "Traceparent", which a plain map lookup would miss.
func CanonicalHeaders(headers map[string]string) map[string]string {
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		switch lk := strings.ToLower(k); lk {
		case "traceparent", "tracestate", "baggage":
			out[lk] = v
		default:
			out[k] = v
		}
	}
	return out
}

// TraceID returns the trace id carried by headers, or "".
func TraceID(headers map[string]string) string {
	sc := trace.SpanContextFromContext(Extract(context.Background(), headers))
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// End records err on span (unless nil) and ends it.
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// MessageAttrs are the messaging attributes shared by producer and consumer spans.
func MessageAttrs(subject, messageID string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.system", "nats"),
		semconv.MessagingDestinationName(subject),
		semconv.MessagingMessageID(messageID),
	}
}

// OrderID is the span attribute naming the order a span belongs to.
func OrderID(id string) attribute.KeyValue { return attribute.String("order.id", id) }

type natsCarrier nats.Header

func (c natsCarrier) Get(key string) string { return nats.Header(c).Get(key) }
func (c natsCarrier) Set(key, value string) { nats.Header(c).Set(key, value) }
func (c natsCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}
