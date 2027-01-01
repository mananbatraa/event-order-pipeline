// Package metrics defines the Prometheus metrics every service exposes on
// /metrics. Event-driven metrics (messages handled, sagas advanced) are
// counted where they happen; state that lives in Postgres (outbox backlog,
// orders per status, dead letters) is read at scrape time by DBCollector,
// so it is correct across restarts and replicas.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
)

// Namespace prefixes every metric name.
const Namespace = "eop"

// Metrics is one service's registry and instruments.
type Metrics struct {
	Registry *prometheus.Registry

	ConsumerMessages *prometheus.CounterVec   // consumer, subject, outcome
	ConsumerDuration *prometheus.HistogramVec // consumer, outcome
	BreakerState     *prometheus.GaugeVec     // dependency
	BreakerChanges   *prometheus.CounterVec   // dependency, to
	OutboxPublished  *prometheus.CounterVec   // schema
	InboxPruned      *prometheus.CounterVec   // schema
	OrdersPlaced     prometheus.Counter
	SagaTransitions  *prometheus.CounterVec   // from, to, event
	SagaTimeouts     *prometheus.CounterVec   // status
	CancelRequests   *prometheus.CounterVec   // result
	OrderDuration    *prometheus.HistogramVec // outcome
	HTTPRequests     *prometheus.CounterVec   // route, code
	HTTPDuration     *prometheus.HistogramVec // route
}

// New builds the registry with Go runtime and process collectors.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		ConsumerMessages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "consumer_messages_total",
			Help: "Deliveries tried by a consumer, by outcome (acked, retried, held, expired, dead_lettered).",
		}, []string{"consumer", "subject", "outcome"}),
		ConsumerDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "consumer_handle_seconds",
			Help:    "Time spent handling one delivery.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"consumer", "outcome"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace, Name: "breaker_state",
			Help: "Circuit breaker of a third-party dependency: 0 closed, 1 half-open, 2 open.",
		}, []string{"dependency"}),
		BreakerChanges: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "breaker_transitions_total",
			Help: "Circuit breaker transitions, by the state entered.",
		}, []string{"dependency", "to"}),
		OutboxPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "outbox_published_total",
			Help: "Outbox rows published to the broker.",
		}, []string{"schema"}),
		InboxPruned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "inbox_pruned_total",
			Help: "Inbox rows deleted by the retention pruner.",
		}, []string{"schema"}),
		OrdersPlaced: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: Namespace, Name: "orders_placed_total",
			Help: "Orders accepted by the order API (idempotent retries excluded).",
		}),
		SagaTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "saga_transitions_total",
			Help: "Saga state transitions, by from/to state and the event that caused them.",
		}, []string{"from", "to", "event"}),
		SagaTimeouts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "saga_timeouts_total",
			Help: "Saga deadlines that passed, by the state the order was stuck in.",
		}, []string{"status"}),
		CancelRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "order_cancel_requests_total",
			Help: "Customer cancellation requests, by result (accepted, already_cancelling, refused).",
		}, []string{"result"}),
		OrderDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "order_duration_seconds",
			Help:    "Time from order placement to a terminal state.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300},
		}, []string{"outcome"}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "http_requests_total",
			Help: "HTTP requests by route pattern and status code.",
		}, []string{"route", "code"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "http_request_seconds",
			Help:    "HTTP request latency by route pattern.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.ConsumerMessages, m.ConsumerDuration, m.BreakerState, m.BreakerChanges, m.OutboxPublished, m.InboxPruned, m.OrdersPlaced,
		m.SagaTransitions, m.SagaTimeouts, m.CancelRequests, m.OrderDuration, m.HTTPRequests, m.HTTPDuration,
	)
	return m
}

// Handler serves the registry in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}

// ConsumerHook returns a consumer.Runner OnOutcome callback for consumer.
func (m *Metrics) ConsumerHook(name string) func(subject string, o consumer.Outcome, d time.Duration) {
	return func(subject string, o consumer.Outcome, d time.Duration) {
		m.ConsumerMessages.WithLabelValues(name, subject, string(o)).Inc()
		m.ConsumerDuration.WithLabelValues(name, string(o)).Observe(d.Seconds())
	}
}

// BreakerHook returns a breaker.Config OnChange callback for dependency, and
// exports the breaker as closed until it changes.
func (m *Metrics) BreakerHook(dependency string) func(from, to breaker.State) {
	g := m.BreakerState.WithLabelValues(dependency)
	g.Set(float64(breaker.Closed))
	return func(_, to breaker.State) {
		g.Set(float64(to))
		m.BreakerChanges.WithLabelValues(dependency, to.String()).Inc()
	}
}

// RelayHook returns an outbox.Relay OnPublished callback for schema.
func (m *Metrics) RelayHook(schema string) func(n int) {
	c := m.OutboxPublished.WithLabelValues(schema)
	return func(n int) { c.Add(float64(n)) }
}

// PrunerHook returns an inbox.Pruner OnPruned callback for schema.
func (m *Metrics) PrunerHook(schema string) func(n int64) {
	c := m.InboxPruned.WithLabelValues(schema)
	return func(n int64) { c.Add(float64(n)) }
}

// Transition records a saga transition.
func (m *Metrics) Transition(from, to saga.Status, event string) {
	m.SagaTransitions.WithLabelValues(string(from), string(to), event).Inc()
}

// Finished records an order reaching a terminal state after age.
func (m *Metrics) Finished(status saga.Status, age time.Duration) {
	m.OrderDuration.WithLabelValues(string(status)).Observe(age.Seconds())
}

// TimedOut records a passed deadline.
func (m *Metrics) TimedOut(from saga.Status) { m.SagaTimeouts.WithLabelValues(string(from)).Inc() }

// CancelRequested records a customer cancellation request by result.
func (m *Metrics) CancelRequested(result string) { m.CancelRequests.WithLabelValues(result).Inc() }

// Placed records a new order.
func (m *Metrics) Placed() { m.OrdersPlaced.Inc() }

// Instrument records request count and latency per route pattern (the
// ServeMux pattern, so path parameters do not explode cardinality).
func (m *Metrics) Instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		m.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
		m.HTTPDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }
