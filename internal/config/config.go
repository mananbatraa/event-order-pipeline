// Package config reads typed settings from environment variables.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
)

// Env reads environment variables, collecting parse errors so a service can
// report every bad setting at once.
type Env struct {
	lookup func(string) (string, bool)
	errs   []string
}

// FromOS reads the process environment.
func FromOS() *Env { return &Env{lookup: os.LookupEnv} }

// FromMap reads a fixed map (for tests).
func FromMap(m map[string]string) *Env {
	return &Env{lookup: func(k string) (string, bool) { v, ok := m[k]; return v, ok }}
}

func (e *Env) raw(key string) (string, bool) {
	v, ok := e.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return strings.TrimSpace(v), true
}

// String returns the value or def.
func (e *Env) String(key, def string) string {
	if v, ok := e.raw(key); ok {
		return v
	}
	return def
}

// Required returns the value, recording an error when it is unset.
func (e *Env) Required(key string) string {
	v, ok := e.raw(key)
	if !ok {
		e.errs = append(e.errs, key+" is required")
	}
	return v
}

// Int returns the integer value or def.
func (e *Env) Int(key string, def int) int {
	v, ok := e.raw(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Sprintf("%s: %q is not an integer", key, v))
		return def
	}
	return n
}

// Float returns the float value or def.
func (e *Env) Float(key string, def float64) float64 {
	v, ok := e.raw(key)
	if !ok {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		e.errs = append(e.errs, fmt.Sprintf("%s: %q is not a number", key, v))
		return def
	}
	return f
}

// Duration returns the duration value (e.g. "250ms") or def.
func (e *Env) Duration(key string, def time.Duration) time.Duration {
	v, ok := e.raw(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Sprintf("%s: %q is not a duration", key, v))
		return def
	}
	return d
}

// List returns a comma-separated list or def.
func (e *Env) List(key string, def []string) []string {
	v, ok := e.raw(key)
	if !ok {
		return def
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Err returns every problem seen so far, or nil.
func (e *Env) Err() error {
	if len(e.errs) == 0 {
		return nil
	}
	return fmt.Errorf("invalid configuration: %s", strings.Join(e.errs, "; "))
}

// Common holds the settings every service shares.
type Common struct {
	ServiceName string
	DatabaseURL string
	NATSURL     string
	HTTPAddr    string
	LogLevel    slog.Level

	DBMaxConns int

	ConsumerWorkers     int
	ConsumerMaxAttempts int
	ConsumerBackoffBase time.Duration
	ConsumerBackoffMax  time.Duration
	HandlerTimeout      time.Duration

	OutboxBatchSize    int
	OutboxPollInterval time.Duration
	OutboxRetention    time.Duration
	// OutboxMaxInFlight is how many relay publishes may await their ack at
	// once; 1 publishes one message per broker round trip.
	OutboxMaxInFlight int

	// InboxRetention is how long processed-message records are kept; 0
	// keeps them forever. Must be at least the pipeline stream's max age.
	InboxRetention     time.Duration
	InboxPruneInterval time.Duration
	InboxPruneBatch    int

	// The breaker guards the third party a service calls (payment gateway,
	// carrier). BreakerFailureRatio 0 disables it.
	BreakerWindow       int
	BreakerMinCalls     int
	BreakerFailureRatio float64
	BreakerOpenMin      time.Duration
	BreakerOpenMax      time.Duration

	// OTLPEndpoint is where traces are exported (OTLP/HTTP); empty disables
	// export but keeps trace-context propagation.
	OTLPEndpoint     string
	TraceSampleRatio float64
}

// DefaultInboxRetention keeps processed-message records for twice the
// pipeline stream's max age.
const DefaultInboxRetention = 2 * messaging.PipelineMaxAge

// LoadCommon reads the shared settings.
func LoadCommon(e *Env, service, defaultAddr string) Common {
	c := Common{
		ServiceName:         service,
		DatabaseURL:         e.Required("DATABASE_URL"),
		NATSURL:             e.String("NATS_URL", "nats://127.0.0.1:4222"),
		HTTPAddr:            e.String("HTTP_ADDR", defaultAddr),
		DBMaxConns:          e.Int("DB_MAX_CONNS", 20),
		ConsumerWorkers:     e.Int("CONSUMER_WORKERS", 8),
		ConsumerMaxAttempts: e.Int("CONSUMER_MAX_ATTEMPTS", 5),
		ConsumerBackoffBase: e.Duration("CONSUMER_BACKOFF_BASE", 500*time.Millisecond),
		ConsumerBackoffMax:  e.Duration("CONSUMER_BACKOFF_MAX", 30*time.Second),
		HandlerTimeout:      e.Duration("HANDLER_TIMEOUT", 10*time.Second),
		OutboxBatchSize:     e.Int("OUTBOX_BATCH_SIZE", 100),
		OutboxPollInterval:  e.Duration("OUTBOX_POLL_INTERVAL", time.Second),
		OutboxRetention:     e.Duration("OUTBOX_RETENTION", 24*time.Hour),
		OutboxMaxInFlight:   e.Int("OUTBOX_MAX_IN_FLIGHT", 64),
		InboxRetention:      e.Duration("INBOX_RETENTION", DefaultInboxRetention),
		InboxPruneInterval:  e.Duration("INBOX_PRUNE_INTERVAL", 5*time.Minute),
		InboxPruneBatch:     e.Int("INBOX_PRUNE_BATCH", 1000),
		BreakerWindow:       e.Int("BREAKER_WINDOW", 20),
		BreakerMinCalls:     e.Int("BREAKER_MIN_CALLS", 10),
		BreakerFailureRatio: e.Float("BREAKER_FAILURE_RATIO", 0.5),
		BreakerOpenMin:      e.Duration("BREAKER_OPEN_MIN", time.Second),
		BreakerOpenMax:      e.Duration("BREAKER_OPEN_MAX", 30*time.Second),
		OTLPEndpoint: e.String("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
			e.String("OTEL_EXPORTER_OTLP_ENDPOINT", "")),
		TraceSampleRatio: e.Float("OTEL_TRACES_SAMPLER_ARG", 1),
	}
	if err := c.LogLevel.UnmarshalText([]byte(e.String("LOG_LEVEL", "info"))); err != nil {
		e.errs = append(e.errs, "LOG_LEVEL: "+err.Error())
	}
	if c.ConsumerMaxAttempts < 1 {
		e.errs = append(e.errs, "CONSUMER_MAX_ATTEMPTS must be at least 1")
	}
	if c.ConsumerWorkers < 1 {
		e.errs = append(e.errs, "CONSUMER_WORKERS must be at least 1")
	}
	if c.DBMaxConns < 1 {
		e.errs = append(e.errs, "DB_MAX_CONNS must be at least 1")
	}
	if c.TraceSampleRatio < 0 || c.TraceSampleRatio > 1 {
		e.errs = append(e.errs, "OTEL_TRACES_SAMPLER_ARG must be between 0 and 1")
	}
	if c.OutboxBatchSize < 1 {
		e.errs = append(e.errs, "OUTBOX_BATCH_SIZE must be at least 1")
	}
	if c.OutboxMaxInFlight < 1 {
		e.errs = append(e.errs, "OUTBOX_MAX_IN_FLIGHT must be at least 1")
	}
	// A shorter inbox retention would forget a message the stream can still
	// redeliver, and the redelivery would be processed twice.
	if c.InboxRetention != 0 && c.InboxRetention < messaging.PipelineMaxAge {
		e.errs = append(e.errs, fmt.Sprintf("INBOX_RETENTION must be 0 (keep forever) or at least the pipeline stream's max age (%s)", messaging.PipelineMaxAge))
	}
	if c.InboxPruneInterval <= 0 {
		e.errs = append(e.errs, "INBOX_PRUNE_INTERVAL must be positive")
	}
	if c.InboxPruneBatch < 1 {
		e.errs = append(e.errs, "INBOX_PRUNE_BATCH must be at least 1")
	}
	if c.BreakerFailureRatio < 0 || c.BreakerFailureRatio > 1 {
		e.errs = append(e.errs, "BREAKER_FAILURE_RATIO must be between 0 (disabled) and 1")
	}
	if c.BreakerMinCalls < 1 || c.BreakerWindow < c.BreakerMinCalls {
		e.errs = append(e.errs, "BREAKER_MIN_CALLS must be at least 1 and at most BREAKER_WINDOW")
	}
	if c.BreakerOpenMin <= 0 || c.BreakerOpenMax < c.BreakerOpenMin {
		e.errs = append(e.errs, "BREAKER_OPEN_MIN must be positive and at most BREAKER_OPEN_MAX")
	}
	return c
}

// Logger builds the JSON logger for a service.
func (c Common) Logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: c.LogLevel})).With("service", c.ServiceName)
}
