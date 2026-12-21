package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Deps are the connections a service needs.
type Deps struct {
	Cfg     config.Common
	Pool    *pgxpool.Pool
	NC      *nats.Conn
	JS      jetstream.JetStream
	Log     *slog.Logger
	Metrics *metrics.Metrics

	shutdownTracing func(context.Context) error
}

// Setup configures tracing and connects to Postgres (migrating it) and NATS
// (ensuring the streams).
func Setup(ctx context.Context, cfg config.Common, log *slog.Logger) (*Deps, error) {
	sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	shutdownTracing, err := tracing.Setup(sctx, tracing.Config{
		ServiceName: cfg.ServiceName, Endpoint: cfg.OTLPEndpoint, SampleRatio: cfg.TraceSampleRatio,
	})
	if err != nil {
		return nil, err
	}
	if cfg.OTLPEndpoint != "" {
		log.Info("tracing enabled", "otlp_endpoint", cfg.OTLPEndpoint, "sample_ratio", cfg.TraceSampleRatio)
	}
	pool, err := db.Open(sctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		_ = shutdownTracing(ctx)
		return nil, err
	}
	if err := db.Migrate(sctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	var nc *nats.Conn
	var js jetstream.JetStream
	for {
		nc, js, err = messaging.Connect(cfg.NATSURL, cfg.ServiceName)
		if err == nil {
			break
		}
		select {
		case <-sctx.Done():
			pool.Close()
			return nil, err
		case <-time.After(time.Second):
		}
	}
	if err := messaging.EnsureStreams(sctx, js, messaging.DefaultStreamOptions()); err != nil {
		nc.Close()
		pool.Close()
		return nil, err
	}
	return &Deps{Cfg: cfg, Pool: pool, NC: nc, JS: js, Log: log, Metrics: metrics.New(), shutdownTracing: shutdownTracing}, nil
}

// Close releases the connections.
func (d *Deps) Close() {
	if d.NC != nil {
		_ = d.NC.Drain()
	}
	if d.Pool != nil {
		d.Pool.Close()
	}
	if d.shutdownTracing != nil {
		// Flush buffered spans; bounded so a dead collector cannot hang exit.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := d.shutdownTracing(ctx); err != nil {
			d.Log.Warn("flush traces", "err", err)
		}
	}
}

// Relay is the outbox relay component for schema.
func (d *Deps) Relay(schema string) Component {
	r := &outbox.Relay{
		Pool:         d.Pool,
		Schema:       schema,
		Publisher:    messaging.Publisher{JS: d.JS},
		Logger:       d.Log,
		BatchSize:    d.Cfg.OutboxBatchSize,
		PollInterval: d.Cfg.OutboxPollInterval,
		Retention:    d.Cfg.OutboxRetention,
		MaxInFlight:  d.Cfg.OutboxMaxInFlight,
		OnPublished:  d.Metrics.RelayHook(schema),
	}
	return Component{Name: "outbox relay " + schema, Run: r.Run}
}

// InboxPruner is the inbox retention component for schema.
func (d *Deps) InboxPruner(schema string) Component {
	p := &inbox.Pruner{
		Pool:      d.Pool,
		Schema:    schema,
		Retention: d.Cfg.InboxRetention,
		Interval:  d.Cfg.InboxPruneInterval,
		BatchSize: d.Cfg.InboxPruneBatch,
		Logger:    d.Log,
		OnPruned:  d.Metrics.PrunerHook(schema),
	}
	return Component{Name: "inbox pruner " + schema, Run: p.Run}
}

// Consumer is a pipeline-stream consumer component.
func (d *Deps) Consumer(name string, filters []string, h consumer.Handler) Component {
	r := &consumer.Runner{
		JS:             d.JS,
		Stream:         messaging.PipelineStream,
		Name:           name,
		FilterSubjects: filters,
		Handler:        h,
		MaxAttempts:    d.Cfg.ConsumerMaxAttempts,
		Backoff:        consumer.Backoff{Base: d.Cfg.ConsumerBackoffBase, Max: d.Cfg.ConsumerBackoffMax},
		HandlerTimeout: d.Cfg.HandlerTimeout,
		Workers:        d.Cfg.ConsumerWorkers,
		Logger:         d.Log,
		OnOutcome:      d.Metrics.ConsumerHook(name),
	}
	return Component{Name: "consumer " + name, Run: r.Run}
}

// Checks are the readiness probes for Postgres and NATS.
func (d *Deps) Checks() []Check {
	return []Check{
		{Name: "postgres", Fn: func(ctx context.Context) error { return d.Pool.Ping(ctx) }},
		{Name: "nats", Fn: func(context.Context) error {
			if !d.NC.IsConnected() {
				return errors.New("not connected")
			}
			return nil
		}},
	}
}

// Observe exposes GET /metrics on mux (registering db for scrape-time
// database gauges, unless nil) and returns mux wrapped with request metrics,
// request logging and server spans.
func (d *Deps) Observe(mux *http.ServeMux, db *metrics.DBCollector) http.Handler {
	if db != nil {
		if db.Pool == nil {
			db.Pool = d.Pool
		}
		if db.Logger == nil {
			db.Logger = d.Log
		}
		d.Metrics.Registry.MustRegister(db)
	}
	mux.Handle("GET /metrics", d.Metrics.Handler())
	return Trace(d.Metrics.Instrument(LogRequests(d.Log, mux)))
}
