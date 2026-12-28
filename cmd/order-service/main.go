// Command order-service serves the order API and runs the saga orchestrator
// the orders outbox relay and the saga timeout scanner.
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "order-service", ":8080")
	deadlines := orders.Deadlines{
		Step:         env.Duration("SAGA_STEP_TIMEOUT", orders.DefaultStepTimeout),
		Compensation: env.Duration("SAGA_COMPENSATION_TIMEOUT", orders.DefaultCompensationTimeout),
	}
	scanInterval := env.Duration("SAGA_SCAN_INTERVAL", time.Second)
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	m := deps.Metrics
	hooks := orders.Hooks{Placed: m.Placed, Transition: m.Transition, Finished: m.Finished, TimedOut: m.TimedOut, CancelRequested: m.CancelRequested}
	store := &orders.Store{Pool: deps.Pool, Deadlines: deadlines, Hooks: hooks}
	orch := &orders.Orchestrator{Pool: deps.Pool, Store: store, Deadlines: deadlines, Logger: log, Hooks: hooks}
	scanner := &orders.TimeoutScanner{Pool: deps.Pool, Deadlines: deadlines, Interval: scanInterval, Logger: log, Hooks: hooks}
	mux := http.NewServeMux()
	(&orders.API{Store: store, Logger: log}).Register(mux)
	app.HealthHandlers(mux, deps.Checks()...)

	log.Info("order-service starting", "http", cfg.HTTPAddr)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, deps.Observe(mux, &metrics.DBCollector{OutboxSchemas: []string{orders.Schema}, InboxSchemas: []string{orders.Schema}, Orders: true})),
		deps.Relay(orders.Schema),
		deps.InboxPruner(orders.Schema),
		deps.Consumer(orders.SagaConsumer, orders.SagaSubjects, orch.Handle, nil),
		app.Component{Name: "saga timeout scanner", Run: scanner.Run},
	)
}
