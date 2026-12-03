// Command order-service serves the order API and runs the saga orchestrator
// and the orders outbox relay.
package main

import (
	"context"
	"net/http"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "order-service", ":8080")
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	store := &orders.Store{Pool: deps.Pool}
	orch := &orders.Orchestrator{Pool: deps.Pool, Store: store, Logger: log}
	mux := http.NewServeMux()
	(&orders.API{Store: store, Logger: log}).Register(mux)
	app.HealthHandlers(mux, deps.Checks()...)

	log.Info("order-service starting", "http", cfg.HTTPAddr)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, app.LogRequests(log, mux)),
		deps.Relay(orders.Schema),
		deps.Consumer(orders.SagaConsumer, orders.SagaSubjects, orch.Handle),
	)
}
