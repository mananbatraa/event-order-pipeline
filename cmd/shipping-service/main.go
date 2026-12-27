// Command shipping-service books carriers for paid orders.
package main

import (
	"context"
	"net/http"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/shipping"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "shipping-service", ":8083")
	failureRate := env.Float("CARRIER_FAILURE_RATE", 0)
	unserviceable := env.List("UNSERVICEABLE_COUNTRIES", []string{"AQ"})
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	brk := deps.Breaker("carrier", shipping.IsOutage)
	carrier := shipping.GuardedCarrier{Carrier: shipping.NewFakeCarrier(failureRate, unserviceable), Breaker: brk}
	svc := &shipping.Service{Pool: deps.Pool, Carrier: carrier, Logger: log}
	mux := http.NewServeMux()
	app.HealthHandlers(mux, deps.Checks()...)

	log.Info("shipping-service starting", "http", cfg.HTTPAddr, "unserviceable", unserviceable)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, deps.Observe(mux, &metrics.DBCollector{OutboxSchemas: []string{shipping.Schema}, InboxSchemas: []string{shipping.Schema}})),
		deps.Relay(shipping.Schema),
		deps.InboxPruner(shipping.Schema),
		deps.Consumer(shipping.Consumer, shipping.Subjects, svc.Handle, brk),
	)
}
