// Command dashboard serves the operations dashboard and records the DLQ
// stream into Postgres.
package main

import (
	"context"
	"net/http"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/dashboard"
	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "dashboard", ":8090")
	ordersURL := env.String("ORDER_SERVICE_URL", "http://127.0.0.1:8080")
	paymentURL := env.String("PAYMENT_SERVICE_URL", "http://127.0.0.1:8082")
	traceUI := env.String("TRACE_UI_URL", "")
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	store := &dlq.Store{Pool: deps.Pool, Publisher: messaging.Publisher{JS: deps.JS}}
	srv := &dashboard.Server{DLQ: store, OrdersURL: ordersURL, PaymentAdminURL: paymentURL, Logger: log, Checks: deps.Checks(), TraceUIURL: traceUI}
	rec := &dlq.Recorder{Pool: deps.Pool, JS: deps.JS, Logger: log}
	mux := http.NewServeMux()
	mux.Handle("/", srv.Handler())

	log.Info("dashboard starting", "http", cfg.HTTPAddr)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, deps.Observe(mux, &metrics.DBCollector{DeadLetters: true})),
		app.Component{Name: "dlq recorder", Run: rec.Run},
	)
}
