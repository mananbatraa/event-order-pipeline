// Command payment-service charges and refunds orders through a (simulated)
// payment gateway.
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "payment-service", ":8082")
	failureRate := env.Float("PAYMENT_GATEWAY_FAILURE_RATE", 0)
	latency := env.Duration("PAYMENT_GATEWAY_LATENCY", 20*time.Millisecond)
	limit := int64(env.Int("PAYMENT_LIMIT_CENTS", 500_000))
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	gw := payment.NewFakeGateway(failureRate, latency, limit)
	brk := deps.Breaker("payment-gateway", payment.IsOutage)
	svc := &payment.Service{Pool: deps.Pool, Gateway: payment.GuardedGateway{Gateway: gw, Breaker: brk}, Logger: log}
	mux := http.NewServeMux()
	app.HealthHandlers(mux, deps.Checks()...)
	payment.AdminAPI{Gateway: gw, Breaker: brk}.Register(mux)

	log.Info("payment-service starting", "http", cfg.HTTPAddr, "gateway_failure_rate", failureRate)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, deps.Observe(mux, &metrics.DBCollector{OutboxSchemas: []string{payment.Schema}, InboxSchemas: []string{payment.Schema}})),
		deps.Relay(payment.Schema),
		deps.InboxPruner(payment.Schema),
		deps.Consumer(payment.Consumer, payment.Subjects, svc.Handle, brk),
	)
}
