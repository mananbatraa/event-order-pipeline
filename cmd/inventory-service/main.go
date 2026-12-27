// Command inventory-service reserves and releases stock.
package main

import (
	"context"
	"net/http"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/inventory"
	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
)

func main() { app.Main(run) }

func run(ctx context.Context) error {
	env := config.FromOS()
	cfg := config.LoadCommon(env, "inventory-service", ":8081")
	if err := env.Err(); err != nil {
		return err
	}
	log := cfg.Logger()
	deps, err := app.Setup(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer deps.Close()

	svc := &inventory.Service{Pool: deps.Pool, Logger: log}
	mux := http.NewServeMux()
	app.HealthHandlers(mux, deps.Checks()...)
	mux.HandleFunc("GET /v1/stock", func(w http.ResponseWriter, r *http.Request) {
		levels, err := inventory.Levels(r.Context(), deps.Pool)
		if err != nil {
			app.WriteError(w, http.StatusInternalServerError, "internal error")
			return
		}
		app.WriteJSON(w, http.StatusOK, map[string]any{"stock": levels})
	})

	log.Info("inventory-service starting", "http", cfg.HTTPAddr)
	return app.RunAll(ctx, log,
		app.Server(cfg.HTTPAddr, deps.Observe(mux, &metrics.DBCollector{OutboxSchemas: []string{inventory.Schema}, InboxSchemas: []string{inventory.Schema}})),
		deps.Relay(inventory.Schema),
		deps.InboxPruner(inventory.Schema),
		deps.Consumer(inventory.Consumer, inventory.Subjects, svc.Handle, nil),
	)
}
