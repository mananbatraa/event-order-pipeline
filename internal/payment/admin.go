package payment

import (
	"net/http"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
)

// AdminAPI lets operators (and the demo) change the fake gateway's failure
// rate at runtime to simulate an outage, and shows what the breaker makes of
// it.
type AdminAPI struct {
	Gateway *FakeGateway
	Breaker *breaker.Breaker
}

type gatewayStatus struct {
	FailureRate float64 `json:"failure_rate"`
	Breaker     string  `json:"breaker"` // closed, half_open or open
}

func (a AdminAPI) status() gatewayStatus {
	return gatewayStatus{FailureRate: a.Gateway.FailureRate(), Breaker: a.Breaker.State().String()}
}

// Register adds the admin routes.
func (a AdminAPI) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /admin/gateway", func(w http.ResponseWriter, _ *http.Request) {
		app.WriteJSON(w, http.StatusOK, a.status())
	})
	mux.HandleFunc("PUT /admin/gateway", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			FailureRate float64 `json:"failure_rate"`
		}
		if err := app.DecodeJSON(r, 1<<10, &body); err != nil {
			app.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if body.FailureRate < 0 || body.FailureRate > 1 {
			app.WriteError(w, http.StatusBadRequest, "failure_rate must be between 0 and 1")
			return
		}
		a.Gateway.SetFailureRate(body.FailureRate)
		app.WriteJSON(w, http.StatusOK, a.status())
	})
}
