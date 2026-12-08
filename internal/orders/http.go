package orders

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
)

// API is the public HTTP API of the order service.
type API struct {
	Store  *Store
	Logger *slog.Logger
}

// Register adds the API routes to mux.
func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/orders", a.place)
	mux.HandleFunc("GET /v1/orders", a.list)
	mux.HandleFunc("GET /v1/orders/stuck", a.stuck)
	mux.HandleFunc("GET /v1/orders/{id}", a.get)
	mux.HandleFunc("POST /v1/orders/{id}/cancel", a.cancel)
	mux.HandleFunc("GET /v1/stats", a.stats)
}

const maxIdempotencyKeyLen = 200

func (a *API) place(w http.ResponseWriter, r *http.Request) {
	var req PlaceOrderRequest
	if err := app.DecodeJSON(r, 64<<10, &req); err != nil {
		app.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) > maxIdempotencyKeyLen {
		app.WriteError(w, http.StatusBadRequest, "Idempotency-Key is too long")
		return
	}
	o, created, err := a.Store.PlaceOrder(r.Context(), req, key)
	var ve *ValidationError
	switch {
	case errors.As(err, &ve):
		app.WriteError(w, http.StatusUnprocessableEntity, "invalid order", ve.Problems...)
	case errors.Is(err, ErrIdempotencyConflict):
		app.WriteError(w, http.StatusConflict, err.Error())
	case err != nil:
		a.Logger.Error("place order", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
	case created:
		w.Header().Set("Location", "/v1/orders/"+o.ID.String())
		app.WriteJSON(w, http.StatusCreated, o)
	default:
		w.Header().Set("Idempotent-Replayed", "true")
		app.WriteJSON(w, http.StatusOK, o)
	}
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		app.WriteError(w, http.StatusBadRequest, "invalid order id")
		return
	}
	o, err := a.Store.Get(r.Context(), id)
	switch {
	case errors.Is(err, ErrNotFound):
		app.WriteError(w, http.StatusNotFound, "order not found")
	case err != nil:
		a.Logger.Error("get order", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
	default:
		app.WriteJSON(w, http.StatusOK, o)
	}
}

// CancelRequest is the optional body of POST /v1/orders/{id}/cancel.
type CancelRequest struct {
	Reason string `json:"reason"`
}

// cancel stops an order's saga and compensates what it did. 202 Accepted:
// the cancellation was accepted and compensations are on their way (the
// order is COMPENSATING and ends CANCELLED); 200: the order was already
// being cancelled or is cancelled; 409: the order completed and can no
// longer be cancelled.
func (a *API) cancel(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		app.WriteError(w, http.StatusBadRequest, "invalid order id")
		return
	}
	var req CancelRequest
	if r.ContentLength != 0 {
		if err := app.DecodeJSON(r, 4<<10, &req); err != nil && !errors.Is(err, io.EOF) {
			app.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	req.Reason = strings.TrimSpace(req.Reason)
	if utf8.RuneCountInString(req.Reason) > MaxCancelReasonLen {
		app.WriteError(w, http.StatusUnprocessableEntity, fmt.Sprintf("reason must be at most %d characters", MaxCancelReasonLen))
		return
	}
	if strings.ContainsFunc(req.Reason, unicode.IsControl) {
		app.WriteError(w, http.StatusUnprocessableEntity, "reason must not contain control characters")
		return
	}
	o, result, err := a.Store.Cancel(r.Context(), id, req.Reason)
	switch {
	case errors.Is(err, ErrNotFound):
		app.WriteError(w, http.StatusNotFound, "order not found")
	case errors.Is(err, ErrNotCancellable):
		app.WriteError(w, http.StatusConflict, "order already completed and can no longer be cancelled")
	case err != nil:
		a.Logger.Error("cancel order", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
	case result == CancelAccepted:
		app.WriteJSON(w, http.StatusAccepted, o)
	default:
		app.WriteJSON(w, http.StatusOK, o)
	}
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	f := ListFilter{Status: saga.Status(r.URL.Query().Get("status"))}
	if f.Status != "" && !f.Status.Valid() {
		app.WriteError(w, http.StatusBadRequest, "unknown status")
		return
	}
	if l := r.URL.Query().Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 500 {
			app.WriteError(w, http.StatusBadRequest, "limit must be 1-500")
			return
		}
		f.Limit = n
	}
	list, err := a.Store.List(r.Context(), f)
	if err != nil {
		a.Logger.Error("list orders", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	app.WriteJSON(w, http.StatusOK, map[string]any{"orders": list})
}

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	counts, err := a.Store.CountByStatus(r.Context())
	if err != nil {
		a.Logger.Error("stats", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	app.WriteJSON(w, http.StatusOK, map[string]any{"orders_by_status": counts})
}

func (a *API) stuck(w http.ResponseWriter, r *http.Request) {
	var f StuckFilter
	if v := r.URL.Query().Get("min_age"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 || d > 24*time.Hour {
			app.WriteError(w, http.StatusBadRequest, "min_age must be a duration between 0 and 24h, like 30s")
			return
		}
		f.MinAge = d
	}
	if l := r.URL.Query().Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 100 {
			app.WriteError(w, http.StatusBadRequest, "limit must be 1-100")
			return
		}
		f.Limit = n
	}
	list, err := a.Store.Stuck(r.Context(), f)
	if err != nil {
		a.Logger.Error("stuck orders", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	app.WriteJSON(w, http.StatusOK, map[string]any{"orders": list})
}
