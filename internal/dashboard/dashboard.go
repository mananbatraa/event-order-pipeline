// Package dashboard serves the operations dashboard: live order states and
// timelines (read through the order service API), the dead-letter queue with
// replay/discard actions, and demo controls for placing orders and
// simulating a payment gateway outage.
package dashboard

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
)

//go:embed static
var staticFS embed.FS

// Server is the dashboard HTTP handler.
type Server struct {
	DLQ             *dlq.Store
	OrdersURL       string // base URL of the order service
	PaymentAdminURL string // base URL of the payment service (optional)
	Client          *http.Client
	Logger          *slog.Logger
	Checks          []app.Check // readiness probes for /readyz
	// TraceUIURL is the Jaeger UI base URL; when set, order timelines link
	// to the order's trace.
	TraceUIURL string
}

// Handler returns the dashboard routes.
func (s *Server) Handler() http.Handler {
	if s.Client == nil {
		// Proxied calls carry trace context, so an order placed from the
		// dashboard is traced from the dashboard's request onwards.
		s.Client = &http.Client{Timeout: 5 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	}
	if s.Logger == nil {
		s.Logger = slog.Default()
	}
	mux := http.NewServeMux()
	static, _ := fs.Sub(staticFS, "static")
	mux.Handle("GET /", http.FileServerFS(static))
	app.HealthHandlers(mux, s.Checks...)

	mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, r *http.Request) {
		q := url.Values{}
		if st := r.URL.Query().Get("status"); st != "" {
			q.Set("status", st)
		}
		q.Set("limit", "100")
		s.proxy(w, r, http.MethodGet, s.OrdersURL+"/v1/orders?"+q.Encode(), nil, nil)
	})
	mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		s.proxy(w, r, http.MethodGet, s.OrdersURL+"/v1/orders/"+url.PathEscape(r.PathValue("id")), nil, nil)
	})
	mux.HandleFunc("POST /api/orders", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			app.WriteError(w, http.StatusBadRequest, "body too large")
			return
		}
		hdr := map[string]string{}
		if k := r.Header.Get("Idempotency-Key"); k != "" {
			hdr["Idempotency-Key"] = k
		}
		s.proxy(w, r, http.MethodPost, s.OrdersURL+"/v1/orders", body, hdr)
	})
	mux.HandleFunc("POST /api/orders/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<10))
		if err != nil {
			app.WriteError(w, http.StatusBadRequest, "body too large")
			return
		}
		if len(body) == 0 {
			body = nil
		}
		s.proxy(w, r, http.MethodPost, s.OrdersURL+"/v1/orders/"+url.PathEscape(r.PathValue("id"))+"/cancel", body, nil)
	})
	mux.HandleFunc("GET /api/config", func(w http.ResponseWriter, _ *http.Request) {
		app.WriteJSON(w, http.StatusOK, map[string]string{"trace_ui_url": strings.TrimSuffix(s.TraceUIURL, "/")})
	})
	mux.HandleFunc("GET /api/stuck", s.stuck)
	mux.HandleFunc("GET /api/stats", s.stats)
	mux.HandleFunc("GET /api/dlq", s.listDLQ)
	mux.HandleFunc("POST /api/dlq/{id}/replay", s.resolveDLQ(true))
	mux.HandleFunc("POST /api/dlq/{id}/discard", s.resolveDLQ(false))
	mux.HandleFunc("GET /api/chaos/payment", func(w http.ResponseWriter, r *http.Request) {
		s.paymentAdmin(w, r, http.MethodGet, nil)
	})
	mux.HandleFunc("PUT /api/chaos/payment", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<10))
		if err != nil {
			app.WriteError(w, http.StatusBadRequest, "body too large")
			return
		}
		s.paymentAdmin(w, r, http.MethodPut, body)
	})
	return mux
}

func (s *Server) paymentAdmin(w http.ResponseWriter, r *http.Request, method string, body []byte) {
	if s.PaymentAdminURL == "" {
		app.WriteError(w, http.StatusNotImplemented, "payment admin URL not configured")
		return
	}
	s.proxy(w, r, method, s.PaymentAdminURL+"/admin/gateway", body, nil)
}

// proxy forwards a request to an upstream service and relays its response.
func (s *Server) proxy(w http.ResponseWriter, r *http.Request, method, target string, body []byte, hdr map[string]string) {
	req, err := http.NewRequestWithContext(r.Context(), method, target, bytes.NewReader(body)) //nolint:gosec // target is a configured service URL plus an escaped path
	if err != nil {
		app.WriteError(w, http.StatusInternalServerError, "bad upstream request")
		return
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := s.Client.Do(req) //nolint:gosec // target is a configured service URL plus an escaped path
	if err != nil {
		s.Logger.Warn("upstream unavailable", "target", target, "err", err)
		app.WriteError(w, http.StatusBadGateway, "upstream unavailable")
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 8<<20))
}

func (s *Server) fetchJSON(ctx context.Context, target string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := s.Client.Do(req) //nolint:gosec // target is a configured service URL plus an escaped path
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: status %d", target, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{}
	var orderStats struct {
		OrdersByStatus map[string]int64 `json:"orders_by_status"`
	}
	if err := s.fetchJSON(r.Context(), s.OrdersURL+"/v1/stats", &orderStats); err != nil {
		out["orders_error"] = "order service unavailable"
	} else {
		out["orders_by_status"] = orderStats.OrdersByStatus
	}
	counts, err := s.DLQ.Counts(r.Context())
	if err != nil {
		s.Logger.Error("dlq counts", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	out["dead_letters"] = counts
	app.WriteJSON(w, http.StatusOK, out)
}

// stuck lists the order service's stuck orders, each with the pending dead
// letters that belong to it: usually the reason it is stuck, and what to
// replay to unstick it.
func (s *Server) stuck(w http.ResponseWriter, r *http.Request) {
	q := url.Values{}
	for _, k := range []string{"min_age", "limit"} {
		if v := r.URL.Query().Get(k); v != "" {
			q.Set(k, v)
		}
	}
	var body struct {
		Orders []map[string]any `json:"orders"`
	}
	if err := s.fetchJSON(r.Context(), s.OrdersURL+"/v1/orders/stuck?"+q.Encode(), &body); err != nil {
		s.Logger.Warn("stuck orders", "err", err)
		app.WriteError(w, http.StatusBadGateway, "order service unavailable")
		return
	}
	pending, err := s.DLQ.List(r.Context(), dlq.Filter{Status: dlq.StatusPending, Limit: 500})
	if err != nil {
		s.Logger.Error("list dlq", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	type ref struct {
		ID       int64  `json:"id"`
		Consumer string `json:"consumer"`
		Subject  string `json:"original_subject"`
		Error    string `json:"error"`
	}
	byOrder := map[string][]ref{}
	for _, d := range pending {
		if d.OrderID != nil {
			k := d.OrderID.String()
			byOrder[k] = append(byOrder[k], ref{d.ID, d.Consumer, d.OriginalSubject, d.Error})
		}
	}
	if body.Orders == nil {
		body.Orders = []map[string]any{}
	}
	for _, o := range body.Orders {
		id, _ := o["id"].(string)
		refs := byOrder[id]
		if refs == nil {
			refs = []ref{}
		}
		o["dead_letters"] = refs
	}
	app.WriteJSON(w, http.StatusOK, body)
}

func (s *Server) listDLQ(w http.ResponseWriter, r *http.Request) {
	f := dlq.Filter{Status: dlq.Status(r.URL.Query().Get("status")), Consumer: r.URL.Query().Get("consumer")}
	switch f.Status {
	case "", dlq.StatusPending, dlq.StatusReplayed, dlq.StatusDiscarded:
	default:
		app.WriteError(w, http.StatusBadRequest, "unknown status")
		return
	}
	list, err := s.DLQ.List(r.Context(), f)
	if err != nil {
		s.Logger.Error("list dlq", "err", err)
		app.WriteError(w, http.StatusInternalServerError, "internal error")
		return
	}
	app.WriteJSON(w, http.StatusOK, map[string]any{"dead_letters": list})
}

func (s *Server) resolveDLQ(replay bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil || id < 1 {
			app.WriteError(w, http.StatusBadRequest, "invalid id")
			return
		}
		if replay {
			_, err = s.DLQ.Replay(r.Context(), id)
		} else {
			err = s.DLQ.Discard(r.Context(), id)
		}
		switch {
		case errors.Is(err, dlq.ErrNotFound):
			app.WriteError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, dlq.ErrNotPending):
			app.WriteError(w, http.StatusConflict, err.Error())
		case err != nil:
			s.Logger.Error("resolve dead letter", "id", id, "replay", replay, "err", err)
			app.WriteError(w, http.StatusInternalServerError, "internal error")
		default:
			d, err := s.DLQ.Get(r.Context(), id)
			if err != nil {
				app.WriteError(w, http.StatusInternalServerError, "internal error")
				return
			}
			app.WriteJSON(w, http.StatusOK, d)
		}
	}
}
