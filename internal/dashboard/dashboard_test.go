package dashboard_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/dashboard"
	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

type upstream struct {
	stuck string // body for /v1/orders/stuck
	mu    sync.Mutex
	reqs  []*http.Request
	body  []string
}

func (u *upstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	u.mu.Lock()
	u.reqs = append(u.reqs, r)
	u.body = append(u.body, string(b))
	stuck := u.stuck
	u.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/v1/stats":
		_, _ = w.Write([]byte(`{"orders_by_status":{"COMPLETED":3,"PENDING":1}}`))
	case r.URL.Path == "/v1/orders" && r.Method == http.MethodPost:
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"abc"}`))
	case r.URL.Path == "/v1/orders/stuck" && stuck != "":
		_, _ = w.Write([]byte(stuck))
	case r.URL.Path == "/admin/gateway":
		_, _ = w.Write([]byte(`{"failure_rate":0.5}`))
	case strings.HasPrefix(r.URL.Path, "/v1/orders/missing"):
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"order not found"}`))
	default:
		_, _ = w.Write([]byte(`{"orders":[]}`))
	}
}

func (u *upstream) last() (*http.Request, string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.reqs[len(u.reqs)-1], u.body[len(u.body)-1]
}

func setup(t *testing.T) (*httptest.Server, *upstream, *dlq.Store) {
	t.Helper()
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	up := &upstream{}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)
	store := &dlq.Store{Pool: pool, Publisher: messaging.Publisher{JS: ns.JS}}
	srv := httptest.NewServer((&dashboard.Server{DLQ: store, OrdersURL: upSrv.URL, PaymentAdminURL: upSrv.URL}).Handler())
	t.Cleanup(srv.Close)
	env, _ := messaging.New(messaging.CmdChargePayment, uuid.New(), messaging.ChargePayment{})
	body, _ := env.Marshal()
	for i := 1; i <= 2; i++ {
		if _, err := pool.Exec(context.Background(), `INSERT INTO ops.dead_letters (dlq_stream_seq, message_id, consumer, original_subject, body, error, attempts)
			VALUES ($1, $2, 'payment', 'cmd.payment.charge', $3, 'boom', 5)`, i, env.ID, body); err != nil {
			t.Fatal(err)
		}
	}
	return srv, up, store
}

func call(t *testing.T, method, url, body string, hdr map[string]string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestStaticAndHealth(t *testing.T) {
	srv, _, _ := setup(t)
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "<title>Order Pipeline</title>") {
		t.Fatalf("index: %d", resp.StatusCode)
	}
	for _, p := range []string{"/app.js", "/style.css", "/healthz", "/readyz"} {
		if code, _ := call(t, http.MethodGet, srv.URL+p, "", nil); code != 200 {
			t.Errorf("%s: %d", p, code)
		}
	}
}

func TestOrderProxy(t *testing.T) {
	srv, up, _ := setup(t)
	if code, _ := call(t, http.MethodGet, srv.URL+"/api/orders?status=PAID", "", nil); code != 200 {
		t.Fatalf("list: %d", code)
	}
	r, _ := up.last()
	if r.URL.Query().Get("status") != "PAID" || r.URL.Query().Get("limit") != "100" {
		t.Fatalf("query not forwarded: %s", r.URL.RawQuery)
	}
	code, out := call(t, http.MethodPost, srv.URL+"/api/orders", `{"customer_id":"c"}`, map[string]string{"Idempotency-Key": "k1"})
	r, body := up.last()
	if code != http.StatusCreated || out["id"] != "abc" || r.Header.Get("Idempotency-Key") != "k1" || body != `{"customer_id":"c"}` {
		t.Fatalf("post: %d %v key=%q body=%q", code, out, r.Header.Get("Idempotency-Key"), body)
	}
	if code, out := call(t, http.MethodGet, srv.URL+"/api/orders/missing", "", nil); code != http.StatusNotFound || out["error"] != "order not found" {
		t.Fatalf("upstream status not relayed: %d %v", code, out)
	}
	id := uuid.NewString()
	code, _ = call(t, http.MethodPost, srv.URL+"/api/orders/"+id+"/cancel", `{"reason":"r"}`, nil)
	r, body = up.last()
	if code != http.StatusOK || r.Method != http.MethodPost || r.URL.Path != "/v1/orders/"+id+"/cancel" || body != `{"reason":"r"}` {
		t.Fatalf("cancel: %d %s %s body=%q", code, r.Method, r.URL.Path, body)
	}
	if code, out := call(t, http.MethodPost, srv.URL+"/api/orders/missing/cancel", "", nil); code != http.StatusNotFound || out["error"] != "order not found" {
		t.Fatalf("cancel status not relayed: %d %v", code, out)
	}
	if code, out := call(t, http.MethodPut, srv.URL+"/api/chaos/payment", `{"failure_rate":0.5}`, nil); code != 200 || out["failure_rate"] != 0.5 {
		t.Fatalf("chaos: %d %v", code, out)
	}
}

func TestStatsAndDLQActions(t *testing.T) {
	srv, _, store := setup(t)
	code, out := call(t, http.MethodGet, srv.URL+"/api/stats", "", nil)
	if code != 200 || out["orders_by_status"].(map[string]any)["COMPLETED"] != float64(3) || out["dead_letters"].(map[string]any)["pending"] != float64(2) {
		t.Fatalf("stats: %d %v", code, out)
	}
	code, out = call(t, http.MethodGet, srv.URL+"/api/dlq?status=pending", "", nil)
	if code != 200 || len(out["dead_letters"].([]any)) != 2 {
		t.Fatalf("dlq list: %d %v", code, out)
	}
	if code, _ := call(t, http.MethodGet, srv.URL+"/api/dlq?status=weird", "", nil); code != http.StatusBadRequest {
		t.Fatalf("bad filter: %d", code)
	}
	code, out = call(t, http.MethodPost, srv.URL+"/api/dlq/1/replay", "", nil)
	if code != 200 || out["status"] != "replayed" {
		t.Fatalf("replay: %d %v", code, out)
	}
	if code, _ := call(t, http.MethodPost, srv.URL+"/api/dlq/1/replay", "", nil); code != http.StatusConflict {
		t.Fatalf("replay twice: %d", code)
	}
	if code, out := call(t, http.MethodPost, srv.URL+"/api/dlq/2/discard", "", nil); code != 200 || out["status"] != "discarded" {
		t.Fatalf("discard: %d %v", code, out)
	}
	if code, _ := call(t, http.MethodPost, srv.URL+"/api/dlq/99/discard", "", nil); code != http.StatusNotFound {
		t.Fatalf("missing: %d", code)
	}
	if code, _ := call(t, http.MethodPost, srv.URL+"/api/dlq/x/replay", "", nil); code != http.StatusBadRequest {
		t.Fatalf("bad id: %d", code)
	}
	counts, _ := store.Counts(context.Background())
	if counts[dlq.StatusPending] != 0 || counts[dlq.StatusReplayed] != 1 || counts[dlq.StatusDiscarded] != 1 {
		t.Fatalf("counts: %v", counts)
	}
}

// Stuck orders come from the order service, joined with the pending dead
// letters of each order.
func TestStuckJoinsDeadLetters(t *testing.T) {
	srv, up, store := setup(t)
	pending, err := store.List(context.Background(), dlq.Filter{Status: dlq.StatusPending})
	if err != nil || len(pending) != 2 || pending[0].OrderID == nil {
		t.Fatalf("pending = %+v %v", pending, err)
	}
	orderID := pending[0].OrderID.String()
	if err := store.Discard(context.Background(), pending[0].ID); err != nil { // only pending ones are listed
		t.Fatal(err)
	}
	up.mu.Lock()
	up.stuck = `{"orders":[{"id":"` + orderID + `","status":"RESERVED","stuck_reason":"overdue"},{"id":"` + uuid.NewString() + `","status":"PENDING"}]}`
	up.mu.Unlock()

	code, out := call(t, http.MethodGet, srv.URL+"/api/stuck?min_age=10s&limit=5&other=x", "", nil)
	if code != 200 {
		t.Fatalf("stuck: %d %v", code, out)
	}
	r, _ := up.last()
	if r.URL.Path != "/v1/orders/stuck" || r.URL.Query().Get("min_age") != "10s" || r.URL.Query().Get("limit") != "5" || r.URL.Query().Has("other") {
		t.Fatalf("forwarded %s?%s", r.URL.Path, r.URL.RawQuery)
	}
	orders := out["orders"].([]any)
	first, second := orders[0].(map[string]any), orders[1].(map[string]any)
	dl := first["dead_letters"].([]any)
	if first["stuck_reason"] != "overdue" || len(dl) != 1 {
		t.Fatalf("first = %v", first)
	}
	ref := dl[0].(map[string]any)
	if ref["id"] != float64(pending[1].ID) || ref["consumer"] != "payment" || ref["original_subject"] != messaging.CmdChargePayment || ref["error"] != "boom" {
		t.Fatalf("dead letter ref = %v", ref)
	}
	if l := second["dead_letters"].([]any); len(l) != 0 {
		t.Fatalf("unrelated order got dead letters %v", l)
	}
}

func TestUpstreamDown(t *testing.T) {
	pool := testutil.NewDB(t)
	srv := httptest.NewServer((&dashboard.Server{DLQ: &dlq.Store{Pool: pool}, OrdersURL: "http://127.0.0.1:1"}).Handler())
	defer srv.Close()
	if code, _ := call(t, http.MethodGet, srv.URL+"/api/orders", "", nil); code != http.StatusBadGateway {
		t.Fatalf("orders: %d", code)
	}
	if code, _ := call(t, http.MethodGet, srv.URL+"/api/stuck", "", nil); code != http.StatusBadGateway {
		t.Fatalf("stuck: %d", code)
	}
	code, out := call(t, http.MethodGet, srv.URL+"/api/stats", "", nil)
	if code != 200 || out["orders_error"] == nil || out["dead_letters"] == nil {
		t.Fatalf("stats should degrade: %d %v", code, out)
	}
	if code, _ := call(t, http.MethodGet, srv.URL+"/api/chaos/payment", "", nil); code != http.StatusNotImplemented {
		t.Fatalf("chaos without URL: %d", code)
	}
}

func TestConfigAndTracePropagation(t *testing.T) {
	testutil.Spans()
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	up := &upstream{}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)
	d := &dashboard.Server{DLQ: &dlq.Store{Pool: pool, Publisher: messaging.Publisher{JS: ns.JS}}, OrdersURL: upSrv.URL, TraceUIURL: "http://jaeger:16686/"}
	srv := httptest.NewServer(app.Trace(d.Handler()))
	t.Cleanup(srv.Close)

	if code, out := call(t, http.MethodGet, srv.URL+"/api/config", "", nil); code != 200 || out["trace_ui_url"] != "http://jaeger:16686" {
		t.Fatalf("config: %d %v", code, out)
	}
	// A traced request into the dashboard reaches the order service with
	// the same trace id.
	ctx, span := tracing.Tracer().Start(context.Background(), "browser")
	tp := tracing.Inject(ctx)
	span.End()
	call(t, http.MethodPost, srv.URL+"/api/orders", `{}`, tp)
	r, _ := up.last()
	got := tracing.TraceID(map[string]string{"traceparent": r.Header.Get("Traceparent")})
	if got != span.SpanContext().TraceID().String() {
		t.Fatalf("upstream trace %q, want %s", got, span.SpanContext().TraceID())
	}
}
