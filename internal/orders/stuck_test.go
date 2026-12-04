package orders

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestStuckOrders(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	store := &Store{Pool: pool, Deadlines: Deadlines{Step: time.Hour}}
	place := func() uuid.UUID {
		o, _, err := store.PlaceOrder(ctx, req(), "")
		if err != nil {
			t.Fatal(err)
		}
		return o.ID
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	overdueLong, overdueShort, timedOut, idle, fresh, done := place(), place(), place(), place(), place(), place()
	setStatus(t, store, overdueLong, saga.Reserved, []string{}, time.Now().Add(-time.Minute))
	setStatus(t, store, overdueShort, saga.Pending, []string{}, time.Now().Add(-time.Second))
	setStatus(t, store, timedOut, saga.Compensating, []string{"release_inventory"}, time.Now().Add(time.Hour))
	exec("UPDATE orders.orders SET timeouts = 2 WHERE id = $1", timedOut)
	exec("UPDATE orders.orders SET updated_at = now() - interval '5 minutes' WHERE id = $1", idle)
	setStatus(t, store, done, saga.Completed, []string{}, nil)
	exec("UPDATE orders.orders SET updated_at = now() - interval '1 hour' WHERE id = $1", done) // terminal: never stuck

	got, err := store.Stuck(ctx, StuckFilter{MinAge: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		id     uuid.UUID
		reason string
	}{{overdueLong, StuckOverdue}, {overdueShort, StuckOverdue}, {timedOut, StuckTimedOut}, {idle, StuckNoProgress}}
	if len(got) != len(want) {
		t.Fatalf("got %d stuck orders, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		if got[i].ID != w.id || got[i].Reason != w.reason {
			t.Errorf("#%d = %s (%s), want %s (%s)", i, got[i].ID, got[i].Reason, w.id, w.reason)
		}
	}
	if o := got[0].OverdueSeconds; o < 55 || o > 120 {
		t.Errorf("overdue seconds = %v, want about 60", o)
	}
	if got[2].OverdueSeconds != 0 {
		t.Errorf("not-overdue order has overdue seconds %v", got[2].OverdueSeconds)
	}
	if s := got[3].StuckForSeconds; s < 295 || s > 400 {
		t.Errorf("stuck for %v s, want about 300", s)
	}
	for _, so := range got {
		if so.ID == fresh || so.ID == done {
			t.Errorf("%s should not be stuck", so.ID)
		}
	}

	// A smaller minimum age includes the fresh order too; the limit applies.
	got, _ = store.Stuck(ctx, StuckFilter{MinAge: time.Nanosecond, Limit: 10})
	if len(got) != 5 {
		t.Errorf("with a tiny min age got %d, want 5", len(got))
	}
	got, _ = store.Stuck(ctx, StuckFilter{MinAge: time.Minute, Limit: 1})
	if len(got) != 1 || got[0].ID != overdueLong {
		t.Errorf("limit 1 = %+v", got)
	}
}

func TestStuckAPI(t *testing.T) {
	pool := testutil.NewDB(t)
	store := &Store{Pool: pool, Deadlines: Deadlines{Step: time.Hour}}
	o, _, err := store.PlaceOrder(context.Background(), req(), "")
	if err != nil {
		t.Fatal(err)
	}
	setStatus(t, store, o.ID, saga.Reserved, []string{}, time.Now().Add(-time.Second))
	mux := http.NewServeMux()
	(&API{Store: store, Logger: slog.New(slog.DiscardHandler)}).Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for q, code := range map[string]int{
		"": 200, "?min_age=10s&limit=5": 200, "?min_age=abc": 400, "?min_age=-1s": 400, "?min_age=48h": 400,
		"?limit=0": 400, "?limit=101": 400, "?limit=x": 400,
	} {
		resp, err := http.Get(srv.URL + "/v1/orders/stuck" + q)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Orders []map[string]any `json:"orders"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != code {
			t.Errorf("%q: status %d, want %d", q, resp.StatusCode, code)
		}
		if code == 200 && (len(body.Orders) != 1 || body.Orders[0]["id"] != o.ID.String() || body.Orders[0]["stuck_reason"] != StuckOverdue ||
			body.Orders[0]["status"] != "RESERVED") {
			t.Errorf("%q: body %+v", q, body)
		}
	}
}
