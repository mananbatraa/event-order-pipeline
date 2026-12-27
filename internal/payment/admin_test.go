package payment_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
	"github.com/mananbatraa/event-order-pipeline/internal/payment"
)

func TestAdminAPIShowsBreaker(t *testing.T) {
	gw := payment.NewFakeGateway(0, 0, 500_000)
	b := breaker.New(breaker.Config{MinCalls: 1, OpenMin: time.Hour, IsFailure: payment.IsOutage})
	guarded := payment.GuardedGateway{Gateway: gw, Breaker: b}
	mux := http.NewServeMux()
	payment.AdminAPI{Gateway: gw, Breaker: b}.Register(mux)
	do := func(method, body string) string {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, "/admin/gateway", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", method, rec.Code, rec.Body)
		}
		return strings.TrimSpace(rec.Body.String())
	}

	// A decline is an answer from a healthy gateway.
	if _, err := guarded.Charge(t.Context(), payment.ChargeRequest{IdempotencyKey: "a", AmountCents: 1, Token: payment.TokenDeclined}); err == nil {
		t.Fatal("charge not declined")
	}
	if got := do(http.MethodGet, ""); got != `{"failure_rate":0,"breaker":"closed"}` {
		t.Fatalf("healthy: %s", got)
	}
	if got := do(http.MethodPut, `{"failure_rate":1}`); got != `{"failure_rate":1,"breaker":"closed"}` {
		t.Fatalf("after PUT: %s", got)
	}
	if _, err := guarded.Void(t.Context(), "b"); err == nil {
		t.Fatal("void succeeded during the outage")
	}
	if got := do(http.MethodGet, ""); got != `{"failure_rate":1,"breaker":"open"}` {
		t.Fatalf("outage: %s", got)
	}
}
