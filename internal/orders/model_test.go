package orders

import (
	"errors"
	"strings"
	"testing"
)

func validRequest() PlaceOrderRequest {
	return PlaceOrderRequest{
		CustomerID: " cust-1 ", Currency: "usd", ShipCountry: "us", PaymentToken: "tok_visa",
		Items: []Item{{SKU: "sku-mouse", Quantity: 2, UnitPriceCents: 1999}, {SKU: "SKU-KEYBOARD", Quantity: 1, UnitPriceCents: 4999}},
	}
}

func TestNormalizeValid(t *testing.T) {
	r := validRequest()
	if err := r.Normalize(); err != nil {
		t.Fatal(err)
	}
	if r.CustomerID != "cust-1" || r.Currency != "USD" || r.ShipCountry != "US" || r.Items[0].SKU != "SKU-MOUSE" {
		t.Fatalf("not normalized: %+v", r)
	}
	if r.Total() != 2*1999+4999 {
		t.Fatalf("Total = %d", r.Total())
	}
}

func TestNormalizeCollectsAllProblems(t *testing.T) {
	r := PlaceOrderRequest{
		Currency: "dollars", ShipCountry: "USA",
		Items: []Item{{SKU: "bad sku!", Quantity: 0, UnitPriceCents: -1}, {SKU: "A", Quantity: MaxQuantity + 1}, {SKU: "a", Quantity: 1}},
	}
	err := r.Normalize()
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("err = %v", err)
	}
	joined := strings.Join(ve.Problems, "\n")
	for _, want := range []string{"customer_id", "currency", "ship_country", "payment_token", "items[0].sku", "items[0].quantity",
		"items[0].unit_price_cents", "items[1].quantity", "items[2].sku A is duplicated"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing problem %q in:\n%s", want, joined)
		}
	}
}

func TestNormalizeItemCount(t *testing.T) {
	r := validRequest()
	r.Items = nil
	if err := r.Normalize(); err == nil {
		t.Fatal("empty items accepted")
	}
	r = validRequest()
	r.Items = make([]Item, MaxItems+1)
	for i := range r.Items {
		r.Items[i] = Item{SKU: "SKU-" + strings.Repeat("X", i%5) + string(rune('A'+i%26)) + string(rune('A'+i/26)), Quantity: 1}
	}
	if err := r.Normalize(); err == nil || !strings.Contains(err.Error(), "items must have") {
		t.Fatalf("too many items: %v", err)
	}
}

func TestHashStableAndSensitive(t *testing.T) {
	a, b := validRequest(), validRequest()
	_ = a.Normalize()
	_ = b.Normalize()
	if a.Hash() != b.Hash() {
		t.Fatal("same request, different hash")
	}
	b.Items[0].Quantity++
	if a.Hash() == b.Hash() {
		t.Fatal("different request, same hash")
	}
}
