// Package orders is the order service: the public HTTP API, order storage
// and the saga orchestrator that drives each order through inventory,
// payment and shipping.
package orders

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
)

// Order is an order and its saga state.
type Order struct {
	ID                   uuid.UUID   `json:"id"`
	CustomerID           string      `json:"customer_id"`
	Status               saga.Status `json:"status"`
	TotalCents           int64       `json:"total_cents"`
	Currency             string      `json:"currency"`
	ShipCountry          string      `json:"ship_country"`
	PaymentToken         string      `json:"-"`
	FailureReason        string      `json:"failure_reason,omitempty"`
	PendingCompensations []string    `json:"pending_compensations"`
	Version              int         `json:"version"`
	CreatedAt            time.Time   `json:"created_at"`
	UpdatedAt            time.Time   `json:"updated_at"`
	DeadlineAt           *time.Time  `json:"deadline_at,omitempty"` // nil once terminal
	Timeouts             int         `json:"timeouts"`              // deadlines that passed
	// TraceID is the OpenTelemetry trace that follows this order through
	// every service ("" when the placing request was not traced).
	TraceID      string            `json:"trace_id,omitempty"`
	traceContext map[string]string // W3C headers of the placing request
	Items        []Item            `json:"items"`
	History      []HistoryEntry    `json:"history,omitempty"`
}

// Item is one order line.
type Item struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

// HistoryEntry is one saga transition (or ignored event).
type HistoryEntry struct {
	FromStatus *string    `json:"from_status"`
	ToStatus   string     `json:"to_status"`
	EventType  string     `json:"event_type"`
	MessageID  *uuid.UUID `json:"message_id,omitempty"`
	Detail     string     `json:"detail,omitempty"`
	At         time.Time  `json:"at"`
}

// SagaState extracts the state machine's view of the order.
func (o *Order) SagaState() saga.State {
	pending := make([]saga.Compensation, 0, len(o.PendingCompensations))
	for _, p := range o.PendingCompensations {
		pending = append(pending, saga.Compensation(p))
	}
	return saga.State{Status: o.Status, Pending: pending, Reason: o.FailureReason}
}

// MessageItems converts the items to the wire contract.
func (o *Order) MessageItems() []messaging.OrderItem {
	out := make([]messaging.OrderItem, len(o.Items))
	for i, it := range o.Items {
		out[i] = messaging.OrderItem{SKU: it.SKU, Quantity: it.Quantity, UnitPriceCents: it.UnitPriceCents}
	}
	return out
}

// PlaceOrderRequest is the body of POST /v1/orders.
type PlaceOrderRequest struct {
	CustomerID   string `json:"customer_id"`
	Currency     string `json:"currency"`
	ShipCountry  string `json:"ship_country"`
	PaymentToken string `json:"payment_token"`
	Items        []Item `json:"items"`
}

// Limits on order requests.
const (
	MaxItems         = 50
	MaxQuantity      = 1000
	MaxUnitPrice     = 100_000_000 // $1M in cents
	maxCustomerIDLen = 100
)

var (
	currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)
	countryRe  = regexp.MustCompile(`^[A-Z]{2}$`)
	skuRe      = regexp.MustCompile(`^[A-Z0-9][A-Z0-9_-]{0,63}$`)
)

// ValidationError lists every problem with a request.
type ValidationError struct{ Problems []string }

func (e *ValidationError) Error() string { return "invalid order: " + strings.Join(e.Problems, "; ") }

// ErrIdempotencyConflict means an Idempotency-Key was reused with a different
// request body.
var ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")

// ErrNotFound means the order does not exist.
var ErrNotFound = errors.New("order not found")

// Normalize upper-cases codes and trims strings, then validates.
func (r *PlaceOrderRequest) Normalize() error {
	r.CustomerID = strings.TrimSpace(r.CustomerID)
	r.Currency = strings.ToUpper(strings.TrimSpace(r.Currency))
	r.ShipCountry = strings.ToUpper(strings.TrimSpace(r.ShipCountry))
	r.PaymentToken = strings.TrimSpace(r.PaymentToken)
	var p []string
	if r.CustomerID == "" || len(r.CustomerID) > maxCustomerIDLen {
		p = append(p, fmt.Sprintf("customer_id must be 1-%d characters", maxCustomerIDLen))
	}
	if !currencyRe.MatchString(r.Currency) {
		p = append(p, "currency must be a 3-letter ISO code")
	}
	if !countryRe.MatchString(r.ShipCountry) {
		p = append(p, "ship_country must be a 2-letter ISO code")
	}
	if r.PaymentToken == "" {
		p = append(p, "payment_token is required")
	}
	if len(r.Items) == 0 || len(r.Items) > MaxItems {
		p = append(p, fmt.Sprintf("items must have 1-%d lines", MaxItems))
	}
	seen := map[string]bool{}
	for i := range r.Items {
		it := &r.Items[i]
		it.SKU = strings.ToUpper(strings.TrimSpace(it.SKU))
		if !skuRe.MatchString(it.SKU) {
			p = append(p, fmt.Sprintf("items[%d].sku is invalid", i))
		} else if seen[it.SKU] {
			p = append(p, fmt.Sprintf("items[%d].sku %s is duplicated; combine the quantities", i, it.SKU))
		}
		seen[it.SKU] = true
		if it.Quantity < 1 || it.Quantity > MaxQuantity {
			p = append(p, fmt.Sprintf("items[%d].quantity must be 1-%d", i, MaxQuantity))
		}
		if it.UnitPriceCents < 0 || it.UnitPriceCents > MaxUnitPrice {
			p = append(p, fmt.Sprintf("items[%d].unit_price_cents must be 0-%d", i, MaxUnitPrice))
		}
	}
	if len(p) > 0 {
		return &ValidationError{Problems: p}
	}
	return nil
}

// Total is the order total in cents. Inputs are bounded by Normalize so it
// cannot overflow.
func (r *PlaceOrderRequest) Total() int64 {
	var t int64
	for _, it := range r.Items {
		t += int64(it.Quantity) * it.UnitPriceCents
	}
	return t
}

// Hash fingerprints a normalized request for idempotency-key reuse checks.
func (r *PlaceOrderRequest) Hash() string {
	b, _ := json.Marshal(r)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
