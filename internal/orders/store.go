package orders

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Schema is the order service's Postgres schema.
const Schema = "orders"

const orderColumns = `id, customer_id, status, total_cents, currency, ship_country, payment_token,
	COALESCE(failure_reason, ''), pending_compensations, version, created_at, updated_at, deadline_at, timeouts, trace_context`

// Store persists orders.
type Store struct {
	Pool      *pgxpool.Pool
	Deadlines Deadlines
	Hooks     Hooks
}

func scanOrder(row pgx.Row) (*Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.CustomerID, &o.Status, &o.TotalCents, &o.Currency, &o.ShipCountry, &o.PaymentToken,
		&o.FailureReason, &o.PendingCompensations, &o.Version, &o.CreatedAt, &o.UpdatedAt, &o.DeadlineAt, &o.Timeouts, &o.traceContext)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if o.PendingCompensations == nil {
		o.PendingCompensations = []string{}
	}
	o.TraceID = tracing.TraceID(o.traceContext)
	return &o, nil
}

func loadItems(ctx context.Context, q db.Querier, o *Order) error {
	rows, err := q.Query(ctx, "SELECT sku, quantity, unit_price_cents FROM orders.order_items WHERE order_id = $1 ORDER BY sku", o.ID)
	if err != nil {
		return err
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Item, error) {
		var it Item
		err := r.Scan(&it.SKU, &it.Quantity, &it.UnitPriceCents)
		return it, err
	})
	if err != nil {
		return err
	}
	o.Items = items
	return nil
}

// PlaceOrder stores a new order, its first history entry and the saga's
// first command in one transaction. With an idempotency key, a retry of the
// same request returns the original order (created=false).
func (s *Store) PlaceOrder(ctx context.Context, req PlaceOrderRequest, idemKey string) (o *Order, created bool, err error) {
	if err := req.Normalize(); err != nil {
		return nil, false, err
	}
	hash := req.Hash()
	if idemKey != "" {
		if o, err := s.byIdempotencyKey(ctx, idemKey, hash); err == nil || !errors.Is(err, ErrNotFound) {
			return o, false, err
		}
	}

	id := uuid.New()
	traceContext := tracing.Inject(ctx)
	if traceContext == nil {
		traceContext = map[string]string{}
	}
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var key, rh any
		if idemKey != "" {
			key, rh = idemKey, hash
		}
		start := saga.Start()
		if _, err := tx.Exec(ctx, `INSERT INTO orders.orders
			(id, customer_id, status, total_cents, currency, ship_country, payment_token, idempotency_key, request_hash, deadline_at, trace_context)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
			id, req.CustomerID, start.Next.Status, req.Total(), req.Currency, req.ShipCountry, req.PaymentToken, key, rh,
			s.Deadlines.deadline(start.Next.Status), traceContext); err != nil {
			return err
		}
		for _, it := range req.Items {
			if _, err := tx.Exec(ctx, "INSERT INTO orders.order_items (order_id, sku, quantity, unit_price_cents) VALUES ($1, $2, $3, $4)",
				id, it.SKU, it.Quantity, it.UnitPriceCents); err != nil {
				return err
			}
		}
		if err := appendHistory(ctx, tx, id, nil, start.Next.Status, "order.placed", nil, ""); err != nil {
			return err
		}
		o, err = s.get(ctx, tx, id)
		if err != nil {
			return err
		}
		created, err := messaging.New(messaging.EvtOrderCreated, id, messaging.OrderCreated{
			CustomerID: o.CustomerID, TotalCents: o.TotalCents, Currency: o.Currency, Items: o.MessageItems(), ShipCountry: o.ShipCountry,
		})
		if err != nil {
			return err
		}
		cmds, err := BuildCommands(o, start.Commands, created)
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, Schema, append([]messaging.Envelope{created}, cmds...)...)
	})
	if err != nil {
		if idemKey != "" && db.IsUniqueViolation(err, "orders_idempotency_key_key") {
			// A concurrent request with the same key won the race.
			o, err := s.byIdempotencyKey(ctx, idemKey, hash)
			return o, false, err
		}
		return nil, false, fmt.Errorf("place order: %w", err)
	}
	s.Hooks.placed()
	return o, true, nil
}

func (s *Store) byIdempotencyKey(ctx context.Context, key, hash string) (*Order, error) {
	var id uuid.UUID
	var storedHash string
	err := s.Pool.QueryRow(ctx, "SELECT id, request_hash FROM orders.orders WHERE idempotency_key = $1", key).Scan(&id, &storedHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if storedHash != hash {
		return nil, ErrIdempotencyConflict
	}
	return s.Get(ctx, id)
}

func (s *Store) get(ctx context.Context, q db.Querier, id uuid.UUID) (*Order, error) {
	o, err := scanOrder(q.QueryRow(ctx, "SELECT "+orderColumns+" FROM orders.orders WHERE id = $1", id))
	if err != nil {
		return nil, err
	}
	return o, loadItems(ctx, q, o)
}

// Get returns an order with its items and history.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (*Order, error) {
	o, err := s.get(ctx, s.Pool, id)
	if err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `SELECT from_status, to_status, event_type, message_id, COALESCE(detail, ''), at
		FROM orders.order_history WHERE order_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	o.History, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (HistoryEntry, error) {
		var h HistoryEntry
		err := r.Scan(&h.FromStatus, &h.ToStatus, &h.EventType, &h.MessageID, &h.Detail, &h.At)
		return h, err
	})
	return o, err
}

// ListFilter selects orders for List.
type ListFilter struct {
	Status saga.Status // empty for all
	Limit  int
}

// List returns the newest orders first, without items or history.
func (s *Store) List(ctx context.Context, f ListFilter) ([]*Order, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}
	rows, err := s.Pool.Query(ctx, "SELECT "+orderColumns+` FROM orders.orders
		WHERE ($1 = '' OR status = $1) ORDER BY created_at DESC, id LIMIT $2`, string(f.Status), f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*Order{}
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		o.Items = []Item{}
		out = append(out, o)
	}
	return out, rows.Err()
}

// CountByStatus returns how many orders are in each status.
func (s *Store) CountByStatus(ctx context.Context) (map[saga.Status]int64, error) {
	rows, err := s.Pool.Query(ctx, "SELECT status, count(*) FROM orders.orders GROUP BY status")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[saga.Status]int64{}
	for _, st := range saga.AllStatuses {
		out[st] = 0
	}
	for rows.Next() {
		var st saga.Status
		var n int64
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out[st] = n
	}
	return out, rows.Err()
}

func appendHistory(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, from *saga.Status, to saga.Status, eventType string, msgID *uuid.UUID, detail string) error {
	var fromV any
	if from != nil {
		fromV = string(*from)
	}
	var detailV any
	if detail != "" {
		detailV = detail
	}
	_, err := tx.Exec(ctx, `INSERT INTO orders.order_history (order_id, from_status, to_status, event_type, message_id, detail)
		VALUES ($1, $2, $3, $4, $5, $6)`, orderID, fromV, string(to), eventType, msgID, detailV)
	return err
}
