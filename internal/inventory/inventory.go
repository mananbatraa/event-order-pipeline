// Package inventory is the inventory participant: it reserves stock for an
// order and releases it as a compensation.
package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
)

// Schema and consumer name.
const (
	Schema   = "inventory"
	Consumer = "inventory"
)

// Subjects consumed.
var Subjects = []string{"cmd.inventory.>"}

// Rejection reasons.
const (
	ReasonInsufficientStock = "insufficient_stock"
	ReasonUnknownSKU        = "unknown_sku"
	ReasonOrderCancelled    = "order_cancelled"
)

// Service handles inventory commands.
type Service struct {
	Pool   *pgxpool.Pool
	Logger *slog.Logger
}

// Handle is the consumer.Handler.
func (s *Service) Handle(ctx context.Context, env messaging.Envelope) error {
	switch env.Type {
	case messaging.CmdReserveInventory:
		var cmd messaging.ReserveInventory
		if err := env.DecodeData(&cmd); err != nil {
			return consumer.Permanent(err)
		}
		_, err := inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error { return s.reserve(ctx, tx, env, cmd) })
		return err
	case messaging.CmdReleaseInventory:
		_, err := inbox.Process(ctx, s.Pool, Schema, Consumer, env, func(tx pgx.Tx) error { return s.release(ctx, tx, env) })
		return err
	default:
		return consumer.Permanent(fmt.Errorf("inventory cannot handle %s", env.Type))
	}
}

func (s *Service) reserve(ctx context.Context, tx pgx.Tx, env messaging.Envelope, cmd messaging.ReserveInventory) error {
	// A reservation already exists (e.g. the command was replayed with a new
	// message id): answer with the recorded outcome.
	var status, reason string
	err := tx.QueryRow(ctx, "SELECT status, COALESCE(reason, '') FROM inventory.reservations WHERE order_id = $1", env.OrderID).Scan(&status, &reason)
	switch {
	case err == nil:
		switch status {
		case "rejected":
			return reply(ctx, tx, env, messaging.EvtInventoryRejected, messaging.InventoryRejected{Reason: reason})
		case "released":
			// The saga already gave up on this order (this command arrived
			// late): never hold stock for it.
			return reply(ctx, tx, env, messaging.EvtInventoryRejected, messaging.InventoryRejected{Reason: ReasonOrderCancelled})
		}
		return reply(ctx, tx, env, messaging.EvtInventoryReserved, messaging.InventoryReserved(cmd))
	case !errors.Is(err, pgx.ErrNoRows):
		return err
	}

	items, err := json.Marshal(cmd.Items)
	if err != nil {
		return consumer.Permanent(err)
	}
	rejectSKU, rejectReason, err := takeStock(ctx, tx, cmd.Items)
	if err != nil {
		return err
	}
	if rejectReason != "" {
		if _, err := tx.Exec(ctx, "INSERT INTO inventory.reservations (order_id, status, items, reason) VALUES ($1, 'rejected', $2, $3)",
			env.OrderID, items, rejectReason+": "+rejectSKU); err != nil {
			return err
		}
		return reply(ctx, tx, env, messaging.EvtInventoryRejected, messaging.InventoryRejected{Reason: rejectReason + ": " + rejectSKU, SKU: rejectSKU})
	}
	if _, err := tx.Exec(ctx, "INSERT INTO inventory.reservations (order_id, status, items) VALUES ($1, 'reserved', $2)", env.OrderID, items); err != nil {
		return err
	}
	return reply(ctx, tx, env, messaging.EvtInventoryReserved, messaging.InventoryReserved(cmd))
}

// takeStock decrements every line inside a savepoint, in SKU order so
// concurrent reservations lock rows in the same order and cannot deadlock.
// If any line cannot be satisfied the savepoint is rolled back and the
// offending SKU and reason are returned.
func takeStock(ctx context.Context, tx pgx.Tx, items []messaging.OrderItem) (sku, reason string, err error) {
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(a, b messaging.OrderItem) int { return strings.Compare(a.SKU, b.SKU) })
	sp, err := tx.Begin(ctx)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = sp.Rollback(ctx) }()
	for _, it := range sorted {
		if it.Quantity <= 0 {
			return "", "", consumer.Permanent(fmt.Errorf("invalid quantity %d for %s", it.Quantity, it.SKU))
		}
		tag, err := sp.Exec(ctx, `UPDATE inventory.stock SET available = available - $2, reserved = reserved + $2
			WHERE sku = $1 AND available >= $2`, it.SKU, it.Quantity)
		if err != nil {
			return "", "", err
		}
		if tag.RowsAffected() == 1 {
			continue
		}
		var exists bool
		if err := sp.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM inventory.stock WHERE sku = $1)", it.SKU).Scan(&exists); err != nil {
			return "", "", err
		}
		if exists {
			return it.SKU, ReasonInsufficientStock, nil
		}
		return it.SKU, ReasonUnknownSKU, nil
	}
	return "", "", sp.Commit(ctx)
}

func (s *Service) release(ctx context.Context, tx pgx.Tx, env messaging.Envelope) error {
	var status string
	var raw []byte
	err := tx.QueryRow(ctx, "SELECT status, items FROM inventory.reservations WHERE order_id = $1 FOR UPDATE", env.OrderID).Scan(&status, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		// Nothing held yet: leave a tombstone so a late reserve for this
		// order is refused, and confirm so the saga can finish compensating.
		if _, err := tx.Exec(ctx, "INSERT INTO inventory.reservations (order_id, status, items, reason) VALUES ($1, 'released', '[]', $2)",
			env.OrderID, "released before reservation"); err != nil {
			return err
		}
		return reply(ctx, tx, env, messaging.EvtInventoryReleased, messaging.InventoryReleased{Released: false})
	}
	if err == nil && status != "reserved" {
		return reply(ctx, tx, env, messaging.EvtInventoryReleased, messaging.InventoryReleased{Released: false})
	}
	if err != nil {
		return err
	}
	var items []messaging.OrderItem
	if err := json.Unmarshal(raw, &items); err != nil {
		return consumer.Permanent(fmt.Errorf("corrupt reservation items: %w", err))
	}
	slices.SortFunc(items, func(a, b messaging.OrderItem) int { return strings.Compare(a.SKU, b.SKU) })
	for _, it := range items {
		if _, err := tx.Exec(ctx, `UPDATE inventory.stock SET available = available + $2, reserved = reserved - $2 WHERE sku = $1`,
			it.SKU, it.Quantity); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE inventory.reservations SET status = 'released', updated_at = now() WHERE order_id = $1", env.OrderID); err != nil {
		return err
	}
	return reply(ctx, tx, env, messaging.EvtInventoryReleased, messaging.InventoryReleased{Released: true})
}

func reply(ctx context.Context, tx pgx.Tx, cause messaging.Envelope, typ string, data any) error {
	env, err := cause.Reply(typ, data)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, Schema, env)
}

// Level is a stock row (for tests and the dashboard).
type Level struct {
	SKU       string `json:"sku"`
	Available int    `json:"available"`
	Reserved  int    `json:"reserved"`
}

// Levels returns every stock row.
func Levels(ctx context.Context, pool *pgxpool.Pool) ([]Level, error) {
	rows, err := pool.Query(ctx, "SELECT sku, available, reserved FROM inventory.stock ORDER BY sku")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Level])
}
