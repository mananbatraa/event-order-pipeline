package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/consumer"
	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
)

// SagaConsumer is the durable consumer name of the orchestrator.
const SagaConsumer = "order-saga"

// SagaSubjects are the participant replies the orchestrator consumes.
var SagaSubjects = []string{"evt.inventory.>", "evt.payment.>", "evt.shipping.>"}

// Orchestrator applies participant replies to orders.
type Orchestrator struct {
	Pool      *pgxpool.Pool
	Store     *Store
	Deadlines Deadlines
	Logger    *slog.Logger
}

// Handle is the consumer.Handler for participant replies. The order row is
// locked for the duration so replies for one order apply one at a time.
func (h *Orchestrator) Handle(ctx context.Context, env messaging.Envelope) error {
	if !strings.HasPrefix(env.Type, "evt.") {
		return consumer.Permanent(fmt.Errorf("orchestrator cannot handle %s", env.Type))
	}
	var failure struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal(env.Data, &failure)
	ev := saga.Event{Type: env.Type, Reason: failure.Reason}

	_, err := inbox.Process(ctx, h.Pool, Schema, SagaConsumer, env, func(tx pgx.Tx) error {
		o, err := scanOrder(tx.QueryRow(ctx, "SELECT "+orderColumns+" FROM orders.orders WHERE id = $1 FOR UPDATE", env.OrderID))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return consumer.Permanent(fmt.Errorf("order %s: %w", env.OrderID, err))
			}
			return err
		}
		from := o.Status
		dec := saga.Apply(o.SagaState(), ev)
		msgID := env.ID
		if dec.Ignored {
			h.logger().Info("saga event ignored", "order_id", o.ID, "event", env.Type, "why", dec.Why)
			return appendHistory(ctx, tx, o.ID, &from, from, env.Type, &msgID, "ignored: "+dec.Why)
		}
		return applyDecision(ctx, tx, h.Deadlines, o, dec, env, &msgID, false)
	})
	return err
}

func (h *Orchestrator) logger() *slog.Logger {
	if h.Logger == nil {
		return slog.Default()
	}
	return h.Logger
}
