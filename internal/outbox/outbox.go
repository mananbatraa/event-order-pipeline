// Package outbox implements the transactional outbox: messages are inserted in
// the same database transaction as the state change that produced them, and a
// relay publishes them to JetStream afterwards. A message therefore exists if
// and only if its transaction committed, and it is delivered at least once.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Channel is the LISTEN/NOTIFY channel that wakes the relay of schema.
func Channel(schema string) string { return "outbox_" + schema }

// Enqueue writes envelopes to schema's outbox inside tx and notifies the
// relay. The notification is only delivered if tx commits. ctx's trace
// context is stored in the row headers, so the relay's publish span (and
// everything downstream) joins the trace of the work that produced it.
func Enqueue(ctx context.Context, tx pgx.Tx, schema string, envs ...messaging.Envelope) error {
	if len(envs) == 0 {
		return nil
	}
	table := db.Table(schema, "outbox")
	traceHeaders := tracing.Inject(ctx)
	if traceHeaders == nil {
		traceHeaders = map[string]string{}
	}
	for _, env := range envs {
		body, err := env.Marshal()
		if err != nil {
			return fmt.Errorf("encode %s: %w", env.Type, err)
		}
		headers, err := json.Marshal(traceHeaders)
		if err != nil {
			return fmt.Errorf("encode headers: %w", err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO "+table+" (message_id, subject, body, headers) VALUES ($1, $2, $3, $4)",
			env.ID, env.Type, body, headers); err != nil {
			return fmt.Errorf("insert outbox %s: %w", env.Type, err)
		}
	}
	if _, err := tx.Exec(ctx, "SELECT pg_notify($1, '')", Channel(schema)); err != nil {
		return fmt.Errorf("notify relay: %w", err)
	}
	return nil
}
