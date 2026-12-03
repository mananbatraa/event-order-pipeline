// Package inbox makes message handlers idempotent: a handler's effects and
// the record that the message was processed commit in one transaction, so a
// redelivered message is recognised and skipped.
package inbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
)

// Process runs fn in a transaction that first claims (consumer, env.ID) in
// schema's inbox. It returns false without calling fn when the message was
// already processed. A concurrent duplicate blocks on the primary key until
// the first transaction finishes, then sees the conflict.
func Process(ctx context.Context, pool *pgxpool.Pool, schema, consumer string, env messaging.Envelope, fn func(pgx.Tx) error) (bool, error) {
	processed := false
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "INSERT INTO "+db.Table(schema, "inbox")+
			" (consumer, message_id, message_type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
			consumer, env.ID, env.Type)
		if err != nil {
			return fmt.Errorf("claim inbox: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		if err := fn(tx); err != nil {
			return err
		}
		processed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return processed, nil
}

// Seen reports whether consumer already processed env. Handlers that call an
// external system before opening their transaction use it as a fast path.
func Seen(ctx context.Context, pool *pgxpool.Pool, schema, consumer string, env messaging.Envelope) (bool, error) {
	var ok bool
	err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+db.Table(schema, "inbox")+
		" WHERE consumer = $1 AND message_id = $2)", consumer, env.ID).Scan(&ok)
	return ok, err
}
