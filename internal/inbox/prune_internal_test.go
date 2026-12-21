package inbox

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// While another session holds the schema's prune lock, Prune leaves the rows
// to it instead of blocking or deleting the same rows twice.
func TestPruneYieldsToLockHolder(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO orders.inbox (consumer, message_id, message_type, processed_at)
		VALUES ('order-saga', gen_random_uuid(), 'evt.payment.succeeded', now() - interval '30 days')`); err != nil {
		t.Fatal(err)
	}
	p := &Pruner{Pool: pool, Schema: "orders", Retention: 14 * 24 * time.Hour}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", p.lockKey()); err != nil {
			return err
		}
		n, err := p.Prune(ctx)
		if err != nil || n != 0 {
			t.Fatalf("Prune while locked = %d, %v", n, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := p.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("Prune after unlock = %d, %v", n, err)
	}
	if (&Pruner{Schema: "orders"}).lockKey() == (&Pruner{Schema: "payments"}).lockKey() {
		t.Fatal("schemas share a prune lock")
	}
}
