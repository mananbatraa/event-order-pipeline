package inbox

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
)

// Pruner deletes inbox rows once their message can no longer be redelivered,
// so the inbox stays bounded instead of growing by one row per message
// forever.
//
// An inbox row is what makes a redelivery harmless, so deleting it is only
// safe after the last possible duplicate. Duplicates come from three places:
// JetStream redelivery (bounded by the stream's max age, because a message
// that has aged out of the stream cannot be redelivered), a relay re-publish
// after a lost ack (caught by the broker's dedupe window, or redelivered
// within the stream's max age), and DLQ replay (unbounded: an operator can
// replay a dead letter weeks later). Retention must therefore be at least the
// stream's max age, which config enforces, and a row whose message still has
// a pending dead letter for the same consumer is never deleted.
//
// Rows are deleted oldest first in batches of BatchSize, each in its own short
// transaction, so pruning never holds locks or produces WAL in one large
// burst. A transaction-scoped advisory lock per schema makes replicas of a
// service take turns instead of fighting over the same rows.
type Pruner struct {
	Pool   *pgxpool.Pool
	Schema string
	// Retention is how long an inbox row is kept after processing; 0
	// disables pruning.
	Retention time.Duration
	// Interval between prune passes (default 5m).
	Interval time.Duration
	// BatchSize is the most rows one delete removes (default 1000).
	BatchSize int
	Logger    *slog.Logger
	// OnPruned, if set, is called with the number of rows each pass deleted.
	OnPruned func(n int64)
}

func (p *Pruner) defaults() {
	if p.Interval <= 0 {
		p.Interval = 5 * time.Minute
	}
	if p.BatchSize <= 0 {
		p.BatchSize = 1000
	}
	if p.Logger == nil {
		p.Logger = slog.Default()
	}
}

func (p *Pruner) lockKey() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("inbox-pruner:" + p.Schema))
	return int64(h.Sum64() & 0x7fffffffffffffff) //nolint:gosec // masked to a positive int64
}

// Run prunes every Interval until ctx is cancelled. It returns immediately
// when Retention is 0.
func (p *Pruner) Run(ctx context.Context) error {
	p.defaults()
	if !db.ValidSchema(p.Schema) {
		return fmt.Errorf("inbox pruner: invalid schema %q", p.Schema)
	}
	if p.Retention <= 0 {
		return nil
	}
	log := p.Logger.With("component", "inbox-pruner", "schema", p.Schema)
	for {
		n, err := p.Prune(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Warn("inbox prune failed", "err", err, "deleted", n)
		} else if n > 0 {
			log.Info("inbox pruned", "deleted", n, "retention", p.Retention.String())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(p.Interval):
		}
	}
}

// Prune deletes every eligible row, one batch at a time, and returns how many
// it deleted. If another replica holds the schema's prune lock it returns 0:
// that replica is doing the work.
func (p *Pruner) Prune(ctx context.Context) (int64, error) {
	p.defaults()
	if p.Retention <= 0 {
		return 0, nil
	}
	var total int64
	defer func() {
		if p.OnPruned != nil && total > 0 {
			p.OnPruned(total)
		}
	}()
	for {
		n, locked, err := p.pruneBatch(ctx)
		total += n
		if err != nil || !locked || n < int64(p.BatchSize) {
			return total, err
		}
	}
}

// pruneBatch deletes at most BatchSize of the oldest eligible rows. locked is
// false when another session holds the prune lock.
func (p *Pruner) pruneBatch(ctx context.Context) (n int64, locked bool, err error) {
	inboxTable := db.Table(p.Schema, "inbox")
	err = pgx.BeginFunc(ctx, p.Pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", p.lockKey()).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return nil
		}
		// The cutoff uses the database clock, like processed_at's default,
		// so service clock skew cannot shorten the window.
		tag, err := tx.Exec(ctx, `DELETE FROM `+inboxTable+` AS i
			USING (
				SELECT consumer, message_id FROM `+inboxTable+` AS c
				WHERE c.processed_at < now() - make_interval(secs => $1)
				  AND NOT EXISTS (
					SELECT 1 FROM ops.dead_letters d
					WHERE d.status = 'pending' AND d.message_id = c.message_id AND d.consumer = c.consumer)
				ORDER BY c.processed_at
				LIMIT $2
			) AS old
			WHERE i.consumer = old.consumer AND i.message_id = old.message_id`,
			p.Retention.Seconds(), p.BatchSize)
		if err != nil {
			return fmt.Errorf("prune %s: %w", inboxTable, err)
		}
		n = tag.RowsAffected()
		return nil
	})
	return n, locked, err
}
