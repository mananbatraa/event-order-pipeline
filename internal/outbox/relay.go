package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Publisher sends one message to the broker. msgID must be used for broker
// side de-duplication.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte, headers map[string]string) error
}

// Relay moves committed outbox rows to the broker in insertion order.
//
// Only one relay per schema publishes at a time: it holds a session advisory
// lock for as long as it is active, and standbys poll for the lock. This keeps
// per-schema publish order equal to commit order (SKIP LOCKED workers in
// parallel would reorder). If the active relay dies its connection closes,
// Postgres drops the lock and a standby takes over.
type Relay struct {
	Pool         *pgxpool.Pool
	Schema       string
	Publisher    Publisher
	Logger       *slog.Logger
	BatchSize    int
	PollInterval time.Duration
	// Retention is how long published rows are kept; 0 keeps them forever.
	Retention time.Duration

	// OnPublished, if set, is called after each batch is marked published.
	OnPublished func(n int)
}

func (r *Relay) lockKey() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("outbox-relay:" + r.Schema))
	return int64(h.Sum64() & 0x7fffffffffffffff) //nolint:gosec // masked to a positive int64
}

func (r *Relay) defaults() {
	if r.BatchSize <= 0 {
		r.BatchSize = 100
	}
	if r.PollInterval <= 0 {
		r.PollInterval = time.Second
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
}

// Run relays until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	r.defaults()
	if !db.ValidSchema(r.Schema) {
		return fmt.Errorf("outbox relay: invalid schema %q", r.Schema)
	}
	log := r.Logger.With("component", "outbox-relay", "schema", r.Schema)
	for {
		err := r.runActive(ctx, log)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Warn("relay session ended, retrying", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.PollInterval):
		}
	}
}

// runActive acquires the relay lock (blocking as a standby until it gets it)
// and relays until an error or cancellation.
func (r *Relay) runActive(ctx context.Context, log *slog.Logger) error {
	conn, err := r.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	// The session holds the advisory lock and LISTEN registration, so it must
	// not go back to the pool with them attached.
	defer func() {
		_ = conn.Conn().Close(context.WithoutCancel(ctx))
		conn.Release()
	}()

	for {
		var locked bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", r.lockKey()).Scan(&locked); err != nil {
			return fmt.Errorf("try lock: %w", err)
		}
		if locked {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.PollInterval):
		}
	}
	log.Info("relay active")
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{Channel(r.Schema)}.Sanitize()); err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	lastCleanup := time.Time{}
	for {
		// Drain everything that is ready.
		for {
			n, err := r.RelayBatch(ctx)
			if err != nil {
				return err
			}
			if n < r.BatchSize {
				break
			}
		}
		if r.Retention > 0 && time.Since(lastCleanup) > time.Minute {
			if n, err := r.Cleanup(ctx); err != nil {
				log.Warn("outbox cleanup failed", "err", err)
			} else if n > 0 {
				log.Debug("outbox cleanup", "deleted", n)
			}
			lastCleanup = time.Now()
		}
		// Sleep until notified or the poll interval elapses (the poll covers
		// notifications lost while the connection was busy publishing).
		waitCtx, cancel := context.WithTimeout(ctx, r.PollInterval)
		_, err := conn.Conn().WaitForNotification(waitCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("wait for notification: %w", err)
		}
	}
}

type row struct {
	id        int64
	messageID uuid.UUID
	subject   string
	body      []byte
	headers   map[string]string
}

// RelayBatch publishes up to BatchSize unpublished rows in id order and marks
// the published ones. It stops at the first publish failure so later rows
// never overtake an earlier one. It returns the number published.
//
// A crash after publishing but before the commit republishes those rows on
// the next run; the broker's dedup window and consumer inboxes absorb that.
func (r *Relay) RelayBatch(ctx context.Context) (int, error) {
	r.defaults()
	table := db.Table(r.Schema, "outbox")
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	rows, err := tx.Query(ctx, "SELECT id, message_id, subject, body, headers FROM "+table+
		" WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED", r.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select outbox: %w", err)
	}
	var batch []row
	for rows.Next() {
		var rw row
		var hdr []byte
		if err := rows.Scan(&rw.id, &rw.messageID, &rw.subject, &rw.body, &hdr); err != nil {
			rows.Close()
			return 0, err
		}
		if len(hdr) > 0 {
			_ = json.Unmarshal(hdr, &rw.headers)
		}
		batch = append(batch, rw)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		return 0, nil
	}

	published := make([]int64, 0, len(batch))
	var pubErr error
	var failed row
	for _, rw := range batch {
		if err := r.publish(ctx, rw); err != nil {
			pubErr, failed = err, rw
			break
		}
		published = append(published, rw.id)
	}
	if len(published) > 0 {
		if _, err := tx.Exec(ctx, "UPDATE "+table+" SET published_at = now(), attempts = attempts + 1 WHERE id = ANY($1)", published); err != nil {
			return 0, fmt.Errorf("mark published: %w", err)
		}
	}
	if pubErr != nil {
		if _, err := tx.Exec(ctx, "UPDATE "+table+" SET attempts = attempts + 1, last_error = $2 WHERE id = $1", failed.id, pubErr.Error()); err != nil {
			return 0, fmt.Errorf("record publish error: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	if r.OnPublished != nil && len(published) > 0 {
		r.OnPublished(len(published))
	}
	if pubErr != nil {
		return len(published), fmt.Errorf("publish outbox message %s: %w", failed.messageID, pubErr)
	}
	return len(published), nil
}

// publish sends one row inside a producer span that continues the trace
// stored in the row's headers; the published message carries the span's own
// context so consumers become its children.
func (r *Relay) publish(ctx context.Context, rw row) error {
	pctx, span := tracing.Tracer().Start(tracing.Extract(ctx, rw.headers), "publish "+rw.subject,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(tracing.MessageAttrs(rw.subject, rw.messageID.String())...),
		trace.WithAttributes(attribute.String("outbox.schema", r.Schema), attribute.Int64("outbox.id", rw.id)))
	err := r.Publisher.Publish(pctx, rw.subject, rw.messageID.String(), rw.body, tracing.Merge(pctx, rw.headers))
	tracing.End(span, err)
	return err
}

// Cleanup deletes rows published longer ago than Retention.
func (r *Relay) Cleanup(ctx context.Context) (int64, error) {
	if r.Retention <= 0 {
		return 0, nil
	}
	tag, err := r.Pool.Exec(ctx, "DELETE FROM "+db.Table(r.Schema, "outbox")+
		" WHERE published_at IS NOT NULL AND published_at < now() - make_interval(secs => $1)", r.Retention.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Pending counts unpublished rows (for readiness and metrics).
func Pending(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, schema string) (int64, error) {
	var n int64
	err := q.QueryRow(ctx, "SELECT count(*) FROM "+db.Table(schema, "outbox")+" WHERE published_at IS NULL").Scan(&n)
	return n, err
}
