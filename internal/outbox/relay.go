package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sort"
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

// AsyncPublisher is a Publisher that can pipeline: PublishAsync hands the
// message to the broker connection without waiting, and wait blocks for the
// broker's verdict. Messages sent on one connection must be stored in send
// order (true for one NATS connection publishing to one JetStream stream).
type AsyncPublisher interface {
	Publisher
	PublishAsync(subject, msgID string, data []byte, headers map[string]string) (wait func(context.Context) error, err error)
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
	// MaxInFlight is how many publishes may await their broker ack at once
	// when Publisher is an AsyncPublisher (default 64). 1 publishes one
	// message per round trip, which keeps strict commit order even across a
	// publish failure; see RelayBatch.
	MaxInFlight int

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
	if r.MaxInFlight <= 0 {
		r.MaxInFlight = 64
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
// the published ones. It returns the number published.
//
// With an AsyncPublisher and MaxInFlight > 1 the publishes are pipelined: up
// to MaxInFlight messages wait for their acks at once, so a batch costs about
// one broker round trip instead of one per message. Order is unchanged in the
// normal case (one connection, stored in send order). When a publish fails
// the relay stops sending, waits for what is already in flight, marks every
// row the broker acknowledged and records the error on the ones it did not;
// those are retried first on the next batch. So a failure can let at most
// MaxInFlight-1 later messages land before an earlier one's retry. Set
// MaxInFlight to 1 for strict "stop at the first failure" ordering.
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

	var res []result
	if ap, ok := r.Publisher.(AsyncPublisher); ok && r.MaxInFlight > 1 {
		res = r.publishPipelined(ctx, ap, batch)
	} else {
		res = r.publishSequential(ctx, batch)
	}

	published := make([]int64, 0, len(res))
	var firstErr error
	var firstFailed row
	for _, rs := range res {
		if rs.err == nil {
			published = append(published, rs.row.id)
			continue
		}
		if firstErr == nil {
			firstErr, firstFailed = rs.err, rs.row
		}
		if _, err := tx.Exec(ctx, "UPDATE "+table+" SET attempts = attempts + 1, last_error = $2 WHERE id = $1", rs.row.id, rs.err.Error()); err != nil {
			return 0, fmt.Errorf("record publish error: %w", err)
		}
	}
	if len(published) > 0 {
		if _, err := tx.Exec(ctx, "UPDATE "+table+" SET published_at = now(), attempts = attempts + 1 WHERE id = ANY($1)", published); err != nil {
			return 0, fmt.Errorf("mark published: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	if r.OnPublished != nil && len(published) > 0 {
		r.OnPublished(len(published))
	}
	if firstErr != nil {
		return len(published), fmt.Errorf("publish outbox message %s: %w", firstFailed.messageID, firstErr)
	}
	return len(published), nil
}

// result is the outcome of one attempted publish. Rows never sent have none.
type result struct {
	row row
	err error
}

// publishSequential waits for each ack before sending the next message and
// stops at the first failure.
func (r *Relay) publishSequential(ctx context.Context, batch []row) []result {
	res := make([]result, 0, len(batch))
	for _, rw := range batch {
		err := r.publish(ctx, rw)
		res = append(res, result{row: rw, err: err})
		if err != nil {
			break
		}
	}
	return res
}

// publishPipelined keeps up to MaxInFlight publishes awaiting their acks. It
// stops sending at the first failure but still collects every ack already in
// flight, because those messages may be stored.
func (r *Relay) publishPipelined(ctx context.Context, ap AsyncPublisher, batch []row) []result {
	type inflight struct {
		idx  int
		wait func(context.Context) error
		span trace.Span
	}
	res := make([]result, 0, len(batch))
	queue := make([]inflight, 0, r.MaxInFlight)
	failed := false
	settle := func(f inflight) {
		err := f.wait(ctx)
		tracing.End(f.span, err)
		res = append(res, result{row: batch[f.idx], err: err})
		if err != nil {
			failed = true
		}
	}
	for i, rw := range batch {
		if failed {
			break
		}
		if len(queue) == r.MaxInFlight {
			settle(queue[0])
			queue = queue[1:]
			if failed {
				break
			}
		}
		pctx, span := r.startSpan(ctx, rw)
		wait, err := ap.PublishAsync(rw.subject, rw.messageID.String(), rw.body, tracing.Merge(pctx, rw.headers))
		if err != nil {
			tracing.End(span, err)
			res = append(res, result{row: rw, err: err})
			failed = true
			break
		}
		queue = append(queue, inflight{idx: i, wait: wait, span: span})
	}
	for _, f := range queue {
		settle(f)
	}
	// Acks are collected in send order except a send error, which is
	// appended before the queue drains; restore id order.
	sort.Slice(res, func(a, b int) bool { return res[a].row.id < res[b].row.id })
	return res
}

func (r *Relay) startSpan(ctx context.Context, rw row) (context.Context, trace.Span) {
	return tracing.Tracer().Start(tracing.Extract(ctx, rw.headers), "publish "+rw.subject,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(tracing.MessageAttrs(rw.subject, rw.messageID.String())...),
		trace.WithAttributes(attribute.String("outbox.schema", r.Schema), attribute.Int64("outbox.id", rw.id)))
}

// publish sends one row inside a producer span that continues the trace
// stored in the row's headers; the published message carries the span's own
// context so consumers become its children.
func (r *Relay) publish(ctx context.Context, rw row) error {
	pctx, span := r.startSpan(ctx, rw)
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
