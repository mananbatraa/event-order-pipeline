// Package dlq records dead-lettered messages from the DLQ stream into
// Postgres and replays them onto their original subject.
package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Status of a dead letter.
type Status string

// Statuses.
const (
	StatusPending   Status = "pending"
	StatusReplayed  Status = "replayed"
	StatusDiscarded Status = "discarded"
)

// RecorderConsumer is the durable name of the recorder.
const RecorderConsumer = "dlq-recorder"

// ErrNotFound means no dead letter has that id.
var ErrNotFound = errors.New("dead letter not found")

// ErrNotPending means the dead letter was already replayed or discarded.
var ErrNotPending = errors.New("dead letter is not pending")

// DeadLetter is one recorded dead-lettered message.
type DeadLetter struct {
	ID              int64             `json:"id"`
	DLQStreamSeq    uint64            `json:"dlq_stream_seq"`
	MessageID       *uuid.UUID        `json:"message_id,omitempty"`
	OrderID         *uuid.UUID        `json:"order_id,omitempty"` // from the message envelope
	Consumer        string            `json:"consumer"`
	OriginalSubject string            `json:"original_subject"`
	Body            json.RawMessage   `json:"body"`
	Headers         map[string]string `json:"headers"`
	Error           string            `json:"error"`
	Attempts        int               `json:"attempts"`
	Status          Status            `json:"status"`
	ReplayCount     int               `json:"replay_count"`
	DeadAt          time.Time         `json:"dead_at"`
	ResolvedAt      *time.Time        `json:"resolved_at,omitempty"`
}

// Recorder copies the DLQ stream into ops.dead_letters.
type Recorder struct {
	Pool   *pgxpool.Pool
	JS     jetstream.JetStream
	Logger *slog.Logger
}

// Run consumes the DLQ stream until ctx is cancelled.
func (r *Recorder) Run(ctx context.Context) error {
	log := r.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("component", "dlq-recorder")
	cons, err := r.JS.CreateOrUpdateConsumer(ctx, messaging.DLQStream, jetstream.ConsumerConfig{
		Durable:   RecorderConsumer,
		AckPolicy: jetstream.AckExplicitPolicy,
		AckWait:   30 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("create dlq consumer: %w", err)
	}
	iter, err := cons.Messages()
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, iter.Stop)
	defer stop()
	for {
		msg, err := iter.Next()
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) || ctx.Err() != nil {
				return nil
			}
			log.Warn("next dlq message", "err", err)
			continue
		}
		if err := r.Record(ctx, msg); err != nil {
			log.Error("record dead letter", "err", err)
			_ = msg.NakWithDelay(2 * time.Second)
			continue
		}
		_ = msg.Ack()
	}
}

// Record stores one DLQ stream message (idempotent on its stream sequence).
func (r *Recorder) Record(ctx context.Context, msg jetstream.Msg) error {
	md, err := msg.Metadata()
	if err != nil {
		return err
	}
	h := msg.Headers()
	headers := map[string]string{}
	for k := range h {
		headers[k] = h.Get(k)
	}
	var msgID *uuid.UUID
	if env, err := messaging.Decode(msg.Data()); err == nil {
		msgID = &env.ID
	}
	consumerName := h.Get(messaging.HeaderDLQConsumer)
	if consumerName == "" {
		consumerName = msg.Subject()[len(messaging.DLQSubjectPrefix):]
	}
	subject := h.Get(messaging.HeaderDLQSubject)
	attempts, _ := strconv.Atoi(h.Get(messaging.HeaderDLQAttempts))
	hdrJSON, _ := json.Marshal(headers)
	_, err = r.Pool.Exec(ctx, `INSERT INTO ops.dead_letters
		(dlq_stream_seq, message_id, consumer, original_subject, body, headers, error, attempts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (dlq_stream_seq) DO NOTHING`,
		md.Sequence.Stream, msgID, consumerName, subject, msg.Data(), hdrJSON, h.Get(messaging.HeaderDLQError), attempts)
	return err
}

// Store queries and resolves dead letters.
type Store struct {
	Pool      *pgxpool.Pool
	Publisher interface {
		Publish(ctx context.Context, subject, msgID string, data []byte, headers map[string]string) error
	}
}

// Filter selects dead letters.
type Filter struct {
	Status   Status
	Consumer string
	Limit    int
}

const columns = `id, dlq_stream_seq, message_id, consumer, original_subject, body, headers, error, attempts,
	status, replay_count, dead_at, resolved_at`

func scan(row pgx.Row) (*DeadLetter, error) {
	var d DeadLetter
	var body, hdr []byte
	var seq int64
	err := row.Scan(&d.ID, &seq, &d.MessageID, &d.Consumer, &d.OriginalSubject, &body, &hdr, &d.Error, &d.Attempts,
		&d.Status, &d.ReplayCount, &d.DeadAt, &d.ResolvedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	d.DLQStreamSeq = uint64(seq) //nolint:gosec // sequences are positive
	if env, err := messaging.Decode(body); err == nil {
		d.OrderID = &env.OrderID
	}
	if json.Valid(body) {
		d.Body = body
	} else {
		d.Body, _ = json.Marshal(string(body))
	}
	_ = json.Unmarshal(hdr, &d.Headers)
	return &d, nil
}

// List returns dead letters, newest first.
func (s *Store) List(ctx context.Context, f Filter) ([]*DeadLetter, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	rows, err := s.Pool.Query(ctx, "SELECT "+columns+` FROM ops.dead_letters
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR consumer = $2) ORDER BY id DESC LIMIT $3`,
		string(f.Status), f.Consumer, f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*DeadLetter{}
	for rows.Next() {
		d, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Get returns one dead letter.
func (s *Store) Get(ctx context.Context, id int64) (*DeadLetter, error) {
	return scan(s.Pool.QueryRow(ctx, "SELECT "+columns+" FROM ops.dead_letters WHERE id = $1", id))
}

// Replay republishes a pending dead letter on its original subject and marks
// it replayed. The broker dedup id includes the replay count so the replay is
// not dropped as a duplicate of the original publish; the envelope (and so
// the consumer's inbox key) is unchanged, which is correct because the failed
// attempt never committed.
//
// The replay is traced as a "dlq replay" span inside the order's own trace
// (the trace context the dead letter was recorded with), so the order's trace
// shows the failure, the replay and everything the replay caused. The
// operator's request that triggered the replay is attached as a span link.
func (s *Store) Replay(ctx context.Context, id int64) (out *DeadLetter, err error) {
	var span trace.Span
	defer func() {
		if span != nil {
			tracing.End(span, err)
		}
	}()
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		d, err := scan(tx.QueryRow(ctx, "SELECT "+columns+" FROM ops.dead_letters WHERE id = $1 FOR UPDATE", id))
		if err != nil {
			return err
		}
		if d.Status != StatusPending {
			return ErrNotPending
		}
		var raw []byte
		if err := tx.QueryRow(ctx, "SELECT body FROM ops.dead_letters WHERE id = $1", id).Scan(&raw); err != nil {
			return err
		}
		n := d.ReplayCount + 1
		base := fmt.Sprintf("dlq-%d", d.DLQStreamSeq)
		if d.MessageID != nil {
			base = d.MessageID.String()
		}
		msgID := fmt.Sprintf("%s:replay:%d", base, n)
		var spanCtx context.Context
		spanCtx, span = startReplaySpan(ctx, d, raw, msgID, n)
		headers := tracing.Merge(spanCtx, map[string]string{messaging.HeaderReplayCount: strconv.Itoa(n)})
		if err := s.Publisher.Publish(ctx, d.OriginalSubject, msgID, raw, headers); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE ops.dead_letters SET status = 'replayed', replay_count = $2, resolved_at = now() WHERE id = $1`, id, n); err != nil {
			return err
		}
		d.Status, d.ReplayCount = StatusReplayed, n
		now := time.Now()
		d.ResolvedAt = &now
		out = d
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// startReplaySpan starts the "dlq replay" producer span for the n-th replay
// of d. Its parent is the trace context recorded with the dead letter (the
// span that published the failed message); without one it falls back to the
// caller's context. The caller's span, when there is one and it is not
// already the parent, becomes a link.
func startReplaySpan(ctx context.Context, d *DeadLetter, body []byte, msgID string, n int) (context.Context, trace.Span) {
	attrs := append(tracing.MessageAttrs(d.OriginalSubject, msgID),
		attribute.Int64("dlq.id", d.ID),
		attribute.String("dlq.consumer", d.Consumer),
		attribute.Int("dlq.replay_count", n),
		attribute.Int("dlq.attempts", d.Attempts),
	)
	if env, err := messaging.Decode(body); err == nil {
		attrs = append(attrs, tracing.OrderID(env.OrderID.String()))
	}
	opts := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attrs...)}
	parent := ctx
	orig := trace.SpanContextFromContext(tracing.Extract(context.Background(), tracing.CanonicalHeaders(d.Headers)))
	if orig.IsValid() {
		if caller := trace.SpanContextFromContext(ctx); caller.IsValid() {
			opts = append(opts, trace.WithLinks(trace.Link{
				SpanContext: caller,
				Attributes:  []attribute.KeyValue{attribute.String("link.reason", "replay requested")},
			}))
		}
		parent = trace.ContextWithRemoteSpanContext(ctx, orig)
	}
	return tracing.Tracer().Start(parent, "dlq replay", opts...)
}

// Discard marks a pending dead letter as handled without replaying it.
func (s *Store) Discard(ctx context.Context, id int64) error {
	tag, err := s.Pool.Exec(ctx, "UPDATE ops.dead_letters SET status = 'discarded', resolved_at = now() WHERE id = $1 AND status = 'pending'", id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if _, err := s.Get(ctx, id); err != nil {
			return err
		}
		return ErrNotPending
	}
	return nil
}

// Counts returns how many dead letters are in each status.
func (s *Store) Counts(ctx context.Context) (map[Status]int64, error) {
	out := map[Status]int64{StatusPending: 0, StatusReplayed: 0, StatusDiscarded: 0}
	rows, err := s.Pool.Query(ctx, "SELECT status, count(*) FROM ops.dead_letters GROUP BY status")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st Status
		var n int64
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out[st] = n
	}
	return out, rows.Err()
}
