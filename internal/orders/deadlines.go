package orders

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Default saga deadlines.
const (
	DefaultStepTimeout         = 60 * time.Second
	DefaultCompensationTimeout = 30 * time.Second
)

// Deadlines bound how long an order may wait in each non-terminal state.
type Deadlines struct {
	// Step is how long PENDING, RESERVED and PAID wait for a participant
	// before the saga gives up and compensates.
	Step time.Duration
	// Compensation is how long COMPENSATING waits before re-sending the
	// outstanding compensations.
	Compensation time.Duration
}

// For returns how long an order may stay in s, or 0 for terminal states.
func (d Deadlines) For(s saga.Status) time.Duration {
	switch {
	case s.Terminal():
		return 0
	case s == saga.Compensating:
		if d.Compensation > 0 {
			return d.Compensation
		}
		return DefaultCompensationTimeout
	default:
		if d.Step > 0 {
			return d.Step
		}
		return DefaultStepTimeout
	}
}

// deadline is the deadline_at value for an order entering s now (NULL for
// terminal states). It is computed in Go rather than with now() so tests
// can use sub-second deadlines, in the precision Postgres stores, because the
// commands sent for s carry the same instant.
func (d Deadlines) deadline(s saga.Status) *time.Time {
	dur := d.For(s)
	if dur == 0 {
		return nil
	}
	at := time.Now().Add(dur).UTC().Truncate(time.Microsecond)
	return &at
}

// applyDecision persists a non-ignored saga decision for o, records it in
// the history and enqueues its commands (caused by cause), all in tx.
// timedOut also bumps the order's timeout counter.
func applyDecision(ctx context.Context, tx pgx.Tx, dl Deadlines, o *Order, dec saga.Decision, cause messaging.Envelope, msgID *uuid.UUID, timedOut bool) error {
	from := o.Status
	pending := make([]string, len(dec.Next.Pending))
	for i, p := range dec.Next.Pending {
		pending[i] = string(p)
	}
	var reason any
	if dec.Next.Reason != "" {
		reason = dec.Next.Reason
	}
	bump := 0
	if timedOut {
		bump = 1
	}
	deadline := dl.deadline(dec.Next.Status)
	if _, err := tx.Exec(ctx, `UPDATE orders.orders SET status = $2, pending_compensations = $3, failure_reason = $4,
		deadline_at = $5, timeouts = timeouts + $6, version = version + 1, updated_at = now() WHERE id = $1`,
		o.ID, dec.Next.Status, pending, reason, deadline, bump); err != nil {
		return err
	}
	o.Status, o.PendingCompensations, o.FailureReason = dec.Next.Status, pending, dec.Next.Reason
	o.DeadlineAt = deadline
	detail := dec.Next.Reason
	if dec.Retry {
		detail = fmt.Sprintf("re-sent %d outstanding compensation(s)", len(dec.Commands))
	}
	if err := appendHistory(ctx, tx, o.ID, &from, dec.Next.Status, cause.Type, msgID, detail); err != nil {
		return err
	}
	if len(dec.Commands) == 0 {
		return nil
	}
	if err := loadItems(ctx, tx, o); err != nil {
		return err
	}
	cmds, err := BuildCommands(o, dec.Commands, cause)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, Schema, cmds...)
}

// TimeoutScanner applies saga.Timeout to orders whose deadline has passed.
// Several order-service replicas can run it: rows are claimed with
// FOR UPDATE SKIP LOCKED, and the orchestrator locks the same rows, so a
// timeout and a participant reply for one order never interleave.
type TimeoutScanner struct {
	Pool      *pgxpool.Pool
	Deadlines Deadlines
	Interval  time.Duration // default 1s
	BatchSize int           // default 100
	Logger    *slog.Logger
	Hooks     Hooks
}

// Run scans until ctx is cancelled.
func (s *TimeoutScanner) Run(ctx context.Context) error {
	interval := s.Interval
	if interval <= 0 {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		for {
			n, err := s.ScanOnce(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				s.logger().Warn("timeout scan failed", "err", err)
				break
			}
			if n < s.batch() {
				break // caught up
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (s *TimeoutScanner) batch() int {
	if s.BatchSize <= 0 {
		return 100
	}
	return s.BatchSize
}

func (s *TimeoutScanner) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}

// timeOut applies a timeout decision inside a span that joins the order's
// own trace, so the compensations it sends show up under the same order.
func (s *TimeoutScanner) timeOut(ctx context.Context, tx pgx.Tx, o *Order, dec saga.Decision) (err error) {
	from := o.Status
	ctx, span := tracing.Tracer().Start(tracing.Extract(ctx, o.traceContext), "saga timeout "+string(from),
		trace.WithAttributes(tracing.OrderID(o.ID.String()), attribute.String("saga.from", string(from)),
			attribute.String("saga.to", string(dec.Next.Status))))
	defer func() { tracing.End(span, err) }()
	cause, err := messaging.New(saga.Timeout, o.ID, map[string]string{"status": string(from)})
	if err != nil {
		return err
	}
	return applyDecision(ctx, tx, s.Deadlines, o, dec, cause, nil, true)
}

// ScanOnce times out one batch of expired orders in a single transaction
// and returns how many it handled.
func (s *TimeoutScanner) ScanOnce(ctx context.Context) (int, error) {
	type timedOut struct {
		id      uuid.UUID
		from    saga.Status
		to      saga.Status
		created time.Time
	}
	var done []timedOut
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		done = done[:0]
		rows, err := tx.Query(ctx, "SELECT "+orderColumns+` FROM orders.orders
			WHERE deadline_at <= now() AND status NOT IN ('COMPLETED', 'CANCELLED')
			ORDER BY deadline_at LIMIT $1 FOR UPDATE SKIP LOCKED`, s.batch())
		if err != nil {
			return err
		}
		var expired []*Order
		for rows.Next() {
			o, err := scanOrder(rows)
			if err != nil {
				rows.Close()
				return err
			}
			expired = append(expired, o)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, o := range expired {
			dec := saga.Apply(o.SagaState(), saga.Event{Type: saga.Timeout})
			if dec.Ignored {
				// Defensive: clear the deadline so the row is not rescanned.
				if _, err := tx.Exec(ctx, "UPDATE orders.orders SET deadline_at = NULL WHERE id = $1", o.ID); err != nil {
					return err
				}
				continue
			}
			from := o.Status
			if err := s.timeOut(ctx, tx, o, dec); err != nil {
				return fmt.Errorf("time out order %s: %w", o.ID, err)
			}
			done = append(done, timedOut{o.ID, from, o.Status, o.CreatedAt})
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return 0, err
		}
		return 0, fmt.Errorf("timeout scan: %w", err)
	}
	for _, d := range done {
		s.logger().Warn("saga deadline passed", "order_id", d.id, "status", d.from)
		s.Hooks.timedOut(d.from)
		s.Hooks.transitioned(d.from, d.to, saga.Timeout, d.created)
	}
	return len(done), nil
}

// Hooks observe committed saga activity (the services wire them to
// Prometheus). They run after the transaction commits, so a rolled-back
// attempt is never counted. Any hook may be nil.
type Hooks struct {
	Placed     func()
	Transition func(from, to saga.Status, event string)
	Finished   func(status saga.Status, age time.Duration)
	TimedOut   func(from saga.Status)
	// CancelRequested observes each customer cancellation request by result.
	CancelRequested func(result string)
}

func (h Hooks) cancelRequested(r CancelResult) {
	if h.CancelRequested != nil {
		h.CancelRequested(string(r))
	}
}

func (h Hooks) placed() {
	if h.Placed != nil {
		h.Placed()
	}
}

func (h Hooks) timedOut(from saga.Status) {
	if h.TimedOut != nil {
		h.TimedOut(from)
	}
}

func (h Hooks) transitioned(from, to saga.Status, event string, createdAt time.Time) {
	if h.Transition != nil {
		h.Transition(from, to, event)
	}
	if to.Terminal() && h.Finished != nil {
		h.Finished(to, time.Since(createdAt))
	}
}
