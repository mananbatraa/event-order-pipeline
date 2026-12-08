package orders

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/saga"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// ErrNotCancellable means the order already completed (it has shipped), so
// it can no longer be cancelled.
var ErrNotCancellable = errors.New("order can no longer be cancelled")

// MaxCancelReasonLen bounds the free-text reason a customer may give.
const MaxCancelReasonLen = 200

// CancelResult says what a cancellation request did.
type CancelResult string

// Cancel results (also the values of the cancel_requests metric label).
const (
	// CancelAccepted: the saga stopped and started compensating.
	CancelAccepted CancelResult = "accepted"
	// CancelAlreadyCancelling: the order was already COMPENSATING or
	// CANCELLED; nothing changed and the order will end (or ended) CANCELLED.
	CancelAlreadyCancelling CancelResult = "already_cancelling"
	// CancelRefused: the order is COMPLETED (ErrNotCancellable).
	CancelRefused CancelResult = "refused"
)

// cancelSpanAttrs are set on every "order cancel" span.
func cancelSpanAttrs(o *Order) []attribute.KeyValue {
	return []attribute.KeyValue{tracing.OrderID(o.ID.String()), attribute.String("saga.from", string(o.Status))}
}

// Cancel applies a customer's cancellation to order id.
//
// The order row is locked FOR UPDATE, the same lock the orchestrator and the
// timeout scanner take, so the request is decided against the order's
// current state and never interleaves with a participant reply. An accepted
// cancellation persists the COMPENSATING state, its history entry and the
// compensating commands in one transaction (they reach the participants
// through the outbox like any other command). Every request, accepted or
// not, is recorded in the order's history.
//
// The decision is traced as an "order cancel" span inside the order's own
// trace, so the trace shows the cancellation and every compensation it
// caused; the caller's span (the HTTP request) is attached as a link.
func (s *Store) Cancel(ctx context.Context, id uuid.UUID, reason string) (*Order, CancelResult, error) {
	var (
		result    CancelResult
		from, to  saga.Status
		createdAt time.Time
		span      trace.Span
	)
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) (err error) {
		o, err := scanOrder(tx.QueryRow(ctx, "SELECT "+orderColumns+" FROM orders.orders WHERE id = $1 FOR UPDATE", id))
		if err != nil {
			return err
		}
		from, to, createdAt = o.Status, o.Status, o.CreatedAt
		var spanCtx context.Context
		spanCtx, span = startCancelSpan(ctx, o)
		dec := saga.Apply(o.SagaState(), saga.Event{Type: saga.CancelRequested, Reason: reason})
		cause, err := messaging.New(saga.CancelRequested, o.ID, map[string]string{"reason": reason})
		if err != nil {
			return err
		}
		if dec.Ignored {
			result = CancelAlreadyCancelling
			if from == saga.Completed {
				result = CancelRefused
			}
			span.SetAttributes(attribute.String("order.cancel_result", string(result)))
			return appendHistory(spanCtx, tx, o.ID, &from, from, saga.CancelRequested, nil, "ignored: "+dec.Why)
		}
		result, to = CancelAccepted, dec.Next.Status
		span.SetAttributes(attribute.String("order.cancel_result", string(result)),
			attribute.String("saga.to", string(dec.Next.Status)))
		return applyDecision(spanCtx, tx, s.Deadlines, o, dec, cause, nil, false)
	})
	if span != nil {
		tracing.End(span, err)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, "", err
		}
		return nil, "", fmt.Errorf("cancel order: %w", err)
	}
	s.Hooks.cancelRequested(result)
	if result == CancelAccepted {
		s.Hooks.transitioned(from, to, saga.CancelRequested, createdAt)
	}
	o, err := s.Get(ctx, id)
	if err != nil {
		return nil, "", err
	}
	if result == CancelRefused {
		return o, result, ErrNotCancellable
	}
	return o, result, nil
}

// startCancelSpan starts the "order cancel" span as a child of the order's
// own trace (the trace of the request that placed it), linking the caller's
// span. Without a stored trace it is a child of the caller's span.
func startCancelSpan(ctx context.Context, o *Order) (context.Context, trace.Span) {
	opts := []trace.SpanStartOption{trace.WithAttributes(cancelSpanAttrs(o)...)}
	parent := ctx
	orig := trace.SpanContextFromContext(tracing.Extract(context.Background(), o.traceContext))
	if orig.IsValid() {
		if caller := trace.SpanContextFromContext(ctx); caller.IsValid() && caller.TraceID() != orig.TraceID() {
			opts = append(opts, trace.WithLinks(trace.Link{
				SpanContext: caller,
				Attributes:  []attribute.KeyValue{attribute.String("link.reason", "cancel requested")},
			}))
		}
		parent = trace.ContextWithRemoteSpanContext(ctx, orig)
	}
	return tracing.Tracer().Start(parent, "order cancel", opts...)
}
