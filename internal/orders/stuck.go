package orders

import (
	"context"
	"fmt"
	"time"
)

// Why an order is reported as stuck, most urgent first.
const (
	StuckOverdue    = "overdue"     // its saga deadline has passed and the scanner has not acted yet
	StuckTimedOut   = "timed_out"   // a deadline already passed at least once
	StuckNoProgress = "no_progress" // no transition for longer than the minimum age
)

// DefaultStuckMinAge is how long an order may sit in one non-terminal state
// before it is reported even without a passed deadline.
const DefaultStuckMinAge = 30 * time.Second

// StuckFilter selects stuck orders.
type StuckFilter struct {
	MinAge time.Duration // default DefaultStuckMinAge
	Limit  int           // default 20, at most 100
}

// StuckOrder is a non-terminal order that needs an operator's attention.
type StuckOrder struct {
	*Order
	Reason string `json:"stuck_reason"`
	// StuckForSeconds is how long the order has been in its current state.
	StuckForSeconds float64 `json:"stuck_for_seconds"`
	// OverdueSeconds is how far past its deadline the order is (0 if not).
	OverdueSeconds float64 `json:"overdue_seconds"`
}

// Stuck returns non-terminal orders that are overdue, have timed out before,
// or have made no progress for f.MinAge: overdue orders first (longest
// overdue first), then repeat timeouts, then the longest without progress.
// Ages are measured against the database clock, like the timeout scanner.
func (s *Store) Stuck(ctx context.Context, f StuckFilter) ([]*StuckOrder, error) {
	if f.MinAge <= 0 {
		f.MinAge = DefaultStuckMinAge
	}
	if f.Limit <= 0 || f.Limit > 100 {
		f.Limit = 20
	}
	rows, err := s.Pool.Query(ctx, "SELECT "+orderColumns+`, now() FROM orders.orders
		WHERE status NOT IN ('COMPLETED', 'CANCELLED')
		  AND (deadline_at <= now() OR timeouts > 0 OR updated_at <= now() - make_interval(secs => $1))
		ORDER BY (deadline_at IS NOT NULL AND deadline_at <= now()) DESC,
		         CASE WHEN deadline_at <= now() THEN deadline_at END ASC,
		         timeouts DESC, updated_at ASC, id
		LIMIT $2`, f.MinAge.Seconds(), f.Limit)
	if err != nil {
		return nil, fmt.Errorf("query stuck orders: %w", err)
	}
	defer rows.Close()
	out := []*StuckOrder{}
	for rows.Next() {
		var now time.Time
		o, err := scanOrder(rowWithExtra{rows, &now})
		if err != nil {
			return nil, err
		}
		o.Items = []Item{}
		so := &StuckOrder{Order: o, StuckForSeconds: now.Sub(o.UpdatedAt).Seconds()}
		switch {
		case o.DeadlineAt != nil && !o.DeadlineAt.After(now):
			so.Reason, so.OverdueSeconds = StuckOverdue, now.Sub(*o.DeadlineAt).Seconds()
		case o.Timeouts > 0:
			so.Reason = StuckTimedOut
		default:
			so.Reason = StuckNoProgress
		}
		out = append(out, so)
	}
	return out, rows.Err()
}

// rowWithExtra scans a row whose columns are the order columns followed by
// extra destinations.
type rowWithExtra struct {
	row   interface{ Scan(dest ...any) error }
	extra any
}

func (r rowWithExtra) Scan(dest ...any) error { return r.row.Scan(append(dest, r.extra)...) }
