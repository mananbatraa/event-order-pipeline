package inbox_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

const day = 24 * time.Hour

// processedAgo records env as processed by consumer age ago.
func processedAgo(t *testing.T, pool *pgxpool.Pool, schema, consumer string, env messaging.Envelope, age time.Duration) {
	t.Helper()
	ctx := context.Background()
	if ok, err := inbox.Process(ctx, pool, schema, consumer, env, func(pgx.Tx) error { return nil }); err != nil || !ok {
		t.Fatalf("process: ok=%v err=%v", ok, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE "+schema+".inbox SET processed_at = now() - make_interval(secs => $1) WHERE consumer = $2 AND message_id = $3",
		age.Seconds(), consumer, env.ID); err != nil {
		t.Fatal(err)
	}
}

func newEnv(t *testing.T) messaging.Envelope {
	t.Helper()
	env, err := messaging.New("cmd.inventory.reserve", uuid.New(), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func countInbox(t *testing.T, pool *pgxpool.Pool, schema string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+schema+".inbox").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func seen(t *testing.T, pool *pgxpool.Pool, schema, consumer string, env messaging.Envelope) bool {
	t.Helper()
	ok, err := inbox.Seen(context.Background(), pool, schema, consumer, env)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestPruneDeletesOnlyRowsPastRetention(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	old, edge, young := newEnv(t), newEnv(t), newEnv(t)
	processedAgo(t, pool, "inventory", "inventory", old, 15*day)
	processedAgo(t, pool, "inventory", "other", old, 20*day)
	processedAgo(t, pool, "inventory", "inventory", edge, 14*day-time.Minute)
	processedAgo(t, pool, "inventory", "inventory", young, time.Hour)
	// Another schema's inbox is not touched.
	processedAgo(t, pool, "payments", "payment", old, 30*day)

	var reported atomic.Int64
	p := &inbox.Pruner{Pool: pool, Schema: "inventory", Retention: 14 * day, OnPruned: func(n int64) { reported.Add(n) }}
	n, err := p.Prune(ctx)
	if err != nil || n != 2 {
		t.Fatalf("Prune = %d, %v; want 2", n, err)
	}
	if reported.Load() != 2 {
		t.Fatalf("OnPruned reported %d", reported.Load())
	}
	if seen(t, pool, "inventory", "inventory", old) || seen(t, pool, "inventory", "other", old) {
		t.Fatal("expired rows kept")
	}
	if !seen(t, pool, "inventory", "inventory", edge) || !seen(t, pool, "inventory", "inventory", young) {
		t.Fatal("rows inside the retention window deleted")
	}
	if !seen(t, pool, "payments", "payment", old) {
		t.Fatal("pruned another schema")
	}
	// A second pass finds nothing and does not report.
	if n, err := p.Prune(ctx); err != nil || n != 0 || reported.Load() != 2 {
		t.Fatalf("second Prune = %d, %v (reported %d)", n, err, reported.Load())
	}
}

func TestPruneWorksInBatches(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	// 2,500 expired rows and 10 fresh ones, inserted directly for speed.
	if _, err := pool.Exec(ctx, `INSERT INTO shipping.inbox (consumer, message_id, message_type, processed_at)
		SELECT 'shipping', gen_random_uuid(), 'cmd.shipping.schedule', now() - interval '30 days' - g * interval '1 second'
		FROM generate_series(1, 2500) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO shipping.inbox (consumer, message_id, message_type)
		SELECT 'shipping', gen_random_uuid(), 'cmd.shipping.schedule' FROM generate_series(1, 10)`); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	p := &inbox.Pruner{Pool: pool, Schema: "shipping", Retention: 14 * day, BatchSize: 1000, OnPruned: func(int64) { calls.Add(1) }}
	n, err := p.Prune(ctx)
	if err != nil || n != 2500 {
		t.Fatalf("Prune = %d, %v; want 2500", n, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("OnPruned called %d times per pass, want 1", calls.Load())
	}
	if got := countInbox(t, pool, "shipping"); got != 10 {
		t.Fatalf("%d rows left, want 10", got)
	}
}

func TestPruneKeepsRowsWithPendingDeadLetter(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	pending, replayed, discarded := newEnv(t), newEnv(t), newEnv(t)
	for _, env := range []messaging.Envelope{pending, replayed, discarded} {
		processedAgo(t, pool, "payments", "payment", env, 40*day)
	}
	// The same message processed by another consumer has no dead letter of its own.
	processedAgo(t, pool, "payments", "refunds", pending, 40*day)
	for i, dl := range []struct {
		env    messaging.Envelope
		status string
	}{{pending, "pending"}, {replayed, "replayed"}, {discarded, "discarded"}} {
		if _, err := pool.Exec(ctx, `INSERT INTO ops.dead_letters
			(dlq_stream_seq, message_id, consumer, original_subject, body, error, attempts, status)
			VALUES ($1, $2, 'payment', 'cmd.payment.charge', '{}', 'boom', 5, $3)`, i+1, dl.env.ID, dl.status); err != nil {
			t.Fatal(err)
		}
	}
	p := &inbox.Pruner{Pool: pool, Schema: "payments", Retention: 14 * day}
	if n, err := p.Prune(ctx); err != nil || n != 3 {
		t.Fatalf("Prune = %d, %v; want 3", n, err)
	}
	if !seen(t, pool, "payments", "payment", pending) {
		t.Fatal("row with a pending dead letter was pruned: a late replay would be processed twice")
	}
	if seen(t, pool, "payments", "refunds", pending) || seen(t, pool, "payments", "payment", replayed) || seen(t, pool, "payments", "payment", discarded) {
		t.Fatal("rows without a pending dead letter for their consumer were kept")
	}
	// Once the dead letter is resolved, the row goes on the next pass.
	if _, err := pool.Exec(ctx, "UPDATE ops.dead_letters SET status = 'discarded' WHERE message_id = $1", pending.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := p.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("Prune after resolve = %d, %v; want 1", n, err)
	}
}

// A redelivery inside the retention window is still a duplicate after a
// prune; the documented trade-off is that one arriving after it is not.
func TestRedeliveryAfterPrune(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	recent, expired := newEnv(t), newEnv(t)
	processedAgo(t, pool, "orders", "order-saga", recent, 6*day)
	processedAgo(t, pool, "orders", "order-saga", expired, 15*day)
	p := &inbox.Pruner{Pool: pool, Schema: "orders", Retention: 14 * day}
	if _, err := p.Prune(ctx); err != nil {
		t.Fatal(err)
	}
	noop := func(pgx.Tx) error { return nil }
	if ok, err := inbox.Process(ctx, pool, "orders", "order-saga", recent, noop); err != nil || ok {
		t.Fatalf("redelivery inside retention processed again: ok=%v err=%v", ok, err)
	}
	if ok, err := inbox.Process(ctx, pool, "orders", "order-saga", expired, noop); err != nil || !ok {
		t.Fatalf("expected the pruned message to be treated as new: ok=%v err=%v", ok, err)
	}
}

func TestPruneDisabled(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	processedAgo(t, pool, "inventory", "inventory", newEnv(t), 400*day)
	p := &inbox.Pruner{Pool: pool, Schema: "inventory"}
	if n, err := p.Prune(ctx); err != nil || n != 0 {
		t.Fatalf("Prune = %d, %v", n, err)
	}
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run with Retention 0 did not return")
	}
	if countInbox(t, pool, "inventory") != 1 {
		t.Fatal("disabled pruner deleted rows")
	}
}

func TestPruneRunLoop(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	processedAgo(t, pool, "shipping", "shipping", newEnv(t), 20*day)
	p := &inbox.Pruner{Pool: pool, Schema: "shipping", Retention: 14 * day, Interval: 50 * time.Millisecond}
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	testutil.Eventually(t, 5*time.Second, "first pass prunes", func() bool { return countInbox(t, pool, "shipping") == 0 })
	// Rows that expire while it runs go on a later pass.
	processedAgo(t, pool, "shipping", "shipping", newEnv(t), 20*day)
	testutil.Eventually(t, 5*time.Second, "later pass prunes", func() bool { return countInbox(t, pool, "shipping") == 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := (&inbox.Pruner{Pool: pool, Schema: "no;such", Retention: day}).Run(context.Background()); err == nil {
		t.Fatal("invalid schema accepted")
	}
}

// Replicas of a service prune the same schema concurrently: every expired
// row goes exactly once, no pass errors, and fresh rows are never touched.
func TestPruneConcurrentReplicas(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO inventory.inbox (consumer, message_id, message_type, processed_at)
		SELECT 'inventory', gen_random_uuid(), 'cmd.inventory.reserve', now() - interval '20 days'
		FROM generate_series(1, 3000)`); err != nil {
		t.Fatal(err)
	}
	var total atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := range 4 {
		wg.Go(func() {
			p := &inbox.Pruner{Pool: pool, Schema: "inventory", Retention: 14 * day, BatchSize: 100 + i}
			for range 50 {
				n, err := p.Prune(ctx)
				if err != nil {
					errs <- fmt.Errorf("replica %d: %w", i, err)
					return
				}
				total.Add(n)
				if countInbox(t, pool, "inventory") == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if total.Load() != 3000 || countInbox(t, pool, "inventory") != 0 {
		t.Fatalf("deleted %d, %d left", total.Load(), countInbox(t, pool, "inventory"))
	}
}
