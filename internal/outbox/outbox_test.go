package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// memPublisher records publishes and can be made to fail.
type memPublisher struct {
	mu     sync.Mutex
	ids    []string
	failOn map[string]bool
}

func (p *memPublisher) Publish(_ context.Context, _, msgID string, _ []byte, _ map[string]string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failOn[msgID] {
		return errors.New("broker unavailable")
	}
	p.ids = append(p.ids, msgID)
	return nil
}

func (p *memPublisher) published() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.ids...)
}

func enqueue(t *testing.T, pool *pgxpool.Pool, n int, commit bool) []string {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for range n {
		env, _ := messaging.New("evt.order.created", uuid.New(), map[string]string{"k": "v"})
		if err := outbox.Enqueue(ctx, tx, "orders", env); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, env.ID.String())
	}
	if commit {
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		_ = tx.Rollback(ctx)
	}
	return ids
}

func TestRelayPublishesOnlyCommittedRowsInOrder(t *testing.T) {
	pool := testutil.NewDB(t)
	pub := &memPublisher{}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 3}
	committed := enqueue(t, pool, 5, true)
	enqueue(t, pool, 4, false) // rolled back: must never be published
	ctx := context.Background()
	total := 0
	for {
		n, err := r.RelayBatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		total += n
	}
	got := pub.published()
	if total != 5 || len(got) != 5 {
		t.Fatalf("published %d (%v), want 5", total, got)
	}
	for i := range committed {
		if got[i] != committed[i] {
			t.Fatalf("order mismatch at %d: %v vs %v", i, got, committed)
		}
	}
	if n, _ := outbox.Pending(ctx, pool, "orders"); n != 0 {
		t.Fatalf("pending = %d", n)
	}
}

func TestRelayStopsAtFirstFailureAndResumes(t *testing.T) {
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 4, true)
	pub := &memPublisher{failOn: map[string]bool{ids[2]: true}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 10}
	ctx := context.Background()
	n, err := r.RelayBatch(ctx)
	if err == nil || n != 2 {
		t.Fatalf("n=%d err=%v, want 2 and an error", n, err)
	}
	var lastErr string
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT last_error, attempts FROM orders.outbox WHERE message_id = $1", ids[2]).Scan(&lastErr, &attempts); err != nil {
		t.Fatal(err)
	}
	if lastErr != "broker unavailable" || attempts != 1 {
		t.Fatalf("failure not recorded: %q %d", lastErr, attempts)
	}
	pub.mu.Lock()
	pub.failOn = nil
	pub.mu.Unlock()
	if n, err := r.RelayBatch(ctx); err != nil || n != 2 {
		t.Fatalf("resume: n=%d err=%v", n, err)
	}
	got := pub.published()
	for i := range ids {
		if got[i] != ids[i] {
			t.Fatalf("order after resume: %v vs %v", got, ids)
		}
	}
}

func TestRelayRunWakesOnNotifyAndJetStreamDedups(t *testing.T) {
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: messaging.Publisher{JS: ns.JS}, PollInterval: 10 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	stream, err := ns.JS.Stream(ctx, messaging.PipelineStream)
	if err != nil {
		t.Fatal(err)
	}
	count := func() uint64 {
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.State.Msgs
	}
	// Give the relay time to become active, then enqueue: with a 10s poll
	// interval only LISTEN/NOTIFY can deliver this quickly.
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	enqueue(t, pool, 3, true)
	testutil.Eventually(t, 3*time.Second, "3 messages in stream", func() bool { return count() == 3 })
	if time.Since(start) > 3*time.Second {
		t.Fatal("relay did not wake on NOTIFY")
	}

	// Simulate a crash after publishing but before marking: un-mark the rows
	// so they are published again. JetStream drops the duplicates.
	if _, err := pool.Exec(ctx, "UPDATE orders.outbox SET published_at = NULL"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "SELECT pg_notify('outbox_orders', '')"); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, 3*time.Second, "rows re-marked", func() bool {
		n, _ := outbox.Pending(ctx, pool, "orders")
		return n == 0
	})
	if c := count(); c != 3 {
		t.Fatalf("stream has %d messages after republish, want 3 (dedup)", c)
	}
}

func TestOnlyOneRelayIsActive(t *testing.T) {
	pool := testutil.NewDB(t)
	var pubs [2]*memPublisher
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range pubs {
		pubs[i] = &memPublisher{}
		r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pubs[i], PollInterval: 50 * time.Millisecond}
		wg.Add(1)
		go func() { defer wg.Done(); _ = r.Run(ctx) }()
	}
	defer func() { cancel(); wg.Wait() }()
	for range 5 {
		enqueue(t, pool, 4, true)
		time.Sleep(30 * time.Millisecond)
	}
	testutil.Eventually(t, 5*time.Second, "all relayed", func() bool {
		n, _ := outbox.Pending(ctx, pool, "orders")
		return n == 0
	})
	a, b := len(pubs[0].published()), len(pubs[1].published())
	if a+b != 20 || (a != 0 && b != 0) {
		t.Fatalf("both relays published (%d, %d); want one active relay", a, b)
	}
}

func TestCleanupDeletesOldPublishedRows(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	enqueue(t, pool, 3, true)
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: &memPublisher{}, Retention: time.Hour}
	if _, err := r.RelayBatch(ctx); err != nil {
		t.Fatal(err)
	}
	enqueue(t, pool, 1, true) // unpublished: never deleted
	if _, err := pool.Exec(ctx, "UPDATE orders.outbox SET published_at = now() - interval '2 hours' WHERE published_at IS NOT NULL"); err != nil {
		t.Fatal(err)
	}
	n, err := r.Cleanup(ctx)
	if err != nil || n != 3 {
		t.Fatalf("cleanup deleted %d, err %v", n, err)
	}
	var left int
	_ = pool.QueryRow(ctx, "SELECT count(*) FROM orders.outbox").Scan(&left)
	if left != 1 {
		t.Fatalf("rows left = %d", left)
	}
}

func TestEnqueueRejectsBadSchema(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for invalid schema")
		}
	}()
	var tx pgx.Tx
	_ = outbox.Enqueue(context.Background(), tx, `orders"; DROP TABLE x; --`, messaging.Envelope{})
}
