package inbox_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/mananbatraa/event-order-pipeline/internal/inbox"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestProcessIsIdempotent(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	env, _ := messaging.New("cmd.inventory.reserve", uuid.New(), struct{}{})
	calls := 0
	fn := func(tx pgx.Tx) error {
		calls++
		_, err := tx.Exec(ctx, "UPDATE inventory.stock SET available = available - 1 WHERE sku = 'SKU-MOUSE'")
		return err
	}
	for i := range 3 {
		processed, err := inbox.Process(ctx, pool, "inventory", "inventory", env, fn)
		if err != nil || processed != (i == 0) {
			t.Fatalf("attempt %d: processed=%v err=%v", i, processed, err)
		}
	}
	var avail int
	_ = pool.QueryRow(ctx, "SELECT available FROM inventory.stock WHERE sku = 'SKU-MOUSE'").Scan(&avail)
	if calls != 1 || avail != 999 {
		t.Fatalf("calls=%d available=%d", calls, avail)
	}
	if seen, _ := inbox.Seen(ctx, pool, "inventory", "inventory", env); !seen {
		t.Fatal("Seen = false")
	}
	// A different consumer has its own inbox.
	if processed, _ := inbox.Process(ctx, pool, "inventory", "other", env, func(pgx.Tx) error { return nil }); !processed {
		t.Fatal("other consumer treated as duplicate")
	}
}

func TestFailedProcessingIsNotRecorded(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	env, _ := messaging.New("cmd.x", uuid.New(), struct{}{})
	boom := errors.New("boom")
	_, err := inbox.Process(ctx, pool, "inventory", "inventory", env, func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, "UPDATE inventory.stock SET available = 0")
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if seen, _ := inbox.Seen(ctx, pool, "inventory", "inventory", env); seen {
		t.Fatal("failed message recorded as processed")
	}
	var zero int
	_ = pool.QueryRow(ctx, "SELECT count(*) FROM inventory.stock WHERE available = 0").Scan(&zero)
	if zero != 0 {
		t.Fatal("side effects of failed handler committed")
	}
}

func TestConcurrentDuplicatesProcessOnce(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	env, _ := messaging.New("cmd.x", uuid.New(), struct{}{})
	var calls atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := inbox.Process(ctx, pool, "payments", "payment", env, func(pgx.Tx) error {
				calls.Add(1)
				time.Sleep(50 * time.Millisecond)
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("processed %d times", calls.Load())
	}
}
