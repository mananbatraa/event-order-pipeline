package db_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestMigrationsAreOrdered(t *testing.T) {
	migs, err := db.Migrations()
	if err != nil || len(migs) < 2 {
		t.Fatalf("migrations: %v %d", err, len(migs))
	}
	for i := 1; i < len(migs); i++ {
		if migs[i-1].Version >= migs[i].Version {
			t.Fatalf("not ordered: %s >= %s", migs[i-1].Version, migs[i].Version)
		}
	}
}

func TestMigrateIsIdempotentAndConcurrencySafe(t *testing.T) {
	pool := testutil.NewDB(t) // already migrated once
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := db.Migrate(ctx, pool); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	migs, _ := db.Migrations()
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM public.schema_migrations").Scan(&n); err != nil || n != len(migs) {
		t.Fatalf("schema_migrations rows = %d (%v), want %d", n, err, len(migs))
	}
	for _, schema := range []string{"orders", "inventory", "payments", "shipping", "ops"} {
		var ok bool
		_ = pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)", schema).Scan(&ok)
		if !ok {
			t.Errorf("schema %s missing", schema)
		}
	}
}

func TestTableQuotesAndValidates(t *testing.T) {
	if got := db.Table("orders", "outbox"); got != `"orders"."outbox"` {
		t.Fatalf("Table = %s", got)
	}
	for _, bad := range []string{"", "Orders", "a-b", `x"y`, strings.Repeat("a", 64)} {
		if db.ValidSchema(bad) {
			t.Errorf("%q accepted", bad)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("no panic for invalid schema")
		}
	}()
	db.Table("bad;schema", "x")
}

func TestIsUniqueViolation(t *testing.T) {
	pool := testutil.NewDB(t)
	_, err := pool.Exec(context.Background(), "INSERT INTO inventory.stock (sku, available) VALUES ('SKU-MOUSE', 1)")
	if !db.IsUniqueViolation(err, "") || !db.IsUniqueViolation(err, "stock_pkey") || db.IsUniqueViolation(err, "other") {
		t.Fatalf("IsUniqueViolation wrong for %v", err)
	}
	if db.IsUniqueViolation(nil, "") {
		t.Fatal("nil error is a violation")
	}
}
