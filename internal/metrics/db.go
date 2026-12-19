package metrics

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/mananbatraa/event-order-pipeline/internal/db"
)

var (
	outboxPendingDesc = prometheus.NewDesc(Namespace+"_outbox_pending",
		"Outbox rows not yet published.", []string{"schema"}, nil)
	outboxAgeDesc = prometheus.NewDesc(Namespace+"_outbox_oldest_pending_seconds",
		"Age of the oldest unpublished outbox row (0 when the outbox is drained): the relay's lag.", []string{"schema"}, nil)
	inboxAgeDesc = prometheus.NewDesc(Namespace+"_inbox_oldest_seconds",
		"Age of the oldest inbox (processed-message) row, 0 when empty. With retention on it should stay near INBOX_RETENTION; steady growth past it means the pruner is not running.", []string{"schema"}, nil)
	ordersDesc = prometheus.NewDesc(Namespace+"_orders",
		"Orders by saga status.", []string{"status"}, nil)
	overdueDesc = prometheus.NewDesc(Namespace+"_orders_overdue",
		"Non-terminal orders whose deadline has passed but which the timeout scanner has not handled yet.", nil, nil)
	oldestInflightDesc = prometheus.NewDesc(Namespace+"_orders_oldest_inflight_seconds",
		"Age since creation of the oldest order not yet COMPLETED or CANCELLED (0 when none): how long the worst order has been in flight.", nil, nil)
	deadLettersDesc = prometheus.NewDesc(Namespace+"_dead_letters",
		"Recorded dead letters by status (pending, replayed, discarded).", []string{"status"}, nil)
	scrapeErrorDesc = prometheus.NewDesc(Namespace+"_db_scrape_error",
		"1 if reading database-backed metrics failed during this scrape.", nil, nil)
)

// DBCollector reads database-backed gauges at scrape time.
type DBCollector struct {
	Pool          *pgxpool.Pool
	OutboxSchemas []string // outbox tables to report
	InboxSchemas  []string // inbox tables to report
	Orders        bool     // report orders by status (order service)
	DeadLetters   bool     // report dead letters (dashboard)
	Timeout       time.Duration
	Logger        *slog.Logger
}

// Describe implements prometheus.Collector.
func (c *DBCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- outboxPendingDesc
	ch <- outboxAgeDesc
	ch <- inboxAgeDesc
	ch <- ordersDesc
	ch <- overdueDesc
	ch <- oldestInflightDesc
	ch <- deadLettersDesc
	ch <- scrapeErrorDesc
}

// Collect implements prometheus.Collector.
func (c *DBCollector) Collect(ch chan<- prometheus.Metric) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	failed := 0.0
	fail := func(what string, err error) {
		failed = 1
		if c.Logger != nil {
			c.Logger.Warn("metrics scrape query failed", "what", what, "err", err)
		}
	}
	for _, schema := range c.OutboxSchemas {
		if !db.ValidSchema(schema) {
			continue
		}
		var pending int64
		var age float64
		err := c.Pool.QueryRow(ctx, "SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 FROM "+
			db.Table(schema, "outbox")+" WHERE published_at IS NULL").Scan(&pending, &age)
		if err != nil {
			fail("outbox "+schema, err)
			continue
		}
		ch <- prometheus.MustNewConstMetric(outboxPendingDesc, prometheus.GaugeValue, float64(pending), schema)
		ch <- prometheus.MustNewConstMetric(outboxAgeDesc, prometheus.GaugeValue, age, schema)
	}
	for _, schema := range c.InboxSchemas {
		if !db.ValidSchema(schema) {
			continue
		}
		var age float64
		// min() over the processed_at index is one index probe, not a scan.
		err := c.Pool.QueryRow(ctx, "SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(processed_at)), 0)::float8 FROM "+
			db.Table(schema, "inbox")).Scan(&age)
		if err != nil {
			fail("inbox "+schema, err)
			continue
		}
		ch <- prometheus.MustNewConstMetric(inboxAgeDesc, prometheus.GaugeValue, age, schema)
	}
	if c.Orders {
		c.collectGroups(ctx, ch, ordersDesc, "SELECT status, count(*) FROM orders.orders GROUP BY status",
			[]string{"PENDING", "RESERVED", "PAID", "COMPLETED", "COMPENSATING", "CANCELLED"}, fail)
		var overdue int64
		var oldest float64
		if err := c.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE deadline_at < now()),
			COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
			FROM orders.orders WHERE status NOT IN ('COMPLETED', 'CANCELLED')`).Scan(&overdue, &oldest); err != nil {
			fail("in-flight orders", err)
		} else {
			ch <- prometheus.MustNewConstMetric(overdueDesc, prometheus.GaugeValue, float64(overdue))
			ch <- prometheus.MustNewConstMetric(oldestInflightDesc, prometheus.GaugeValue, oldest)
		}
	}
	if c.DeadLetters {
		c.collectGroups(ctx, ch, deadLettersDesc, "SELECT status, count(*) FROM ops.dead_letters GROUP BY status",
			[]string{"pending", "replayed", "discarded"}, fail)
	}
	ch <- prometheus.MustNewConstMetric(scrapeErrorDesc, prometheus.GaugeValue, failed)
}

// collectGroups emits one gauge per label value, reporting 0 for values
// with no rows so series do not disappear.
func (c *DBCollector) collectGroups(ctx context.Context, ch chan<- prometheus.Metric, desc *prometheus.Desc, sql string, all []string, fail func(string, error)) {
	counts := make(map[string]int64, len(all))
	for _, k := range all {
		counts[k] = 0
	}
	rows, err := c.Pool.Query(ctx, sql)
	if err != nil {
		fail(sql, err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			fail(sql, err)
			return
		}
		counts[k] = n
	}
	if err := rows.Err(); err != nil {
		fail(sql, err)
		return
	}
	for k, n := range counts {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(n), k)
	}
}
