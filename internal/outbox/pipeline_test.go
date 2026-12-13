package outbox_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// asyncPublisher is a fake broker connection: messages are "stored" in send
// order and each ack arrives rtt after its send. It records how many acks
// were outstanding at once.
type asyncPublisher struct {
	rtt time.Duration

	mu          sync.Mutex
	sent        []string // send order
	stored      []string // ack ok, in ack order
	nackOn      map[string]bool
	refuseOn    map[string]bool // PublishAsync itself fails
	inFlight    int
	maxInFlight int
}

func (p *asyncPublisher) Publish(ctx context.Context, subject, msgID string, data []byte, h map[string]string) error {
	wait, err := p.PublishAsync(subject, msgID, data, h)
	if err != nil {
		return err
	}
	return wait(ctx)
}

func (p *asyncPublisher) PublishAsync(_, msgID string, _ []byte, _ map[string]string) (func(context.Context) error, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refuseOn[msgID] {
		return nil, errors.New("connection closed")
	}
	p.sent = append(p.sent, msgID)
	p.inFlight++
	p.maxInFlight = max(p.maxInFlight, p.inFlight)
	ackAt := time.Now().Add(p.rtt)
	return func(ctx context.Context) error {
		select {
		case <-time.After(time.Until(ackAt)):
		case <-ctx.Done():
			return ctx.Err()
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.inFlight--
		if p.nackOn[msgID] {
			return errors.New("stream rejected message")
		}
		p.stored = append(p.stored, msgID)
		return nil
	}, nil
}

func (p *asyncPublisher) heal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nackOn, p.refuseOn = nil, nil
}

func (p *asyncPublisher) storedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.stored)
}

type outboxRow struct {
	published bool
	attempts  int
	lastError string
}

func outboxRows(t *testing.T, pool *pgxpool.Pool, ids []string) []outboxRow {
	t.Helper()
	out := make([]outboxRow, len(ids))
	for i, id := range ids {
		var lastErr *string
		if err := pool.QueryRow(context.Background(), "SELECT published_at IS NOT NULL, attempts, last_error FROM orders.outbox WHERE message_id = $1", id).
			Scan(&out[i].published, &out[i].attempts, &lastErr); err != nil {
			t.Fatal(err)
		}
		if lastErr != nil {
			out[i].lastError = *lastErr
		}
	}
	return out
}

// A pipelined batch costs about one round trip, keeps commit order and never
// has more than MaxInFlight acks outstanding.
func TestPipelinedRelayOverlapsRoundTrips(t *testing.T) {
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 40, true)
	pub := &asyncPublisher{rtt: 20 * time.Millisecond}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 100, MaxInFlight: 16}
	start := time.Now()
	n, err := r.RelayBatch(context.Background())
	took := time.Since(start)
	if err != nil || n != 40 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if got := pub.storedIDs(); !slices.Equal(got, ids) {
		t.Fatalf("stored out of commit order:\n%v\n%v", got, ids)
	}
	if pub.maxInFlight != 16 {
		t.Fatalf("max acks in flight = %d, want 16", pub.maxInFlight)
	}
	// Sequential would take 40 x 20ms = 800ms; 16 in flight needs 3 windows.
	if took > 400*time.Millisecond {
		t.Fatalf("pipelined batch took %v", took)
	}
	if p, _ := outbox.Pending(context.Background(), pool, "orders"); p != 0 {
		t.Fatalf("pending = %d", p)
	}
}

// A rejected message stops further sends. Messages already in flight behind
// it are acknowledged and marked (they are in the stream); the rejected one
// keeps its error and is retried first, before the never-sent rest.
func TestPipelinedRelayFailureMarksAckedAndRetriesRest(t *testing.T) {
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 10, true)
	pub := &asyncPublisher{nackOn: map[string]bool{ids[2]: true}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 10, MaxInFlight: 4}
	ctx := context.Background()

	n, err := r.RelayBatch(ctx)
	if err == nil || !strings.Contains(err.Error(), ids[2]) || n != 5 {
		t.Fatalf("n=%d err=%v; want 5 published and an error naming %s", n, err, ids[2])
	}
	// Window of 4: rows 0-3 sent; acking 0 and 1 lets 4 and 5 go out; the
	// nack of 2 stops sending, and 3, 4, 5 are still collected.
	rows := outboxRows(t, pool, ids)
	for i, rw := range rows {
		switch {
		case i == 2:
			if rw.published || rw.attempts != 1 || rw.lastError != "stream rejected message" {
				t.Fatalf("failed row = %+v", rw)
			}
		case i <= 5:
			if !rw.published || rw.attempts != 1 || rw.lastError != "" {
				t.Fatalf("row %d = %+v, want published", i, rw)
			}
		default:
			if rw.published || rw.attempts != 0 {
				t.Fatalf("row %d = %+v, want untouched (never sent)", i, rw)
			}
		}
	}

	pub.heal()
	if n, err := r.RelayBatch(ctx); err != nil || n != 5 {
		t.Fatalf("retry: n=%d err=%v", n, err)
	}
	want := []string{ids[0], ids[1], ids[3], ids[4], ids[5], ids[2], ids[6], ids[7], ids[8], ids[9]}
	if got := pub.storedIDs(); !slices.Equal(got, want) {
		t.Fatalf("stored = %v\nwant     %v", got, want)
	}
}

// A message the connection refuses to send at all stops the batch there;
// what was already sent is still collected.
func TestPipelinedRelaySendErrorStopsBatch(t *testing.T) {
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 6, true)
	pub := &asyncPublisher{rtt: time.Millisecond, refuseOn: map[string]bool{ids[3]: true}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 10, MaxInFlight: 8}
	n, err := r.RelayBatch(context.Background())
	if err == nil || n != 3 {
		t.Fatalf("n=%d err=%v, want 3 and an error", n, err)
	}
	rows := outboxRows(t, pool, ids)
	if rows[3].lastError != "connection closed" || rows[3].published || rows[4].published || rows[4].attempts != 0 {
		t.Fatalf("rows = %+v", rows)
	}
	if got := pub.storedIDs(); !slices.Equal(got, ids[:3]) {
		t.Fatalf("stored = %v", got)
	}
}

// MaxInFlight 1 keeps the strict mode: one message per round trip and
// nothing after a failure is sent.
func TestMaxInFlightOneIsStrictlyOrdered(t *testing.T) {
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 6, true)
	pub := &asyncPublisher{nackOn: map[string]bool{ids[2]: true}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, BatchSize: 10, MaxInFlight: 1}
	if n, err := r.RelayBatch(context.Background()); err == nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if pub.maxInFlight != 1 || len(pub.sent) != 3 {
		t.Fatalf("max in flight %d, sent %d; want 1 and 3", pub.maxInFlight, len(pub.sent))
	}
	pub.heal()
	if _, err := r.RelayBatch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := pub.storedIDs(); !slices.Equal(got, ids) {
		t.Fatalf("stored = %v, want commit order", got)
	}
}

// Each pipelined publish still gets its own producer span, ended with the
// broker's verdict.
func TestPipelinedRelaySpans(t *testing.T) {
	spans := testutil.Spans()
	pool := testutil.NewDB(t)
	ids := enqueue(t, pool, 3, true)
	pub := &asyncPublisher{nackOn: map[string]bool{ids[1]: true}}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: pub, MaxInFlight: 8}
	_, _ = r.RelayBatch(context.Background())
	status := map[string]codes.Code{}
	for _, s := range spans.Ended() {
		if id := testutil.SpanAttr(s, "messaging.message.id"); slices.Contains(ids, id) {
			status[id] = s.Status().Code
		}
	}
	if len(status) != 3 || status[ids[0]] == codes.Error || status[ids[1]] != codes.Error || status[ids[2]] == codes.Error {
		t.Fatalf("span statuses = %v", status)
	}
}

// Against a real JetStream the pipelined relay stores a large backlog in
// exactly commit order.
func TestPipelinedRelayJetStreamOrder(t *testing.T) {
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	var ids []string
	for range 5 {
		ids = append(ids, enqueue(t, pool, 100, true)...)
	}
	r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: messaging.Publisher{JS: ns.JS}, BatchSize: 200, MaxInFlight: 64}
	ctx := context.Background()
	total := 0
	for total < len(ids) {
		n, err := r.RelayBatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	stream, err := ns.JS.Stream(ctx, messaging.PipelineStream)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		msg, err := stream.GetMsg(ctx, uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		if got := msg.Header.Get("Nats-Msg-Id"); got != id {
			t.Fatalf("stream seq %d has %s, want %s", i+1, got, id)
		}
	}
}
