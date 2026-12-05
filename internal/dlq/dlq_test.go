package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

type published struct {
	subject, msgID string
	data           []byte
	headers        map[string]string
}

type fakePublisher struct {
	mu   sync.Mutex
	err  error
	msgs []published
}

func (p *fakePublisher) Publish(_ context.Context, subject, msgID string, data []byte, headers map[string]string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.msgs = append(p.msgs, published{subject, msgID, data, headers})
	return nil
}

var seq int64

// insert adds a pending dead letter directly, as the recorder would.
func insert(t *testing.T, pool *pgxpool.Pool, consumer string, body []byte, headers map[string]string) int64 {
	t.Helper()
	seq++
	var msgID *uuid.UUID
	if env, err := messaging.Decode(body); err == nil {
		msgID = &env.ID
	}
	if headers == nil {
		headers = map[string]string{}
	}
	hdr, _ := json.Marshal(headers)
	var id int64
	if err := pool.QueryRow(context.Background(), `INSERT INTO ops.dead_letters
		(dlq_stream_seq, message_id, consumer, original_subject, body, headers, error, attempts)
		VALUES ($1, $2, $3, $4, $5, $6, 'boom', 5) RETURNING id`,
		seq, msgID, consumer, "cmd."+consumer+".x", body, hdr).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func envelope(t *testing.T) messaging.Envelope {
	t.Helper()
	env, err := messaging.New(messaging.CmdChargePayment, uuid.New(), messaging.ChargePayment{CustomerID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func body(t *testing.T, env messaging.Envelope) []byte {
	t.Helper()
	b, err := env.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRecordIsIdempotentPerStreamSequence(t *testing.T) {
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	env := envelope(t)
	msg := nats.NewMsg(messaging.DLQSubjectPrefix + "payment")
	msg.Data = body(t, env)
	msg.Header.Set(messaging.HeaderDLQSubject, "cmd.payment.charge")
	msg.Header.Set(messaging.HeaderDLQError, "gateway timeout")
	msg.Header.Set(messaging.HeaderDLQAttempts, "5")
	if _, err := ns.JS.PublishMsg(ctx, msg); err != nil {
		t.Fatal(err)
	}

	cons, err := ns.JS.CreateConsumer(ctx, messaging.DLQStream, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	m, err := cons.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	r := &Recorder{Pool: pool, JS: ns.JS}
	for range 2 { // a redelivery after a lost ack
		if err := r.Record(ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	s := &Store{Pool: pool}
	list, err := s.List(ctx, Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("%d dead letters, want 1", len(list))
	}
	d := list[0]
	// No consumer header: the consumer name comes from the dlq.<consumer> subject.
	if d.Consumer != "payment" || d.OriginalSubject != "cmd.payment.charge" || d.Error != "gateway timeout" ||
		d.Attempts != 5 || d.Status != StatusPending {
		t.Fatalf("recorded %+v", d)
	}
	if d.MessageID == nil || *d.MessageID != env.ID || d.OrderID == nil || *d.OrderID != env.OrderID {
		t.Fatalf("ids not taken from the envelope: %+v", d)
	}
}

func TestReplayPublishesAndResolves(t *testing.T) {
	pool := testutil.NewDB(t)
	pub := &fakePublisher{}
	s := &Store{Pool: pool, Publisher: pub}
	ctx := context.Background()
	env := envelope(t)
	id := insert(t, pool, "payment", body(t, env), nil)

	d, err := s.Replay(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if d.Status != StatusReplayed || d.ReplayCount != 1 || d.ResolvedAt == nil {
		t.Fatalf("replayed %+v", d)
	}
	if len(pub.msgs) != 1 {
		t.Fatalf("%d publishes", len(pub.msgs))
	}
	p := pub.msgs[0]
	// The broker dedup id must differ from the original publish (the message
	// id), or JetStream would drop the replay as a duplicate.
	if p.subject != "cmd.payment.x" || p.msgID != env.ID.String()+":replay:1" || string(p.data) != string(body(t, env)) {
		t.Fatalf("published %s %s %s", p.subject, p.msgID, p.data)
	}
	if p.headers[messaging.HeaderReplayCount] != "1" {
		t.Fatalf("headers %v", p.headers)
	}

	if _, err := s.Replay(ctx, id); !errors.Is(err, ErrNotPending) {
		t.Fatalf("second replay err = %v", err)
	}
	if err := s.Discard(ctx, id); !errors.Is(err, ErrNotPending) {
		t.Fatalf("discard after replay err = %v", err)
	}
	if len(pub.msgs) != 1 {
		t.Fatalf("%d publishes after refused replay", len(pub.msgs))
	}
}

func TestReplayPublishFailureLeavesPending(t *testing.T) {
	pool := testutil.NewDB(t)
	pub := &fakePublisher{err: errors.New("nats down")}
	s := &Store{Pool: pool, Publisher: pub}
	ctx := context.Background()
	id := insert(t, pool, "inventory", body(t, envelope(t)), nil)

	if _, err := s.Replay(ctx, id); err == nil {
		t.Fatal("replay succeeded with the broker down")
	}
	d, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if d.Status != StatusPending || d.ReplayCount != 0 {
		t.Fatalf("after failed replay %+v", d)
	}

	pub.err = nil
	if _, err := s.Replay(ctx, id); err != nil {
		t.Fatalf("retry after broker recovered: %v", err)
	}
}

func TestReplayWithoutMessageIDUsesStreamSequence(t *testing.T) {
	pool := testutil.NewDB(t)
	pub := &fakePublisher{}
	s := &Store{Pool: pool, Publisher: pub}
	id := insert(t, pool, "shipping", []byte("not json \xff"), nil)

	d, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	// An undecodable body is still served as valid JSON (a string).
	var asString string
	if err := json.Unmarshal(d.Body, &asString); err != nil {
		t.Fatalf("body %s is not a JSON string: %v", d.Body, err)
	}
	if d.MessageID != nil || d.OrderID != nil {
		t.Fatalf("ids from an undecodable body: %+v", d)
	}
	if _, err := s.Replay(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if got, want := pub.msgs[0].msgID, "dlq-"+strconv.FormatUint(d.DLQStreamSeq, 10)+":replay:1"; got != want {
		t.Fatalf("msg id %q, want %q", got, want)
	}
}

func TestDiscardListAndCounts(t *testing.T) {
	pool := testutil.NewDB(t)
	s := &Store{Pool: pool, Publisher: &fakePublisher{}}
	ctx := context.Background()

	pay1 := insert(t, pool, "payment", body(t, envelope(t)), nil)
	pay2 := insert(t, pool, "payment", body(t, envelope(t)), nil)
	inv := insert(t, pool, "inventory", body(t, envelope(t)), nil)
	ship := insert(t, pool, "shipping", body(t, envelope(t)), nil)

	if err := s.Discard(ctx, pay1); err != nil {
		t.Fatal(err)
	}
	if err := s.Discard(ctx, pay1); !errors.Is(err, ErrNotPending) {
		t.Fatalf("second discard err = %v", err)
	}
	if err := s.Discard(ctx, 999999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("discard missing err = %v", err)
	}
	if _, err := s.Replay(ctx, 999999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replay missing err = %v", err)
	}
	if _, err := s.Replay(ctx, ship); err != nil {
		t.Fatal(err)
	}

	ids := func(f Filter) []int64 {
		t.Helper()
		list, err := s.List(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		out := []int64{}
		for _, d := range list {
			out = append(out, d.ID)
		}
		return out
	}
	eq := func(name string, got, want []int64) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %v, want %v", name, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: %v, want %v", name, got, want)
			}
		}
	}
	eq("all, newest first", ids(Filter{}), []int64{ship, inv, pay2, pay1})
	eq("pending", ids(Filter{Status: StatusPending}), []int64{inv, pay2})
	eq("payment", ids(Filter{Consumer: "payment"}), []int64{pay2, pay1})
	eq("pending payment", ids(Filter{Status: StatusPending, Consumer: "payment"}), []int64{pay2})
	eq("limit", ids(Filter{Limit: 2}), []int64{ship, inv})
	eq("limit out of range falls back to default", ids(Filter{Limit: 10_000}), []int64{ship, inv, pay2, pay1})

	counts, err := s.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[Status]int64{StatusPending: 2, StatusReplayed: 1, StatusDiscarded: 1}
	for st, n := range want {
		if counts[st] != n {
			t.Fatalf("counts %v, want %v", counts, want)
		}
	}
}

func TestConcurrentReplaysPublishOnce(t *testing.T) {
	pool := testutil.NewDB(t)
	pub := &fakePublisher{}
	s := &Store{Pool: pool, Publisher: pub}
	id := insert(t, pool, "payment", body(t, envelope(t)), nil)

	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, notPending := 0, 0
	for range 8 { // two operators double-clicking Replay
		wg.Go(func() {
			_, err := s.Replay(context.Background(), id)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, ErrNotPending):
				notPending++
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if ok != 1 || notPending != 7 || len(pub.msgs) != 1 {
		t.Fatalf("ok=%d notPending=%d publishes=%d", ok, notPending, len(pub.msgs))
	}
}
