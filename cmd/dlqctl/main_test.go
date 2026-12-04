package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestDLQCtl(t *testing.T) {
	pool := testutil.NewDB(t)
	ns := testutil.StartNATS(t)
	ctx := context.Background()
	t.Setenv("DATABASE_URL", pool.Config().ConnString())
	t.Setenv("NATS_URL", ns.Server.ClientURL())

	env, _ := messaging.New(messaging.CmdChargePayment, uuid.New(), messaging.ChargePayment{AmountCents: 5})
	body, _ := env.Marshal()
	for i, consumer := range []string{"payment", "shipping"} {
		if _, err := pool.Exec(ctx, `INSERT INTO ops.dead_letters (dlq_stream_seq, message_id, consumer, original_subject, body, error, attempts)
			VALUES ($1, $2, $3, $4, $5, 'gateway down', 5)`, i+1, env.ID, consumer, env.Type, body); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := run(ctx, args, &out)
		return out.String(), err
	}

	out, err := run("list")
	if err != nil || !strings.Contains(out, "payment") || !strings.Contains(out, "gateway down") || strings.Count(out, "\n") != 3 {
		t.Fatalf("list: %v\n%s", err, out)
	}
	if out, err = run("list", "-consumer", "shipping"); err != nil || strings.Count(out, "\n") != 2 {
		t.Fatalf("list -consumer: %v\n%s", err, out)
	}
	if out, err = run("show", "1"); err != nil || !strings.Contains(out, `"original_subject": "cmd.payment.charge"`) || !strings.Contains(out, `"amount_cents": 5`) {
		t.Fatalf("show: %v\n%s", err, out)
	}

	stream, _ := ns.JS.Stream(ctx, messaging.PipelineStream)
	if out, err = run("replay", "-all", "-consumer", "payment"); err != nil || !strings.Contains(out, "replayed 1 -> cmd.payment.charge (replay #1)") {
		t.Fatalf("replay: %v\n%s", err, out)
	}
	if info, _ := stream.Info(ctx); info.State.Msgs != 1 {
		t.Fatalf("replay published %d messages", info.State.Msgs)
	}
	if out, err = run("replay", "1"); err == nil || !strings.Contains(out, "not pending") {
		t.Fatalf("second replay: %v\n%s", err, out)
	}
	if out, err = run("discard", "2"); err != nil || !strings.Contains(out, "discarded 2") {
		t.Fatalf("discard: %v\n%s", err, out)
	}
	if out, _ = run("list"); strings.Count(out, "\n") != 1 {
		t.Fatalf("pending list should be empty:\n%s", out)
	}
	if out, _ = run("list", "-status", ""); strings.Count(out, "\n") != 3 {
		t.Fatalf("all list:\n%s", out)
	}

	for _, bad := range [][]string{{}, {"nope"}, {"show"}, {"show", "x"}, {"discard"}, {"discard", "-all"}} {
		if _, err := run(bad...); err == nil {
			t.Errorf("%v: expected error", bad)
		}
	}
}

func TestDLQCtlStuck(t *testing.T) {
	pool := testutil.NewDB(t)
	ctx := context.Background()
	t.Setenv("DATABASE_URL", pool.Config().ConnString())
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := run(ctx, args, &out)
		return out.String(), err
	}
	if out, err := run("stuck"); err != nil || out != "no stuck orders\n" {
		t.Fatalf("empty stuck: %v\n%q", err, out)
	}

	overdue, idle, done := uuid.New(), uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO orders.orders (id, customer_id, status, total_cents, currency, ship_country, payment_token, deadline_at, updated_at, timeouts)
		VALUES ($1, 'c', 'RESERVED', 1, 'USD', 'US', 't', now() - interval '90 seconds', now() - interval '2 minutes', 1),
		       ($2, 'c', 'PENDING', 1, 'USD', 'US', 't', now() + interval '1 hour', now() - interval '45 seconds', 0),
		       ($3, 'c', 'COMPLETED', 1, 'USD', 'US', 't', NULL, now() - interval '1 hour', 0)`, overdue, idle, done); err != nil {
		t.Fatal(err)
	}
	env, _ := messaging.New(messaging.CmdChargePayment, overdue, messaging.ChargePayment{AmountCents: 5})
	body, _ := env.Marshal()
	if _, err := pool.Exec(ctx, `INSERT INTO ops.dead_letters (dlq_stream_seq, message_id, consumer, original_subject, body, error, attempts)
		VALUES (7, $1, 'payment', $2, $3, 'gateway down', 5)`, env.ID, env.Type, body); err != nil {
		t.Fatal(err)
	}

	out, err := run("stuck")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 || !strings.HasPrefix(lines[0], "ORDER") {
		t.Fatalf("want header + 2 orders:\n%s", out)
	}
	// Overdue first, with its age, how far overdue and the dead letter that blocks it.
	for _, want := range []string{overdue.String(), "RESERVED", "overdue", "2m0s", "1m30s", "1 (payment)"} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("first row lacks %q: %s", want, lines[1])
		}
	}
	for _, want := range []string{idle.String(), "PENDING", "no_progress", "45s"} {
		if !strings.Contains(lines[2], want) {
			t.Errorf("second row lacks %q: %s", want, lines[2])
		}
	}
	if strings.Contains(out, done.String()) {
		t.Errorf("completed order listed:\n%s", out)
	}

	if out, err = run("stuck", "-min-age", "1m", "-limit", "5"); err != nil || strings.Contains(out, idle.String()) || !strings.Contains(out, overdue.String()) {
		t.Fatalf("stuck -min-age 1m: %v\n%s", err, out)
	}
	for _, bad := range [][]string{{"stuck", "-min-age", "0s"}, {"stuck", "-min-age", "soon"}, {"stuck", "extra"}} {
		if _, err := run(bad...); err == nil {
			t.Errorf("%v: expected error", bad)
		}
	}
}
