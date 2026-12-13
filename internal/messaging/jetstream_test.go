package messaging_test

import (
	"context"
	"testing"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

func TestPublishAsync(t *testing.T) {
	ns := testutil.StartNATS(t)
	p := messaging.Publisher{JS: ns.JS}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	wait, err := p.PublishAsync("evt.order.created", "m-1", []byte("{}"), map[string]string{"X-A": "1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := wait(ctx); err != nil {
		t.Fatalf("ack: %v", err)
	}
	// Same id again inside the dedup window: acked, not stored twice.
	wait, _ = p.PublishAsync("evt.order.created", "m-1", []byte("{}"), nil)
	if err := wait(ctx); err != nil {
		t.Fatalf("duplicate ack: %v", err)
	}
	stream, _ := ns.JS.Stream(ctx, messaging.PipelineStream)
	info, _ := stream.Info(ctx)
	if info.State.Msgs != 1 {
		t.Fatalf("stream has %d messages, want 1", info.State.Msgs)
	}
	msg, err := stream.GetMsg(ctx, 1)
	if err != nil || msg.Header.Get("X-A") != "1" {
		t.Fatalf("stored message headers = %v (%v)", msg, err)
	}

	// No stream captures this subject: the broker's verdict is an error.
	wait, err = p.PublishAsync("nowhere.at.all", "m-2", nil, nil)
	if err == nil {
		err = wait(ctx)
	}
	if err == nil {
		t.Fatal("publish to a subject with no stream succeeded")
	}

	// A cancelled wait returns promptly.
	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	wait, err = p.PublishAsync("evt.order.created", "m-3", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = wait(done) // either the ack or ctx.Err(); must not block
}
