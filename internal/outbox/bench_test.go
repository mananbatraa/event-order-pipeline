package outbox_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/outbox"
	"github.com/mananbatraa/event-order-pipeline/internal/testutil"
)

// BenchmarkRelayDrain measures how fast the relay drains a backlog (say,
// after a broker outage) into a real JetStream server, with and without
// pipelining, over a link with the given round-trip time added.
//
//	go test -run '^$' -bench RelayDrain -benchtime 3x ./internal/outbox/
func BenchmarkRelayDrain(b *testing.B) {
	const backlog = 2000
	for _, rtt := range []time.Duration{0, time.Millisecond, 5 * time.Millisecond} {
		for _, inFlight := range []int{1, 64, 256} {
			b.Run(fmt.Sprintf("rtt=%v/in_flight=%d", rtt, inFlight), func(b *testing.B) {
				pool := testutil.NewDB(b)
				ns := testutil.StartNATS(b)
				addr := ns.Server.Addr().String()
				if rtt > 0 {
					addr = testutil.LatencyProxy(b, addr, rtt/2)
				}
				nc, js, err := messaging.Connect("nats://"+addr, b.Name())
				if err != nil {
					b.Fatal(err)
				}
				defer nc.Close()
				r := &outbox.Relay{Pool: pool, Schema: "orders", Publisher: messaging.Publisher{JS: js},
					BatchSize: 500, MaxInFlight: inFlight}
				ctx := context.Background()
				var elapsed time.Duration
				for range b.N {
					enqueue(b, pool, backlog, true)
					start := time.Now()
					for done := 0; done < backlog; {
						n, err := r.RelayBatch(ctx)
						if err != nil {
							b.Fatal(err)
						}
						done += n
					}
					elapsed += time.Since(start)
				}
				b.ReportMetric(float64(backlog*b.N)/elapsed.Seconds(), "msgs/s")
			})
		}
	}
}
