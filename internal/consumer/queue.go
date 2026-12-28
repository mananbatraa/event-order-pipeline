package consumer

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// delivery is a message the runner received but has not settled.
type delivery struct {
	msg      jetstream.Msg
	received time.Time
}

// queue is one shard's FIFO of waiting deliveries: any number of producers,
// one worker consuming it.
type queue struct {
	mu    sync.Mutex
	items []delivery
	ready chan struct{} // buffered; signals the worker that items were added
}

func newQueue() *queue { return &queue{ready: make(chan struct{}, 1)} }

func (q *queue) push(d delivery) {
	q.mu.Lock()
	q.items = append(q.items, d)
	q.mu.Unlock()
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// wait blocks until the queue has an item (true) or ctx ends (false).
func (q *queue) wait(ctx context.Context) bool {
	for ctx.Err() == nil {
		q.mu.Lock()
		n := len(q.items)
		q.mu.Unlock()
		if n > 0 {
			return true
		}
		select {
		case <-q.ready:
		case <-ctx.Done():
		}
	}
	return false
}

// pop removes the head. Only the worker calls it, after wait returned true.
func (q *queue) pop() delivery {
	q.mu.Lock()
	defer q.mu.Unlock()
	d := q.items[0]
	q.items = slices.Delete(q.items, 0, 1)
	return d
}

// waiting returns a snapshot of the queued deliveries.
func (q *queue) waiting() []delivery {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.items)
}
