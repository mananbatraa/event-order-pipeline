// Package breaker is a circuit breaker for third-party dependencies whose
// callers would rather wait than fail.
//
// A classic breaker rejects calls while it is open. A message consumer has a
// better option: keep the message and try later. So callers ask for
// permission with Acquire, which blocks while the dependency is down, and
// report results by making the actual call through Do.
package breaker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// State of a breaker.
type State int

// States, ordered by severity so the value works as a gauge.
const (
	Closed   State = iota // calls flow
	HalfOpen              // one probe at a time
	Open                  // nothing is called until the open interval ends
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case HalfOpen:
		return "half_open"
	default:
		return "open"
	}
}

// Config tunes a Breaker. Zero values take the defaults.
type Config struct {
	Window       int           // recent calls the failure ratio is computed over (20)
	MinCalls     int           // calls needed before the breaker may open (10, at most Window)
	FailureRatio float64       // opens at this share of failures (0.5)
	OpenMin      time.Duration // first open interval; doubles after each failed probe (1s)
	OpenMax      time.Duration // longest open interval (30s)
	CloseAfter   int           // successful probe calls needed to close (2)

	// IsFailure reports whether err says the dependency is unhealthy.
	// Business answers (a declined card) are healthy. Default: every error.
	// Cancelled calls never count either way; timed-out ones are failures.
	IsFailure func(error) bool
	// OnChange is called on every transition, in order and with the
	// breaker locked: it must be quick and must not call the breaker.
	OnChange func(from, to State)
}

func (c Config) withDefaults() Config {
	if c.Window <= 0 {
		c.Window = 20
	}
	if c.MinCalls <= 0 {
		c.MinCalls = 10
	}
	c.MinCalls = min(c.MinCalls, c.Window)
	if c.FailureRatio <= 0 {
		c.FailureRatio = 0.5
	}
	if c.OpenMin <= 0 {
		c.OpenMin = time.Second
	}
	if c.OpenMax <= 0 {
		c.OpenMax = 30 * time.Second
	}
	c.OpenMax = max(c.OpenMax, c.OpenMin)
	if c.CloseAfter <= 0 {
		c.CloseAfter = 2
	}
	if c.IsFailure == nil {
		c.IsFailure = func(error) bool { return true }
	}
	return c
}

// Breaker tracks one dependency. A nil *Breaker is always closed, so callers
// need no special case when it is disabled.
type Breaker struct {
	cfg Config

	mu    sync.Mutex
	state State
	// gen counts transitions. A call reports against the generation it
	// started in, so a slow failure from before the outage ended cannot
	// reopen a breaker that has closed since.
	gen       uint64
	failed    []bool // ring of the last Window results while closed
	next      int
	failures  int
	openFor   time.Duration
	probing   bool
	successes int
	waiters   []chan *Permit // FIFO, so one failing message cannot take every probe
}

// New returns a closed breaker.
func New(cfg Config) *Breaker { return &Breaker{cfg: cfg.withDefaults()} }

// State returns the current state.
func (b *Breaker) State() State {
	if b == nil {
		return Closed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Permit allows one unit of work (such as handling one message), however
// many calls it makes. It must be released.
type Permit struct {
	b        *Breaker
	gen      uint64
	probe    bool
	failed   atomic.Bool
	released atomic.Bool
}

// Blamed reports whether the work failed because of the outage: a call it
// made failed and the breaker is not closed. The caller should keep the work
// and try again rather than count an attempt against it.
func (p *Permit) Blamed() bool {
	return p != nil && p.failed.Load() && p.b.State() != Closed
}

// Release ends the work. If it was a probe, the next waiter may probe.
func (p *Permit) Release() {
	if p == nil || p.released.Swap(true) || !p.probe {
		return
	}
	b := p.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.gen == b.gen {
		b.probing = false
		b.admit()
	}
}

// Acquire blocks until work may start: at once while closed, in FIFO order
// as probes while half-open, and not at all while open. It fails only when
// ctx ends.
func (b *Breaker) Acquire(ctx context.Context) (*Permit, error) {
	if b == nil {
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.state == Closed {
		defer b.mu.Unlock()
		return &Permit{b: b, gen: b.gen}, nil
	}
	ch := make(chan *Permit, 1)
	b.waiters = append(b.waiters, ch)
	b.admit()
	b.mu.Unlock()

	select {
	case p := <-ch:
		return p, nil
	case <-ctx.Done():
		b.mu.Lock()
		b.waiters = slices.DeleteFunc(b.waiters, func(w chan *Permit) bool { return w == ch })
		b.mu.Unlock()
		select {
		case p := <-ch: // admitted just as ctx ended: pass the slot on
			p.Release()
		default:
		}
		return nil, ctx.Err()
	}
}

// admit hands permits to waiters as far as the state allows. Locked.
func (b *Breaker) admit() {
	for len(b.waiters) > 0 && (b.state == Closed || (b.state == HalfOpen && !b.probing)) {
		p := &Permit{b: b, gen: b.gen, probe: b.state == HalfOpen}
		b.probing = p.probe
		b.waiters[0] <- p // buffered; each waiter gets exactly one permit
		b.waiters = b.waiters[1:]
	}
}

type ctxKey struct{}

// NewContext returns ctx carrying p, so that calls made through Do are
// attributed to it.
func NewContext(ctx context.Context, p *Permit) context.Context {
	if p == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKey{}, p)
}

// Do makes one call to the dependency and records how it went. It never
// rejects the call: holding work back is Acquire's job.
func (b *Breaker) Do(ctx context.Context, call func(context.Context) error) error {
	if b == nil {
		return call(ctx)
	}
	p, _ := ctx.Value(ctxKey{}).(*Permit)
	if p == nil || p.b != b {
		b.mu.Lock()
		p = &Permit{b: b, gen: b.gen}
		b.mu.Unlock()
	}
	err := call(ctx)
	switch {
	case errors.Is(err, context.Canceled):
		// We gave up (shutdown); that says nothing about the dependency.
	case err != nil && (errors.Is(err, context.DeadlineExceeded) || b.cfg.IsFailure(err)):
		p.failed.Store(true)
		b.record(p, false)
	default:
		b.record(p, true)
	}
	return err
}

func (b *Breaker) record(p *Permit, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.gen != b.gen {
		return
	}
	switch b.state {
	case Closed:
		b.push(!ok)
		if !ok && len(b.failed) >= b.cfg.MinCalls && float64(b.failures) >= b.cfg.FailureRatio*float64(len(b.failed)) {
			b.open(b.cfg.OpenMin)
		}
	case HalfOpen:
		if !p.probe {
			return
		}
		if !ok {
			b.open(min(2*b.openFor, b.cfg.OpenMax))
			return
		}
		if b.successes++; b.successes >= b.cfg.CloseAfter {
			b.transition(Closed)
		}
	case Open: // no permit is ever issued for this generation
	}
}

func (b *Breaker) push(failed bool) {
	if len(b.failed) < b.cfg.Window {
		b.failed = append(b.failed, failed)
	} else {
		if b.failed[b.next] {
			b.failures--
		}
		b.failed[b.next] = failed
		b.next = (b.next + 1) % b.cfg.Window
	}
	if failed {
		b.failures++
	}
}

func (b *Breaker) open(d time.Duration) {
	b.openFor = d
	b.transition(Open)
	gen := b.gen
	time.AfterFunc(d, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.gen == gen {
			b.transition(HalfOpen)
		}
	})
}

// transition moves to a new state with fresh counters. Locked.
func (b *Breaker) transition(to State) {
	from := b.state
	b.state = to
	b.gen++
	b.failed, b.next, b.failures = b.failed[:0], 0, 0
	b.probing, b.successes = false, 0
	if b.cfg.OnChange != nil {
		b.cfg.OnChange(from, to)
	}
	b.admit()
}
