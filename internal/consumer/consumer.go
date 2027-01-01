// Package consumer runs JetStream pull consumers with retries, exponential
// backoff and a dead-letter queue.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/mananbatraa/event-order-pipeline/internal/breaker"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/tracing"
)

// Handler processes one decoded message. Returning nil acks it. Returning a
// Permanent error dead-letters it immediately; any other error is retried
// with backoff until MaxAttempts, then dead-lettered. It is not called for a
// message whose deadline has passed.
type Handler func(ctx context.Context, env messaging.Envelope) error

// PermanentError marks a failure that retrying cannot fix.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err so the runner dead-letters without retrying.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

// IsPermanent reports whether err (or anything it wraps) is permanent.
func IsPermanent(err error) bool {
	var p *PermanentError
	return errors.As(err, &p)
}

// Outcome is what the runner did with a message (for logs, metrics, tests).
type Outcome string

// Outcomes.
const (
	Acked        Outcome = "acked"
	Retried      Outcome = "retried"
	DeadLettered Outcome = "dead_lettered"
	// Held: the dependency behind Breaker is down, so the message stays
	// with the runner and the delivery does not count as an attempt.
	Held Outcome = "held"
	// Expired: the message's deadline passed before it was handled, so its
	// sender has given up on it. It was acked without running the handler
	// (or, if an attempt had just failed, without another one).
	Expired Outcome = "expired"
)

// Runner consumes one durable consumer.
type Runner struct {
	JS             jetstream.JetStream
	Stream         string
	Name           string // durable name; also the DLQ subject suffix
	FilterSubjects []string
	Handler        Handler
	MaxAttempts    int
	Backoff        Backoff
	HandlerTimeout time.Duration
	AckWait        time.Duration
	MaxAckPending  int
	// Workers is how many messages are handled concurrently. Messages are
	// sharded by order id, so one order's messages are still handled one
	// at a time in delivery order while different orders run in parallel.
	// Default 1 (strictly sequential).
	Workers int
	Logger  *slog.Logger

	// Breaker, if set, guards the third party the handler calls (through
	// Breaker.Do). While it is open the runner holds its messages instead
	// of failing them, so an outage does not use up their attempts and
	// flood the DLQ.
	Breaker *breaker.Breaker

	// Now is the clock message deadlines are checked against. Default
	// time.Now.
	Now func() time.Time

	// OnOutcome, if set, is called after each delivery is settled, with the
	// time spent on it.
	OnOutcome func(subject string, o Outcome, d time.Duration)
}

func (r *Runner) defaults() {
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = 5
	}
	if r.HandlerTimeout <= 0 {
		r.HandlerTimeout = 10 * time.Second
	}
	if r.AckWait <= 0 {
		r.AckWait = r.HandlerTimeout + 20*time.Second
	}
	if r.MaxAckPending <= 0 {
		r.MaxAckPending = 256
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
	if r.Stream == "" {
		r.Stream = messaging.PipelineStream
	}
	if r.Workers <= 0 {
		r.Workers = 1
	}
	if r.Now == nil {
		r.Now = time.Now
	}
}

// Run creates (or updates) the durable consumer and processes messages until
// ctx is cancelled.
func (r *Runner) Run(ctx context.Context) error {
	r.defaults()
	log := r.Logger.With("component", "consumer", "consumer", r.Name)
	cons, err := r.JS.CreateOrUpdateConsumer(ctx, r.Stream, jetstream.ConsumerConfig{
		Durable:        r.Name,
		FilterSubjects: r.FilterSubjects,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        r.AckWait,
		// The runner counts attempts itself and dead-letters, so the server
		// must never give up on a message silently.
		MaxDeliver:    -1,
		MaxAckPending: r.MaxAckPending,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return fmt.Errorf("create consumer %s: %w", r.Name, err)
	}
	iter, err := cons.Messages(jetstream.PullMaxMessages(64))
	if err != nil {
		return fmt.Errorf("consume %s: %w", r.Name, err)
	}
	stop := context.AfterFunc(ctx, iter.Stop)
	defer stop()
	log.Info("consumer started", "filters", r.FilterSubjects, "workers", r.Workers)

	shards := make([]*queue, r.Workers)
	for i := range shards {
		shards[i] = newQueue()
	}
	var wg sync.WaitGroup
	for _, q := range shards {
		wg.Go(func() { r.work(ctx, log, q) })
	}
	wg.Go(func() { r.keepAlive(ctx, shards) })
	defer func() {
		wg.Wait()
		// Let whatever is still waiting be redelivered promptly elsewhere.
		for _, q := range shards {
			for _, d := range q.waiting() {
				_ = d.msg.Nak()
			}
		}
	}()
	for {
		msg, err := iter.Next()
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) || ctx.Err() != nil {
				return nil
			}
			log.Warn("next message", "err", err)
			continue
		}
		// Never blocks: the server stops delivering at MaxAckPending.
		shards[Shard(msg.Data(), r.Workers)].push(delivery{msg: msg, received: time.Now()})
	}
}

// work handles one shard's messages in order until ctx ends. The message
// stays at the head of the queue while the breaker holds it back, where
// keepAlive renews its ack deadline.
func (r *Runner) work(ctx context.Context, log *slog.Logger, q *queue) {
	for q.wait(ctx) {
		permit, err := r.Breaker.Acquire(ctx)
		if err != nil {
			return
		}
		d := q.pop()
		if r.handle(ctx, log, d, permit) == Held {
			// To the back, so that a message which can never succeed does
			// not spend every probe while healthy ones wait behind it.
			q.push(d)
		}
		permit.Release()
	}
}

// keepAlive renews the ack deadline of messages waiting in the runner.
// Without it, a message queued behind slow ones (or held by the breaker) for
// longer than AckWait would be redelivered, and each redelivery counts as an
// attempt although it was never tried.
func (r *Runner) keepAlive(ctx context.Context, shards []*queue) {
	tick := time.NewTicker(r.AckWait / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for _, q := range shards {
				for _, d := range q.waiting() {
					// Fails if it was settled meanwhile: nothing to renew.
					_ = d.msg.InProgress()
				}
			}
		}
	}
}

// Shard picks the worker for a message body: by order id, so one order's
// messages share a worker. Undecodable bodies go to worker 0 (they are
// dead-lettered there).
func Shard(body []byte, workers int) int {
	if workers <= 1 {
		return 0
	}
	var head struct {
		OrderID uuid.UUID `json:"order_id"`
	}
	if json.Unmarshal(body, &head) != nil || head.OrderID == uuid.Nil {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(head.OrderID[:])
	return int(h.Sum32() % uint32(workers)) //nolint:gosec // workers is small and positive
}

// handle tries one message and settles it with the server, unless the
// outcome is Held.
func (r *Runner) handle(ctx context.Context, log *slog.Logger, d delivery, permit *breaker.Permit) Outcome {
	msg, start := d.msg, time.Now()
	if start.Sub(d.received) > r.AckWait/4 {
		_ = msg.InProgress() // give the handler a full ack deadline
	}
	attempt := 1
	var streamSeq uint64
	if md, err := msg.Metadata(); err == nil {
		attempt = int(md.NumDelivered) //nolint:gosec // delivery counts are small
		streamSeq = md.Sequence.Stream
	}
	log = log.With("subject", msg.Subject(), "attempt", attempt, "stream_seq", streamSeq)

	// The process span continues the producer's trace and is the parent of
	// everything the handler does, including the messages it enqueues.
	ctx, span := tracing.Tracer().Start(tracing.ExtractNATS(ctx, msg.Headers()), "process "+msg.Subject(),
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			semconv.MessagingDestinationName(msg.Subject()),
			semconv.MessagingConsumerGroupName(r.Name),
			attribute.Int("messaging.delivery.attempt", attempt),
			attribute.Int64("messaging.nats.stream_sequence", int64(streamSeq)), //nolint:gosec // stream sequences fit in int64
		))
	var spanErr error
	defer func() { tracing.End(span, spanErr) }()
	if sc := span.SpanContext(); sc.IsValid() {
		log = log.With("trace_id", sc.TraceID().String())
	}

	env, err := messaging.Decode(msg.Data())
	if err != nil {
		spanErr = err
		o := r.deadLetter(ctx, log, msg, attempt, streamSeq, err, start)
		span.SetAttributes(attribute.String("consumer.outcome", string(o)))
		return o
	}
	log = log.With("message_id", env.ID, "order_id", env.OrderID)
	span.SetAttributes(semconv.MessagingMessageID(env.ID.String()), tracing.OrderID(env.OrderID.String()))

	if env.Expired(r.Now()) {
		return r.expire(log, span, msg, env, start)
	}

	hctx, cancel := context.WithTimeout(ctx, r.HandlerTimeout)
	err = r.safeHandle(breaker.NewContext(hctx, permit), env)
	cancel()
	spanErr = err

	outcome := Retried
	switch {
	case err == nil:
		if ackErr := msg.Ack(); ackErr != nil {
			log.Warn("ack failed; message will be redelivered", "err", ackErr)
		}
		outcome = Acked
		r.outcome(msg.Subject(), Acked, start)
	case ctx.Err() != nil:
		// Shutting down: let the message be redelivered promptly elsewhere.
		_ = msg.Nak()
		return Retried
	case IsPermanent(err):
		outcome = r.deadLetter(ctx, log, msg, attempt, streamSeq, err, start)
	case env.Expired(r.Now()):
		// Neither a retry nor an operator's replay could do anything.
		log.Warn("handler failed and the deadline has passed; giving up", "err", err)
		return r.expire(log, span, msg, env, start)
	case permit.Blamed():
		log.Warn("dependency down; holding the message", "err", err)
		outcome = Held
		r.outcome(msg.Subject(), Held, start)
	case attempt >= r.MaxAttempts:
		outcome = r.deadLetter(ctx, log, msg, attempt, streamSeq, err, start)
	default:
		delay := r.Backoff.Delay(attempt)
		log.Warn("handler failed; retrying", "err", err, "retry_in", delay.String())
		if nakErr := msg.NakWithDelay(delay); nakErr != nil {
			log.Warn("nak failed", "err", nakErr)
		}
		r.outcome(msg.Subject(), Retried, start)
	}
	span.SetAttributes(attribute.String("consumer.outcome", string(outcome)))
	return outcome
}

// expire settles a message whose deadline has passed: its sender compensates
// by itself, so there is nothing to do, answer or dead-letter.
func (r *Runner) expire(log *slog.Logger, span trace.Span, msg jetstream.Msg, env messaging.Envelope, start time.Time) Outcome {
	log.Info("message expired; dropped", "deadline", env.Deadline, "late_by", r.Now().Sub(*env.Deadline).String())
	if err := msg.Ack(); err != nil {
		log.Warn("ack failed; message will be redelivered", "err", err)
	}
	r.outcome(msg.Subject(), Expired, start)
	span.SetAttributes(attribute.String("consumer.outcome", string(Expired)))
	return Expired
}

// safeHandle converts a handler panic into a permanent error so one poison
// message cannot crash the service.
func (r *Runner) safeHandle(ctx context.Context, env messaging.Envelope) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = Permanent(fmt.Errorf("handler panic: %v", p))
		}
	}()
	return r.Handler(ctx, env)
}

// deadLetter publishes the original message to dlq.<name> with failure
// headers, then acks the original. If the DLQ publish fails the original is
// nak'd instead, so nothing is lost. It returns what happened.
func (r *Runner) deadLetter(ctx context.Context, log *slog.Logger, msg jetstream.Msg, attempt int, streamSeq uint64, cause error, start time.Time) Outcome {
	dlq := nats.NewMsg(messaging.DLQSubjectPrefix + r.Name)
	dlq.Data = msg.Data()
	for k, vs := range msg.Headers() {
		if k == jetstream.MsgIDHeader {
			continue
		}
		for _, v := range vs {
			dlq.Header.Add(k, v)
		}
	}
	errText := cause.Error()
	if len(errText) > 2000 {
		errText = errText[:2000]
	}
	dlq.Header.Set(messaging.HeaderDLQConsumer, r.Name)
	dlq.Header.Set(messaging.HeaderDLQSubject, msg.Subject())
	dlq.Header.Set(messaging.HeaderDLQError, errText)
	dlq.Header.Set(messaging.HeaderDLQAttempts, strconv.Itoa(attempt))
	dlq.Header.Set(messaging.HeaderDLQStreamSeq, strconv.FormatUint(streamSeq, 10))

	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// Dedup on the original stream sequence: a crash between this publish and
	// the ack below must not create two dead letters.
	dedupID := fmt.Sprintf("%s:%s:%d", r.Stream, r.Name, streamSeq)
	if _, err := r.JS.PublishMsg(pctx, dlq, jetstream.WithMsgID(dedupID)); err != nil {
		log.Error("dead-letter publish failed; will retry", "err", err)
		_ = msg.NakWithDelay(r.Backoff.Delay(attempt))
		r.outcome(msg.Subject(), Retried, start)
		return Retried
	}
	log.Error("message dead-lettered", "err", cause)
	if err := msg.Ack(); err != nil {
		log.Warn("ack after dead-letter failed", "err", err)
	}
	r.outcome(msg.Subject(), DeadLettered, start)
	return DeadLettered
}

func (r *Runner) outcome(subject string, o Outcome, start time.Time) {
	if r.OnOutcome != nil {
		r.OnOutcome(subject, o, time.Since(start))
	}
}
