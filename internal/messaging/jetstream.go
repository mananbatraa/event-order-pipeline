package messaging

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Stream names and the headers this system adds to messages.
const (
	PipelineStream = "PIPELINE"
	DLQStream      = "DLQ"

	// DLQSubjectPrefix prefixes the consumer name: dlq.<consumer>.
	DLQSubjectPrefix = "dlq."

	HeaderReplayCount  = "Eop-Replay-Count"
	HeaderDLQConsumer  = "Eop-Dlq-Consumer"
	HeaderDLQSubject   = "Eop-Dlq-Original-Subject"
	HeaderDLQError     = "Eop-Dlq-Error"
	HeaderDLQAttempts  = "Eop-Dlq-Attempts"
	HeaderDLQStreamSeq = "Eop-Dlq-Stream-Seq"
)

// StreamOptions tunes the streams created by EnsureStreams.
type StreamOptions struct {
	Replicas  int
	MaxAge    time.Duration
	DedupeFor time.Duration
	Storage   jetstream.StorageType
}

// Pipeline stream limits used by DefaultStreamOptions.
const (
	// PipelineMaxAge is how long the pipeline stream keeps a message. It
	// bounds how late a redelivery can arrive, so inbox retention must be at
	// least this long (see inbox.Pruner).
	PipelineMaxAge = 7 * 24 * time.Hour
	// DedupeWindow is the broker's duplicate-publish window.
	DedupeWindow = 10 * time.Minute
)

// DefaultStreamOptions is a single-replica, file-backed setup.
func DefaultStreamOptions() StreamOptions {
	return StreamOptions{Replicas: 1, MaxAge: PipelineMaxAge, DedupeFor: DedupeWindow, Storage: jetstream.FileStorage}
}

// EnsureStreams creates or updates the pipeline and dead-letter streams. It is
// idempotent, so every service calls it at startup.
func EnsureStreams(ctx context.Context, js jetstream.JetStream, o StreamOptions) error {
	if o.Replicas == 0 {
		o.Replicas = 1
	}
	streams := []jetstream.StreamConfig{
		{
			Name:        PipelineStream,
			Description: "Order pipeline commands and events",
			Subjects:    []string{"cmd.>", "evt.>"},
			Storage:     o.Storage,
			Replicas:    o.Replicas,
			MaxAge:      o.MaxAge,
			Duplicates:  o.DedupeFor,
		},
		{
			Name:        DLQStream,
			Description: "Dead-lettered messages, recorded to Postgres for triage and replay",
			Subjects:    []string{DLQSubjectPrefix + ">"},
			Storage:     o.Storage,
			Replicas:    o.Replicas,
			MaxAge:      30 * 24 * time.Hour,
			Duplicates:  o.DedupeFor,
		},
	}
	for _, cfg := range streams {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("ensure stream %s: %w", cfg.Name, err)
		}
	}
	return nil
}

// Connect dials NATS with reconnects enabled and returns the connection and a
// JetStream context.
func Connect(url, name string) (*nats.Conn, jetstream.JetStream, error) {
	nc, err := nats.Connect(url,
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(500*time.Millisecond),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("connect nats %s: %w", url, err)
	}
	// Async publishes (the outbox relay's pipelined path) resolve with
	// ErrAsyncPublishTimeout instead of waiting forever for a lost ack.
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncTimeout(AsyncPublishTimeout))
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("jetstream: %w", err)
	}
	return nc, js, nil
}

// AsyncPublishTimeout bounds how long an async publish waits for its ack.
const AsyncPublishTimeout = 10 * time.Second

// Publisher publishes raw messages to JetStream with a dedup id.
type Publisher struct {
	JS jetstream.JetStream
}

// Publish sends data on subject. msgID becomes the Nats-Msg-Id header so the
// broker drops a re-publish inside the stream's duplicate window.
func (p Publisher) Publish(ctx context.Context, subject, msgID string, data []byte, headers map[string]string) error {
	if _, err := p.JS.PublishMsg(ctx, newMsg(subject, data, headers), jetstream.WithMsgID(msgID)); err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}

// PublishAsync sends like Publish but returns as soon as the message is
// written to the connection. wait blocks until the broker acks (or rejects)
// it, or ctx ends. Messages sent on one connection are stored in send order.
func (p Publisher) PublishAsync(subject, msgID string, data []byte, headers map[string]string) (wait func(context.Context) error, err error) {
	f, err := p.JS.PublishMsgAsync(newMsg(subject, data, headers), jetstream.WithMsgID(msgID))
	if err != nil {
		return nil, fmt.Errorf("publish %s: %w", subject, err)
	}
	return func(ctx context.Context) error {
		select {
		case <-f.Ok():
			return nil
		case err := <-f.Err():
			return fmt.Errorf("publish %s: %w", subject, err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

func newMsg(subject string, data []byte, headers map[string]string) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Data = data
	for k, v := range headers {
		msg.Header.Set(k, v)
	}
	return msg
}
