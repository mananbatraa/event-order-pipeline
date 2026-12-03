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

// DefaultStreamOptions is a single-replica, file-backed setup.
func DefaultStreamOptions() StreamOptions {
	return StreamOptions{Replicas: 1, MaxAge: 7 * 24 * time.Hour, DedupeFor: 10 * time.Minute, Storage: jetstream.FileStorage}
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
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("jetstream: %w", err)
	}
	return nc, js, nil
}

// Publisher publishes raw messages to JetStream with a dedup id.
type Publisher struct {
	JS jetstream.JetStream
}

// Publish sends data on subject. msgID becomes the Nats-Msg-Id header so the
// broker drops a re-publish inside the stream's duplicate window.
func (p Publisher) Publish(ctx context.Context, subject, msgID string, data []byte, headers map[string]string) error {
	msg := nats.NewMsg(subject)
	msg.Data = data
	for k, v := range headers {
		msg.Header.Set(k, v)
	}
	if _, err := p.JS.PublishMsg(ctx, msg, jetstream.WithMsgID(msgID)); err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}
