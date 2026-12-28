package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLoadCommonDefaults(t *testing.T) {
	e := FromMap(map[string]string{"DATABASE_URL": "postgres://x"})
	c := LoadCommon(e, "svc", ":9000")
	if err := e.Err(); err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != ":9000" || c.NATSURL != "nats://127.0.0.1:4222" || c.ConsumerMaxAttempts != 5 ||
		c.OutboxPollInterval != time.Second || c.LogLevel != slog.LevelInfo || c.ServiceName != "svc" ||
		c.ConsumerWorkers != 8 || c.DBMaxConns != 20 || c.OutboxMaxInFlight != 64 ||
		c.InboxRetention != 14*24*time.Hour || c.InboxPruneInterval != 5*time.Minute || c.InboxPruneBatch != 1000 ||
		c.BreakerWindow != 20 || c.BreakerMinCalls != 10 || c.BreakerFailureRatio != 0.5 ||
		c.BreakerOpenMin != time.Second || c.BreakerOpenMax != 30*time.Second {
		t.Fatalf("defaults wrong: %+v", c)
	}
}

func TestLoadCommonOverridesAndErrors(t *testing.T) {
	e := FromMap(map[string]string{
		"DATABASE_URL": " postgres://y ", "HTTP_ADDR": ":1", "CONSUMER_MAX_ATTEMPTS": "9",
		"OUTBOX_POLL_INTERVAL": "250ms", "LOG_LEVEL": "debug", "CONSUMER_WORKERS": "3", "DB_MAX_CONNS": "40",
	})
	c := LoadCommon(e, "svc", ":9000")
	if e.Err() != nil || c.DatabaseURL != "postgres://y" || c.HTTPAddr != ":1" || c.ConsumerMaxAttempts != 9 ||
		c.OutboxPollInterval != 250*time.Millisecond || c.LogLevel != slog.LevelDebug || c.ConsumerWorkers != 3 || c.DBMaxConns != 40 {
		t.Fatalf("overrides wrong: %+v err=%v", c, e.Err())
	}

	bad := FromMap(map[string]string{"CONSUMER_MAX_ATTEMPTS": "zero", "OUTBOX_POLL_INTERVAL": "soon", "LOG_LEVEL": "loud", "OUTBOX_BATCH_SIZE": "0", "OUTBOX_MAX_IN_FLIGHT": "0",
		"CONSUMER_WORKERS": "0", "DB_MAX_CONNS": "-1", "INBOX_RETENTION": "24h", "INBOX_PRUNE_INTERVAL": "0s", "INBOX_PRUNE_BATCH": "0",
		"BREAKER_FAILURE_RATIO": "1.1", "BREAKER_MIN_CALLS": "30", "BREAKER_OPEN_MIN": "1m"})
	LoadCommon(bad, "svc", ":1")
	err := bad.Err()
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"DATABASE_URL is required", "CONSUMER_MAX_ATTEMPTS", "OUTBOX_POLL_INTERVAL", "LOG_LEVEL", "OUTBOX_BATCH_SIZE", "OUTBOX_MAX_IN_FLIGHT", "CONSUMER_WORKERS", "DB_MAX_CONNS", "INBOX_RETENTION must be 0 (keep forever) or at least the pipeline stream's max age (168h0m0s)", "INBOX_PRUNE_INTERVAL", "INBOX_PRUNE_BATCH",
		"BREAKER_FAILURE_RATIO", "BREAKER_MIN_CALLS", "BREAKER_OPEN_MIN"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
}

func TestTypedGetters(t *testing.T) {
	e := FromMap(map[string]string{"F": "0.25", "L": " a, ,b ", "BADF": "x", "EMPTY": "  "})
	if e.Float("F", 1) != 0.25 || e.Float("MISSING", 1) != 1 {
		t.Error("Float")
	}
	if got := e.List("L", nil); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("List = %v", got)
	}
	if e.String("EMPTY", "def") != "def" {
		t.Error("blank should use default")
	}
	e.Float("BADF", 0)
	if e.Err() == nil {
		t.Error("bad float not reported")
	}
}

func TestTracingSettings(t *testing.T) {
	c := LoadCommon(FromMap(map[string]string{"DATABASE_URL": "x"}), "svc", ":1")
	if c.OTLPEndpoint != "" || c.TraceSampleRatio != 1 {
		t.Fatalf("tracing defaults: %q %v", c.OTLPEndpoint, c.TraceSampleRatio)
	}
	e := FromMap(map[string]string{"DATABASE_URL": "x", "OTEL_EXPORTER_OTLP_ENDPOINT": "http://jaeger:4318", "OTEL_TRACES_SAMPLER_ARG": "0.25"})
	c = LoadCommon(e, "svc", ":1")
	if e.Err() != nil || c.OTLPEndpoint != "http://jaeger:4318" || c.TraceSampleRatio != 0.25 {
		t.Fatalf("tracing overrides: %+v %v", c, e.Err())
	}
	// The traces-specific endpoint wins over the generic one.
	c = LoadCommon(FromMap(map[string]string{"DATABASE_URL": "x", "OTEL_EXPORTER_OTLP_ENDPOINT": "a:1", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "b:2"}), "svc", ":1")
	if c.OTLPEndpoint != "b:2" {
		t.Fatalf("endpoint = %q", c.OTLPEndpoint)
	}
	bad := FromMap(map[string]string{"DATABASE_URL": "x", "OTEL_TRACES_SAMPLER_ARG": "1.5"})
	LoadCommon(bad, "svc", ":1")
	if bad.Err() == nil || !strings.Contains(bad.Err().Error(), "OTEL_TRACES_SAMPLER_ARG") {
		t.Fatalf("want sampler error, got %v", bad.Err())
	}
}

func TestInboxRetentionBounds(t *testing.T) {
	for _, tc := range []struct {
		val string
		ok  bool
		get time.Duration
	}{
		{"0s", true, 0},                     // keep forever
		{"168h", true, 7 * 24 * time.Hour},  // exactly the stream's max age
		{"720h", true, 30 * 24 * time.Hour}, // longer is always safe
		{"167h59m", false, 0},               // a redelivery could outlive the record
		{"-1h", false, 0},
	} {
		e := FromMap(map[string]string{"DATABASE_URL": "postgres://x", "INBOX_RETENTION": tc.val})
		c := LoadCommon(e, "svc", ":1")
		if got := e.Err() == nil; got != tc.ok {
			t.Errorf("INBOX_RETENTION=%s: ok=%v err=%v", tc.val, got, e.Err())
		}
		if tc.ok && c.InboxRetention != tc.get {
			t.Errorf("INBOX_RETENTION=%s parsed as %v", tc.val, c.InboxRetention)
		}
	}
}
