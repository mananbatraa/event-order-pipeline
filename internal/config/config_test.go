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
		c.ConsumerWorkers != 8 || c.DBMaxConns != 20 {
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

	bad := FromMap(map[string]string{"CONSUMER_MAX_ATTEMPTS": "zero", "OUTBOX_POLL_INTERVAL": "soon", "LOG_LEVEL": "loud", "OUTBOX_BATCH_SIZE": "0",
		"CONSUMER_WORKERS": "0", "DB_MAX_CONNS": "-1"})
	LoadCommon(bad, "svc", ":1")
	err := bad.Err()
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"DATABASE_URL is required", "CONSUMER_MAX_ATTEMPTS", "OUTBOX_POLL_INTERVAL", "LOG_LEVEL", "OUTBOX_BATCH_SIZE", "CONSUMER_WORKERS", "DB_MAX_CONNS"} {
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
