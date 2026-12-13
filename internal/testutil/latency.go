package testutil

import (
	"net"
	"testing"
	"time"
)

// LatencyProxy forwards TCP connections to target and delays every chunk by
// oneWay in each direction, so a request/response round trip costs 2*oneWay
// more without limiting throughput (chunks are pipelined, order is kept).
// It returns the proxy's address and stops when the test ends.
func LatencyProxy(t testing.TB, target string, oneWay time.Duration) string {
	t.Helper()
	ctx := t.Context()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			var d net.Dialer
			u, err := d.DialContext(ctx, "tcp", target)
			if err != nil {
				_ = c.Close()
				continue
			}
			go delayedCopy(u, c, oneWay)
			go delayedCopy(c, u, oneWay)
		}
	}()
	return ln.Addr().String()
}

func delayedCopy(dst, src net.Conn, d time.Duration) {
	type chunk struct {
		at   time.Time
		data []byte
	}
	ch := make(chan chunk, 4096)
	go func() {
		defer close(ch)
		for {
			buf := make([]byte, 32*1024)
			n, err := src.Read(buf)
			if n > 0 {
				ch <- chunk{at: time.Now().Add(d), data: buf[:n]}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range ch {
		time.Sleep(time.Until(c.at))
		if _, err := dst.Write(c.data); err != nil {
			break
		}
	}
	_ = dst.Close()
	_ = src.Close()
	// Drain so the reader goroutine can exit.
	for c := range ch {
		_ = c
	}
}
