package stallharness

import (
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

func startEchoTCPServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		<-done
	}
}

func TestStallGatePauseResumeAndCancel(t *testing.T) {
	gate := NewStallGate()
	if err := gate.Wait(context.Background()); err != nil {
		t.Fatalf("open gate wait failed: %v", err)
	}

	gate.Pause()
	if !gate.IsPaused() {
		t.Fatal("expected gate paused")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := gate.Wait(ctx); err == nil {
		t.Fatal("expected context deadline while paused")
	}

	unblocked := make(chan error, 1)
	go func() { unblocked <- gate.Wait(context.Background()) }()
	if !waitUntil(time.Second, func() bool { return gate.ActiveWaiters() == 1 }) {
		t.Fatal("waiter did not enter paused gate")
	}
	time.Sleep(30 * time.Millisecond)
	gate.Resume()

	if err := <-unblocked; err != nil {
		t.Fatalf("resume returned err: %v", err)
	}
	if gate.PausedDuration() < 25*time.Millisecond {
		t.Fatalf("expected PausedDuration >= 25ms, got %v", gate.PausedDuration())
	}
}

func TestTCPProxyPauseResumeThrottleBlackholeAndReset(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	addr, stopEcho := startEchoTCPServer(t)
	defer stopEcho()

	proxy, err := NewTCPProxy(TCPProxyConfig{TargetAddr: addr, SocketBufferBytes: 16 * 1024})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Normal echo forwarding.
	conn, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("hello-phase4-harness")
	if _, err := conn.Write(payload); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: got %q, want %q", got, payload)
	}

	// 2. PauseClientToServer holds bytes until Resume.
	proxy.PauseClientToServer()
	time.Sleep(20 * time.Millisecond)
	if _, err := conn.Write([]byte("paused-msg")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	buf := make([]byte, 10)
	if _, err := io.ReadFull(conn, buf); err == nil {
		t.Fatal("expected read timeout while client->server is paused")
	}
	proxy.ResumeClientToServer()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("expected echo after resume: %v", err)
	}
	if string(buf) != "paused-msg" {
		t.Fatalf("unexpected resumed payload: %q", buf)
	}

	// 3. Silent blackhole drops client->server bytes without closing socket.
	proxy.SetBlackhole(true, false)
	if _, err := conn.Write([]byte("blackholed-bytes")); err != nil {
		t.Fatal(err)
	}
	if !waitUntil(time.Second, func() bool { return proxy.Stats().DroppedClientToServer >= 16 }) {
		t.Fatalf("expected blackhole drop counter >= 16, got %+v", proxy.Stats())
	}
	proxy.SetBlackhole(false, false)

	// 4. Bandwidth throttling paces transfer smoothly.
	proxy.SetClientToServerRate(32 * 1024) // 32 KiB/s -> 4 KiB takes ~125ms
	chunk := bytes.Repeat([]byte("x"), 4*1024)
	t0 := time.Now()
	if _, err := conn.Write(chunk); err != nil {
		t.Fatal(err)
	}
	rx := make([]byte, len(chunk))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(conn, rx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(t0); elapsed < 70*time.Millisecond {
		t.Fatalf("expected throttled transfer >= 70ms, got %v", elapsed)
	}
	proxy.SetClientToServerRate(0)

	// 5. ResetActiveConnections breaks existing connection while allowing reconnect.
	if reset := proxy.ResetActiveConnections(); reset != 1 {
		t.Fatalf("expected 1 reset connection, got %d", reset)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("expected read error after TCP reset")
	}
	_ = conn.Close()

	conn2, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatalf("expected proxy listener alive after reset: %v", err)
	}
	if _, err := conn2.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	okBuf := make([]byte, 2)
	if _, err := io.ReadFull(conn2, okBuf); err != nil || string(okBuf) != "ok" {
		t.Fatalf("reconnect echo failed: %q err=%v", okBuf, err)
	}
	_ = conn2.Close()

	stats := proxy.Stats()
	if stats.ConnectionsAccepted != 2 || stats.ResetInjections != 1 {
		t.Fatalf("unexpected proxy stats: %+v", stats)
	}
	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}
	if !waitUntil(time.Second, func() bool { return runtime.NumGoroutine() <= goroutinesBefore+4 }) {
		t.Fatalf("possible goroutine leak: before=%d after=%d", goroutinesBefore, runtime.NumGoroutine())
	}
}
