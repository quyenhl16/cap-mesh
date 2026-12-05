package benchmark

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"
)

type ReceiverConfig struct {
	Listen        string
	ControlListen string
	ReadBuffer    int
	ReadDelay     time.Duration
	BudgetBytes   uint64
	MaxRuns       int
	RunTTL        time.Duration
}

func Receive(ctx context.Context, listenAddress string, readBuffer int) error {
	return ServeReceiver(ctx, ReceiverConfig{Listen: listenAddress, ControlListen: ":9001", ReadBuffer: readBuffer,
		BudgetBytes: 32 << 20, MaxRuns: 32, RunTTL: 15 * time.Minute})
}

func ServeReceiver(ctx context.Context, cfg ReceiverConfig) error {
	if cfg.ReadDelay < 0 || cfg.ReadDelay > time.Second {
		return fmt.Errorf("read delay must be between zero and 1 second")
	}
	store, err := newReceiverStore(cfg.BudgetBytes, cfg.MaxRuns, cfg.RunTTL)
	if err != nil {
		return err
	}
	address, err := net.ResolveUDPAddr("udp4", cfg.Listen)
	if err != nil {
		return err
	}
	udp, err := net.ListenUDP("udp4", address)
	if err != nil {
		return err
	}
	defer udp.Close()
	if cfg.ReadBuffer > 0 {
		if err := udp.SetReadBuffer(cfg.ReadBuffer); err != nil {
			return err
		}
	}
	store.sample = func() SocketCounters { return readSocketCounters(udp) }
	store.settings = ReceiverTelemetry{RequestedReadBuffer: cfg.ReadBuffer, ReadDelay: cfg.ReadDelay}
	tcp, err := net.Listen("tcp", cfg.ControlListen)
	if err != nil {
		return fmt.Errorf("listen receiver control: %w", err)
	}
	return serveReceiver(ctx, udp, tcp, store)
}

func serveReceiver(ctx context.Context, udp *net.UDPConn, tcp net.Listener, store *receiverStore) error {
	server := http.Server{Handler: store.handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	errorsCh := make(chan error, 2)
	go func() { errorsCh <- server.Serve(tcp) }()
	go func() {
		buffer := make([]byte, 65535)
		var ticks <-chan time.Time
		if store.settings.ReadDelay > 0 {
			ticker := time.NewTicker(store.settings.ReadDelay)
			defer ticker.Stop()
			ticks = ticker.C
		}
		for {
			if ticks != nil {
				select {
				case <-ctx.Done():
					errorsCh <- nil
					return
				case <-ticks:
				}
			}
			length, _, err := udp.ReadFromUDP(buffer)
			if err != nil {
				errorsCh <- err
				return
			}
			store.observe(buffer[:length])
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var result error
	remaining := 2
serveLoop:
	for {
		select {
		case <-ctx.Done():
			break serveLoop
		case err := <-errorsCh:
			result = err
			remaining--
			break serveLoop
		case now := <-ticker.C:
			store.mu.Lock()
			store.expire(now)
			store.mu.Unlock()
		}
	}
	_ = server.Close()
	_ = tcp.Close()
	_ = udp.Close()
	for remaining > 0 {
		<-errorsCh
		remaining--
	}
	return result
}
