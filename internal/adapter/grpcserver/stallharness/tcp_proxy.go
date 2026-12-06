package stallharness

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// TCPProxyConfig controls the in-process loopback TCP fault-injection proxy
// used for transport-level (C1b) stall, bandwidth throttling, silent blackhole,
// and transient EOF/RST injection against real gRPC HTTP/2 connections.
type TCPProxyConfig struct {
	TargetAddr string
	// SocketBufferBytes optionally hints SO_RCVBUF / SO_SNDBUF on accepted and
	// upstream TCP sockets so TCP flow-control zero-window triggers quickly and
	// deterministically during stall tests. Zero uses OS defaults.
	SocketBufferBytes int
	// DialTimeout bounds upstream connection establishment. Defaults to 5s.
	DialTimeout time.Duration
	// ReadChunkBytes controls the copy buffer size. Defaults to 16 KiB.
	ReadChunkBytes int
}

// TCPProxyStats captures monotonic traffic and fault-injection counters.
type TCPProxyStats struct {
	ConnectionsAccepted   uint64 `json:"connectionsAccepted"`
	ActiveConnections     int64  `json:"activeConnections"`
	BytesClientToServer   uint64 `json:"bytesClientToServer"`
	BytesServerToClient   uint64 `json:"bytesServerToClient"`
	DroppedClientToServer uint64 `json:"droppedClientToServer"`
	DroppedServerToClient uint64 `json:"droppedServerToClient"`
	CloseInjections       uint64 `json:"closeInjections"`
	ResetInjections       uint64 `json:"resetInjections"`
}

type proxiedConn struct {
	client net.Conn
	server net.Conn
}

// TCPProxy forwards raw TCP bytes between loopback listeners and a target gRPC
// server while exposing deterministic transport-layer fault controls.
type TCPProxy struct {
	cfg      TCPProxyConfig
	listener net.Listener

	c2sPause *StallGate
	s2cPause *StallGate

	dropC2S   atomic.Bool
	dropS2C   atomic.Bool
	c2sRate   atomic.Int64 // bytes per second; 0 = unlimited
	s2cRate   atomic.Int64 // bytes per second; 0 = unlimited
	closed    atomic.Bool
	closeOnce sync.Once
	done      chan struct{}

	mu    sync.Mutex
	conns map[*proxiedConn]struct{}
	wg    sync.WaitGroup

	accepted        atomic.Uint64
	active          atomic.Int64
	bytesC2S        atomic.Uint64
	bytesS2C        atomic.Uint64
	droppedC2S      atomic.Uint64
	droppedS2C      atomic.Uint64
	closeInjections atomic.Uint64
	resetInjections atomic.Uint64
}

// NewTCPProxy starts a loopback TCP listener forwarding connections to cfg.TargetAddr.
func NewTCPProxy(cfg TCPProxyConfig) (*TCPProxy, error) {
	if cfg.TargetAddr == "" {
		return nil, errors.New("tcp proxy requires TargetAddr")
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.ReadChunkBytes <= 0 {
		cfg.ReadChunkBytes = 16 * 1024
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &TCPProxy{
		cfg:      cfg,
		listener: ln,
		c2sPause: NewStallGate(),
		s2cPause: NewStallGate(),
		done:     make(chan struct{}),
		conns:    make(map[*proxiedConn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

// Addr returns the proxy's bound "127.0.0.1:<port>" address.
func (p *TCPProxy) Addr() string {
	return p.listener.Addr().String()
}

// PauseClientToServer stops calling Read() on client-side sockets so kernel
// TCP receive/send buffers fill and stall the client's HTTP/2 writer (C1b).
func (p *TCPProxy) PauseClientToServer() { p.c2sPause.Pause() }

// ResumeClientToServer resumes reading and forwarding client-to-server traffic.
func (p *TCPProxy) ResumeClientToServer() { p.c2sPause.Resume() }

// PauseServerToClient stops calling Read() on upstream server sockets.
func (p *TCPProxy) PauseServerToClient() { p.s2cPause.Pause() }

// ResumeServerToClient resumes reading and forwarding server-to-client traffic.
func (p *TCPProxy) ResumeServerToClient() { p.s2cPause.Resume() }

// SetBlackhole enables/disables silent half-open byte discard without closing
// either TCP socket (no FIN/RST).
func (p *TCPProxy) SetBlackhole(dropClientToServer, dropServerToClient bool) {
	p.dropC2S.Store(dropClientToServer)
	p.dropS2C.Store(dropServerToClient)
}

// SetClientToServerRate caps client-to-server forwarding rate in bytes/sec (0 = unlimited).
func (p *TCPProxy) SetClientToServerRate(bytesPerSec int64) {
	if bytesPerSec < 0 {
		bytesPerSec = 0
	}
	p.c2sRate.Store(bytesPerSec)
}

// SetServerToClientRate caps server-to-client forwarding rate in bytes/sec (0 = unlimited).
func (p *TCPProxy) SetServerToClientRate(bytesPerSec int64) {
	if bytesPerSec < 0 {
		bytesPerSec = 0
	}
	p.s2cRate.Store(bytesPerSec)
}

// CloseActiveConnections closes all currently active proxied TCP sockets cleanly
// (FIN/EOF) while keeping the listener accepting subsequent reconnects.
func (p *TCPProxy) CloseActiveConnections() int {
	pairs := p.snapshotConns()
	for _, pair := range pairs {
		_ = pair.client.Close()
		_ = pair.server.Close()
	}
	if len(pairs) > 0 {
		p.closeInjections.Add(uint64(len(pairs)))
	}
	return len(pairs)
}

// ResetActiveConnections aborts all currently active proxied TCP sockets with
// SO_LINGER=0 (TCP RST) while keeping the listener accepting reconnects.
func (p *TCPProxy) ResetActiveConnections() int {
	pairs := p.snapshotConns()
	for _, pair := range pairs {
		setZeroLinger(pair.client)
		setZeroLinger(pair.server)
		_ = pair.client.Close()
		_ = pair.server.Close()
	}
	if len(pairs) > 0 {
		p.resetInjections.Add(uint64(len(pairs)))
	}
	return len(pairs)
}

// Stats returns a point-in-time snapshot of traffic and fault counters.
func (p *TCPProxy) Stats() TCPProxyStats {
	return TCPProxyStats{
		ConnectionsAccepted:   p.accepted.Load(),
		ActiveConnections:     p.active.Load(),
		BytesClientToServer:   p.bytesC2S.Load(),
		BytesServerToClient:   p.bytesS2C.Load(),
		DroppedClientToServer: p.droppedC2S.Load(),
		DroppedServerToClient: p.droppedS2C.Load(),
		CloseInjections:       p.closeInjections.Load(),
		ResetInjections:       p.resetInjections.Load(),
	}
}

// Close stops accepting new connections, closes active sockets, unblocks any
// paused copy loops, and waits until all proxy goroutines exit.
func (p *TCPProxy) Close() error {
	var err error
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		close(p.done)
		p.c2sPause.Resume()
		p.s2cPause.Resume()
		err = p.listener.Close()
		for _, pair := range p.snapshotConns() {
			_ = pair.client.Close()
			_ = pair.server.Close()
		}
	})
	p.wg.Wait()
	return err
}

func (p *TCPProxy) snapshotConns() []*proxiedConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*proxiedConn, 0, len(p.conns))
	for pair := range p.conns {
		out = append(out, pair)
	}
	return out
}

func (p *TCPProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.listener.Accept()
		if err != nil {
			if p.closed.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		tuneTCPConn(clientConn, p.cfg.SocketBufferBytes)
		dialer := net.Dialer{Timeout: p.cfg.DialTimeout}
		serverConn, err := dialer.Dial("tcp", p.cfg.TargetAddr)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		tuneTCPConn(serverConn, p.cfg.SocketBufferBytes)

		pair := &proxiedConn{client: clientConn, server: serverConn}
		p.mu.Lock()
		if p.closed.Load() {
			p.mu.Unlock()
			_ = clientConn.Close()
			_ = serverConn.Close()
			return
		}
		p.conns[pair] = struct{}{}
		p.mu.Unlock()

		p.accepted.Add(1)
		p.active.Add(1)
		p.wg.Add(1)
		go p.servePair(pair)
	}
}

func (p *TCPProxy) servePair(pair *proxiedConn) {
	defer p.wg.Done()
	pairDone := make(chan struct{})
	var closePairOnce sync.Once
	closePair := func() {
		closePairOnce.Do(func() {
			close(pairDone)
			_ = pair.client.Close()
			_ = pair.server.Close()
		})
	}
	defer func() {
		closePair()
		p.mu.Lock()
		delete(p.conns, pair)
		p.mu.Unlock()
		p.active.Add(-1)
	}()

	var copyWG sync.WaitGroup
	copyWG.Add(2)
	go func() {
		defer copyWG.Done()
		defer closePair()
		p.pump(pair.server, pair.client, p.c2sPause, &p.dropC2S, &p.c2sRate, &p.bytesC2S, &p.droppedC2S, pairDone)
	}()
	go func() {
		defer copyWG.Done()
		defer closePair()
		p.pump(pair.client, pair.server, p.s2cPause, &p.dropS2C, &p.s2cRate, &p.bytesS2C, &p.droppedS2C, pairDone)
	}()
	copyWG.Wait()
}

func (p *TCPProxy) pump(
	dst net.Conn,
	src net.Conn,
	pauseGate *StallGate,
	dropFlag *atomic.Bool,
	rateLimit *atomic.Int64,
	forwarded *atomic.Uint64,
	dropped *atomic.Uint64,
	pairDone <-chan struct{},
) {
	buf := make([]byte, p.cfg.ReadChunkBytes)
	var nextAllowed time.Time
	for {
		if !waitGateOrStop(pauseGate, pairDone, p.done) {
			return
		}
		// Use a small chunk when throttled so pacing stays smooth.
		readBuf := buf
		rate := rateLimit.Load()
		if rate > 0 {
			sliceLen := int(rate / 50) // ~20ms burst quantum
			if sliceLen < 256 {
				sliceLen = 256
			}
			if sliceLen < len(readBuf) {
				readBuf = readBuf[:sliceLen]
			}
		}
		n, readErr := src.Read(readBuf)
		if n > 0 {
			if !waitGateOrStop(pauseGate, pairDone, p.done) {
				return
			}
			if rate = rateLimit.Load(); rate > 0 {
				now := time.Now()
				if nextAllowed.Before(now) {
					nextAllowed = now
				}
				wait := time.Duration(float64(n) / float64(rate) * float64(time.Second))
				nextAllowed = nextAllowed.Add(wait)
				if delay := time.Until(nextAllowed); delay > 0 {
					timer := time.NewTimer(delay)
					select {
					case <-timer.C:
					case <-pairDone:
						timer.Stop()
						return
					case <-p.done:
						timer.Stop()
						return
					}
				}
			} else {
				nextAllowed = time.Time{}
			}
			if dropFlag.Load() {
				dropped.Add(uint64(n))
			} else {
				if err := writeFull(dst, readBuf[:n]); err != nil {
					return
				}
				forwarded.Add(uint64(n))
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return
			}
			return
		}
	}
}

func waitGateOrStop(gate *StallGate, pairDone <-chan struct{}, proxyDone <-chan struct{}) bool {
	for {
		ch := gate.waitChan()
		if ch == nil {
			return true
		}
		select {
		case <-ch:
		case <-pairDone:
			return false
		case <-proxyDone:
			return false
		}
	}
}

func writeFull(dst net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := dst.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

// DialWithSocketBuffers returns a grpc.WithContextDialer-compatible function
// that applies optional SO_SNDBUF/SO_RCVBUF hints and TCP_NODELAY to loopback sockets.
func DialWithSocketBuffers(bufferBytes int) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		tuneTCPConn(conn, bufferBytes)
		return conn, nil
	}
}

func tuneTCPConn(conn net.Conn, bufferBytes int) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tc.SetNoDelay(true)
	if bufferBytes > 0 {
		_ = tc.SetReadBuffer(bufferBytes)
		_ = tc.SetWriteBuffer(bufferBytes)
	}
}

func setZeroLinger(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
}
