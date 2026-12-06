package stallharness

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

// StallGate is a reusable thread-safe pause/resume barrier for deterministic
// fault injection in both app-level (C1a) and transport-level (C1b) tests.
type StallGate struct {
	mu           sync.Mutex
	paused       bool
	resumeCh     chan struct{}
	pausedSince  time.Time
	totalPaused  time.Duration
	waitCount    atomic.Uint64
	activeWaiter atomic.Int64
}

// NewStallGate returns an open (unpaused) StallGate.
func NewStallGate() *StallGate {
	return &StallGate{}
}

// Pause closes the gate so callers of Wait block until Resume or ctx cancel.
func (g *StallGate) Pause() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		return
	}
	g.paused = true
	g.pausedSince = time.Now()
	g.resumeCh = make(chan struct{})
}

// Resume opens the gate and unblocks all waiting goroutines.
func (g *StallGate) Resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.paused {
		return
	}
	g.paused = false
	if !g.pausedSince.IsZero() {
		g.totalPaused += time.Since(g.pausedSince)
		g.pausedSince = time.Time{}
	}
	close(g.resumeCh)
	g.resumeCh = nil
}

// IsPaused reports whether the gate is currently closed.
func (g *StallGate) IsPaused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

// Wait blocks while the gate is paused or until ctx completes.
func (g *StallGate) Wait(ctx context.Context) error {
	for {
		ch := g.waitChan()
		if ch == nil {
			return nil
		}
		g.waitCount.Add(1)
		g.activeWaiter.Add(1)
		select {
		case <-ch:
			g.activeWaiter.Add(-1)
		case <-ctx.Done():
			g.activeWaiter.Add(-1)
			return ctx.Err()
		}
	}
}

func (g *StallGate) waitChan() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.paused {
		return nil
	}
	return g.resumeCh
}

// WaitCount returns how many times a caller waited on the closed gate.
func (g *StallGate) WaitCount() uint64 { return g.waitCount.Load() }

// ActiveWaiters returns how many goroutines are currently blocked on the gate.
func (g *StallGate) ActiveWaiters() int64 { return g.activeWaiter.Load() }

// PausedDuration returns cumulative duration spent paused.
func (g *StallGate) PausedDuration() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	d := g.totalPaused
	if g.paused && !g.pausedSince.IsZero() {
		d += time.Since(g.pausedSince)
	}
	return d
}

// StallAgentServer wraps a capmeshv1.AgentServiceServer without modifying
// production server code so C1a (app-level stream.Recv stall) and wire event
// observations can be injected cleanly across 0.3.3, 4A, and 4B.
type StallAgentServer struct {
	capmeshv1.UnimplementedAgentServiceServer
	Inner        capmeshv1.AgentServiceServer
	RecvGate     *StallGate
	SendGate     *StallGate
	DataRecvGate *StallGate

	OnRecv func(msg *capmeshv1.AgentMessage, at time.Time)
	OnSend func(cmd *capmeshv1.AgentCommand, at time.Time)

	receivedMessages   atomic.Uint64
	receivedBatches    atomic.Uint64
	receivedHeartbeats atomic.Uint64
	receivedStatuses   atomic.Uint64
	sentCommands       atomic.Uint64
	receivedDataMsgs   atomic.Uint64
}

// NewStallAgentServer creates a wrapper around inner with initialized gates.
func NewStallAgentServer(inner capmeshv1.AgentServiceServer) *StallAgentServer {
	return &StallAgentServer{
		Inner:        inner,
		RecvGate:     NewStallGate(),
		SendGate:     NewStallGate(),
		DataRecvGate: NewStallGate(),
	}
}

// Connect implements capmeshv1.AgentServiceServer.
func (s *StallAgentServer) Connect(stream capmeshv1.AgentService_ConnectServer) error {
	wrapped := &stallConnectStream{
		AgentService_ConnectServer: stream,
		parent:                     s,
	}
	return s.Inner.Connect(wrapped)
}

// ConnectData implements capmeshv1.AgentServiceServer with an independent DataRecvGate
// so C1a tests can stall ConnectData.Recv() without pausing Connect.Recv().
func (s *StallAgentServer) ConnectData(stream capmeshv1.AgentService_ConnectDataServer) error {
	wrapped := &stallDataStream{
		AgentService_ConnectDataServer: stream,
		parent:                         s,
	}
	return s.Inner.ConnectData(wrapped)
}

type stallDataStream struct {
	capmeshv1.AgentService_ConnectDataServer
	parent   *StallAgentServer
	attached bool
}

func (w *stallDataStream) Recv() (*capmeshv1.DataClientMessage, error) {
	if w.attached && w.parent.DataRecvGate != nil {
		if err := w.parent.DataRecvGate.Wait(w.Context()); err != nil {
			return nil, err
		}
	}
	msg, err := w.AgentService_ConnectDataServer.Recv()
	if err != nil {
		return nil, err
	}
	w.parent.receivedDataMsgs.Add(1)
	if msg.GetAttach() != nil {
		w.attached = true
	}
	if msg.GetBatch() != nil || msg.GetPackedBatch() != nil {
		w.parent.receivedBatches.Add(1)
	}
	return msg, nil
}

func (s *StallAgentServer) ReceivedMessages() uint64   { return s.receivedMessages.Load() }
func (s *StallAgentServer) ReceivedBatches() uint64    { return s.receivedBatches.Load() }
func (s *StallAgentServer) ReceivedHeartbeats() uint64 { return s.receivedHeartbeats.Load() }
func (s *StallAgentServer) ReceivedStatuses() uint64   { return s.receivedStatuses.Load() }
func (s *StallAgentServer) SentCommands() uint64       { return s.sentCommands.Load() }

type stallConnectStream struct {
	capmeshv1.AgentService_ConnectServer
	parent     *StallAgentServer
	registered bool
}

func (w *stallConnectStream) Recv() (*capmeshv1.AgentMessage, error) {
	if w.registered && w.parent.RecvGate != nil {
		if err := w.parent.RecvGate.Wait(w.Context()); err != nil {
			return nil, err
		}
	}
	msg, err := w.AgentService_ConnectServer.Recv()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	w.parent.receivedMessages.Add(1)
	if msg.GetRegister() != nil {
		w.registered = true
	}
	if msg.GetBatch() != nil || msg.GetPackedBatch() != nil {
		w.parent.receivedBatches.Add(1)
	}
	if msg.GetHeartbeat() != nil {
		w.parent.receivedHeartbeats.Add(1)
	}
	if msg.GetStatus() != nil {
		w.parent.receivedStatuses.Add(1)
	}
	if w.parent.OnRecv != nil {
		w.parent.OnRecv(msg, now)
	}
	return msg, nil
}

func (w *stallConnectStream) Send(cmd *capmeshv1.AgentCommand) error {
	if w.parent.SendGate != nil {
		if err := w.parent.SendGate.Wait(w.Context()); err != nil {
			return err
		}
	}
	err := w.AgentService_ConnectServer.Send(cmd)
	if err == nil {
		w.parent.sentCommands.Add(1)
		if w.parent.OnSend != nil {
			w.parent.OnSend(cmd, time.Now())
		}
	}
	return err
}

// StallPacketPublisher wraps ports.PacketPublisher so tests can inject slow
// server-side Publish stalls (e.g. A4b unbuffered incoming handoff testing) and
// record exact packet counts received before stream pipeline fan-out.
type StallPacketPublisher struct {
	Inner       ports.PacketPublisher
	PublishGate *StallGate

	publishedBatches atomic.Uint64
	publishedPackets atomic.Uint64
	onPublish        func(domain.PacketBatch, time.Time)
}

// NewStallPacketPublisher wraps inner with an initialized PublishGate.
func NewStallPacketPublisher(inner ports.PacketPublisher) *StallPacketPublisher {
	return &StallPacketPublisher{
		Inner:       inner,
		PublishGate: NewStallGate(),
	}
}

func (p *StallPacketPublisher) SetOnPublish(fn func(domain.PacketBatch, time.Time)) {
	p.onPublish = fn
}

func (p *StallPacketPublisher) OpenSession(id string, window time.Duration, subSize int) error {
	return p.Inner.OpenSession(id, window, subSize)
}

func (p *StallPacketPublisher) Publish(batch domain.PacketBatch) {
	if p.PublishGate != nil {
		_ = p.PublishGate.Wait(context.Background())
	}
	p.publishedBatches.Add(1)
	p.publishedPackets.Add(uint64(len(batch.Packets)))
	if p.onPublish != nil {
		p.onPublish(batch, time.Now())
	}
	p.Inner.Publish(batch)
}

func (p *StallPacketPublisher) Subscribe(ctx context.Context, id string) (<-chan domain.PacketBatch, error) {
	return p.Inner.Subscribe(ctx, id)
}

func (p *StallPacketPublisher) SubscribeLossAware(ctx context.Context, id string, size int) (ports.PacketSubscription, error) {
	return p.Inner.SubscribeLossAware(ctx, id, size)
}

func (p *StallPacketPublisher) CloseSession(id string) {
	p.Inner.CloseSession(id)
}

func (p *StallPacketPublisher) PublishedBatches() uint64 { return p.publishedBatches.Load() }
func (p *StallPacketPublisher) PublishedPackets() uint64 { return p.publishedPackets.Load() }
