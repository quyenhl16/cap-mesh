package stallharness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcclient"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcserver"
	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	appagent "github.com/quyenhl16/cap-mesh/internal/application/agent"
	appsession "github.com/quyenhl16/cap-mesh/internal/application/session"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type noopProgress struct{}

func (noopProgress) ReportCaptureProgress(ports.CaptureProgress) {}

// LatencyStats holds nearest-rank latency percentiles in milliseconds.
type LatencyStats struct {
	Count  int     `json:"count"`
	MinMs  float64 `json:"minMs"`
	MeanMs float64 `json:"meanMs"`
	P50Ms  float64 `json:"p50Ms"`
	P95Ms  float64 `json:"p95Ms"`
	P99Ms  float64 `json:"p99Ms"`
	MaxMs  float64 `json:"maxMs"`
}

// ComputeLatencyStats computes summary statistics in milliseconds.
func ComputeLatencyStats(samples []time.Duration) LatencyStats {
	if len(samples) == 0 {
		return LatencyStats{}
	}
	sorted := make([]time.Duration, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sum time.Duration
	for _, s := range sorted {
		sum += s
	}
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return durationMs(sorted[idx])
	}
	return LatencyStats{
		Count:  len(sorted),
		MinMs:  durationMs(sorted[0]),
		MeanMs: round3(float64(sum) / float64(len(sorted)) / float64(time.Millisecond)),
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		MaxMs:  durationMs(sorted[len(sorted)-1]),
	}
}

func durationMs(d time.Duration) float64 {
	return round3(float64(d) / float64(time.Millisecond))
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}

// BaselineReport captures a full Step 1 / Step 3 harness run in JSON form.
type BaselineReport struct {
	SchemaVersion  int                   `json:"schemaVersion"`
	GeneratedAt    string                `json:"generatedAt"`
	Profile        string                `json:"profile"`
	TargetVersion  string                `json:"targetVersion"`
	GoVersion      string                `json:"goVersion"`
	GOOS           string                `json:"goos"`
	GOARCH         string                `json:"goarch"`
	TailLoss       *TailLossResult       `json:"tailLoss,omitempty"`
	C1aAppStall    *StallResult          `json:"c1aAppStall,omitempty"`
	C1bTCPStall    *StallResult          `json:"c1bTCPStall,omitempty"`
	MultiplexProbe *MultiplexProbeResult `json:"multiplexProbe,omitempty"`
	DisconnectRST  *DisconnectResult     `json:"disconnectRst,omitempty"`
	SlowStart      *SlowStartResult      `json:"slowStart,omitempty"`
}

// NewBaselineReport initializes report metadata.
func NewBaselineReport(profile, targetVersion string) BaselineReport {
	return BaselineReport{
		SchemaVersion: 1,
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		Profile:       profile,
		TargetVersion: targetVersion,
		GoVersion:     runtime.Version(),
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
	}
}

type envConfig struct {
	engine             *SyntheticEngine
	interfaces         map[string]string
	outboundQueueSize  int
	batchMaxPackets    int
	batchMaxBytes      int
	batchMaxDelay      time.Duration
	socketBufferBytes  int
	initialWindowSize  int32
	initialConnWindow  int32
	reorderWindow      time.Duration
	subscriberQueueCap int
}

type liveEnv struct {
	ln           net.Listener
	grpcServer   *grpc.Server
	proxy        *TCPProxy
	agentServer  *grpcserver.AgentServer
	stallServer  *StallAgentServer
	stallPub     *StallPacketPublisher
	agents       *grpcserver.AgentRegistry
	packets      *appstream.Service
	sessions     *appsession.Service
	serverReg    *prometheus.Registry
	agentReg     *prometheus.Registry
	reporter     *grpcclient.Reporter
	agentMetrics *metricadapter.Agent
	agentService *appagent.Service
	clientConn   *grpc.ClientConn

	statusMu sync.Mutex
	statuses []observedStatus
}

type observedStatus struct {
	at        time.Time
	node      string
	sessionID string
	sourceID  string
	state     string
	errText   string
}

func newLiveEnv(cfg envConfig) (*liveEnv, error) {
	if cfg.interfaces == nil {
		cfg.interfaces = map[string]string{"A": "eth0"}
	}
	if cfg.outboundQueueSize <= 0 {
		cfg.outboundQueueSize = 256
	}
	if cfg.batchMaxPackets <= 0 {
		cfg.batchMaxPackets = 64
	}
	if cfg.batchMaxBytes <= 0 {
		cfg.batchMaxBytes = 1 << 20
	}
	if cfg.batchMaxDelay <= 0 {
		cfg.batchMaxDelay = 10 * time.Millisecond
	}
	if cfg.subscriberQueueCap <= 0 {
		cfg.subscriberQueueCap = 4096
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	limits := grpcapi.DefaultTransportLimits()
	var srvOpts []grpc.ServerOption
	srvOpts = append(srvOpts, grpc.MaxRecvMsgSize(int(limits.MaxEncodedBytes)))
	if cfg.initialWindowSize > 0 {
		srvOpts = append(srvOpts, grpc.InitialWindowSize(cfg.initialWindowSize))
	}
	if cfg.initialConnWindow > 0 {
		srvOpts = append(srvOpts, grpc.InitialConnWindowSize(cfg.initialConnWindow))
	}
	grpcSrv := grpc.NewServer(srvOpts...)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	serverReg := prometheus.NewRegistry()
	serverMetrics := metricadapter.NewServer(serverReg)
	rawPackets := appstream.NewServiceWithRebatch(serverMetrics, appstream.RebatchConfig{
		MaxPackets: cfg.batchMaxPackets,
		MaxBytes:   cfg.batchMaxBytes,
		MaxDelay:   2 * time.Millisecond,
	})
	stallPub := NewStallPacketPublisher(rawPackets)
	agents := grpcserver.NewAgentRegistry()
	sessions := appsession.NewService(memory.NewSessionRepository(), agents, stallPub, nil, cfg.subscriberQueueCap)

	agentSrv := grpcserver.NewAgentServer(agents, stallPub, logger)
	agentSrv.SetPackedTransportEnabled(true)
	agentSrv.SetTransportLimits(limits)
	agentSrv.SetMetrics(serverMetrics)

	env := &liveEnv{
		ln:          ln,
		grpcServer:  grpcSrv,
		agentServer: agentSrv,
		stallPub:    stallPub,
		agents:      agents,
		packets:     rawPackets,
		sessions:    sessions,
		serverReg:   serverReg,
	}

	agentSrv.OnCaptureStatus(func(ctx context.Context, event ports.CaptureStatusEvent) {
		env.statusMu.Lock()
		env.statuses = append(env.statuses, observedStatus{
			at:        time.Now(),
			node:      event.Node,
			sessionID: event.SessionID,
			sourceID:  event.SourceID,
			state:     event.State,
			errText:   event.Error,
		})
		env.statusMu.Unlock()
		sessions.CaptureStatus(ctx, event)
	})

	stallSrv := NewStallAgentServer(agentSrv)
	env.stallServer = stallSrv
	capmeshv1.RegisterAgentServiceServer(grpcSrv, stallSrv)

	captureSrv := grpcserver.NewCaptureServer(sessions, stallPub, logger)
	captureSrv.SetAgentRegistry(agents)
	capmeshv1.RegisterCaptureServiceServer(grpcSrv, captureSrv)

	go func() { _ = grpcSrv.Serve(ln) }()

	proxy, err := NewTCPProxy(TCPProxyConfig{
		TargetAddr:        ln.Addr().String(),
		SocketBufferBytes: cfg.socketBufferBytes,
	})
	if err != nil {
		grpcSrv.Stop()
		_ = ln.Close()
		return nil, err
	}
	env.proxy = proxy

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(DialWithSocketBuffers(cfg.socketBufferBytes)),
	}
	if cfg.initialWindowSize > 0 {
		dialOpts = append(dialOpts, grpc.WithInitialWindowSize(cfg.initialWindowSize))
	}
	if cfg.initialConnWindow > 0 {
		dialOpts = append(dialOpts, grpc.WithInitialConnWindowSize(cfg.initialConnWindow))
	}
	conn, err := grpc.NewClient("passthrough:///"+proxy.Addr(), dialOpts...)
	if err != nil {
		_ = proxy.Close()
		grpcSrv.Stop()
		_ = ln.Close()
		return nil, err
	}
	env.clientConn = conn

	reporter := grpcclient.NewReporter(cfg.outboundQueueSize)
	agentReg := prometheus.NewRegistry()
	agentMetrics := metricadapter.NewAgent(agentReg, reporter)
	reporter.SetMetrics(agentMetrics)
	env.reporter = reporter
	env.agentReg = agentReg
	env.agentMetrics = agentMetrics

	agentSvc := appagent.NewService(
		"worker-1",
		cfg.interfaces,
		cfg.engine,
		agentMetrics,
		noopProgress{},
		cfg.batchMaxPackets,
		cfg.batchMaxDelay,
		time.Hour,
	)
	agentSvc.SetBatchMaxBytes(cfg.batchMaxBytes)
	agentSvc.SetMetrics(agentMetrics)
	env.agentService = agentSvc

	return env, nil
}

func (e *liveEnv) close() {
	e.stallServer.RecvGate.Resume()
	e.stallServer.SendGate.Resume()
	e.stallPub.PublishGate.Resume()
	e.proxy.ResumeClientToServer()
	e.proxy.ResumeServerToClient()
	e.agentService.StopAll()
	_ = e.clientConn.Close()
	_ = e.proxy.Close()
	e.grpcServer.Stop()
	_ = e.ln.Close()
}

func (e *liveEnv) snapshotStatuses() []observedStatus {
	e.statusMu.Lock()
	defer e.statusMu.Unlock()
	out := make([]observedStatus, len(e.statuses))
	copy(out, e.statuses)
	return out
}

func (e *liveEnv) waitAgentConnected(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(e.agents.ConnectedNodes()) > 0 {
			return nil
		}
		time.Sleep(2 * time.Millisecond)
	}
	return errors.New("timed out waiting for agent registration")
}

func waitUntil(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fn()
}

func gatherMetricValue(reg *prometheus.Registry, name string, matchLabels map[string]string) float64 {
	families, err := reg.Gather()
	if err != nil {
		return 0
	}
	var total float64
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			matched := true
			for k, want := range matchLabels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == want {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if m.GetCounter() != nil {
				total += m.GetCounter().GetValue()
			} else if m.GetGauge() != nil {
				total += m.GetGauge().GetValue()
			}
		}
	}
	return total
}

// TailLossConfig configures RunTailLoss.
type TailLossConfig struct {
	PacketsPerSecond int
	PacketSizeBytes  int
	StreamDuration   time.Duration
	BatchMaxPackets  int
	BatchMaxDelay    time.Duration
	ReorderWindow    time.Duration
}

// TailLossResult reports exact tail packet loss around StopSession.
type TailLossResult struct {
	NegotiatedProtocol       string               `json:"negotiatedProtocol"`
	PacketsPerSecond         int                  `json:"packetsPerSecond"`
	StreamDurationMs         float64              `json:"streamDurationMs"`
	StopSessionDurationMs    float64              `json:"stopSessionDurationMs"`
	EmittedUpToServerStop    uint64               `json:"emittedUpToServerStop"`
	ReceivedUpToServerStop   uint64               `json:"receivedUpToServerStop"`
	LostVsServerStop         uint64               `json:"lostVsServerStop"`
	TailLossPctVsServerStop  float64              `json:"tailLossPctVsServerStop"`
	EmittedUpToAgentStop     uint64               `json:"emittedUpToAgentStop"`
	ReceivedUpToAgentStop    uint64               `json:"receivedUpToAgentStop"`
	LostVsAgentStop          uint64               `json:"lostVsAgentStop"`
	TailLossPctVsAgentStop   float64              `json:"tailLossPctVsAgentStop"`
	TotalPublishedAtServer   uint64               `json:"totalPublishedAtServer"`
	TotalDeliveredSubscriber uint64               `json:"totalDeliveredSubscriber"`
	SubscriberDroppedSignal  bool                 `json:"subscriberDroppedSignal"`
	EngineStats              SyntheticEngineStats `json:"engineStats"`
}

// RunTailLoss measures end-to-end packet loss when StopSession is called during
// steady traffic with zero network faults (matching Section 10.1 SLO definition).
func RunTailLoss(ctx context.Context, cfg TailLossConfig) (TailLossResult, error) {
	if cfg.PacketsPerSecond <= 0 {
		cfg.PacketsPerSecond = 10000
	}
	if cfg.PacketSizeBytes <= 0 {
		cfg.PacketSizeBytes = 512
	}
	if cfg.StreamDuration <= 0 {
		cfg.StreamDuration = 500 * time.Millisecond
	}
	if cfg.BatchMaxPackets <= 0 {
		cfg.BatchMaxPackets = 64
	}
	if cfg.BatchMaxDelay <= 0 {
		cfg.BatchMaxDelay = 10 * time.Millisecond
	}
	if cfg.ReorderWindow <= 0 {
		cfg.ReorderWindow = 10 * time.Millisecond
	}

	engine := NewSyntheticEngine(SyntheticEngineConfig{
		PacketsPerSecond: cfg.PacketsPerSecond,
		PacketSizeBytes:  cfg.PacketSizeBytes,
		ChannelCapacity:  16,
	}, true)

	env, err := newLiveEnv(envConfig{
		engine:             engine,
		outboundQueueSize:  256,
		batchMaxPackets:    cfg.BatchMaxPackets,
		batchMaxDelay:      cfg.BatchMaxDelay,
		reorderWindow:      cfg.ReorderWindow,
		subscriberQueueCap: 8192,
	})
	if err != nil {
		return TailLossResult{}, err
	}
	defer env.close()

	agentCtx, agentCancel := context.WithCancel(ctx)
	defer agentCancel()

	transport := grpcclient.NewAgentTransport(env.clientConn, env.reporter, "")
	if err := transport.SetProtocolMode(grpcapi.ProtocolAuto); err != nil {
		return TailLossResult{}, err
	}
	transport.SetMetrics(env.agentMetrics)

	executor := appagent.NewCommandExecutor(env.agentService, 128, env.agentMetrics)
	defer executor.Close()

	connectDone := make(chan error, 1)
	go func() {
		connectDone <- transport.Connect(agentCtx, "worker-1", map[string]string{"A": "eth0"}, func(command *capmeshv1.AgentCommand) error {
			if start := command.GetStart(); start != nil {
				return executor.EnqueueStart(agentCtx, appagent.StartRequest{
					SessionID:         start.GetSessionId(),
					LogicalInterface:  start.GetLogicalInterface(),
					Filter:            start.GetFilter(),
					Snaplen:           start.GetSnaplen(),
					Source:            grpcapi.CaptureSourceFromProto(start.GetSource()),
					CommandID:         start.GetCommandId(),
					CaptureGeneration: start.GetCaptureGeneration(),
				})
			}
			if stop := command.GetStop(); stop != nil {
				return executor.EnqueueStop(agentCtx, stop.GetSessionId(), stop.GetSourceId(), stop.GetCommandId(), stop.GetCaptureGeneration())
			}
			return nil
		})
	}()

	if err := env.waitAgentConnected(3 * time.Second); err != nil {
		return TailLossResult{}, err
	}

	sess, err := env.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "A",
		Snaplen:          uint32(cfg.PacketSizeBytes),
		TTL:              time.Minute,
		ReorderWindow:    cfg.ReorderWindow,
	})
	if err != nil {
		return TailLossResult{}, err
	}

	sub, err := env.packets.SubscribeLossAware(ctx, sess.ID, 8192)
	if err != nil {
		return TailLossResult{}, err
	}

	receivedSeqs := make(map[uint64]struct{}, cfg.PacketsPerSecond)
	var subDelivered uint64
	var subDropped bool
	subDone := make(chan struct{})
	go func() {
		defer close(subDone)
		for batch := range sub.Batches {
			for _, pkt := range batch.Packets {
				receivedSeqs[pkt.SequenceNumber] = struct{}{}
				subDelivered++
			}
		}
		select {
		case <-sub.Dropped:
			subDropped = true
		default:
		}
	}()

	if err := engine.WaitStarted(ctx); err != nil {
		return TailLossResult{}, fmt.Errorf("engine failed to start: %w", err)
	}
	// Let steady traffic stream through agent -> server -> subscriber before calling StopSession.
	waitUntil(2*time.Second, func() bool {
		return env.stallPub.PublishedPackets() >= uint64(cfg.BatchMaxPackets)
	})
	streamStart := time.Now()
	timer := time.NewTimer(cfg.StreamDuration)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		return TailLossResult{}, ctx.Err()
	}
	actualStreamDur := time.Since(streamStart)

	serverStopAt := time.Now()
	engine.MarkServerStop(serverStopAt)
	_, stopErr := env.sessions.Stop(ctx, sess.ID)
	stopDur := time.Since(serverStopAt)
	if stopErr != nil {
		return TailLossResult{}, stopErr
	}

	// Wait for subscriber channel closure and agent engine exit so accounting is complete.
	<-subDone
	waitUntil(2*time.Second, func() bool {
		return engine.Stats().ActiveCaptures == 0
	})
	engine.WaitAllStopped()

	agentStopAt := engine.AgentStopTime()
	if agentStopAt.IsZero() {
		agentStopAt = time.Now()
	}

	emSrv, rxSrv, lostSrv := engine.MissingUpTo(serverStopAt, receivedSeqs)
	emAgt, rxAgt, lostAgt := engine.MissingUpTo(agentStopAt, receivedSeqs)

	pct := func(lost, total uint64) float64 {
		if total == 0 {
			return 0
		}
		return round3(float64(lost) * 100.0 / float64(total))
	}

	proto := env.reporter.NegotiatedProtocol()
	agentCancel()
	<-connectDone

	return TailLossResult{
		NegotiatedProtocol:       proto,
		PacketsPerSecond:         cfg.PacketsPerSecond,
		StreamDurationMs:         durationMs(actualStreamDur),
		StopSessionDurationMs:    durationMs(stopDur),
		EmittedUpToServerStop:    emSrv,
		ReceivedUpToServerStop:   rxSrv,
		LostVsServerStop:         lostSrv,
		TailLossPctVsServerStop:  pct(lostSrv, emSrv),
		EmittedUpToAgentStop:     emAgt,
		ReceivedUpToAgentStop:    rxAgt,
		LostVsAgentStop:          lostAgt,
		TailLossPctVsAgentStop:   pct(lostAgt, emAgt),
		TotalPublishedAtServer:   env.stallPub.PublishedPackets(),
		TotalDeliveredSubscriber: subDelivered,
		SubscriberDroppedSignal:  subDropped,
		EngineStats:              engine.Stats(),
	}, nil
}

// StallConfig configures RunAppStallC1a and RunTCPStallC1b.
type StallConfig struct {
	PacketsPerSecond  int
	PacketSizeBytes   int
	WarmupDuration    time.Duration
	StallDuration     time.Duration
	OutboundQueueSize int
	BatchMaxPackets   int
	SocketBufferBytes int
	InitialWindowSize int32
	IssueStopMidStall bool
}

// StallResult captures observable behavior of CapMesh agent/server under stall.
type StallResult struct {
	Kind                      string        `json:"kind"`
	StallDurationMs           float64       `json:"stallDurationMs"`
	BatchesBeforeStall        uint64        `json:"batchesBeforeStall"`
	BatchesDuringStall        uint64        `json:"batchesDuringStall"`
	BatchesAfterResume        uint64        `json:"batchesAfterResume"`
	AgentQueueOverflowBatches uint64        `json:"agentQueueOverflowBatches"`
	AgentQueueDroppedPackets  uint64        `json:"agentQueueDroppedPackets"`
	ServerSequenceGapPackets  uint64        `json:"serverSequenceGapPackets"`
	DegradedStatusCount       int           `json:"degradedStatusCount"`
	SourceFailedCount         int           `json:"sourceFailedCount"`
	SourceFailureErrors       []string      `json:"sourceFailureErrors,omitempty"`
	SessionStatusAtEnd        string        `json:"sessionStatusAtEnd"`
	StopDispatchedToAgentMs   float64       `json:"stopDispatchedToAgentMs,omitempty"`
	StopAckAtServerMs         float64       `json:"stopAckAtServerMs,omitempty"`
	ConnectExitedEarly        bool          `json:"connectExitedEarly"`
	ConnectExitError          string        `json:"connectExitError,omitempty"`
	ProxyStats                TCPProxyStats `json:"proxyStats"`
}

// RunAppStallC1a pauses server stream.Recv() during steady v2 flow (C1a).
func RunAppStallC1a(ctx context.Context, cfg StallConfig) (StallResult, error) {
	return runStallScenario(ctx, "c1a_app_recv_stall", cfg)
}

// RunTCPStallC1b pauses proxy socket reads during steady v2 flow (C1b).
func RunTCPStallC1b(ctx context.Context, cfg StallConfig) (StallResult, error) {
	return runStallScenario(ctx, "c1b_tcp_proxy_stall", cfg)
}

func runStallScenario(ctx context.Context, kind string, cfg StallConfig) (StallResult, error) {
	if cfg.PacketsPerSecond <= 0 {
		cfg.PacketsPerSecond = 25000
	}
	if cfg.PacketSizeBytes <= 0 {
		cfg.PacketSizeBytes = 1024
	}
	if cfg.WarmupDuration <= 0 {
		cfg.WarmupDuration = 150 * time.Millisecond
	}
	if cfg.StallDuration <= 0 {
		cfg.StallDuration = 600 * time.Millisecond
	}
	if cfg.OutboundQueueSize <= 0 {
		cfg.OutboundQueueSize = 32
	}
	if cfg.BatchMaxPackets <= 0 {
		cfg.BatchMaxPackets = 64
	}
	if cfg.SocketBufferBytes <= 0 {
		cfg.SocketBufferBytes = 16 * 1024
	}
	if cfg.InitialWindowSize <= 0 {
		cfg.InitialWindowSize = 64 * 1024
	}

	engine := NewSyntheticEngine(SyntheticEngineConfig{
		PacketsPerSecond: cfg.PacketsPerSecond,
		PacketSizeBytes:  cfg.PacketSizeBytes,
		ChannelCapacity:  16,
	}, false)

	env, err := newLiveEnv(envConfig{
		engine:            engine,
		outboundQueueSize: cfg.OutboundQueueSize,
		batchMaxPackets:   cfg.BatchMaxPackets,
		batchMaxDelay:     5 * time.Millisecond,
		socketBufferBytes: cfg.SocketBufferBytes,
		initialWindowSize: cfg.InitialWindowSize,
		initialConnWindow: cfg.InitialWindowSize,
	})
	if err != nil {
		return StallResult{}, err
	}
	defer env.close()

	agentCtx, agentCancel := context.WithCancel(ctx)
	defer agentCancel()

	transport := grpcclient.NewAgentTransport(env.clientConn, env.reporter, "")
	_ = transport.SetProtocolMode(grpcapi.ProtocolAuto)
	transport.SetMetrics(env.agentMetrics)

	executor := appagent.NewCommandExecutor(env.agentService, 128, env.agentMetrics)
	defer executor.Close()

	var stopHandleAt atomic.Int64
	connectDone := make(chan error, 1)
	go func() {
		connectDone <- transport.Connect(agentCtx, "worker-1", map[string]string{"A": "eth0"}, func(command *capmeshv1.AgentCommand) error {
			if start := command.GetStart(); start != nil {
				return executor.EnqueueStart(agentCtx, appagent.StartRequest{
					SessionID:         start.GetSessionId(),
					LogicalInterface:  start.GetLogicalInterface(),
					Filter:            start.GetFilter(),
					Snaplen:           start.GetSnaplen(),
					Source:            grpcapi.CaptureSourceFromProto(start.GetSource()),
					CommandID:         start.GetCommandId(),
					CaptureGeneration: start.GetCaptureGeneration(),
				})
			}
			if stop := command.GetStop(); stop != nil {
				stopHandleAt.CompareAndSwap(0, time.Now().UnixNano())
				return executor.EnqueueStop(agentCtx, stop.GetSessionId(), stop.GetSourceId(), stop.GetCommandId(), stop.GetCaptureGeneration())
			}
			return nil
		})
	}()

	if err := env.waitAgentConnected(3 * time.Second); err != nil {
		return StallResult{}, err
	}

	sess, err := env.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "A",
		Snaplen:          uint32(cfg.PacketSizeBytes),
		TTL:              time.Minute,
		ReorderWindow:    10 * time.Millisecond,
	})
	if err != nil {
		return StallResult{}, err
	}

	if err := engine.WaitStarted(ctx); err != nil {
		return StallResult{}, err
	}
	waitUntil(2*time.Second, func() bool {
		return env.stallPub.PublishedBatches() >= 5
	})
	time.Sleep(cfg.WarmupDuration)
	batchesBefore := env.stallPub.PublishedBatches()

	stallStart := time.Now()
	switch kind {
	case "c1a_app_recv_stall":
		env.stallServer.RecvGate.Pause()
	case "c1b_tcp_proxy_stall":
		env.proxy.PauseClientToServer()
	default:
		return StallResult{}, fmt.Errorf("unknown stall kind %q", kind)
	}

	var stopIssuedAt time.Time
	var stopDone chan struct{}
	if cfg.IssueStopMidStall {
		half := cfg.StallDuration / 2
		time.Sleep(half)
		stopIssuedAt = time.Now()
		stopDone = make(chan struct{})
		go func() {
			defer close(stopDone)
			_, _ = env.sessions.Stop(ctx, sess.ID)
		}()
		if rem := cfg.StallDuration - time.Since(stallStart); rem > 0 {
			time.Sleep(rem)
		}
	} else {
		time.Sleep(cfg.StallDuration)
	}

	batchesAtEndStall := env.stallPub.PublishedBatches()
	actualStallDur := time.Since(stallStart)

	switch kind {
	case "c1a_app_recv_stall":
		env.stallServer.RecvGate.Resume()
	case "c1b_tcp_proxy_stall":
		env.proxy.ResumeClientToServer()
	}

	if stopDone != nil {
		select {
		case <-stopDone:
		case <-time.After(6 * time.Second):
		}
	}
	// Wait briefly after resume to let any trailing status arrive at the server.
	time.Sleep(100 * time.Millisecond)
	batchesAfterResume := env.stallPub.PublishedBatches() - batchesAtEndStall

	var stopDispatchedMs, stopAckMs float64
	if cfg.IssueStopMidStall && !stopIssuedAt.IsZero() {
		if ns := stopHandleAt.Load(); ns > 0 {
			stopDispatchedMs = durationMs(time.Unix(0, ns).Sub(stopIssuedAt))
		}
		for _, st := range env.snapshotStatuses() {
			if st.sessionID == sess.ID && st.state == "STOPPED" {
				stopAckMs = durationMs(st.at.Sub(stopIssuedAt))
				break
			}
		}
	}

	var degradedCount, failedCount int
	var failedErrs []string
	for _, st := range env.snapshotStatuses() {
		if st.sessionID != sess.ID {
			continue
		}
		switch st.state {
		case "DEGRADED":
			degradedCount++
		case "FAILED":
			failedCount++
			failedErrs = append(failedErrs, st.errText)
		}
	}

	curSess, _ := env.sessions.Get(ctx, sess.ID)
	overflowBatches := uint64(gatherMetricValue(env.agentReg, "capmesh_agent_outbound_queue_overflows_total", nil))
	droppedPackets := uint64(gatherMetricValue(env.agentReg, "capmesh_agent_outbound_dropped_packets_total", nil))
	serverGapPackets := uint64(gatherMetricValue(env.serverReg, "capmesh_server_sequence_gap_packets_total", nil))

	var exitedEarly bool
	var exitErr string
	select {
	case err := <-connectDone:
		exitedEarly = true
		if err != nil {
			exitErr = err.Error()
		}
	default:
		agentCancel()
		<-connectDone
	}

	return StallResult{
		Kind:                      kind,
		StallDurationMs:           durationMs(actualStallDur),
		BatchesBeforeStall:        batchesBefore,
		BatchesDuringStall:        batchesAtEndStall - batchesBefore,
		BatchesAfterResume:        batchesAfterResume,
		AgentQueueOverflowBatches: overflowBatches,
		AgentQueueDroppedPackets:  droppedPackets,
		ServerSequenceGapPackets:  serverGapPackets,
		DegradedStatusCount:       degradedCount,
		SourceFailedCount:         failedCount,
		SourceFailureErrors:       failedErrs,
		SessionStatusAtEnd:        string(curSess.Status),
		StopDispatchedToAgentMs:   stopDispatchedMs,
		StopAckAtServerMs:         stopAckMs,
		ConnectExitedEarly:        exitedEarly,
		ConnectExitError:          exitErr,
		ProxyStats:                env.proxy.Stats(),
	}, nil
}

// MultiplexProbeConfig controls the 4-cell Shared vs Separate ClientConn test
// comparing C1a (app-level Recv stall) vs C1b (TCP proxy PauseRead stall).
type MultiplexProbeConfig struct {
	StallDuration     time.Duration
	ProbeInterval     time.Duration
	DataPayloadBytes  int
	SocketBufferBytes int
	InitialWindowSize int32
}

// MultiplexProbeCell captures latency metrics for one cell in the 2x2 matrix.
type MultiplexProbeCell struct {
	Name                   string       `json:"name"`
	StallTier              string       `json:"stallTier"`
	SeparateConn           bool         `json:"separateConn"`
	StallDurationMs        float64      `json:"stallDurationMs"`
	DataFramesSentPreStall uint64       `json:"dataFramesSentPreStall"`
	ProbesCompleted        int          `json:"probesCompleted"`
	InStallRTT             LatencyStats `json:"inStallRtt"`
	MaxStallBlockedProbeMs float64      `json:"maxStallBlockedProbeMs"`
}

// MultiplexProbeResult holds all 4 cells of the Rv3-04 validation matrix.
type MultiplexProbeResult struct {
	C1aSharedConn   MultiplexProbeCell `json:"c1aSharedConn"`
	C1aSeparateConn MultiplexProbeCell `json:"c1aSeparateConn"`
	C1bSharedConn   MultiplexProbeCell `json:"c1bSharedConn"`
	C1bSeparateConn MultiplexProbeCell `json:"c1bSeparateConn"`
}

// RunHTTP2MultiplexProbe measures control Echo RTT alongside a saturated
// DataSink stream across both stall tiers (C1a app-level vs C1b TCP-level) and
// both connection topologies (shared ClientConn vs separate ClientConn).
func RunHTTP2MultiplexProbe(ctx context.Context, cfg MultiplexProbeConfig) (MultiplexProbeResult, error) {
	if cfg.StallDuration <= 0 {
		cfg.StallDuration = 600 * time.Millisecond
	}
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = 20 * time.Millisecond
	}
	if cfg.DataPayloadBytes <= 0 {
		cfg.DataPayloadBytes = 64 * 1024
	}
	if cfg.SocketBufferBytes <= 0 {
		cfg.SocketBufferBytes = 16 * 1024
	}
	if cfg.InitialWindowSize <= 0 {
		cfg.InitialWindowSize = 64 * 1024
	}

	c1aShared, err := runProbeCell(ctx, "c1a_shared_conn", "c1a_app_recv_stall", false, cfg)
	if err != nil {
		return MultiplexProbeResult{}, err
	}
	c1aSep, err := runProbeCell(ctx, "c1a_separate_conn", "c1a_app_recv_stall", true, cfg)
	if err != nil {
		return MultiplexProbeResult{}, err
	}
	c1bShared, err := runProbeCell(ctx, "c1b_shared_conn", "c1b_tcp_proxy_stall", false, cfg)
	if err != nil {
		return MultiplexProbeResult{}, err
	}
	c1bSep, err := runProbeCell(ctx, "c1b_separate_conn", "c1b_tcp_proxy_stall", true, cfg)
	if err != nil {
		return MultiplexProbeResult{}, err
	}
	return MultiplexProbeResult{
		C1aSharedConn:   c1aShared,
		C1aSeparateConn: c1aSep,
		C1bSharedConn:   c1bShared,
		C1bSeparateConn: c1bSep,
	}, nil
}

func runProbeCell(ctx context.Context, name, tier string, separateConn bool, cfg MultiplexProbeConfig) (MultiplexProbeCell, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return MultiplexProbeCell{}, err
	}
	defer func() { _ = ln.Close() }()

	dataGate := NewStallGate()
	var rxFrames atomic.Uint64
	srv := grpc.NewServer(
		grpc.InitialWindowSize(cfg.InitialWindowSize),
		grpc.InitialConnWindowSize(cfg.InitialWindowSize*4),
		grpc.MaxRecvMsgSize(4<<20),
	)
	registerProbeService(srv, &probeServer{
		dataRecvGate: dataGate,
		onDataFrame:  func() { rxFrames.Add(1) },
	})
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	dataProxy, err := NewTCPProxy(TCPProxyConfig{
		TargetAddr:        ln.Addr().String(),
		SocketBufferBytes: cfg.SocketBufferBytes,
	})
	if err != nil {
		return MultiplexProbeCell{}, err
	}
	defer func() { _ = dataProxy.Close() }()

	dial := func(addr string) (*grpc.ClientConn, error) {
		return grpc.NewClient(
			"passthrough:///"+addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(DialWithSocketBuffers(cfg.SocketBufferBytes)),
			grpc.WithInitialWindowSize(cfg.InitialWindowSize),
			grpc.WithInitialConnWindowSize(cfg.InitialWindowSize*4),
		)
	}

	dataConn, err := dial(dataProxy.Addr())
	if err != nil {
		return MultiplexProbeCell{}, err
	}
	defer func() { _ = dataConn.Close() }()

	ctrlConn := dataConn
	var ctrlProxy *TCPProxy
	if separateConn {
		ctrlProxy, err = NewTCPProxy(TCPProxyConfig{
			TargetAddr:        ln.Addr().String(),
			SocketBufferBytes: cfg.SocketBufferBytes,
		})
		if err != nil {
			return MultiplexProbeCell{}, err
		}
		defer func() { _ = ctrlProxy.Close() }()
		ctrlConn, err = dial(ctrlProxy.Addr())
		if err != nil {
			return MultiplexProbeCell{}, err
		}
		defer func() { _ = ctrlConn.Close() }()
	}

	cellCtx, cellCancel := context.WithCancel(ctx)
	defer cellCancel()

	echoStream, err := openProbeEchoStream(cellCtx, ctrlConn)
	if err != nil {
		return MultiplexProbeCell{}, err
	}
	dataStream, err := openProbeDataStream(cellCtx, dataConn)
	if err != nil {
		return MultiplexProbeCell{}, err
	}

	// Warm up both streams so HTTP/2 connection preface & settings are complete.
	if err := echoStream.SendMsg(&capmeshv1.Heartbeat{TimestampNs: 1}); err != nil {
		return MultiplexProbeCell{}, err
	}
	var warmResp capmeshv1.Heartbeat
	if err := echoStream.RecvMsg(&warmResp); err != nil {
		return MultiplexProbeCell{}, err
	}

	payload := make([]byte, cfg.DataPayloadBytes)
	var sentFrames atomic.Uint64
	dataStop := make(chan struct{})
	dataDone := make(chan struct{})
	go func() {
		defer close(dataDone)
		msg := &capmeshv1.PackedPacketBatch{SessionId: "probe", NodeName: "worker-1", Payload: payload}
		for {
			select {
			case <-dataStop:
				return
			default:
			}
			if err := dataStream.SendMsg(msg); err != nil {
				return
			}
			sentFrames.Add(1)
		}
	}()

	waitUntil(2*time.Second, func() bool { return rxFrames.Load() >= 10 })
	preStallSent := sentFrames.Load()

	// Engage the requested stall tier.
	stallStart := time.Now()
	switch tier {
	case "c1a_app_recv_stall":
		dataGate.Pause()
	case "c1b_tcp_proxy_stall":
		dataProxy.PauseClientToServer()
	default:
		return MultiplexProbeCell{}, fmt.Errorf("unknown probe tier %q", tier)
	}

	// Allow the HTTP/2 stream window (C1a) or OS TCP send buffer (C1b) to saturate
	// briefly before sampling control Echo probes.
	time.Sleep(100 * time.Millisecond)
	stallEnd := stallStart.Add(cfg.StallDuration)

	var samples []time.Duration
	var samplesMu sync.Mutex
	var maxBlocked time.Duration
	probeStop := make(chan struct{})
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		var seq int64 = 100
		for {
			select {
			case <-probeStop:
				return
			default:
			}
			seq++
			t0 := time.Now()
			if err := echoStream.SendMsg(&capmeshv1.Heartbeat{TimestampNs: seq}); err != nil {
				return
			}
			var reply capmeshv1.Heartbeat
			if err := echoStream.RecvMsg(&reply); err != nil {
				return
			}
			rtt := time.Since(t0)
			samplesMu.Lock()
			samples = append(samples, rtt)
			if rtt > maxBlocked {
				maxBlocked = rtt
			}
			samplesMu.Unlock()

			timer := time.NewTimer(cfg.ProbeInterval)
			select {
			case <-timer.C:
			case <-probeStop:
				timer.Stop()
				return
			}
		}
	}()

	if wait := time.Until(stallEnd); wait > 0 {
		time.Sleep(wait)
	}
	actualStallDur := time.Since(stallStart)

	// Signal probe loop to stop launching new probes, THEN resume stall so any
	// probe blocked inside loopyWriter/Recv finishes cleanly and records its true RTT.
	close(probeStop)
	close(dataStop)
	dataGate.Resume()
	dataProxy.ResumeClientToServer()

	select {
	case <-probeDone:
	case <-time.After(3 * time.Second):
		cellCancel()
		<-probeDone
	}
	cellCancel()
	<-dataDone

	samplesMu.Lock()
	stats := ComputeLatencyStats(samples)
	maxMs := durationMs(maxBlocked)
	samplesMu.Unlock()

	return MultiplexProbeCell{
		Name:                   name,
		StallTier:              tier,
		SeparateConn:           separateConn,
		StallDurationMs:        durationMs(actualStallDur),
		DataFramesSentPreStall: preStallSent,
		ProbesCompleted:        stats.Count,
		InStallRTT:             stats,
		MaxStallBlockedProbeMs: maxMs,
	}, nil
}

// DisconnectConfig configures RunTransientDisconnect.
type DisconnectConfig struct {
	UseTCPReset    bool
	ReconnectDelay time.Duration
}

// DisconnectResult documents 0.3.3's StopAll() blast radius on transient data drop.
type DisconnectResult struct {
	FaultKind             string  `json:"faultKind"`
	ActiveBeforeFault     int64   `json:"activeBeforeFault"`
	ConnectErrors         int     `json:"connectErrors"`
	StopAllCalls          int     `json:"stopAllCalls"`
	CapturesKilledByFault uint64  `json:"capturesKilledByFault"`
	ReconnectDurationMs   float64 `json:"reconnectDurationMs"`
	ActiveAfterReconnect  int64   `json:"activeAfterReconnect"`
	ConnectErrorSample    string  `json:"connectErrorSample,omitempty"`
}

// RunTransientDisconnect mirrors cmd/capmesh-agent/main.go:250-278 to quantify
// how a single transient TCP EOF/RST forces StopAll() on CapMesh 0.3.3.
func RunTransientDisconnect(ctx context.Context, cfg DisconnectConfig) (DisconnectResult, error) {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 50 * time.Millisecond
	}
	engine := NewSyntheticEngine(SyntheticEngineConfig{
		PacketsPerSecond: 5000,
		PacketSizeBytes:  256,
	}, false)
	env, err := newLiveEnv(envConfig{engine: engine, outboundQueueSize: 64})
	if err != nil {
		return DisconnectResult{}, err
	}
	defer env.close()

	loopCtx, loopCancel := context.WithCancel(ctx)
	defer loopCancel()

	var connectErrs atomic.Int32
	var stopAllCalls atomic.Int32
	var errSampleMu sync.Mutex
	var errSample string
	var reconnectedAt atomic.Int64
	var faultInjected atomic.Bool

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		for loopCtx.Err() == nil {
			transport := grpcclient.NewAgentTransport(env.clientConn, env.reporter, "")
			_ = transport.SetProtocolMode(grpcapi.ProtocolAuto)
			err := transport.Connect(loopCtx, "worker-1", map[string]string{"A": "eth0"}, func(command *capmeshv1.AgentCommand) error {
				if start := command.GetStart(); start != nil {
					return env.agentService.Start(loopCtx, appagent.StartRequest{
						SessionID:        start.GetSessionId(),
						LogicalInterface: start.GetLogicalInterface(),
						Filter:           start.GetFilter(),
						Snaplen:          start.GetSnaplen(),
						Source:           grpcapi.CaptureSourceFromProto(start.GetSource()),
					})
				}
				if stop := command.GetStop(); stop != nil {
					return env.agentService.Stop(loopCtx, stop.GetSessionId(), stop.GetSourceId())
				}
				return nil
			})
			if loopCtx.Err() != nil {
				env.agentService.StopAll()
				return
			}
			connectErrs.Add(1)
			errSampleMu.Lock()
			if errSample == "" && err != nil {
				errSample = err.Error()
			}
			errSampleMu.Unlock()
			// Mirrors cmd/capmesh-agent/main.go:268 verbatim.
			env.agentService.StopAll()
			stopAllCalls.Add(1)
			select {
			case <-time.After(cfg.ReconnectDelay):
			case <-loopCtx.Done():
				return
			}
		}
	}()

	if err := env.waitAgentConnected(3 * time.Second); err != nil {
		return DisconnectResult{}, err
	}

	env.agents.OnConnect(func(string) {
		if faultInjected.Load() {
			reconnectedAt.CompareAndSwap(0, time.Now().UnixNano())
		}
	})

	_, err = env.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "A",
		Snaplen:          256,
		TTL:              time.Minute,
		ReorderWindow:    10 * time.Millisecond,
	})
	if err != nil {
		return DisconnectResult{}, err
	}
	if err := engine.WaitStarted(ctx); err != nil {
		return DisconnectResult{}, err
	}
	waitUntil(2*time.Second, func() bool { return env.stallPub.PublishedBatches() >= 3 })

	activeBefore := engine.Stats().ActiveCaptures
	stopsBefore := engine.Stats().TotalStops
	faultAt := time.Now()
	faultInjected.Store(true)
	kind := "tcp_eof"
	if cfg.UseTCPReset {
		kind = "tcp_rst"
		env.proxy.ResetActiveConnections()
	} else {
		env.proxy.CloseActiveConnections()
	}

	ok := waitUntil(5*time.Second, func() bool {
		return stopAllCalls.Load() >= 1 && reconnectedAt.Load() > 0
	})
	if !ok {
		return DisconnectResult{}, errors.New("timed out waiting for agent reconnect after TCP fault")
	}
	waitUntil(time.Second, func() bool { return engine.Stats().ActiveCaptures == 0 })

	statsAfter := engine.Stats()
	reconnMs := durationMs(time.Unix(0, reconnectedAt.Load()).Sub(faultAt))

	loopCancel()
	<-loopDone
	engine.WaitAllStopped()

	errSampleMu.Lock()
	sample := errSample
	errSampleMu.Unlock()

	return DisconnectResult{
		FaultKind:             kind,
		ActiveBeforeFault:     activeBefore,
		ConnectErrors:         int(connectErrs.Load()),
		StopAllCalls:          int(stopAllCalls.Load()),
		CapturesKilledByFault: statsAfter.TotalStops - stopsBefore,
		ReconnectDurationMs:   reconnMs,
		ActiveAfterReconnect:  statsAfter.ActiveCaptures,
		ConnectErrorSample:    sample,
	}, nil
}

// SlowStartConfig configures RunSlowStartBlocking.
type SlowStartConfig struct {
	StartDelay time.Duration
}

// SlowStartResult quantifies how synchronous handle(command) in 0.3.3 stalls
// concurrent batch forwarding and StopCapture commands.
type SlowStartResult struct {
	InjectedStartDelayMs   float64 `json:"injectedStartDelayMs"`
	MaxBatchInterArrivalMs float64 `json:"maxBatchInterArrivalMs"`
	StopDispatchDelayMs    float64 `json:"stopDispatchDelayMs"`
	Session1BatchesTotal   uint64  `json:"session1BatchesTotal"`
}

// RunSlowStartBlocking measures synchronous blocking in AgentTransport.Connect
// when StartCapture for session 2 blocks inside engine.Capture().
func RunSlowStartBlocking(ctx context.Context, cfg SlowStartConfig) (SlowStartResult, error) {
	if cfg.StartDelay <= 0 {
		cfg.StartDelay = 400 * time.Millisecond
	}
	engine := NewSyntheticEngine(SyntheticEngineConfig{
		PacketsPerSecond:      5000,
		PacketSizeBytes:       256,
		StartDelayByInterface: map[string]time.Duration{"eth1": cfg.StartDelay},
	}, false)
	env, err := newLiveEnv(envConfig{
		engine:            engine,
		interfaces:        map[string]string{"A": "eth0", "B": "eth1"},
		outboundQueueSize: 256,
		batchMaxPackets:   16,
		batchMaxDelay:     5 * time.Millisecond,
	})
	if err != nil {
		return SlowStartResult{}, err
	}
	defer env.close()

	var sess1ID string
	var gapMu sync.Mutex
	var lastBatchAt time.Time
	var maxGap time.Duration
	var sess1Batches uint64
	var observing atomic.Bool

	env.stallPub.SetOnPublish(func(b domain.PacketBatch, at time.Time) {
		if !observing.Load() || b.SessionID != sess1ID {
			return
		}
		gapMu.Lock()
		sess1Batches++
		if !lastBatchAt.IsZero() {
			if g := at.Sub(lastBatchAt); g > maxGap {
				maxGap = g
			}
		}
		lastBatchAt = at
		gapMu.Unlock()
	})

	agentCtx, agentCancel := context.WithCancel(ctx)
	defer agentCancel()

	executor := appagent.NewCommandExecutor(env.agentService, 128, env.agentMetrics)
	defer executor.Close()

	var slowStartEntered atomic.Bool
	var stopSess1HandledAt atomic.Int64
	transport := grpcclient.NewAgentTransport(env.clientConn, env.reporter, "")
	_ = transport.SetProtocolMode(grpcapi.ProtocolAuto)
	connectDone := make(chan error, 1)
	go func() {
		connectDone <- transport.Connect(agentCtx, "worker-1", map[string]string{"A": "eth0", "B": "eth1"}, func(command *capmeshv1.AgentCommand) error {
			if start := command.GetStart(); start != nil {
				if start.GetLogicalInterface() == "B" {
					slowStartEntered.Store(true)
				}
				return executor.EnqueueStart(agentCtx, appagent.StartRequest{
					SessionID:         start.GetSessionId(),
					LogicalInterface:  start.GetLogicalInterface(),
					Filter:            start.GetFilter(),
					Snaplen:           start.GetSnaplen(),
					Source:            grpcapi.CaptureSourceFromProto(start.GetSource()),
					CommandID:         start.GetCommandId(),
					CaptureGeneration: start.GetCaptureGeneration(),
				})
			}
			if stop := command.GetStop(); stop != nil {
				if stop.GetSessionId() == sess1ID {
					stopSess1HandledAt.CompareAndSwap(0, time.Now().UnixNano())
				}
				return executor.EnqueueStop(agentCtx, stop.GetSessionId(), stop.GetSourceId(), stop.GetCommandId(), stop.GetCaptureGeneration())
			}
			return nil
		})
	}()

	if err := env.waitAgentConnected(3 * time.Second); err != nil {
		return SlowStartResult{}, err
	}

	s1, err := env.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "A",
		Snaplen:          256,
		TTL:              time.Minute,
		ReorderWindow:    10 * time.Millisecond,
	})
	if err != nil {
		return SlowStartResult{}, err
	}
	sess1ID = s1.ID
	observing.Store(true)
	waitUntil(2*time.Second, func() bool {
		gapMu.Lock()
		defer gapMu.Unlock()
		return sess1Batches >= 5
	})

	// Launch session 2 whose StartCapture blocks for cfg.StartDelay.
	s2, err := env.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "B",
		Snaplen:          256,
		TTL:              time.Minute,
		ReorderWindow:    10 * time.Millisecond,
	})
	if err != nil {
		return SlowStartResult{}, err
	}
	waitUntil(2*time.Second, slowStartEntered.Load)

	// Immediately issue StopSession for session 1 while session 2 Start is blocking.
	stopSentAt := time.Now()
	if _, err := env.sessions.Stop(ctx, s1.ID); err != nil {
		return SlowStartResult{}, err
	}

	ok := waitUntil(cfg.StartDelay+3*time.Second, func() bool {
		return stopSess1HandledAt.Load() > 0
	})
	if !ok {
		return SlowStartResult{}, errors.New("timed out waiting for session 1 StopCapture dispatch")
	}
	stopDelay := time.Unix(0, stopSess1HandledAt.Load()).Sub(stopSentAt)
	_, _ = env.sessions.Stop(ctx, s2.ID)
	time.Sleep(50 * time.Millisecond)

	observing.Store(false)
	agentCancel()
	<-connectDone
	engine.WaitAllStopped()

	gapMu.Lock()
	gapMs := durationMs(maxGap)
	totalB := sess1Batches
	gapMu.Unlock()

	return SlowStartResult{
		InjectedStartDelayMs:   durationMs(cfg.StartDelay),
		MaxBatchInterArrivalMs: gapMs,
		StopDispatchDelayMs:    durationMs(stopDelay),
		Session1BatchesTotal:   totalB,
	}, nil
}
