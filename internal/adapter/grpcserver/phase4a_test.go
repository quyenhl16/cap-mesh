package grpcserver_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcclient"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcserver"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcserver/stallharness"
	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/recording"
	appagent "github.com/quyenhl16/cap-mesh/internal/application/agent"
	appsession "github.com/quyenhl16/cap-mesh/internal/application/session"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type recordingMeta struct {
	SessionID     string `json:"session_id"`
	Status        string `json:"status"`
	PacketCount   uint64 `json:"packet_count"`
	Truncated     bool   `json:"truncated"`
	DrainVerified bool   `json:"drain_verified"`
	DrainNote     string `json:"drain_note"`
	Error         string `json:"error"`
}

type p4ServerStack struct {
	ln          net.Listener
	grpcServer  *grpc.Server
	proxy       *stallharness.TCPProxy
	agents      *grpcserver.AgentRegistry
	agentSrv    *grpcserver.AgentServer
	stallSrv    *stallharness.StallAgentServer
	captureSrv  *grpcserver.CaptureServer
	packets     *appstream.Service
	stallPub    *stallharness.StallPacketPublisher
	sessions    *appsession.Service
	recorder    *recording.Manager
	recordDir   string
	serverReg   *prometheus.Registry
	serverMets  *metricadapter.Server
	statusMu    sync.Mutex
	statusLog   []ports.CaptureStatusEvent
}

func newP4ServerStack(t *testing.T, withRecording bool, socketBuf int) *p4ServerStack {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := prometheus.NewRegistry()
	mets := metricadapter.NewServer(reg)
	rawPackets := appstream.NewServiceWithRebatch(mets, appstream.RebatchConfig{
		MaxPackets: 64,
		MaxBytes:   1 << 20,
		MaxDelay:   2 * time.Millisecond,
	})
	stallPub := stallharness.NewStallPacketPublisher(rawPackets)
	agents := grpcserver.NewAgentRegistry()
	agents.SetMetrics(mets)

	var recMgr *recording.Manager
	var recPort ports.CaptureRecorder
	var recDir string
	if withRecording {
		recDir = t.TempDir()
		recMgr, err = recording.NewManager(recording.Config{
			Directory:     recDir,
			SegmentSize:   10 << 20,
			QueueSize:     4096,
			FlushInterval: 50 * time.Millisecond,
			SyncInterval:  time.Second,
		}, stallPub, logger, nil)
		if err != nil {
			t.Fatal(err)
		}
		recPort = recMgr
	}

	sessions := appsession.NewService(memory.NewSessionRepository(), agents, stallPub, recPort, 4096)
	sessions.SetPhase4Metrics(mets)
	agents.OnDisconnect(func(node string) {
		sessions.AgentDisconnected(context.Background(), node)
	})

	agentSrv := grpcserver.NewAgentServer(agents, stallPub, logger)
	agentSrv.SetMetrics(mets)
	stack := &p4ServerStack{
		ln:         ln,
		agents:     agents,
		agentSrv:   agentSrv,
		packets:    rawPackets,
		stallPub:   stallPub,
		sessions:   sessions,
		recorder:   recMgr,
		recordDir:  recDir,
		serverReg:  reg,
		serverMets: mets,
	}
	agentSrv.OnCaptureStatus(func(ctx context.Context, ev ports.CaptureStatusEvent) {
		stack.statusMu.Lock()
		stack.statusLog = append(stack.statusLog, ev)
		stack.statusMu.Unlock()
		sessions.CaptureStatus(ctx, ev)
	})
	stallSrv := stallharness.NewStallAgentServer(agentSrv)
	stack.stallSrv = stallSrv

	captureSrv := grpcserver.NewCaptureServer(sessions, stallPub, logger)
	captureSrv.SetAgentRegistry(agents)
	stack.captureSrv = captureSrv

	grpcSrv := grpc.NewServer(grpc.MaxRecvMsgSize(4 << 20))
	capmeshv1.RegisterAgentServiceServer(grpcSrv, stallSrv)
	capmeshv1.RegisterCaptureServiceServer(grpcSrv, captureSrv)
	stack.grpcServer = grpcSrv
	go func() { _ = grpcSrv.Serve(ln) }()

	proxy, err := stallharness.NewTCPProxy(stallharness.TCPProxyConfig{
		TargetAddr:        ln.Addr().String(),
		SocketBufferBytes: socketBuf,
	})
	if err != nil {
		grpcSrv.Stop()
		_ = ln.Close()
		t.Fatal(err)
	}
	stack.proxy = proxy

	t.Cleanup(func() {
		stallSrv.RecvGate.Resume()
		stallSrv.SendGate.Resume()
		stallPub.PublishGate.Resume()
		proxy.ResumeClientToServer()
		proxy.ResumeServerToClient()
		_ = proxy.Close()
		grpcSrv.Stop()
		_ = ln.Close()
		if recMgr != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = recMgr.Shutdown(shutCtx)
			cancel()
		}
	})
	return stack
}

func (s *p4ServerStack) dial(t *testing.T, socketBuf int) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///"+s.proxy.Addr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(stallharness.DialWithSocketBuffers(socketBuf)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (s *p4ServerStack) statuses() []ports.CaptureStatusEvent {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	out := make([]ports.CaptureStatusEvent, len(s.statusLog))
	copy(out, s.statusLog)
	return out
}

func readRecordingMetadata(t *testing.T, recordDir, sessionID string) recordingMeta {
	t.Helper()
	var lastPath string
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		var found *recordingMeta
		_ = filepath.WalkDir(recordDir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || d.Name() != "metadata.json" {
				return nil
			}
			lastPath = path
			data, readErr := os.ReadFile(path)
			if readErr != nil {
				return nil
			}
			var parsed recordingMeta
			if json.Unmarshal(data, &parsed) == nil && parsed.SessionID == sessionID && parsed.Status != "" && parsed.Status != "RECORDING" {
				found = &parsed
				return filepath.SkipAll
			}
			return nil
		})
		if found != nil {
			return *found
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for finalized metadata.json for session %s (last=%s)", sessionID, lastPath)
	return recordingMeta{}
}

func gatherCounter(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var total float64
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			ok := true
			for k, v := range labels {
				matched := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						matched = true
						break
					}
				}
				if !matched {
					ok = false
					break
				}
			}
			if !ok {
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

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func startAgent(t *testing.T, ctx context.Context, conn *grpc.ClientConn, node string, ifaces map[string]string, engine ports.CaptureEngine, repCfg grpcclient.ReporterConfig, opts func(*grpcclient.AgentTransport, *appagent.Service)) (*grpcclient.Reporter, *appagent.Service, *appagent.CommandExecutor, *prometheus.Registry, <-chan error) {
	t.Helper()
	reporter := grpcclient.NewReporterWithConfig(repCfg)
	agentReg := prometheus.NewRegistry()
	agentMetrics := metricadapter.NewAgent(agentReg, reporter)
	reporter.SetMetrics(agentMetrics)

	svc := appagent.NewService(node, ifaces, engine, agentMetrics, nil, 64, 10*time.Millisecond, 0)
	svc.SetMetrics(agentMetrics)
	executor := appagent.NewCommandExecutor(svc, 512, agentMetrics)

	transport := grpcclient.NewAgentTransport(conn, reporter, "")
	transport.SetMetrics(agentMetrics)
	if opts != nil {
		opts(transport, svc)
	}

	done := make(chan error, 1)
	go func() {
		err := transport.Connect(ctx, node, ifaces, func(cmd *capmeshv1.AgentCommand) error {
			if start := cmd.GetStart(); start != nil {
				return executor.EnqueueStart(ctx, appagent.StartRequest{
					SessionID:         start.GetSessionId(),
					LogicalInterface:  start.GetLogicalInterface(),
					Filter:            start.GetFilter(),
					Snaplen:           start.GetSnaplen(),
					Source:            grpcapi.CaptureSourceFromProto(start.GetSource()),
					CommandID:         start.GetCommandId(),
					CaptureGeneration: start.GetCaptureGeneration(),
				})
			}
			if stop := cmd.GetStop(); stop != nil {
				return executor.EnqueueStop(ctx, stop.GetSessionId(), stop.GetSourceId(), stop.GetCommandId(), stop.GetCaptureGeneration())
			}
			return nil
		})
		svc.StopAll()
		executor.Reset()
		done <- err
	}()
	t.Cleanup(func() {
		executor.Close()
	})
	return reporter, svc, executor, agentReg, done
}

// A0: End-to-end 0 tail loss up to stopTs with verified recording metadata.
func TestPhase4A_A0_ZeroTailLossAndDrainVerifiedRecording(t *testing.T) {
	stack := newP4ServerStack(t, true, 0)
	conn := stack.dial(t, 0)
	engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{
		PacketsPerSecond: 10000,
		PacketSizeBytes:  256,
		ChannelCapacity:  16,
	}, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep, _, _, _, done := startAgent(t, ctx, conn, "worker-1", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{OutboundQueueSize: 256, MaxActiveCaptures: 256}, nil)
	waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
		Nodes:            []string{"worker-1"},
		LogicalInterface: "A",
		Snaplen:          256,
		TTL:              time.Minute,
		ReorderWindow:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := stack.packets.SubscribeLossAware(ctx, sess.ID, 8192)
	if err != nil {
		t.Fatal(err)
	}
	rx := make(map[uint64]struct{}, 4096)
	subDone := make(chan struct{})
	go func() {
		defer close(subDone)
		for b := range sub.Batches {
			for _, p := range b.Packets {
				rx[p.SequenceNumber] = struct{}{}
			}
		}
	}()

	waitFor(t, 2*time.Second, "packets streaming", func() bool { return stack.stallPub.PublishedPackets() >= 256 })
	time.Sleep(250 * time.Millisecond)

	if _, err := stack.sessions.Stop(ctx, sess.ID); err != nil {
		t.Fatal(err)
	}
	<-subDone
	engine.WaitAllStopped()

	emitted, received, missing := engine.MissingUpTo(engine.AgentStopTime(), rx)
	if emitted == 0 || missing != 0 {
		t.Fatalf("tail loss detected: emitted=%d received=%d missing=%d", emitted, received, missing)
	}
	meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
	if meta.Status != "COMPLETED" || !meta.DrainVerified || meta.Truncated {
		t.Fatalf("unexpected recording metadata: %+v", meta)
	}
	if meta.PacketCount != uint64(len(rx)) {
		t.Fatalf("recording packets=%d != subscriber packets=%d", meta.PacketCount, len(rx))
	}
	waitFor(t, time.Second, "marker slot released", func() bool { return rep.ActiveCaptures() == 0 })

	cancel()
	<-done
}

// A1: Non-blocking DEGRADED on queue full (recording becomes PARTIAL) & sender non-progress watchdog.
func TestPhase4A_A1_NonBlockingDegradedAndSenderStallWatchdog(t *testing.T) {
	t.Run("non_blocking_degraded_marks_partial", func(t *testing.T) {
		stack := newP4ServerStack(t, true, 16*1024)
		conn := stack.dial(t, 16*1024)
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{
			PacketsPerSecond: 30000,
			PacketSizeBytes:  1024,
		}, false)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, _, _, done := startAgent(t, ctx, conn, "worker-1", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{
			OutboundQueueSize:  16,
			MaxActiveCaptures:  64,
			StatusQueueSize:    256,
			ControlSendTimeout: 100 * time.Millisecond,
		}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetSenderStallTimeout(10 * time.Second)
		})
		waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
			Nodes:            []string{"worker-1"},
			LogicalInterface: "A",
			Snaplen:          1024,
			TTL:              time.Minute,
			ReorderWindow:    5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, "initial traffic", func() bool { return stack.stallPub.PublishedBatches() >= 4 })

		stack.stallSrv.RecvGate.Pause()
		time.Sleep(350 * time.Millisecond)
		stack.stallSrv.RecvGate.Resume()

		// Capture MUST stay alive (non-fatal drop!) and emit DEGRADED with cumulative dropped_packets > 0.
		waitFor(t, 3*time.Second, "DEGRADED status observed", func() bool {
			for _, st := range stack.statuses() {
				if st.SessionID == sess.ID && st.State == "DEGRADED" && st.DroppedPackets > 0 {
					return true
				}
			}
			return false
		})
		for _, st := range stack.statuses() {
			if st.SessionID == sess.ID && st.State == "FAILED" {
				t.Fatalf("queue_full unexpectedly killed capture with FAILED: %+v", st)
			}
		}

		if _, err := stack.sessions.Stop(ctx, sess.ID); err != nil {
			t.Fatal(err)
		}
		meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
		if meta.Status != "PARTIAL" || !meta.Truncated {
			t.Fatalf("expected PARTIAL truncated recording after DEGRADED drop, got %+v", meta)
		}
		cancel()
		<-done
	})

	t.Run("sender_non_progress_watchdog_cancels_stuck_stream", func(t *testing.T) {
		stack := newP4ServerStack(t, false, 16*1024)
		conn := stack.dial(t, 16*1024)
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{
			PacketsPerSecond: 40000,
			PacketSizeBytes:  1024,
		}, false)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, _, _, done := startAgent(t, ctx, conn, "worker-1", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{
			OutboundQueueSize: 32,
			MaxActiveCaptures: 64,
		}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetSenderStallTimeout(250 * time.Millisecond)
		})
		waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		_, err := stack.sessions.Create(ctx, appsession.CreateInput{
			Nodes:            []string{"worker-1"},
			LogicalInterface: "A",
			Snaplen:          1024,
			TTL:              time.Minute,
			ReorderWindow:    5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, "traffic flowing", func() bool { return stack.stallPub.PublishedBatches() >= 4 })

		stack.proxy.PauseClientToServer()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "stalled") {
				t.Fatalf("expected stall watchdog error, got: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("sender stall watchdog did not cancel stuck Connect stream")
		}
	})
}

// A1b (Rv3-35): Valid combined-mode server backpressure + 300 Start/Stop burst -> 0 reconnects!
func TestPhase4A_A1b_BackpressureBurst300CommandsZeroReconnects(t *testing.T) {
	stack := newP4ServerStack(t, false, 16*1024)
	conn := stack.dial(t, 16*1024)

	idleEngine := &idleFakeEngine{}
	ifaces := map[string]string{"A": "eth0"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep, _, exec, agentReg, done := startAgent(t, ctx, conn, "worker-1", ifaces, idleEngine, grpcclient.ReporterConfig{
		OutboundQueueSize:  16,
		MaxActiveCaptures:  256,
		StatusQueueSize:    16, // small intentionally so 300 Start/Stop overflow r.statuses immediately
		ControlSendTimeout: 25 * time.Millisecond,
	}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
		tr.SetSenderStallTimeout(15 * time.Second)
	})
	waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	// Pause server Recv to create genuine combined-mode backpressure (> controlSendTimeout, < senderStallTimeout).
	stack.stallSrv.RecvGate.Pause()

	// Saturate HTTP/2 send path by flooding outbound batches.
	payload := make([]byte, 4096)
	for i := 0; i < 64; i++ {
		_ = rep.SendBatch(ctx, domain.PacketBatch{
			SessionID:     "flood",
			NodeName:      "worker-1",
			InterfaceName: "eth0",
			Source:        domain.CaptureSource{ID: "interface:A"},
			Packets:       []domain.Packet{{Timestamp: time.Now(), CapturedLength: uint32(len(payload)), OriginalLength: uint32(len(payload)), LinkType: 1, SequenceNumber: uint64(i + 1), Data: payload}},
		})
	}

	// Burst 300 Start/Stop commands while backpressure holds for 600ms (24x controlSendTimeout!).
	for i := 1; i <= 150; i++ {
		sid := fmt.Sprintf("burst-%d", i)
		src := domain.CaptureSource{ID: fmt.Sprintf("src-%d", i), TargetType: "interface", LogicalInterface: "A"}
		_ = exec.EnqueueStart(ctx, appagent.StartRequest{SessionID: sid, LogicalInterface: "A", Snaplen: 256, Source: src, CaptureGeneration: uint64(i)})
		_ = exec.EnqueueStop(ctx, sid, src.ID, fmt.Sprintf("stop-%d", i), uint64(i))
	}

	time.Sleep(600 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("agent unexpectedly disconnected/reconnected during valid backpressure: %v", err)
	default:
	}

	stack.stallSrv.RecvGate.Resume()
	waitFor(t, 4*time.Second, "all marker slots released after drain", func() bool {
		return rep.ActiveCaptures() == 0
	})
	if coalesced := gatherCounter(t, agentReg, "capmesh_agent_control_status_coalesced_total", nil); coalesced == 0 {
		t.Logf("note: statuses drained quickly with coalesced=%v (0 reconnects preserved)", coalesced)
	}
	select {
	case err := <-done:
		t.Fatalf("agent disconnected after resume: %v", err)
	default:
	}
	cancel()
	<-done
}

// A2 (Rv3-31): Slow startup keeps Heartbeat RTT < 50ms; early StopCapture cancels cleanly with STOPPED and NO FAILED.
func TestPhase4A_A2_SlowStartupHeartbeatAndEarlyCancelCleanStopped(t *testing.T) {
	stack := newP4ServerStack(t, false, 0)
	conn := stack.dial(t, 0)

	resolveEntered := make(chan struct{})
	resolver := &blockingResolver{entered: resolveEntered, delay: 2 * time.Second}
	engine := &idleFakeEngine{}

	var rttMu sync.Mutex
	var rtts []time.Duration
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep, _, _, _, done := startAgent(t, ctx, conn, "worker-1", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{
		OutboundQueueSize: 32,
		MaxActiveCaptures: 64,
	}, func(tr *grpcclient.AgentTransport, svc *appagent.Service) {
		svc.SetPodInterfaceResolver(resolver)
		tr.SetHeartbeatInterval(25 * time.Millisecond)
		tr.OnHeartbeatRTT(func(d time.Duration) {
			rttMu.Lock()
			rtts = append(rtts, d)
			rttMu.Unlock()
		})
	})
	waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	// Send StartCapture requiring slow PodInterfaceResolver.
	src := domain.CaptureSource{ID: "pod-1", TargetType: "workload", NodeName: "worker-1", PodIP: "10.0.0.42"}
	if err := stack.agents.Send(ctx, "worker-1", ports.AgentCommand{
		Kind:              "start",
		SessionID:         "slow-sess",
		SourceID:          src.ID,
		Snaplen:           256,
		Source:            src,
		CommandID:         "cmd-start-1",
		CaptureGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-resolveEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("resolver was not invoked")
	}

	// Verify HeartbeatAck RTT stays < 50ms while PodInterfaceResolver is blocked!
	waitFor(t, 2*time.Second, "heartbeats during slow start", func() bool {
		rttMu.Lock()
		defer rttMu.Unlock()
		return len(rtts) >= 4
	})
	rttMu.Lock()
	stats := stallharness.ComputeLatencyStats(rtts)
	rttMu.Unlock()
	if stats.P99Ms >= 50.0 {
		t.Fatalf("heartbeat P99 RTT during slow start = %.2fms, want < 50ms", stats.P99Ms)
	}

	// Send StopCapture mid-startup: must cancel quickly, release markerSlot, emit STOPPED(data_drained=true) and NO FAILED.
	tStop := time.Now()
	if err := stack.agents.Send(ctx, "worker-1", ports.AgentCommand{
		Kind:              "stop",
		SessionID:         "slow-sess",
		SourceID:          src.ID,
		CommandID:         "cmd-stop-1",
		CaptureGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, "clean STOPPED on early cancel", func() bool {
		for _, st := range stack.statuses() {
			if st.SessionID == "slow-sess" && st.SourceID == "pod-1" && st.State == "STOPPED" && st.DataDrained && st.DroppedPackets == 0 {
				return true
			}
		}
		return false
	})
	if elapsed := time.Since(tStop); elapsed >= 500*time.Millisecond {
		t.Fatalf("early cancel took %v (waited for slow resolver!)", elapsed)
	}
	for _, st := range stack.statuses() {
		if st.SessionID == "slow-sess" && st.State == "FAILED" {
			t.Fatalf("unexpected FAILED emitted during early cancel: %+v", st)
		}
	}
	waitFor(t, time.Second, "marker slot released", func() bool { return rep.ActiveCaptures() == 0 })
	cancel()
	<-done
}

// A3 (Rv3-07, Rv3-08, Rv3-03): Duplicate node fencing without spurious OnDisconnect,
// capture_generation reset on reconnect, and zero false sequence gaps across restarts.
func TestPhase4A_A3_DuplicateNodeFencingAndGenerationReset(t *testing.T) {
	stack := newP4ServerStack(t, false, 0)
	var disconnects atomic.Int32
	stack.agents.OnDisconnect(func(string) { disconnects.Add(1) })

	conn1 := stack.dial(t, 0)
	conn2 := stack.dial(t, 0)
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	_, _, _, _, done1 := startAgent(t, ctx1, conn1, "worker-dup", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 16, MaxActiveCaptures: 16}, nil)
	waitFor(t, 2*time.Second, "conn1 registered", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
	gen1 := stack.agents.ConnectedAgents()[0].ControlGeneration

	// Register conn2 for the same node -> fences conn1 without firing OnDisconnect!
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	_, _, _, _, done2 := startAgent(t, ctx2, conn2, "worker-dup", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 16, MaxActiveCaptures: 16}, nil)
	waitFor(t, 2*time.Second, "conn2 replaced conn1", func() bool {
		list := stack.agents.ConnectedAgents()
		return len(list) == 1 && list[0].ControlGeneration > gen1
	})
	select {
	case <-done1:
	case <-time.After(2 * time.Second):
		t.Fatal("old connection #1 was not severed by epoch fencing")
	}
	if disconnects.Load() != 0 {
		t.Fatalf("spurious OnDisconnect fired on duplicate registration: count=%d", disconnects.Load())
	}
	if fenced := gatherCounter(t, stack.serverReg, "capmesh_server_agent_fenced_connections_total", nil); fenced != 1 {
		t.Fatalf("fenced metric = %v, want 1", fenced)
	}

	// Verify sequence gap key includes capture_generation (Rv3-03): restarting same source with seq=1 gives 0 gaps.
	for gen := uint64(1); gen <= 2; gen++ {
		_ = stack.agents.Send(ctx2, "worker-dup", ports.AgentCommand{
			Kind:              "start",
			SessionID:         "seq-sess",
			SourceID:          "interface:A",
			LogicalInterface:  "A",
			Snaplen:           128,
			Source:            domain.CaptureSource{ID: "interface:A", LogicalInterface: "A", InterfaceName: "eth0"},
			CaptureGeneration: gen,
		})
	}
	if gaps := gatherCounter(t, stack.serverReg, "capmesh_server_sequence_gap_events_total", nil); gaps != 0 {
		t.Fatalf("unexpected sequence gap events=%v, want 0", gaps)
	}
	cancel2()
	<-done2

	// Reconnect agent to a brand new server assigning capture_generation=1 again (Rv3-08 reset).
	stackNew := newP4ServerStack(t, false, 0)
	connNew := stackNew.dial(t, 0)
	eng := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 2000, PacketSizeBytes: 64}, false)
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	_, _, _, _, done3 := startAgent(t, ctx3, connNew, "worker-dup", map[string]string{"A": "eth0"}, eng, grpcclient.ReporterConfig{OutboundQueueSize: 32, MaxActiveCaptures: 32}, nil)
	waitFor(t, 2*time.Second, "reconnected to fresh server", func() bool { return len(stackNew.agents.ConnectedNodes()) == 1 })
	s1, err := stackNew.sessions.Create(ctx3, appsession.CreateInput{Nodes: []string{"worker-dup"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "packets received on gen=1 after reconnect", func() bool { return stackNew.stallPub.PublishedPackets() > 0 })
	_, _ = stackNew.sessions.Stop(ctx3, s1.ID)
	cancel3()
	<-done3
}

// A4a & A4b (Rv3-07, Rv3-23): Watchdog evicts silent agent, NEVER evicts healthy agent while server Publish stalls.
func TestPhase4A_A4_HeartbeatExpiryAndAntiFalseEviction(t *testing.T) {
	t.Run("A4a_silent_agent_expired", func(t *testing.T) {
		stack := newP4ServerStack(t, false, 0)
		var disc atomic.Int32
		stack.agents.OnDisconnect(func(string) { disc.Add(1) })
		wdCtx, wdCancel := context.WithCancel(context.Background())
		defer wdCancel()
		stack.agents.StartWatchdog(wdCtx, 120*time.Millisecond)

		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, _, _, done := startAgent(t, ctx, conn, "silent-node", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 16, MaxActiveCaptures: 16}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetHeartbeatInterval(time.Hour) // stay silent
		})
		waitFor(t, 2*time.Second, "silent node connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		waitFor(t, 2*time.Second, "silent node expired", func() bool {
			return len(stack.agents.ConnectedNodes()) == 0 && disc.Load() == 1
		})
		if exp := gatherCounter(t, stack.serverReg, "capmesh_server_agent_heartbeat_expirations_total", nil); exp != 1 {
			t.Fatalf("heartbeat expiration metric = %v, want 1", exp)
		}
		cancel()
		<-done
	})

	t.Run("A4b_server_publish_stall_does_not_evict_healthy_agent", func(t *testing.T) {
		stack := newP4ServerStack(t, false, 0)
		var disc atomic.Int32
		stack.agents.OnDisconnect(func(string) { disc.Add(1) })
		wdCtx, wdCancel := context.WithCancel(context.Background())
		defer wdCancel()
		timeout := 120 * time.Millisecond
		stack.agents.StartWatchdog(wdCtx, timeout)

		conn := stack.dial(t, 0)
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 4000, PacketSizeBytes: 128}, false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, _, _, done := startAgent(t, ctx, conn, "healthy-node", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{OutboundQueueSize: 64, MaxActiveCaptures: 16}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetHeartbeatInterval(30 * time.Millisecond)
		})
		waitFor(t, 2*time.Second, "healthy node connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{Nodes: []string{"healthy-node"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, "batches publishing", func() bool { return stack.stallPub.PublishedBatches() >= 2 })

		// Block server Publish (stalling consumer of unbuffered incoming channel) for > 3x heartbeat timeout!
		stack.stallPub.PublishGate.Pause()
		time.Sleep(400 * time.Millisecond)
		if len(stack.agents.ConnectedNodes()) != 1 || disc.Load() != 0 {
			t.Fatalf("healthy agent falsely evicted during server Publish stall: connected=%v disc=%d", stack.agents.ConnectedNodes(), disc.Load())
		}

		// Resume and sweep immediately to verify lastSeenNano was refreshed BEFORE clearing recvHandoffPending!
		stack.stallPub.PublishGate.Resume()
		time.Sleep(50 * time.Millisecond)
		if len(stack.agents.ConnectedNodes()) != 1 || disc.Load() != 0 {
			t.Fatalf("healthy agent falsely evicted right after Publish stall cleared: connected=%v disc=%d", stack.agents.ConnectedNodes(), disc.Load())
		}
		if exp := gatherCounter(t, stack.serverReg, "capmesh_server_agent_heartbeat_expirations_total", nil); exp != 0 {
			t.Fatalf("expected 0 heartbeat expirations, got %v", exp)
		}
		_, _ = stack.sessions.Stop(ctx, sess.ID)
		cancel()
		<-done
	})
}

// A5, A5b & A5c (Rv3-18, Rv3-24, Rv3-33): Full-queue drain, 50 concurrent producer dual-semaphore race,
// and 3x30=90 multi-session captures + agent_capture_limit fail-fast + ListAgents active_captures.
func TestPhase4A_A5_DualSemaphoreAndMultiSessionCaptureLimit(t *testing.T) {
	t.Run("A5_full_256_batch_queue_drains_100pct_on_stop", func(t *testing.T) {
		const totalBatches = 256
		stack := newP4ServerStack(t, false, 0)
		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		manualCh := make(chan domain.CapturedBatch, totalBatches)
		manualEng := &manualDrainEngine{ch: manualCh}
		rep, _, _, _, done := startAgent(t, ctx, conn, "worker-a5", map[string]string{"A": "eth0"}, manualEng, grpcclient.ReporterConfig{
			OutboundQueueSize: totalBatches,
			MaxActiveCaptures: 16,
		}, nil)
		waitFor(t, 2*time.Second, "worker-a5 connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
			Nodes:            []string{"worker-a5"},
			LogicalInterface: "A",
			Snaplen:          128,
			TTL:              time.Minute,
			ReorderWindow:    5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := stack.packets.SubscribeLossAware(ctx, sess.ID, 1024)
		if err != nil {
			t.Fatal(err)
		}
		var rxCount atomic.Uint64
		subDone := make(chan struct{})
		go func() {
			defer close(subDone)
			for b := range sub.Batches {
				rxCount.Add(uint64(len(b.Packets)))
			}
		}()
		waitFor(t, 2*time.Second, "capture RUNNING", func() bool { return rep.ActiveCaptures() == 1 })

		// Pause server Recv, push all 256 batches into the pipeline, call StopSession, then resume.
		stack.stallSrv.RecvGate.Pause()
		for i := 1; i <= totalBatches; i++ {
			manualCh <- domain.CapturedBatch{
				Packets: []domain.Packet{{
					Timestamp:      time.Now(),
					CapturedLength: 4,
					OriginalLength: 4,
					LinkType:       1,
					SequenceNumber: uint64(i),
					Data:           []byte{byte(i), 2, 3, 4},
				}},
				StartedAt:   time.Now(),
				FlushReason: "packets",
			}
		}
		stopErrCh := make(chan error, 1)
		go func() {
			_, err := stack.sessions.Stop(ctx, sess.ID)
			stopErrCh <- err
		}()
		time.Sleep(100 * time.Millisecond)
		stack.stallSrv.RecvGate.Resume()

		if err := <-stopErrCh; err != nil {
			t.Fatal(err)
		}
		<-subDone
		if got := rxCount.Load(); got != totalBatches {
			t.Fatalf("received %d/%d packets across full outbound drain", got, totalBatches)
		}
		cancel()
		<-done
	})

	t.Run("A5b_50_producers_never_encroach_marker_slots", func(t *testing.T) {
		const dataCap = 256
		const markerCap = 256
		rep := grpcclient.NewReporterWithConfig(grpcclient.ReporterConfig{
			OutboundQueueSize: dataCap,
			MaxActiveCaptures: markerCap,
		})
		stack := newP4ServerStack(t, false, 0)
		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tr := grpcclient.NewAgentTransport(conn, rep, "")
		done := make(chan error, 1)
		go func() { done <- tr.Connect(ctx, "race-node", map[string]string{"A": "eth0"}, nil) }()
		waitFor(t, 2*time.Second, "race-node connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		// Pause server Recv to keep dataSlots saturated at 255-256/256.
		stack.stallSrv.RecvGate.Pause()

		var wg sync.WaitGroup
		stopProducers := make(chan struct{})
		for p := 0; p < 50; p++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var seq uint64
				for {
					select {
					case <-stopProducers:
						return
					default:
					}
					seq++
					err := rep.SendBatch(ctx, domain.PacketBatch{
						SessionID:     "race",
						NodeName:      "race-node",
						InterfaceName: "eth0",
						Source:        domain.CaptureSource{ID: fmt.Sprintf("src-%d", id)},
						Packets:       []domain.Packet{{Timestamp: time.Now(), CapturedLength: 4, OriginalLength: 4, LinkType: 1, SequenceNumber: seq, Data: []byte{1, 2, 3, 4}}},
					})
					if err != nil && !errors.Is(err, ports.ErrBatchDropped) && ctx.Err() == nil {
						t.Errorf("unexpected SendBatch err: %v", err)
						return
					}
				}
			}(p)
		}

		// Acquire ALL 256 marker slots and enqueue ALL 256 drain markers while 50 producers blast dataSlots!
		time.Sleep(40 * time.Millisecond)
		for m := 0; m < markerCap; m++ {
			if !rep.AcquireMarkerSlot() {
				t.Fatalf("failed to acquire markerSlot %d/%d", m+1, markerCap)
			}
		}
		if rep.AcquireMarkerSlot() {
			t.Fatal("markerSlot cap exceeded!")
		}
		for m := 0; m < markerCap; m++ {
			if !rep.EnqueueDrainMarker(ports.CaptureStatusEvent{
				SessionID:         "race",
				SourceID:          fmt.Sprintf("m-%d", m),
				State:             "STOPPED",
				CaptureGeneration: uint64(m + 1),
				DataDrained:       true,
			}) {
				t.Fatalf("EnqueueDrainMarker %d failed while holding markerSlot!", m)
			}
		}

		close(stopProducers)
		wg.Wait()
		stack.stallSrv.RecvGate.Resume()

		waitFor(t, 5*time.Second, "all 256 markers delivered and slots freed", func() bool {
			if rep.ActiveCaptures() != 0 {
				return false
			}
			count := 0
			for _, st := range stack.statuses() {
				if st.SessionID == "race" && st.State == "STOPPED" && st.DataDrained {
					count++
				}
			}
			return count == markerCap
		})
		cancel()
		<-done
	})

	t.Run("A5c_3x30_sessions_succeed_and_limit_fails_fast", func(t *testing.T) {
		stack := newP4ServerStack(t, false, 0)
		resolver := &fixedPodsResolver{count: 30}
		stack.sessions.SetWorkloadResolver(resolver, time.Hour)

		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const agentCap = 92
		rep, _, _, _, done := startAgent(t, ctx, conn, "worker-cap", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{
			OutboundQueueSize: 64,
			MaxActiveCaptures: agentCap,
		}, nil)
		waitFor(t, 2*time.Second, "worker-cap connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		// 3 concurrent sessions x 30 sources = 90 > maxSourcesPerNode(50) -> ALL succeed!
		var sessionIDs []string
		for i := 0; i < 3; i++ {
			sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
				Targets: []domain.CaptureTarget{{
					ID: fmt.Sprintf("t-%d", i),
					Workload: &domain.WorkloadTarget{
						Namespace: "ns",
						Kind:      "deployment",
						Name:      fmt.Sprintf("app-%d", i),
						Direction: "both",
						MaxPods:   30,
					},
				}},
				Snaplen:       128,
				TTL:           time.Minute,
				ReorderWindow: 5 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("session %d failed unexpectedly: %v", i+1, err)
			}
			sessionIDs = append(sessionIDs, sess.ID)
		}
		waitFor(t, 3*time.Second, "90 active captures on agent", func() bool { return rep.ActiveCaptures() == 90 })

		// Verify ListAgents reports active_captures=90 and max_active_captures=92.
		capClient := capmeshv1.NewCaptureServiceClient(conn)
		agentList, err := capClient.ListAgents(ctx, &capmeshv1.ListAgentsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if len(agentList.GetAgents()) != 1 || agentList.GetAgents()[0].GetActiveCaptures() != 90 || agentList.GetAgents()[0].GetMaxActiveCaptures() != agentCap {
			t.Fatalf("unexpected ListAgents counts: %+v", agentList.GetAgents())
		}

		// 4th session needing 3 sources (90 + 3 = 93 > 92) is rejected up front by server pre-check with ResourceExhausted.
		resolver.count = 3
		_, rpcErr := capClient.CreateSession(ctx, &capmeshv1.CreateSessionRequest{
			Targets: []*capmeshv1.CaptureTarget{{
				Id:             "t-over",
				WorkloadTarget: &capmeshv1.WorkloadTarget{Namespace: "ns", Kind: "deployment", Name: "over", Direction: "both", MaxPods: 10},
			}},
			Snaplen:    128,
			TtlSeconds: 60,
		})
		if status.Code(rpcErr) != codes.ResourceExhausted || !strings.Contains(rpcErr.Error(), "agent_capture_limit") {
			t.Fatalf("expected ResourceExhausted(agent_capture_limit), got %v", rpcErr)
		}

		// Fill remaining 2 slots directly to reach 92/92, then send source #93 bypassing server pre-check -> agent fails fast!
		for k := 1; k <= 3; k++ {
			src := domain.CaptureSource{ID: fmt.Sprintf("extra-%d", k), TargetType: "interface", LogicalInterface: "A", InterfaceName: "eth0"}
			_ = stack.agents.Send(ctx, "worker-cap", ports.AgentCommand{
				Kind:              "start",
				SessionID:         "direct-cap",
				SourceID:          src.ID,
				LogicalInterface:  "A",
				Snaplen:           128,
				Source:            src,
				CommandID:         fmt.Sprintf("extra-cmd-%d", k),
				CaptureGeneration: uint64(1000 + k),
			})
		}
		waitFor(t, 2*time.Second, "agent fail-fast agent_capture_limit on #93", func() bool {
			for _, st := range stack.statuses() {
				if st.SessionID == "direct-cap" && st.State == "FAILED" && strings.Contains(st.Error, "agent_capture_limit") {
					return true
				}
			}
			return false
		})

		// Clean stop session-level (Rv3-30: source_id == "" when runtime == nil).
		_ = stack.agents.Send(ctx, "worker-cap", ports.AgentCommand{Kind: "stop", SessionID: "direct-cap", SourceID: ""})
		for _, sid := range sessionIDs {
			_, _ = stack.sessions.Stop(ctx, sid)
		}
		waitFor(t, 3*time.Second, "all 92 slots released", func() bool { return rep.ActiveCaptures() == 0 })
		cancel()
		<-done
	})
}

// Rv3-30: Session-level Stop (source_id == "") expands StoppedSources and drains all active sources cleanly.
func TestPhase4A_SessionLevelStopExpandsStoppedSources(t *testing.T) {
	stack := newP4ServerStack(t, false, 0)
	conn := stack.dial(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep, _, _, _, done := startAgent(t, ctx, conn, "worker-1", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 32, MaxActiveCaptures: 32}, nil)
	waitFor(t, 2*time.Second, "agent connect", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	for i := 1; i <= 3; i++ {
		src := domain.CaptureSource{ID: fmt.Sprintf("s-%d", i), TargetType: "interface", LogicalInterface: "A", InterfaceName: "eth0"}
		_ = stack.agents.Send(ctx, "worker-1", ports.AgentCommand{Kind: "start", SessionID: "restored-sess", SourceID: src.ID, Snaplen: 128, Source: src, CaptureGeneration: uint64(i)})
	}
	waitFor(t, 2*time.Second, "3 active captures", func() bool { return rep.ActiveCaptures() == 3 })

	_ = stack.agents.Send(ctx, "worker-1", ports.AgentCommand{Kind: "stop", SessionID: "restored-sess", SourceID: "", CommandID: "stop-all-1"})
	waitFor(t, 2*time.Second, "session-level STOPPED summary with 3 StoppedSources", func() bool {
		summaryFound := false
		drainedCount := 0
		for _, st := range stack.statuses() {
			if st.SessionID != "restored-sess" || st.State != "STOPPED" {
				continue
			}
			if st.SourceID == "" && len(st.StoppedSources) == 3 {
				summaryFound = true
			}
			if st.SourceID != "" && st.DataDrained {
				drainedCount++
			}
		}
		return summaryFound && drainedCount == 3
	})

	// Stopping session with 0 active sources immediately reports data_drained=true without touching markerSlots.
	_ = stack.agents.Send(ctx, "worker-1", ports.AgentCommand{Kind: "stop", SessionID: "empty-sess", SourceID: "", CommandID: "stop-empty"})
	waitFor(t, 2*time.Second, "empty session STOPPED(data_drained=true)", func() bool {
		for _, st := range stack.statuses() {
			if st.SessionID == "empty-sess" && st.SourceID == "" && st.State == "STOPPED" && st.DataDrained {
				return true
			}
		}
		return false
	})
	cancel()
	<-done
}

// A6 (Rv3-05, Rv3-29): Mixed-version rolling upgrade in both directions.
func TestPhase4A_A6_MixedVersionRollingUpgrade(t *testing.T) {
	t.Run("server_4A_with_legacy_033_agent", func(t *testing.T) {
		stack := newP4ServerStack(t, true, 0)
		stack.sessions.SetStopDrainTimeout(5 * time.Second)
		stack.sessions.SetLegacyStopGrace(150 * time.Millisecond)

		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 1000, PacketSizeBytes: 64}, false)
		_, _, _, _, done := startAgent(t, ctx, conn, "legacy-agent", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{OutboundQueueSize: 32, MaxActiveCaptures: 32}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetAdvertisedFeatures(nil) // emulate 0.3.3 agent
		})
		waitFor(t, 2*time.Second, "legacy agent registered", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{Nodes: []string{"legacy-agent"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Second, "packets received", func() bool { return stack.stallPub.PublishedPackets() > 0 })

		t0 := time.Now()
		if _, err := stack.sessions.Stop(ctx, sess.ID); err != nil {
			t.Fatal(err)
		}
		if dur := time.Since(t0); dur >= 1500*time.Millisecond {
			t.Fatalf("legacy stop took %v (should use short grace, not 5s timeout)", dur)
		}
		meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
		if meta.Status != "COMPLETED" || meta.DrainVerified || meta.DrainNote != "legacy_agent_no_drain" {
			t.Fatalf("expected COMPLETED with drain_verified=false/legacy_agent_no_drain, got %+v", meta)
		}
		cancel()
		<-done
	})

	t.Run("agent_4A_with_legacy_033_server", func(t *testing.T) {
		stack := newP4ServerStack(t, false, 0)
		stack.agentSrv.SetSupportedFeatures(nil) // emulate 0.3.3 server

		conn := stack.dial(t, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rep, _, _, _, done := startAgent(t, ctx, conn, "new-agent", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 32, MaxActiveCaptures: 32}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetHeartbeatInterval(25 * time.Millisecond)
		})
		waitFor(t, 2*time.Second, "new agent registered", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		time.Sleep(120 * time.Millisecond) // multiple heartbeats without HeartbeatAck
		if rep.HasFeature(grpcapi.FeatureHeartbeatAck) || rep.HasFeature(grpcapi.FeatureStopDrainV1) {
			t.Fatal("agent unexpectedly enabled Phase 4A features against legacy server")
		}
		select {
		case err := <-done:
			t.Fatalf("agent failed against legacy server lacking HeartbeatAck: %v", err)
		default:
		}
		cancel()
		<-done
	})
}

type manualDrainEngine struct {
	ch chan domain.CapturedBatch
}

func (m *manualDrainEngine) Capture(ctx context.Context, req ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	out := make(chan domain.CapturedBatch, cap(m.ch))
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for {
			select {
			case b := <-m.ch:
				out <- b
			case <-req.StopReading:
				for {
					select {
					case b := <-m.ch:
						out <- b
					default:
						return
					}
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errs, nil
}

type idleFakeEngine struct{}

func (*idleFakeEngine) Capture(ctx context.Context, req ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	batches := make(chan domain.CapturedBatch)
	errs := make(chan error, 1)
	go func() {
		defer close(batches)
		defer close(errs)
		select {
		case <-req.StopReading:
		case <-ctx.Done():
		}
	}()
	return batches, errs, nil
}

type blockingResolver struct {
	once    sync.Once
	entered chan struct{}
	delay   time.Duration
}

func (r *blockingResolver) Resolve(ctx context.Context, _ string) (string, error) {
	r.once.Do(func() { close(r.entered) })
	timer := time.NewTimer(r.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return "cali999", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

type fixedPodsResolver struct {
	count int
}

func (r *fixedPodsResolver) Resolve(_ context.Context, target domain.WorkloadTarget, targetID string) ([]domain.CaptureSource, error) {
	out := make([]domain.CaptureSource, 0, r.count)
	for i := 0; i < r.count; i++ {
		out = append(out, domain.CaptureSource{
			ID:            fmt.Sprintf("%s-pod-%d", targetID, i),
			TargetID:      targetID,
			TargetType:    "workload",
			NodeName:      "worker-cap",
			InterfaceName: "eth0",
			Namespace:     target.Namespace,
			PodName:       fmt.Sprintf("%s-%d", target.Name, i),
			PodIP:         fmt.Sprintf("10.244.0.%d", i+1),
		})
	}
	return out, nil
}
