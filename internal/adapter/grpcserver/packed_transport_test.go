package grpcserver

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/gopacket/gopacket/pcapgo"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcclient"
	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/pcapng"
	appagent "github.com/quyenhl16/cap-mesh/internal/application/agent"
	appsession "github.com/quyenhl16/cap-mesh/internal/application/session"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type testHarness struct {
	listener      *bufconn.Listener
	grpcServer    *grpc.Server
	agentServer   *AgentServer
	captureServer *CaptureServer
	agents        *AgentRegistry
	packets       *appstream.Service
	sessions      *appsession.Service
	promRegistry  *prometheus.Registry
	serverMetrics *metricadapter.Server
	conn          *grpc.ClientConn
}

func newTestHarness(t *testing.T, packedEnabled bool, limits grpcapi.TransportLimits) *testHarness {
	t.Helper()
	listener := bufconn.Listen(2 << 20)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	promReg := prometheus.NewRegistry()
	serverMetrics := metricadapter.NewServer(promReg)
	packets := appstream.NewServiceWithRebatch(serverMetrics, appstream.RebatchConfig{MaxPackets: 64, MaxBytes: 1 << 20, MaxDelay: 2 * time.Millisecond})
	agents := NewAgentRegistry()
	sessions := appsession.NewService(memory.NewSessionRepository(), agents, packets, nil, 64)
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(int(limits.MaxEncodedBytes)))
	agentServer := NewAgentServer(agents, packets, logger)
	agentServer.SetPackedTransportEnabled(packedEnabled)
	agentServer.SetTransportLimits(limits)
	agentServer.SetMetrics(serverMetrics)
	agentServer.OnCaptureStatus(sessions.CaptureStatus)
	capmeshv1.RegisterAgentServiceServer(grpcServer, agentServer)
	captureServer := NewCaptureServer(sessions, packets, logger)
	captureServer.SetAgentRegistry(agents)
	capmeshv1.RegisterCaptureServiceServer(grpcServer, captureServer)

	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///capmesh-test",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return &testHarness{
		listener:      listener,
		grpcServer:    grpcServer,
		agentServer:   agentServer,
		captureServer: captureServer,
		agents:        agents,
		packets:       packets,
		sessions:      sessions,
		promRegistry:  promReg,
		serverMetrics: serverMetrics,
		conn:          conn,
	}
}

func metricCounterValue(t *testing.T, reg *prometheus.Registry, name string, wantLabels map[string]string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if labelsMatch(m.GetLabel(), wantLabels) {
				if m.GetCounter() != nil {
					return m.GetCounter().GetValue()
				}
				if m.GetGauge() != nil {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return 0
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	got := make(map[string]string, len(pairs))
	for _, p := range pairs {
		got[p.GetName()] = p.GetValue()
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// legacyAgentServer simulates a pre-Phase-3 server that ignores registration
// capabilities, sends StartCapture directly without TransportNegotiation, and
// only accepts v1 PacketBatch messages.
type legacyAgentServer struct {
	capmeshv1.UnimplementedAgentServiceServer
	mu             sync.Mutex
	receivedV1     int
	receivedPacked int
}

func (s *legacyAgentServer) Connect(stream capmeshv1.AgentService_ConnectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.GetRegister() == nil {
		return status.Error(codes.InvalidArgument, "expected register")
	}
	// Send StartCapture directly without TransportNegotiation ack.
	if err := stream.Send(&capmeshv1.AgentCommand{
		Start: &capmeshv1.StartCapture{
			SessionId:        "legacy-sess",
			LogicalInterface: "A",
			Snaplen:          256,
			Source:           &capmeshv1.CaptureSource{Id: "interface:A", LogicalInterface: "A", InterfaceName: "eth0"},
		},
	}); err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if msg.GetBatch() != nil {
			s.receivedV1 += len(msg.GetBatch().GetPackets())
		}
		if msg.GetPackedBatch() != nil {
			s.receivedPacked += len(msg.GetPackedBatch().GetTimestampNs())
		}
		s.mu.Unlock()
	}
}

func TestTransportCompatibilityMatrix(t *testing.T) {
	t.Run("case1_legacy_agent_to_new_server_uses_v1_without_ack", func(t *testing.T) {
		h := newTestHarness(t, true, grpcapi.DefaultTransportLimits())
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		stream, err := capmeshv1.NewAgentServiceClient(h.conn).Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Legacy agent sends no SupportedProtocols or Limits.
		if err := stream.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{NodeName: "legacy-node", Interfaces: map[string]string{"A": "eth0"}}}); err != nil {
			t.Fatal(err)
		}
		waitForCondition(t, time.Second, "legacy agent registration", func() bool {
			return len(h.agents.ConnectedNodes()) == 1
		})

		captureClient := capmeshv1.NewCaptureServiceClient(h.conn)
		session, err := captureClient.CreateSession(ctx, &capmeshv1.CreateSessionRequest{Nodes: []string{"legacy-node"}, LogicalInterface: "A", Snaplen: 256, TtlSeconds: 60})
		if err != nil {
			t.Fatal(err)
		}
		// First command to legacy agent must be StartCapture, NOT TransportNegotiation.
		cmd, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if cmd.GetTransportNegotiation() != nil || cmd.GetStart().GetSessionId() != session.GetId() {
			t.Fatalf("expected direct StartCapture for legacy agent, got %+v", cmd)
		}
		if err := stream.Send(&capmeshv1.AgentMessage{Batch: &capmeshv1.PacketBatch{
			SessionId: session.GetId(), NodeName: "legacy-node", InterfaceName: "eth0",
			Packets: []*capmeshv1.Packet{{TimestampNs: time.Now().Add(-time.Second).UnixNano(), CapturedLength: 4, OriginalLength: 4, LinkType: 1, SequenceNumber: 1, Data: []byte{1, 2, 3, 4}}},
		}}); err != nil {
			t.Fatal(err)
		}
		waitForCondition(t, time.Second, "v1 batch metric", func() bool {
			return metricCounterValue(t, h.promRegistry, "capmesh_server_transport_batches_received_total", map[string]string{"protocol": "v1"}) == 1
		})
	})

	t.Run("case2_new_agent_to_legacy_server_locks_v1_on_start", func(t *testing.T) {
		listener := bufconn.Listen(1 << 20)
		legacy := &legacyAgentServer{}
		srv := grpc.NewServer()
		capmeshv1.RegisterAgentServiceServer(srv, legacy)
		go func() { _ = srv.Serve(listener) }()
		defer srv.Stop()

		conn, err := grpc.NewClient("passthrough:///legacy", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		reporter := grpcclient.NewReporter(16)
		transport := grpcclient.NewAgentTransport(conn, reporter, "")
		_ = transport.SetProtocolMode(grpcapi.ProtocolAuto)

		started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- transport.Connect(ctx, "new-node", map[string]string{"A": "eth0"}, func(cmd *capmeshv1.AgentCommand) error {
				if cmd.GetStart() != nil {
					close(started)
				}
				return nil
			})
		}()

		select {
		case <-started:
		case err := <-done:
			t.Fatalf("Connect exited early: %v", err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for StartCapture from legacy server")
		}

		if got := reporter.NegotiatedProtocol(); got != grpcapi.ProtocolV1 {
			t.Fatalf("negotiated protocol = %q, want v1", got)
		}
		if err := reporter.SendBatch(ctx, domain.PacketBatch{
			SessionID: "legacy-sess", NodeName: "new-node", InterfaceName: "eth0",
			Source:  domain.CaptureSource{ID: "interface:A"},
			Packets: []domain.Packet{{Timestamp: time.Now(), CapturedLength: 3, OriginalLength: 3, LinkType: 1, SequenceNumber: 1, Data: []byte{7, 8, 9}}},
		}); err != nil {
			t.Fatal(err)
		}
		waitForCondition(t, time.Second, "legacy server received v1 packet", func() bool {
			legacy.mu.Lock()
			defer legacy.mu.Unlock()
			return legacy.receivedV1 == 1 && legacy.receivedPacked == 0
		})
		cancel()
		<-done
	})

	matrixCases := []struct {
		name          string
		agentMode     string
		serverPacked  bool
		wantProtocol  string
	}{
		{name: "case3_new_auto_to_new_enabled_uses_v2", agentMode: grpcapi.ProtocolAuto, serverPacked: true, wantProtocol: grpcapi.ProtocolV2},
		{name: "case4_new_v1_to_new_enabled_uses_v1", agentMode: grpcapi.ProtocolV1, serverPacked: true, wantProtocol: grpcapi.ProtocolV1},
		{name: "case5_new_auto_to_new_disabled_uses_v1", agentMode: grpcapi.ProtocolAuto, serverPacked: false, wantProtocol: grpcapi.ProtocolV1},
	}

	for _, tc := range matrixCases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, tc.serverPacked, grpcapi.DefaultTransportLimits())
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			reporter := grpcclient.NewReporter(16)
			agentReg := prometheus.NewRegistry()
			agentMetrics := metricadapter.NewAgent(agentReg, reporter)
			reporter.SetMetrics(agentMetrics)
			transport := grpcclient.NewAgentTransport(h.conn, reporter, "")
			if err := transport.SetProtocolMode(tc.agentMode); err != nil {
				t.Fatal(err)
			}
			transport.SetMetrics(agentMetrics)

			startCh := make(chan *capmeshv1.StartCapture, 1)
			done := make(chan error, 1)
			go func() {
				done <- transport.Connect(ctx, "worker-1", map[string]string{"A": "eth0"}, func(cmd *capmeshv1.AgentCommand) error {
					if cmd.GetStart() != nil {
						startCh <- cmd.GetStart()
					}
					return nil
				})
			}()

			waitForCondition(t, time.Second, "agent registered", func() bool {
				return len(h.agents.ConnectedNodes()) == 1
			})
			captureClient := capmeshv1.NewCaptureServiceClient(h.conn)
			session, err := captureClient.CreateSession(ctx, &capmeshv1.CreateSessionRequest{Nodes: []string{"worker-1"}, LogicalInterface: "A", Snaplen: 256, TtlSeconds: 60})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-startCh:
			case <-ctx.Done():
				t.Fatal("timed out waiting for StartCapture")
			}

			if got := reporter.NegotiatedProtocol(); got != tc.wantProtocol {
				t.Fatalf("agent negotiated protocol = %q, want %q", got, tc.wantProtocol)
			}
			packetStream, err := captureClient.StreamPackets(ctx, &capmeshv1.StreamPacketsRequest{SessionId: session.GetId()})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := packetStream.Header(); err != nil {
				t.Fatal(err)
			}

			wantPayload := []byte{0xde, 0xad, 0xbe, 0xef}
			if err := reporter.SendBatch(ctx, domain.PacketBatch{
				SessionID: session.GetId(), NodeName: "worker-1", InterfaceName: "eth0",
				Source: domain.CaptureSource{ID: "interface:A", LogicalInterface: "A", InterfaceName: "eth0"},
				Packets: []domain.Packet{{Timestamp: time.Now().Add(-time.Second), CapturedLength: 4, OriginalLength: 64, LinkType: 1, SequenceNumber: 1, Data: wantPayload}},
			}); err != nil {
				t.Fatal(err)
			}
			gotBatch, err := packetStream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if len(gotBatch.GetPackets()) != 1 || !bytes.Equal(gotBatch.GetPackets()[0].GetData(), wantPayload) {
				t.Fatalf("unexpected received batch: %+v", gotBatch)
			}
			waitForCondition(t, time.Second, "server protocol metric", func() bool {
				return metricCounterValue(t, h.promRegistry, "capmesh_server_transport_batches_received_total", map[string]string{"protocol": tc.wantProtocol}) == 1
			})
			if got := metricCounterValue(t, agentReg, "capmesh_agent_transport_batches_sent_total", map[string]string{"protocol": tc.wantProtocol}); got != 1 {
				t.Fatalf("agent sent batches metric for %s = %v, want 1", tc.wantProtocol, got)
			}
			cancel()
			<-done
		})
	}
}

func TestNegotiationAckArrivesBeforeOnConnectStartCommand(t *testing.T) {
	h := newTestHarness(t, true, grpcapi.DefaultTransportLimits())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Enqueue StartCapture immediately from OnConnect to verify server sends ack
	// synchronously BEFORE registry.register() triggers OnConnect.
	h.agents.OnConnect(func(node string) {
		_ = h.agents.Send(context.Background(), node, ports.AgentCommand{
			Kind:             "start",
			SessionID:        "sess-onconnect",
			LogicalInterface: "A",
			Snaplen:          256,
		})
	})

	stream, err := capmeshv1.NewAgentServiceClient(h.conn).Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{
		NodeName:           "worker-1",
		Interfaces:         map[string]string{"A": "eth0"},
		SupportedProtocols: []string{"v2", "v1"},
		Limits:             grpcapi.TransportLimitsToProto(grpcapi.DefaultTransportLimits()),
	}}); err != nil {
		t.Fatal(err)
	}

	firstCmd, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if firstCmd.GetTransportNegotiation().GetProtocol() != grpcapi.ProtocolV2 {
		t.Fatalf("first command must be TransportNegotiation(v2), got %+v", firstCmd)
	}
	secondCmd, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if secondCmd.GetStart().GetSessionId() != "sess-onconnect" {
		t.Fatalf("second command must be OnConnect StartCapture, got %+v", secondCmd)
	}
}

func TestServerRejectsMalformedAndMismatchedPackedBatches(t *testing.T) {
	cases := []struct {
		name     string
		message  *capmeshv1.AgentMessage
		wantCode codes.Code
	}{
		{
			name: "mismatched metadata lengths",
			message: &capmeshv1.AgentMessage{PackedBatch: &capmeshv1.PackedPacketBatch{
				SessionId: "s1", NodeName: "worker-1", InterfaceName: "eth0",
				TimestampNs: []int64{1, 2}, CapturedLengths: []uint32{4}, OriginalLengths: []uint32{4, 4}, SequenceNumbers: []uint64{1, 2},
				Payload: []byte{1, 2, 3, 4},
			}},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "v1 batch on v2 connection",
			message: &capmeshv1.AgentMessage{Batch: &capmeshv1.PacketBatch{
				SessionId: "s1", NodeName: "worker-1", InterfaceName: "eth0",
				Packets: []*capmeshv1.Packet{{TimestampNs: 1, CapturedLength: 1, OriginalLength: 1, LinkType: 1, SequenceNumber: 1, Data: []byte{1}}},
			}},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "both batch and packed_batch set",
			message: &capmeshv1.AgentMessage{
				Batch:       &capmeshv1.PacketBatch{SessionId: "s1", NodeName: "worker-1"},
				PackedBatch: &capmeshv1.PackedPacketBatch{SessionId: "s1", NodeName: "worker-1"},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "node identity mismatch",
			message: &capmeshv1.AgentMessage{PackedBatch: &capmeshv1.PackedPacketBatch{
				SessionId: "s1", NodeName: "other-node", InterfaceName: "eth0",
				TimestampNs: []int64{1}, CapturedLengths: []uint32{1}, OriginalLengths: []uint32{1}, SequenceNumbers: []uint64{1},
				Payload: []byte{1},
			}},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "exceeds max packets returns ResourceExhausted",
			message: &capmeshv1.AgentMessage{PackedBatch: &capmeshv1.PackedPacketBatch{
				SessionId: "s1", NodeName: "worker-1", InterfaceName: "eth0",
				TimestampNs: []int64{1, 2, 3}, CapturedLengths: []uint32{1, 1, 1}, OriginalLengths: []uint32{1, 1, 1}, SequenceNumbers: []uint64{1, 2, 3},
				Payload: []byte{1, 2, 3},
			}},
			wantCode: codes.ResourceExhausted,
		},
	}

	tightLimits := grpcapi.TransportLimits{MaxPackets: 2, MaxPayloadBytes: 1024, MaxEncodedBytes: 4096}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, true, tightLimits)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			stream, err := capmeshv1.NewAgentServiceClient(h.conn).Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{
				NodeName: "worker-1", Interfaces: map[string]string{"A": "eth0"},
				SupportedProtocols: []string{"v2", "v1"},
				Limits:             grpcapi.TransportLimitsToProto(tightLimits),
			}}); err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Recv(); err != nil { // ack
				t.Fatal(err)
			}
			if err := stream.Send(tc.message); err != nil {
				t.Fatal(err)
			}
			_, err = stream.Recv()
			if status.Code(err) != tc.wantCode {
				t.Fatalf("stream error code = %s (err=%v), want %s", status.Code(err), err, tc.wantCode)
			}
		})
	}
}

func TestReconnectResetsProtocolToV1OnRollback(t *testing.T) {
	h := newTestHarness(t, true, grpcapi.DefaultTransportLimits())
	reporter := grpcclient.NewReporter(8)

	// First connection: v2 enabled
	ctx1, cancel1 := context.WithCancel(context.Background())
	transport1 := grpcclient.NewAgentTransport(h.conn, reporter, "")
	done1 := make(chan error, 1)
	go func() {
		done1 <- transport1.Connect(ctx1, "worker-1", map[string]string{"A": "eth0"}, func(*capmeshv1.AgentCommand) error { return nil })
	}()
	waitForCondition(t, time.Second, "first connect v2", func() bool {
		return reporter.NegotiatedProtocol() == grpcapi.ProtocolV2
	})
	cancel1()
	<-done1

	// Rollback server to v1 and reconnect with same Reporter
	h.agentServer.SetPackedTransportEnabled(false)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	transport2 := grpcclient.NewAgentTransport(h.conn, reporter, "")
	done2 := make(chan error, 1)
	go func() {
		done2 <- transport2.Connect(ctx2, "worker-1", map[string]string{"A": "eth0"}, func(*capmeshv1.AgentCommand) error { return nil })
	}()
	waitForCondition(t, time.Second, "reconnect registered with v1", func() bool {
		return len(h.agents.ConnectedNodes()) == 1 &&
			metricCounterValue(t, h.promRegistry, "capmesh_server_transport_selections_total", map[string]string{"protocol": "v1"}) == 1
	})
	if got := reporter.NegotiatedProtocol(); got != grpcapi.ProtocolV1 {
		t.Fatalf("after rollback reconnect protocol = %q, want v1", got)
	}
	cancel2()
	<-done2
}

type channelCaptureEngine struct {
	mu       sync.Mutex
	channels map[string]chan domain.CapturedBatch
}

func (e *channelCaptureEngine) Capture(ctx context.Context, req ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	e.mu.Lock()
	ch := e.channels[req.InterfaceName]
	e.mu.Unlock()
	out := make(chan domain.CapturedBatch, 16)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for {
			select {
			case <-ctx.Done():
				return
			case b, ok := <-ch:
				if !ok {
					return
				}
				select {
				case out <- b:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, errs, nil
}

func TestPerSourceErrorIsolationKeepsOtherSourcesRunning(t *testing.T) {
	// Use tight encoded bytes limit that allows small batches on eth1, while an
	// encoded batch that slips past pre-enqueue (or mixed link types) fails eth0.
	limits := grpcapi.DefaultTransportLimits()
	h := newTestHarness(t, true, limits)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var statusMu sync.Mutex
	var failedSources []string
	h.agentServer.OnCaptureStatus(func(_ context.Context, _ string, _ string, sourceID, state, _ string) {
		if state == "FAILED" {
			statusMu.Lock()
			failedSources = append(failedSources, sourceID)
			statusMu.Unlock()
		}
	})

	badCh := make(chan domain.CapturedBatch, 4)
	goodCh := make(chan domain.CapturedBatch, 4)
	engine := &channelCaptureEngine{channels: map[string]chan domain.CapturedBatch{"eth0": badCh, "eth1": goodCh}}

	reporter := grpcclient.NewReporter(16)
	agentReg := prometheus.NewRegistry()
	agentMetrics := metricadapter.NewAgent(agentReg, reporter)
	reporter.SetMetrics(agentMetrics)
	agentSvc := appagent.NewService("worker-1", map[string]string{"A": "eth0", "B": "eth1"}, engine, agentMetrics, nil, 64, 5*time.Millisecond, 0)

	transport := grpcclient.NewAgentTransport(h.conn, reporter, "")
	transport.SetMetrics(agentMetrics)
	done := make(chan error, 1)
	go func() {
		done <- transport.Connect(ctx, "worker-1", map[string]string{"A": "eth0", "B": "eth1"}, func(cmd *capmeshv1.AgentCommand) error {
			if start := cmd.GetStart(); start != nil {
				return agentSvc.Start(ctx, appagent.StartRequest{
					SessionID:        start.GetSessionId(),
					LogicalInterface: start.GetLogicalInterface(),
					Filter:           start.GetFilter(),
					Snaplen:          start.GetSnaplen(),
					Source:           grpcapi.CaptureSourceFromProto(start.GetSource()),
				})
			}
			if stop := cmd.GetStop(); stop != nil {
				return agentSvc.Stop(ctx, stop.GetSessionId(), stop.GetSourceId())
			}
			return nil
		})
	}()

	waitForCondition(t, time.Second, "agent v2 negotiated", func() bool {
		return len(h.agents.ConnectedNodes()) == 1 && reporter.NegotiatedProtocol() == grpcapi.ProtocolV2
	})

	captureClient := capmeshv1.NewCaptureServiceClient(h.conn)
	session, err := captureClient.CreateSession(ctx, &capmeshv1.CreateSessionRequest{
		Targets: []*capmeshv1.CaptureTarget{
			{Id: "t-bad", InterfaceTarget: &capmeshv1.InterfaceTarget{Nodes: []string{"worker-1"}, LogicalInterface: "A"}},
			{Id: "t-good", InterfaceTarget: &capmeshv1.InterfaceTarget{Nodes: []string{"worker-1"}, LogicalInterface: "B"}},
		},
		Snaplen:    256,
		TtlSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	packetStream, err := captureClient.StreamPackets(ctx, &capmeshv1.StreamPacketsRequest{SessionId: session.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := packetStream.Header(); err != nil {
		t.Fatal(err)
	}

	// Send mixed link_type batch on eth0 (must fail source A without closing connection).
	now := time.Now().Add(-time.Second)
	badCh <- domain.CapturedBatch{
		Packets: []domain.Packet{
			{Timestamp: now, CapturedLength: 4, OriginalLength: 4, LinkType: 1, SequenceNumber: 1, Data: []byte{1, 2, 3, 4}},
			{Timestamp: now.Add(time.Microsecond), CapturedLength: 4, OriginalLength: 4, LinkType: 113, SequenceNumber: 2, Data: []byte{5, 6, 7, 8}},
		},
	}

	// Wait for FAILED status for source A.
	waitForCondition(t, 2*time.Second, "FAILED status for bad source", func() bool {
		statusMu.Lock()
		defer statusMu.Unlock()
		return len(failedSources) == 1
	})

	// Good source on eth1 continues streaming on the exact same connection.
	wantGood := []byte{0xaa, 0xbb, 0xcc, 0xdd}
	goodCh <- domain.CapturedBatch{
		Packets: []domain.Packet{
			{Timestamp: now.Add(2 * time.Microsecond), CapturedLength: 4, OriginalLength: 4, LinkType: 1, SequenceNumber: 1, Data: wantGood},
		},
	}
	received, err := packetStream.Recv()
	if err != nil {
		t.Fatalf("good source failed to deliver packet: %v", err)
	}
	if len(received.GetPackets()) != 1 || !bytes.Equal(received.GetPackets()[0].GetData(), wantGood) {
		t.Fatalf("unexpected good packet: %+v", received)
	}
	// Connection stayed up (only 1 v2 selection, zero reconnects).
	if got := metricCounterValue(t, h.promRegistry, "capmesh_server_transport_selections_total", map[string]string{"protocol": "v2"}); got != 1 {
		t.Fatalf("v2 selections = %v, want 1 (connection must not have reconnected)", got)
	}
	cancel()
	agentSvc.StopAll()
	<-done
}

func TestPackedTransportPCAPNGRoundTripAndPayloadIntegrity(t *testing.T) {
	h := newTestHarness(t, true, grpcapi.DefaultTransportLimits())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reporter := grpcclient.NewReporter(32)
	transport := grpcclient.NewAgentTransport(h.conn, reporter, "")
	startCh := make(chan *capmeshv1.StartCapture, 1)
	done := make(chan error, 1)
	go func() {
		done <- transport.Connect(ctx, "worker-1", map[string]string{"A": "eth0"}, func(cmd *capmeshv1.AgentCommand) error {
			if cmd.GetStart() != nil {
				startCh <- cmd.GetStart()
			}
			return nil
		})
	}()

	waitForCondition(t, time.Second, "v2 connected", func() bool {
		return len(h.agents.ConnectedNodes()) == 1 && reporter.NegotiatedProtocol() == grpcapi.ProtocolV2
	})
	captureClient := capmeshv1.NewCaptureServiceClient(h.conn)
	session, err := captureClient.CreateSession(ctx, &capmeshv1.CreateSessionRequest{Nodes: []string{"worker-1"}, LogicalInterface: "A", Snaplen: 256, TtlSeconds: 60, ReorderWindowMs: 20})
	if err != nil {
		t.Fatal(err)
	}
	<-startCh

	sub1, err := captureClient.StreamPackets(ctx, &capmeshv1.StreamPacketsRequest{SessionId: session.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub1.Header(); err != nil {
		t.Fatal(err)
	}
	sub2, err := captureClient.StreamPackets(ctx, &capmeshv1.StreamPacketsRequest{SessionId: session.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub2.Header(); err != nil {
		t.Fatal(err)
	}

	// Send two batches with out-of-order timestamps; verify reorder + fanout + PCAPNG decode.
	base := time.Now().Add(-time.Second).Truncate(time.Microsecond)
	wantPayloads := [][]byte{
		bytes.Repeat([]byte{0x11}, 60),
		bytes.Repeat([]byte{0x22}, 80),
		bytes.Repeat([]byte{0x33}, 100),
		bytes.Repeat([]byte{0x44}, 120),
	}
	src := domain.CaptureSource{ID: "interface:A", TargetType: "interface", NodeName: "worker-1", LogicalInterface: "A", InterfaceName: "eth0"}
	if err := reporter.SendBatch(ctx, domain.PacketBatch{
		SessionID: session.GetId(), NodeName: "worker-1", InterfaceName: "eth0", Source: src,
		Packets: []domain.Packet{
			{Timestamp: base.Add(2 * time.Millisecond), CapturedLength: 100, OriginalLength: 100, LinkType: 1, SequenceNumber: 1, Data: wantPayloads[2]},
			{Timestamp: base, CapturedLength: 60, OriginalLength: 60, LinkType: 1, SequenceNumber: 2, Data: wantPayloads[0]},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := reporter.SendBatch(ctx, domain.PacketBatch{
		SessionID: session.GetId(), NodeName: "worker-1", InterfaceName: "eth0", Source: src,
		Packets: []domain.Packet{
			{Timestamp: base.Add(3 * time.Millisecond), CapturedLength: 120, OriginalLength: 120, LinkType: 1, SequenceNumber: 3, Data: wantPayloads[3]},
			{Timestamp: base.Add(1 * time.Millisecond), CapturedLength: 80, OriginalLength: 80, LinkType: 1, SequenceNumber: 4, Data: wantPayloads[1]},
		},
	}); err != nil {
		t.Fatal(err)
	}

	collect := func(stream capmeshv1.CaptureService_StreamPacketsClient) []domain.PacketBatch {
		var out []domain.PacketBatch
		count := 0
		for count < len(wantPayloads) {
			b, err := stream.Recv()
			if err != nil {
				t.Fatalf("stream recv failed: %v", err)
			}
			db := grpcapi.PacketBatchFromProto(b)
			out = append(out, db)
			count += len(db.Packets)
		}
		return out
	}

	var wg sync.WaitGroup
	var batches1, batches2 []domain.PacketBatch
	wg.Add(2)
	go func() { defer wg.Done(); batches1 = collect(sub1) }()
	go func() { defer wg.Done(); batches2 = collect(sub2) }()
	wg.Wait()

	var buf bytes.Buffer
	writer := pcapng.NewWriter(&buf, 16, time.Second)
	for _, b := range batches1 {
		if err := writer.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}

	reader, err := pcapgo.NewNgReader(bytes.NewReader(buf.Bytes()), pcapgo.DefaultNgReaderOptions)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range wantPayloads {
		data, ci, err := reader.ReadPacketData()
		if err != nil {
			t.Fatalf("read PCAPNG packet %d failed: %v", i, err)
		}
		if !bytes.Equal(data, want) || ci.CaptureLength != len(want) {
			t.Fatalf("PCAPNG packet %d mismatch: len=%d want=%d", i, len(data), len(want))
		}
	}

	// Verify second subscriber saw identical payloads in timestamp order.
	idx := 0
	for _, b := range batches2 {
		for _, p := range b.Packets {
			if !bytes.Equal(p.Data, wantPayloads[idx]) {
				t.Fatalf("sub2 packet %d payload mismatch", idx)
			}
			idx++
		}
	}
	cancel()
	<-done
}
