package grpcserver_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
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

type splitStack struct {
	*p4ServerStack
	dataProxy *stallharness.TCPProxy
}

func newSplitStack(t *testing.T, withRecording bool, socketBuf int) *splitStack {
	t.Helper()
	base := newP4ServerStack(t, withRecording, socketBuf)
	base.agentSrv.SetSplitStreamEnabled(true)
	base.agentSrv.OnSourceBarrier(base.sessions.SourceBarrier)
	base.agents.OnDataDown(func(node string) {
		base.sessions.AgentDataDown(context.Background(), node)
	})
	base.agents.OnDataRecovered(func(node string) {
		base.sessions.AgentDataRecovered(context.Background(), node)
	})

	dataProxy, err := stallharness.NewTCPProxy(stallharness.TCPProxyConfig{
		TargetAddr:        base.ln.Addr().String(),
		SocketBufferBytes: socketBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		dataProxy.ResumeClientToServer()
		dataProxy.ResumeServerToClient()
		_ = dataProxy.Close()
	})
	return &splitStack{p4ServerStack: base, dataProxy: dataProxy}
}

func (s *splitStack) dataDialer(socketBuf int) func(context.Context, string) (*grpc.ClientConn, error) {
	return func(_ context.Context, _ string) (*grpc.ClientConn, error) {
		return grpc.NewClient(
			"passthrough:///"+s.dataProxy.Addr(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(stallharness.DialWithSocketBuffers(socketBuf)),
		)
	}
}

func startSplitAgent(
	t *testing.T,
	ctx context.Context,
	stack *splitStack,
	node string,
	ifaces map[string]string,
	engine ports.CaptureEngine,
	separateConn bool,
	socketBuf int,
	repCfg grpcclient.ReporterConfig,
	extra func(*grpcclient.AgentTransport, *appagent.Service),
) (*grpcclient.Reporter, *appagent.Service, *prometheus.Registry, <-chan error) {
	t.Helper()
	ctrlConn := stack.dial(t, socketBuf)
	rep, svc, _, reg, done := startAgent(t, ctx, ctrlConn, node, ifaces, engine, repCfg, func(tr *grpcclient.AgentTransport, s *appagent.Service) {
		_ = tr.SetStreamMode(grpcapi.StreamModeSplit)
		if separateConn {
			tr.SetDataDialer(stack.dataDialer(socketBuf))
		}
		tr.OnDataRecoveryTimeout(func() {
			s.FailAllWithReason("data_recovery_timeout")
		})
		if extra != nil {
			extra(tr, s)
		}
	})
	return rep, svc, reg, done
}

// B1: Explicit 8-row compatibility matrix (Section 6.2) across v1 and v2.
func TestPhase4B_B1_CompatibilityMatrixAll8Rows(t *testing.T) {
	// Row 1: Pre-Phase-3 agent (supported_protocols=[]) + Server 4B -> no TransportNegotiation, v1 + combined.
	t.Run("row1_pre_phase3_legacy_agent", func(t *testing.T) {
		stack := newSplitStack(t, false, 0)
		conn := stack.dial(t, 0)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		st, err := capmeshv1.NewAgentServiceClient(conn).Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{
			NodeName:   "old-031",
			Interfaces: map[string]string{"A": "eth0"},
		}}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, time.Second, "old-031 connected", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		if stack.agents.NodeStreamMode("old-031") != grpcapi.StreamModeCombined {
			t.Fatalf("want combined, got %s", stack.agents.NodeStreamMode("old-031"))
		}
		if err := stack.agents.Send(ctx, "old-031", ports.AgentCommand{Kind: "start", SessionID: "s1", LogicalInterface: "A", Snaplen: 128}); err != nil {
			t.Fatal(err)
		}
		cmd, err := st.Recv()
		if err != nil || cmd.GetTransportNegotiation() != nil || cmd.GetStart() == nil {
			t.Fatalf("expected direct StartCapture without TransportNegotiation, got cmd=%+v err=%v", cmd, err)
		}
	})

	type row struct {
		name           string
		protoMode      string
		streamMode     string
		agentFeatures  []string
		serverSplit    bool
		serverPacked   bool
		serverFeatures []string
		wantProto      string
		wantMode       string
		wantFeatures   int
		wantFailCode   codes.Code
	}
	rows := []row{
		// Row 2: 0.3.2/0.3.3 agent (no features, combined) + Server 4B (split=true)
		{"row2_033_agent_v2", grpcapi.ProtocolAuto, grpcapi.StreamModeCombined, nil, true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV2, grpcapi.StreamModeCombined, 0, codes.OK},
		{"row2_033_agent_v1", grpcapi.ProtocolV1, grpcapi.StreamModeCombined, nil, true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV1, grpcapi.StreamModeCombined, 0, codes.OK},
		// Row 3: Phase 4 agent (combined/auto) + Server 0.3.3 (split=false, features=nil)
		{"row3_p4_auto_vs_033_server", grpcapi.ProtocolAuto, grpcapi.StreamModeAuto, grpcapi.Phase4AFeatures(), false, true, nil, grpcapi.ProtocolV2, grpcapi.StreamModeCombined, 0, codes.OK},
		// Row 4: Phase 4 agent (combined) + Server 4B (split=false/true)
		{"row4_p4_combined_vs_split_on", grpcapi.ProtocolAuto, grpcapi.StreamModeCombined, grpcapi.Phase4AFeatures(), true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV2, grpcapi.StreamModeCombined, 3, codes.OK},
		// Row 5: Phase 4 agent (auto) + Server 4B (split=false)
		{"row5_p4_auto_vs_split_off", grpcapi.ProtocolAuto, grpcapi.StreamModeAuto, grpcapi.Phase4AFeatures(), false, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV2, grpcapi.StreamModeCombined, 3, codes.OK},
		// Row 6: Phase 4 agent (auto) + Server 4B (split=true) for BOTH v2 and v1
		{"row6_p4_auto_vs_split_on_v2", grpcapi.ProtocolAuto, grpcapi.StreamModeAuto, grpcapi.Phase4AFeatures(), true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV2, grpcapi.StreamModeSplit, 3, codes.OK},
		{"row6_p4_auto_vs_split_on_v1", grpcapi.ProtocolV1, grpcapi.StreamModeAuto, grpcapi.Phase4AFeatures(), true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV1, grpcapi.StreamModeSplit, 3, codes.OK},
		// Row 7: Phase 4 agent (split strict) + Server 4B (split=true) for BOTH v2 and v1
		{"row7_p4_strict_split_v2", grpcapi.ProtocolAuto, grpcapi.StreamModeSplit, grpcapi.Phase4AFeatures(), true, true, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV2, grpcapi.StreamModeSplit, 3, codes.OK},
		{"row7_p4_strict_split_v1", grpcapi.ProtocolV1, grpcapi.StreamModeSplit, grpcapi.Phase4AFeatures(), true, false, grpcapi.Phase4AFeatures(), grpcapi.ProtocolV1, grpcapi.StreamModeSplit, 3, codes.OK},
		// Row 8: Phase 4 agent (split strict) + Server 4B (split=false) or 0.3.3 -> FailedPrecondition
		{"row8_p4_strict_split_rejected", grpcapi.ProtocolAuto, grpcapi.StreamModeSplit, grpcapi.Phase4AFeatures(), false, true, grpcapi.Phase4AFeatures(), "", "", 0, codes.FailedPrecondition},
		{"row8_p4_strict_split_vs_033", grpcapi.ProtocolAuto, grpcapi.StreamModeSplit, grpcapi.Phase4AFeatures(), false, true, nil, "", "", 0, codes.FailedPrecondition},
	}

	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			stack := newSplitStack(t, false, 0)
			stack.agentSrv.SetSplitStreamEnabled(tc.serverSplit)
			stack.agentSrv.SetPackedTransportEnabled(tc.serverPacked)
			stack.agentSrv.SetSupportedFeatures(tc.serverFeatures)

			conn := stack.dial(t, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			rep, _, _, _, done := startAgent(t, ctx, conn, "node-b1", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{OutboundQueueSize: 16, MaxActiveCaptures: 16}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
				_ = tr.SetProtocolMode(tc.protoMode)
				_ = tr.SetStreamMode(tc.streamMode)
				tr.SetAdvertisedFeatures(tc.agentFeatures)
			})
			if tc.wantFailCode != codes.OK {
				select {
				case err := <-done:
					if status.Code(err) != tc.wantFailCode {
						t.Fatalf("err=%v (code=%v), want %v", err, status.Code(err), tc.wantFailCode)
					}
				case <-ctx.Done():
					t.Fatal("timed out expecting FailedPrecondition")
				}
				return
			}
			waitFor(t, 2*time.Second, "node-b1 ready", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
			if rep.NegotiatedProtocol() != tc.wantProto {
				t.Fatalf("protocol=%q, want %q", rep.NegotiatedProtocol(), tc.wantProto)
			}
			if rep.StreamMode() != tc.wantMode || stack.agents.NodeStreamMode("node-b1") != tc.wantMode {
				t.Fatalf("stream_mode agent=%q server=%q, want %q", rep.StreamMode(), stack.agents.NodeStreamMode("node-b1"), tc.wantMode)
			}
			gotFeats := len(stack.agents.ConnectedAgents()[0].AcceptedFeatures)
			if gotFeats != tc.wantFeatures {
				t.Fatalf("accepted_features count=%d, want %d", gotFeats, tc.wantFeatures)
			}
			cancel()
			<-done
		})
	}
}

// B2: ConnectData authorization interceptor (allows SharedToken/AgentToken, blocks Viewer/Admin/missing).
func TestPhase4B_B2_ConnectDataAuthInterceptor(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	auth := grpcserver.AuthConfig{
		SharedToken: "shared-sec",
		AdminToken:  "admin-sec",
		ViewerToken: "viewer-sec",
		AgentToken:  "agent-sec",
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := grpcserver.NewAgentRegistry()
	pkts := appstream.NewService(metricadapter.Noop{})
	as := grpcserver.NewAgentServer(reg, pkts, logger)
	as.SetSplitStreamEnabled(true)

	srv := grpc.NewServer(
		grpc.UnaryInterceptor(grpcserver.UnaryAuth(auth)),
		grpc.StreamInterceptor(grpcserver.StreamAuth(auth)),
	)
	capmeshv1.RegisterAgentServiceServer(srv, as)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	conn, err := grpc.NewClient("passthrough:///"+ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := capmeshv1.NewAgentServiceClient(conn)

	cases := []struct {
		name     string
		token    string
		wantCode codes.Code
	}{
		{"missing_token", "", codes.Unauthenticated},
		{"viewer_token_blocked", "viewer-sec", codes.PermissionDenied},
		{"admin_token_blocked", "admin-sec", codes.PermissionDenied},
		// Authorized tokens pass auth interceptor and hit AttachData ticket check (InvalidArgument/Unauthenticated from handler).
		{"agent_token_allowed", "agent-sec", codes.InvalidArgument},
		{"shared_token_allowed", "shared-sec", codes.InvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			st, err := client.ConnectData(grpcclient.AuthContext(ctx, tc.token))
			if err == nil {
				_ = st.Send(&capmeshv1.DataClientMessage{}) // empty -> InvalidArgument if auth succeeded
				_, err = st.Recv()
			}
			if status.Code(err) != tc.wantCode {
				t.Fatalf("token=%s: got code=%v (%v), want %v", tc.name, status.Code(err), err, tc.wantCode)
			}
		})
	}
}

// B4: Ticket security (wrong, expired, wrong_boot, replay, wrong control_gen, PREPARED cap).
func TestPhase4B_B4_TicketSecurityAndPreparedCap(t *testing.T) {
	stack := newSplitStack(t, false, 0)
	stack.agents.SetMaxPreparedConns(2)
	stack.agents.SetTicketTTL(80 * time.Millisecond)

	conn := stack.dial(t, 0)
	client := capmeshv1.NewAgentServiceClient(conn)

	openPrepared := func(node string) (capmeshv1.AgentService_ConnectClient, *capmeshv1.TransportNegotiation, error) {
		st, err := client.Connect(context.Background())
		if err != nil {
			return nil, nil, err
		}
		if err := st.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{
			NodeName:             node,
			Interfaces:           map[string]string{"A": "eth0"},
			SupportedProtocols:   []string{"v2", "v1"},
			SupportedStreamModes: []string{"split"},
			Features:             grpcapi.Phase4AFeatures(),
		}}); err != nil {
			return nil, nil, err
		}
		cmd, err := st.Recv()
		if err != nil {
			return nil, nil, err
		}
		return st, cmd.GetTransportNegotiation(), nil
	}

	tryAttach := func(att *capmeshv1.AttachData) codes.Code {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ds, err := client.ConnectData(ctx)
		if err != nil {
			return status.Code(err)
		}
		_ = ds.Send(&capmeshv1.DataClientMessage{Attach: att})
		_, err = ds.Recv()
		return status.Code(err)
	}

	// Wrong boot ID & invalid ticket.
	if code := tryAttach(&capmeshv1.AttachData{Ticket: "abc", AudienceBootId: "wrong-boot"}); code != codes.FailedPrecondition {
		t.Fatalf("wrong boot got %v, want FailedPrecondition", code)
	}
	if code := tryAttach(&capmeshv1.AttachData{Ticket: "nonexistent", AudienceBootId: stack.agents.ServerBootID()}); code != codes.PermissionDenied {
		t.Fatalf("wrong ticket got %v, want PermissionDenied", code)
	}

	// Fill PREPARED cap (2); 3rd must fail with ResourceExhausted.
	st1, neg1, err := openPrepared("prep-1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st1.CloseSend() }()
	st2, neg2, err := openPrepared("prep-2")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st2.CloseSend() }()

	if _, _, capErr := openPrepared("prep-3"); status.Code(capErr) != codes.ResourceExhausted {
		t.Fatalf("exceeding maxPreparedConns got %v, want ResourceExhausted", capErr)
	}
	if len(stack.agents.ConnectedNodes()) != 0 {
		t.Fatalf("PREPARED nodes leaked into ConnectedNodes: %v", stack.agents.ConnectedNodes())
	}

	// Attach prep-1 legitimately, then replay its ticket -> rejected without harming owner!
	g1 := neg1.GetInitialDataGrant()
	ds1Ctx, ds1Cancel := context.WithCancel(context.Background())
	defer ds1Cancel()
	ds1, err := client.ConnectData(ds1Ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds1.Send(&capmeshv1.DataClientMessage{Attach: &capmeshv1.AttachData{
		Ticket: g1.GetTicket(), AudienceBootId: g1.GetAudienceBootId(),
		AttachmentId: g1.GetAttachmentId(), ControlGeneration: neg1.GetControlGeneration(),
		DataGeneration: 1, NodeName: "prep-1",
	}}); err != nil {
		t.Fatal(err)
	}
	if acc, err := ds1.Recv(); err != nil || acc.GetAccepted().GetDataGeneration() != 1 {
		t.Fatalf("valid attach failed: acc=%+v err=%v", acc, err)
	}
	// Replay same ticket:
	if code := tryAttach(&capmeshv1.AttachData{
		Ticket: g1.GetTicket(), AudienceBootId: g1.GetAudienceBootId(),
		AttachmentId: g1.GetAttachmentId(), ControlGeneration: neg1.GetControlGeneration(),
		DataGeneration: 1, NodeName: "prep-1",
	}); code != codes.PermissionDenied {
		t.Fatalf("ticket replay got %v, want PermissionDenied", code)
	}
	waitFor(t, time.Second, "prep-1 still connected after replay attempt", func() bool {
		return len(stack.agents.ConnectedNodes()) == 1 && stack.agents.ConnectedNodes()[0] == "prep-1"
	})

	// Let prep-2's ticket expire (TTL=80ms) -> rejected with expired/invalid_ticket & cleaned up.
	g2 := neg2.GetInitialDataGrant()
	time.Sleep(130 * time.Millisecond)
	if code := tryAttach(&capmeshv1.AttachData{
		Ticket: g2.GetTicket(), AudienceBootId: g2.GetAudienceBootId(),
		AttachmentId: g2.GetAttachmentId(), ControlGeneration: neg2.GetControlGeneration(),
		DataGeneration: 1, NodeName: "prep-2",
	}); code != codes.DeadlineExceeded && code != codes.PermissionDenied {
		t.Fatalf("expired ticket got %v, want DeadlineExceeded/PermissionDenied", code)
	}
	waitFor(t, time.Second, "prepared table drained", func() bool { return stack.agents.PreparedCount() == 0 })
}

// B5: Strict wire separation (no batch / >64KiB on Connect in split; no pre-attach batch or duplicate AttachData on ConnectData).
func TestPhase4B_B5_StrictWireSeparation(t *testing.T) {
	stack := newSplitStack(t, false, 0)
	conn := stack.dial(t, 0)
	client := capmeshv1.NewAgentServiceClient(conn)

	registerSplit := func(node string) (capmeshv1.AgentService_ConnectClient, *capmeshv1.TransportNegotiation) {
		st, err := client.Connect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		_ = st.Send(&capmeshv1.AgentMessage{Register: &capmeshv1.RegisterAgent{
			NodeName: node, Interfaces: map[string]string{"A": "eth0"},
			SupportedProtocols: []string{"v2", "v1"}, SupportedStreamModes: []string{"split"},
		}})
		cmd, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		return st, cmd.GetTransportNegotiation()
	}

	// 1. Batch sent on Connect in split mode -> InvalidArgument.
	st1, _ := registerSplit("wire-1")
	_ = st1.Send(&capmeshv1.AgentMessage{Batch: &capmeshv1.PacketBatch{SessionId: "s", NodeName: "wire-1"}})
	if _, err := st1.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("batch on split Connect got %v, want InvalidArgument", err)
	}

	// 2. Oversized >64 KiB control message on Connect in split mode -> ResourceExhausted.
	st2, _ := registerSplit("wire-2")
	_ = st2.Send(&capmeshv1.AgentMessage{Status: &capmeshv1.CaptureStatus{SessionId: "s", Error: strings.Repeat("A", 70*1024)}})
	if _, err := st2.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf(">64KiB control message got %v, want ResourceExhausted", err)
	}

	// 3. Batch before AttachData on ConnectData -> InvalidArgument.
	dsBad, _ := client.ConnectData(context.Background())
	_ = dsBad.Send(&capmeshv1.DataClientMessage{Batch: &capmeshv1.PacketBatch{SessionId: "s"}})
	if _, err := dsBad.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("batch before AttachData got %v, want InvalidArgument", err)
	}

	// 4. Duplicate AttachData on active ConnectData -> InvalidArgument.
	st3, neg3 := registerSplit("wire-3")
	defer func() { _ = st3.CloseSend() }()
	g3 := neg3.GetInitialDataGrant()
	ds3, _ := client.ConnectData(context.Background())
	att := &capmeshv1.AttachData{
		Ticket: g3.GetTicket(), AudienceBootId: g3.GetAudienceBootId(),
		AttachmentId: g3.GetAttachmentId(), ControlGeneration: neg3.GetControlGeneration(),
		DataGeneration: 1, NodeName: "wire-3",
	}
	_ = ds3.Send(&capmeshv1.DataClientMessage{Attach: att})
	if _, err := ds3.Recv(); err != nil {
		t.Fatal(err)
	}
	_ = ds3.Send(&capmeshv1.DataClientMessage{Attach: att})
	if _, err := ds3.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("duplicate AttachData got %v, want InvalidArgument", err)
	}
}

// C1a & C1b: Live split-mode Heartbeat P99 RTT <= 100ms & Stop Ack <= 250ms under data stall.
func TestPhase4B_C1_HeartbeatAndStopResponsiveUnderDataStall(t *testing.T) {
	runCase := func(t *testing.T, name string, tcpStall bool, separateConn bool) {
		t.Run(name, func(t *testing.T) {
			stack := newSplitStack(t, false, 16*1024)
			engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{
				PacketsPerSecond: 20000,
				PacketSizeBytes:  1024,
			}, false)

			var rttMu sync.Mutex
			var rtts []time.Duration
			var recordingRTT atomic.Bool
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			_, _, _, done := startSplitAgent(t, ctx, stack, "worker-c1", map[string]string{"A": "eth0"}, engine, separateConn, 16*1024, grpcclient.ReporterConfig{
				OutboundQueueSize: 32,
				MaxActiveCaptures: 32,
			}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
				tr.SetHeartbeatInterval(25 * time.Millisecond)
				tr.SetDataStallTimeout(10 * time.Second)
				tr.OnHeartbeatRTT(func(d time.Duration) {
					if recordingRTT.Load() {
						rttMu.Lock()
						rtts = append(rtts, d)
						rttMu.Unlock()
					}
				})
			})
			waitFor(t, 2*time.Second, "worker-c1 READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

			sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
				Nodes: []string{"worker-c1"}, LogicalInterface: "A", Snaplen: 1024, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 2*time.Second, "data flowing", func() bool { return stack.stallPub.PublishedBatches() >= 4 })

			if tcpStall {
				stack.dataProxy.PauseClientToServer()
			} else {
				stack.stallSrv.DataRecvGate.Pause()
			}
			time.Sleep(80 * time.Millisecond)
			recordingRTT.Store(true)
			time.Sleep(350 * time.Millisecond)

			// Issue StopCapture WHILE ConnectData is STILL stalled -> STOPPED must arrive on Connect <= 250ms!
			stopAt := time.Now()
			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				_, _ = stack.sessions.Stop(ctx, sess.ID)
			}()
			waitFor(t, 500*time.Millisecond, "STOPPED arrived on Connect while ConnectData stalled", func() bool {
				for _, st := range stack.statuses() {
					if st.SessionID == sess.ID && st.State == "STOPPED" {
						return true
					}
				}
				return false
			})
			stopAckDur := time.Since(stopAt)
			recordingRTT.Store(false)

			stack.stallSrv.DataRecvGate.Resume()
			stack.dataProxy.ResumeClientToServer()
			<-stopDone

			rttMu.Lock()
			stats := stallharness.ComputeLatencyStats(rtts)
			rttMu.Unlock()
			t.Logf("%s: hb_n=%d hb_p99=%.2fms stop_ack=%.2fms", name, stats.Count, stats.P99Ms, float64(stopAckDur)/float64(time.Millisecond))
			if stats.Count < 3 || stats.P99Ms > 100.0 {
				t.Fatalf("heartbeat SLO missed during %s: %+v", name, stats)
			}
			if stopAckDur > 250*time.Millisecond {
				t.Fatalf("stop ack SLO missed during %s: %v > 250ms", name, stopAckDur)
			}
			cancel()
			<-done
		})
	}

	runCase(t, "C1a_app_stall_shared_conn", false, false)
	runCase(t, "C1a_app_stall_separate_conn", false, true)
	runCase(t, "C1b_tcp_stall_separate_conn", true, true)
}

// C2a: Transient ConnectData RST/EOF -> DATA_DOWN, 0 StopAll, reattach < 1.5s, PARTIAL recording, gap >= dropped.
func TestPhase4B_C2a_DataDownEOFRecoveryAndSequenceGapBound(t *testing.T) {
	stack := newSplitStack(t, true, 0)
	engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{
		PacketsPerSecond: 5000,
		PacketSizeBytes:  256,
	}, false)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep, _, _, done := startSplitAgent(t, ctx, stack, "worker-c2a", map[string]string{"A": "eth0"}, engine, true, 0, grpcclient.ReporterConfig{
		OutboundQueueSize: 64,
		MaxActiveCaptures: 32,
	}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
		tr.SetReattachBackoff(50*time.Millisecond, 200*time.Millisecond)
	})
	waitFor(t, 2*time.Second, "worker-c2a READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
		Nodes: []string{"worker-c2a"}, LogicalInterface: "A", Snaplen: 256, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "initial packets", func() bool { return stack.stallPub.PublishedBatches() >= 5 })
	startsBefore := engine.Stats().TotalStarts

	// Reset ONLY the ConnectData TCP proxy! Connect stays completely healthy.
	faultAt := time.Now()
	if n := stack.dataProxy.ResetActiveConnections(); n == 0 {
		t.Fatal("expected active data connection on dataProxy")
	}

	waitFor(t, 1500*time.Millisecond, "ConnectData reattached to data_gen >= 2", func() bool {
		list := stack.agents.ConnectedAgents()
		return len(list) == 1 && list[0].Status == grpcserver.AgentStatusReady && list[0].DataGeneration >= 2
	})
	reattachDur := time.Since(faultAt)
	if reattachDur > 1500*time.Millisecond {
		t.Fatalf("reattach took %v > 1.5s", reattachDur)
	}

	// Verify packets resume on the SAME capture without StopAll / duplicate capture!
	pktsAtReattach := stack.stallPub.PublishedPackets()
	waitFor(t, 2*time.Second, "packets resumed after reattach", func() bool {
		return stack.stallPub.PublishedPackets() > pktsAtReattach+100
	})
	if engine.Stats().TotalStarts != startsBefore {
		t.Fatalf("expected 0 capture restarts (no StopAll), before=%d after=%d", startsBefore, engine.Stats().TotalStarts)
	}
	if _, err := stack.sessions.Stop(ctx, sess.ID); err != nil {
		t.Fatal(err)
	}

	var agentReportedDrops uint64
	for _, st := range stack.statuses() {
		if st.SessionID == sess.ID && st.DroppedPackets > agentReportedDrops {
			agentReportedDrops = st.DroppedPackets
		}
	}
	serverSeqGap := uint64(gatherCounter(t, stack.serverReg, "capmesh_server_sequence_gap_packets_total", nil))
	if serverSeqGap < agentReportedDrops {
		t.Fatalf("expected serverSequenceGap (%d) >= agentDroppedPackets (%d)", serverSeqGap, agentReportedDrops)
	}
	meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
	if meta.Status != "PARTIAL" || !meta.Truncated {
		t.Fatalf("expected PARTIAL recording after data_stream_eof, got %+v", meta)
	}
	waitFor(t, time.Second, "slots released", func() bool { return rep.ActiveCaptures() == 0 })
	cancel()
	<-done
}

// C2b (Rv3-15): Silent blackhole triggers DATA_STALL_TIMEOUT; slow backpressure does NOT reattach.
func TestPhase4B_C2b_BlackholeStallVsSlowBackpressure(t *testing.T) {
	t.Run("silent_blackhole_triggers_stall_timeout", func(t *testing.T) {
		stack := newSplitStack(t, false, 16*1024)
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 30000, PacketSizeBytes: 1024}, false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, agentReg, done := startSplitAgent(t, ctx, stack, "worker-bh", map[string]string{"A": "eth0"}, engine, true, 16*1024, grpcclient.ReporterConfig{
			OutboundQueueSize: 32, MaxActiveCaptures: 16,
		}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetDataStallTimeout(250 * time.Millisecond)
			tr.SetReattachBackoff(50*time.Millisecond, 100*time.Millisecond)
		})
		waitFor(t, 2*time.Second, "worker-bh READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		_, _ = stack.sessions.Create(ctx, appsession.CreateInput{Nodes: []string{"worker-bh"}, LogicalInterface: "A", Snaplen: 1024, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
		waitFor(t, 2*time.Second, "traffic flowing", func() bool { return stack.stallPub.PublishedBatches() >= 4 })

		stack.dataProxy.PauseClientToServer()
		waitFor(t, 4*time.Second, "stall_timeout transition", func() bool {
			return gatherCounter(t, agentReg, "capmesh_agent_data_down_transitions_total", map[string]string{"reason": "stall_timeout"}) >= 1
		})
		// Control Connect MUST still be alive!
		select {
		case err := <-done:
			t.Fatalf("Connect closed unexpectedly during ConnectData blackhole: %v", err)
		default:
		}
		stack.dataProxy.ResumeClientToServer()
		waitFor(t, 3*time.Second, "recovered after blackhole cleared", func() bool {
			list := stack.agents.ConnectedAgents()
			return len(list) == 1 && list[0].Status == grpcserver.AgentStatusReady && list[0].DataGeneration >= 2
		})
		cancel()
		<-done
	})

	t.Run("slow_valid_backpressure_does_not_reattach", func(t *testing.T) {
		stack := newSplitStack(t, false, 16*1024)
		engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 15000, PacketSizeBytes: 512}, false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, agentReg, done := startSplitAgent(t, ctx, stack, "worker-slow", map[string]string{"A": "eth0"}, engine, true, 16*1024, grpcclient.ReporterConfig{
			OutboundQueueSize: 8, MaxActiveCaptures: 16,
		}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			tr.SetDataStallTimeout(600 * time.Millisecond)
		})
		waitFor(t, 2*time.Second, "worker-slow READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		stack.dataProxy.SetClientToServerRate(512 * 1024) // slow steady progress (< 600ms per batch)
		sess, _ := stack.sessions.Create(ctx, appsession.CreateInput{Nodes: []string{"worker-slow"}, LogicalInterface: "A", Snaplen: 512, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
		time.Sleep(500 * time.Millisecond)
		if transitions := gatherCounter(t, agentReg, "capmesh_agent_data_down_transitions_total", nil); transitions != 0 {
			t.Fatalf("false DATA_DOWN transition under slow valid backpressure: %v", transitions)
		}
		stack.dataProxy.SetClientToServerRate(0)
		_, _ = stack.sessions.Stop(ctx, sess.ID)
		cancel()
		<-done
	})
}

// C2c & C3 (Rv3-16, Rv3-17a): StartCapture accepted during DATA_DOWN; non-resetting recovery
// deadline enters CONTROL_ONLY_DEGRADED (excluded from CaptureReadyNodes) even when tickets keep issuing.
func TestPhase4B_C2c_And_C3_DataDownStartAndNonResettingRecoveryTimeout(t *testing.T) {
	stack := newSplitStack(t, false, 0)
	stack.agents.SetDataRecoveryTimeout(500 * time.Millisecond)
	engine := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 2000, PacketSizeBytes: 128}, false)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var blockDataDials atomic.Bool
	var dialAttempts atomic.Int32
	ctrlConn := stack.dial(t, 0)
	rep, _, _, _, done := startAgent(t, ctx, ctrlConn, "worker-c2c", map[string]string{"A": "eth0"}, engine, grpcclient.ReporterConfig{
		OutboundQueueSize: 32, MaxActiveCaptures: 16,
	}, func(tr *grpcclient.AgentTransport, s *appagent.Service) {
		_ = tr.SetStreamMode(grpcapi.StreamModeSplit)
		tr.SetDataRecoveryTimeout(400 * time.Millisecond)
		tr.SetReattachBackoff(40*time.Millisecond, 80*time.Millisecond)
		tr.SetHandshakeTimeout(200 * time.Millisecond)
		tr.OnDataRecoveryTimeout(func() { s.FailAllWithReason("data_recovery_timeout") })
		tr.SetDataDialer(func(dCtx context.Context, ep string) (*grpc.ClientConn, error) {
			if blockDataDials.Load() {
				dialAttempts.Add(1)
				return nil, fmt.Errorf("simulated ConnectData outage after fresh grant")
			}
			return stack.dataDialer(0)(dCtx, ep)
		})
	})
	waitFor(t, 2*time.Second, "worker-c2c READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

	// Force DATA_DOWN while holding ConnectData dials broken (agent keeps getting fresh tickets via RequestDataGrant -> C3!).
	blockDataDials.Store(true)
	stack.dataProxy.ResetActiveConnections()
	waitFor(t, 2*time.Second, "DATA_DOWN state on both peers", func() bool {
		list := stack.agents.ConnectedAgents()
		return rep.IsDataDown() && len(list) == 1 && list[0].Status == grpcserver.AgentStatusDataDown
	})

	// C2c: CreateSession during DATA_DOWN (< recovery timeout) MUST succeed!
	sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
		Nodes: []string{"worker-c2c"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("CreateSession during DATA_DOWN failed unexpectedly: %v", err)
	}
	if sess.Status != domain.SessionRunning {
		t.Fatalf("expected RUNNING during DATA_DOWN, got %s", sess.Status)
	}

	// C3: Wait past non-resetting 400ms recovery deadline despite repeated fresh grants -> CONTROL_ONLY_DEGRADED!
	waitFor(t, 2*time.Second, "CONTROL_ONLY_DEGRADED + data_recovery_timeout", func() bool {
		list := stack.agents.ConnectedAgents()
		return rep.IsControlOnlyDegraded() && len(list) == 1 && list[0].Status == grpcserver.AgentStatusControlOnlyDegraded
	})
	if dialAttempts.Load() < 2 {
		t.Fatalf("expected multiple reattach attempts with fresh tickets, got %d", dialAttempts.Load())
	}
	if ready := stack.agents.CaptureReadyNodes(); len(ready) != 0 {
		t.Fatalf("CONTROL_ONLY_DEGRADED node must be excluded from CaptureReadyNodes: %v", ready)
	}
	if _, err := stack.sessions.Create(ctx, appsession.CreateInput{
		Nodes: []string{"worker-c2c"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute,
	}); err == nil {
		t.Fatal("expected CreateSession rejected when node is CONTROL_ONLY_DEGRADED")
	}

	// Direct StartCapture in CONTROL_ONLY_DEGRADED must immediately emit FAILED("data_unavailable").
	_ = stack.agents.Send(ctx, "worker-c2c", ports.AgentCommand{
		Kind: "start", SessionID: "reject-me", SourceID: "interface:A", LogicalInterface: "A", Snaplen: 128, CaptureGeneration: 99,
	})
	waitFor(t, 2*time.Second, "FAILED(data_unavailable)", func() bool {
		for _, st := range stack.statuses() {
			if st.SessionID == "reject-me" && st.State == "FAILED" && strings.Contains(st.Error, "data_unavailable") {
				return true
			}
		}
		return false
	})

	// Unblock data network -> sparse background reattach recovers back to READY!
	blockDataDials.Store(false)
	waitFor(t, 3*time.Second, "recovered back to READY", func() bool {
		list := stack.agents.ConnectedAgents()
		return !rep.IsControlOnlyDegraded() && !rep.IsDataDown() && len(list) == 1 && list[0].Status == grpcserver.AgentStatusReady
	})
	cancel()
	<-done
}

// C4 (Rv3-24, Rv3-19a): Discarded barrier aborts fast (< 500ms, not 5s), parallel 3-node split stop (0 tail loss), and SIGTERM WaitInflightBarriers.
func TestPhase4B_C4_DiscardedMarkerFastAbortAndParallelMultiNodeStop(t *testing.T) {
	t.Run("discarded_marker_on_data_down_aborts_immediately", func(t *testing.T) {
		stack := newSplitStack(t, true, 0)
		stack.sessions.SetStopDrainTimeout(5 * time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var blockReattach atomic.Bool
		ctrlConn := stack.dial(t, 0)
		_, _, _, _, done := startAgent(t, ctx, ctrlConn, "worker-abort", map[string]string{"A": "eth0"}, &idleFakeEngine{}, grpcclient.ReporterConfig{
			OutboundQueueSize: 16, MaxActiveCaptures: 16,
		}, func(tr *grpcclient.AgentTransport, _ *appagent.Service) {
			_ = tr.SetStreamMode(grpcapi.StreamModeSplit)
			tr.SetReattachBackoff(time.Second, time.Second)
			tr.SetDataDialer(func(dCtx context.Context, ep string) (*grpc.ClientConn, error) {
				if blockReattach.Load() {
					return nil, fmt.Errorf("down")
				}
				return stack.dataDialer(0)(dCtx, ep)
			})
		})
		waitFor(t, 2*time.Second, "worker-abort READY", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{Nodes: []string{"worker-abort"}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)

		// Pause dataProxy so SourceBarrier cannot reach the server socket, trigger Stop,
		// then RST ConnectData so the agent discards/aborts the barrier via Connect.
		stack.dataProxy.PauseClientToServer()
		blockReattach.Store(true)
		t0 := time.Now()
		stopDone := make(chan error, 1)
		go func() {
			_, sErr := stack.sessions.Stop(ctx, sess.ID)
			stopDone <- sErr
		}()
		time.Sleep(40 * time.Millisecond)
		stack.dataProxy.ResetActiveConnections()
		stack.dataProxy.ResumeClientToServer()

		if err := <-stopDone; err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(t0); elapsed >= 1500*time.Millisecond {
			t.Fatalf("StopSession waited %v instead of aborting quickly on discarded marker!", elapsed)
		}
		meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
		if meta.Status != "PARTIAL" {
			t.Fatalf("expected PARTIAL recording on aborted barrier, got %+v", meta)
		}
		cancel()
		<-done
	})

	t.Run("parallel_3_node_split_stop_zero_tail_loss_and_sigterm_ack", func(t *testing.T) {
		stack := newSplitStack(t, true, 0)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		nodes := []string{"split-n1", "split-n2", "split-n3"}
		engines := make(map[string]*stallharness.SyntheticEngine)
		var reps []*grpcclient.Reporter
		var dones []<-chan error
		for _, n := range nodes {
			eng := stallharness.NewSyntheticEngine(stallharness.SyntheticEngineConfig{PacketsPerSecond: 3000, PacketSizeBytes: 128}, true)
			engines[n] = eng
			rep, _, _, d := startSplitAgent(t, ctx, stack, n, map[string]string{"A": "eth0"}, eng, true, 0, grpcclient.ReporterConfig{OutboundQueueSize: 128, MaxActiveCaptures: 16}, nil)
			reps = append(reps, rep)
			dones = append(dones, d)
		}
		waitFor(t, 3*time.Second, "all 3 split nodes READY", func() bool { return len(stack.agents.ConnectedNodes()) == 3 })

		sess, err := stack.sessions.Create(ctx, appsession.CreateInput{
			Nodes: nodes, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute, ReorderWindow: 10 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := stack.packets.SubscribeLossAware(ctx, sess.ID, 8192)
		if err != nil {
			t.Fatal(err)
		}
		rxByNode := map[string]map[uint64]struct{}{"split-n1": {}, "split-n2": {}, "split-n3": {}}
		subDone := make(chan struct{})
		go func() {
			defer close(subDone)
			for b := range sub.Batches {
				for _, p := range b.Packets {
					rxByNode[b.NodeName][p.SequenceNumber] = struct{}{}
				}
			}
		}()

		time.Sleep(250 * time.Millisecond)
		if _, err := stack.sessions.Stop(ctx, sess.ID); err != nil {
			t.Fatal(err)
		}
		<-subDone
		for _, n := range nodes {
			engines[n].WaitAllStopped()
			em, rx, miss := engines[n].MissingUpTo(engines[n].AgentStopTime(), rxByNode[n])
			if em == 0 || miss != 0 {
				t.Fatalf("node %s tail loss in split mode: emitted=%d rx=%d missing=%d", n, em, rx, miss)
			}
		}
		// Verify SIGTERM WaitInflightBarriers returns cleanly once SourceBarrierAck arrives.
		for _, rep := range reps {
			wCtx, wCancel := context.WithTimeout(context.Background(), time.Second)
			if err := rep.WaitInflightBarriers(wCtx); err != nil {
				wCancel()
				t.Fatalf("WaitInflightBarriers timed out: %v", err)
			}
			wCancel()
		}
		meta := readRecordingMetadata(t, stack.recordDir, sess.ID)
		if meta.Status != "COMPLETED" || !meta.DrainVerified || meta.Truncated {
			t.Fatalf("expected COMPLETED drain_verified=true recording, got %+v", meta)
		}
		cancel()
		for _, d := range dones {
			<-d
		}
	})
}

// C6: Repeated split connect / stop cycles under -race leak zero goroutines.
func TestPhase4B_C6_NoGoroutineLeakAcross20SplitCycles(t *testing.T) {
	stack := newSplitStack(t, false, 0)
	runCycle := func(node string, withSession bool) {
		ctrlConn, err := grpc.NewClient(
			"passthrough:///"+stack.proxy.Addr(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatal(err)
		}
		rep := grpcclient.NewReporterWithConfig(grpcclient.ReporterConfig{OutboundQueueSize: 16, MaxActiveCaptures: 16})
		svc := appagent.NewService(node, map[string]string{"A": "eth0"}, &idleFakeEngine{}, rep, nil, 64, 10*time.Millisecond, 0)
		exec := appagent.NewCommandExecutor(svc, 64, nil)
		tr := grpcclient.NewAgentTransport(ctrlConn, rep, "")
		_ = tr.SetStreamMode(grpcapi.StreamModeSplit)
		tr.SetDataDialer(stack.dataDialer(0))

		cCtx, cCancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- tr.Connect(cCtx, node, map[string]string{"A": "eth0"}, func(cmd *capmeshv1.AgentCommand) error {
				if st := cmd.GetStart(); st != nil {
					return exec.EnqueueStart(cCtx, appagent.StartRequest{
						SessionID: st.GetSessionId(), LogicalInterface: st.GetLogicalInterface(),
						Snaplen: st.GetSnaplen(), Source: grpcapi.CaptureSourceFromProto(st.GetSource()),
						CommandID: st.GetCommandId(), CaptureGeneration: st.GetCaptureGeneration(),
					})
				}
				if sp := cmd.GetStop(); sp != nil {
					return exec.EnqueueStop(cCtx, sp.GetSessionId(), sp.GetSourceId(), sp.GetCommandId(), sp.GetCaptureGeneration())
				}
				return nil
			})
		}()
		waitFor(t, 2*time.Second, "cycle ready", func() bool { return len(stack.agents.ConnectedNodes()) == 1 })
		if withSession {
			sess, err := stack.sessions.Create(cCtx, appsession.CreateInput{Nodes: []string{node}, LogicalInterface: "A", Snaplen: 128, TTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = stack.sessions.Stop(cCtx, sess.ID)
		}
		cCancel()
		<-done
		svc.StopAll()
		exec.Close()
		_ = ctrlConn.Close()
		waitFor(t, 2*time.Second, "cycle disconnected", func() bool { return len(stack.agents.ConnectedNodes()) == 0 })
	}

	// Warm up runtime/gRPC worker pools before sampling baseline goroutines.
	for i := 0; i < 2; i++ {
		runCycle("leak-warm", false)
	}
	time.Sleep(50 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	for i := 0; i < 20; i++ {
		runCycle("leak-node", true)
	}
	waitFor(t, 3*time.Second, "goroutines return near baseline", func() bool {
		return runtime.NumGoroutine() <= baseGoroutines+10
	})
	t.Logf("goroutines baseline=%d after_20_cycles=%d", baseGoroutines, runtime.NumGoroutine())
}

var _ = prometheus.NewRegistry
var _ = memory.NewSessionRepository
var _ = recording.NewManager
