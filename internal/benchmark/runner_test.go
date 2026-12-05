package benchmark

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type benchmarkTestServer struct {
	capmeshv1.UnimplementedCaptureServiceServer
	mu          sync.Mutex
	subscribers []chan *capmeshv1.PacketBatch
	stopped     bool
	failFirst   bool
	holdFirst   bool
	earlyFirst  bool
	badSnapshot bool
	noHeader    bool
	created     bool
	otherActive  bool
	wrapEthernet bool
	peers        []string
}

func (s *benchmarkTestServer) CreateSession(context.Context, *capmeshv1.CreateSessionRequest) (*capmeshv1.CaptureSession, error) {
	s.mu.Lock()
	s.created = true
	s.mu.Unlock()
	return &capmeshv1.CaptureSession{Id: "test-session", Status: "RUNNING", Nodes: []string{"capture-node"}}, nil
}

func (s *benchmarkTestServer) StreamPackets(_ *capmeshv1.StreamPacketsRequest, stream capmeshv1.CaptureService_StreamPacketsServer) error {
	packets := make(chan *capmeshv1.PacketBatch, 1024)
	s.mu.Lock()
	index := len(s.subscribers)
	s.subscribers = append(s.subscribers, packets)
	if p, ok := peer.FromContext(stream.Context()); ok {
		s.peers = append(s.peers, p.Addr.String())
	}
	s.mu.Unlock()
	if s.noHeader {
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	if err := stream.SendHeader(metadata.Pairs("capmesh-session-id", "test-session")); err != nil {
		return err
	}
	if index == 0 && s.earlyFirst {
		return nil
	}
	for {
		var batch *capmeshv1.PacketBatch
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case value, ok := <-packets:
			if !ok {
				if index == 0 && s.holdFirst {
					<-stream.Context().Done()
					return stream.Context().Err()
				}
				return nil
			}
			batch = value
		}
		if index == 0 && s.failFirst {
			return status.Error(codes.Internal, "injected stream failure")
		}
		if err := stream.Send(batch); err != nil {
			return err
		}
	}
}

func (s *benchmarkTestServer) ListSessions(context.Context, *capmeshv1.ListSessionsRequest) (*capmeshv1.ListSessionsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	response := &capmeshv1.ListSessionsResponse{}
	if s.created && !s.stopped {
		response.Sessions = append(response.Sessions, &capmeshv1.CaptureSession{Id: "test-session", Status: "RUNNING"})
	}
	if s.otherActive {
		response.Sessions = append(response.Sessions, &capmeshv1.CaptureSession{Id: "other-session", Status: "RUNNING"})
	}
	return response, nil
}

func (s *benchmarkTestServer) StopSession(context.Context, *capmeshv1.StopSessionRequest) (*capmeshv1.CaptureSession, error) {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		for _, subscriber := range s.subscribers {
			close(subscriber)
		}
	}
	s.mu.Unlock()
	return &capmeshv1.CaptureSession{Id: "test-session", Status: "STOPPED"}, nil
}

func (s *benchmarkTestServer) publish(data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	for _, subscriber := range s.subscribers {
		copyOfData := append([]byte(nil), data...)
		linkType := uint32(0)
		nodeName := ""
		ifaceName := ""
		if s.wrapEthernet {
			ip := buildIPv4UDP("172.16.20.3", "172.16.20.4", 40000, 9000, copyOfData, true)
			copyOfData = buildEthFrame([6]byte{0x02, 0, 0, 0, 4, 1}, [6]byte{0x02, 0, 0, 0, 3, 1}, 0x0800, ip)
			linkType = 1
			nodeName = "node-d"
			ifaceName = "cali123"
		}
		subscriber <- &capmeshv1.PacketBatch{
			NodeName:      nodeName,
			InterfaceName: ifaceName,
			Packets: []*capmeshv1.Packet{{
				TimestampNs:    time.Now().UnixNano(),
				CapturedLength: uint32(len(copyOfData)),
				OriginalLength: uint32(len(copyOfData)),
				LinkType:       linkType,
				Data:           copyOfData,
			}},
		}
	}
}

func TestRunEndToEndWithTestServer(t *testing.T) {
	result := runTestCase(t, &benchmarkTestServer{}, nil)
	if result.Verdict != "PASS" || result.Validity != "complete" || result.Metrics.PacketsSent != 50 || result.Metrics.PacketsCaptured != 50 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(result.Metrics.SubscriberPackets) != 2 || result.Metrics.SubscriberPackets[1] != 50 {
		t.Fatalf("unexpected subscriber counts: %v", result.Metrics.SubscriberPackets)
	}
	for _, subscriber := range result.Subscribers {
		if subscriber.Evidence.Both.Count != 50 || subscriber.Evidence.Validity != "complete" {
			t.Fatal(subscriber)
		}
	}
}

func runTestCase(t *testing.T, fake *benchmarkTestServer, generate func(context.Context, string, uint32, int, int, time.Duration) (GenerateResult, error), configure ...func(*RunConfig)) Result {
	t.Helper()
	store, err := newReceiverStore(32<<20, 8, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fake.badSnapshot && r.URL.Path != "/runs" {
			http.Error(w, "receiver instance changed", 409)
			return
		}
		store.handler().ServeHTTP(w, r)
	}))
	defer control.Close()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	udpDone := make(chan struct{})
	go func() {
		defer close(udpDone)
		buffer := make([]byte, 65535)
		for {
			length, _, err := udp.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			store.observe(buffer[:length])
			fake.publish(buffer[:length])
		}
	}()

	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	capmeshv1.RegisterCaptureServiceServer(server, fake)
	go server.Serve(tcp)
	defer server.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	config := RunConfig{
		Server: tcp.Addr().String(), Insecure: true,
		ReceiverControl: control.URL, StreamWait: 100 * time.Millisecond, RPCTimeout: 500 * time.Millisecond,
		Receiver: udp.LocalAddr().String(), TargetNamespace: "capmesh",
		TargetKind: "deployment", TargetName: "receiver",
		PacketSize: 64, PacketRate: 1000, Duration: 50 * time.Millisecond,
		Settle: 10 * time.Millisecond, Drain: 50 * time.Millisecond,
		Subscribers: 2, Snaplen: 65535, MaxLossPercent: 0,
		Scenario: "test", Version: "test", GitCommit: "test",
	}
	if generate == nil {
		generate = Generate
	}
	for _, edit := range configure {
		edit(&config)
	}
	result, runErr := runWithGenerator(ctx, config, generate)
	if result.SchemaVersion == 0 {
		t.Fatal(runErr)
	}
	if result.Validity == "complete" && runErr != nil {
		t.Fatal(runErr)
	}
	_ = udp.Close()
	<-udpDone
	return result
}

func TestRunKeepsHealthySubscriberOnFailure(t *testing.T) {
	for _, mode := range []string{"error", "timeout", "early-eof"} {
		t.Run(mode, func(t *testing.T) {
			fake := &benchmarkTestServer{failFirst: mode == "error", holdFirst: mode == "timeout", earlyFirst: mode == "early-eof"}
			result := runTestCase(t, fake, nil)
			if result.Validity != "partial" || result.Verdict != "UNKNOWN" {
				t.Fatal(result)
			}
			if len(result.Subscribers) != 2 || result.Subscribers[1].Evidence.Both.Count != 50 || result.Subscribers[1].Evidence.Validity != "complete" {
				t.Fatal(result.Subscribers)
			}
			if result.Subscribers[0].Evidence.Validity != "partial" {
				t.Fatal(result.Subscribers[0])
			}
		})
	}
}

func TestRunPreservesPartialSend(t *testing.T) {
	generate := func(ctx context.Context, address string, id uint32, size, rate int, duration time.Duration) (GenerateResult, error) {
		connection, err := net.Dial("udp4", address)
		if err != nil {
			return GenerateResult{}, err
		}
		defer connection.Close()
		result := GenerateResult{Started: time.Now()}
		for i := uint32(0); i < 3; i++ {
			payload := make([]byte, HeaderSize)
			encodeHeader(payload, id, i, time.Now())
			if _, err := connection.Write(payload); err != nil {
				return result, err
			}
			result.Packets++
		}
		result.Finished = time.Now()
		return result, errors.New("injected send error")
	}
	result := runTestCase(t, &benchmarkTestServer{}, generate)
	if result.Validity != "partial" || result.Metrics.PacketsSent != 3 || result.ReceiverSnapshot.Received != 3 {
		t.Fatal(result)
	}
	for _, subscriber := range result.Subscribers {
		if subscriber.Evidence.Both.Count != 3 || subscriber.Evidence.Neither.Count != 0 {
			t.Fatal(subscriber)
		}
	}
}

func TestRunKeepsObservationsWhenReceiverSnapshotFails(t *testing.T) {
	result := runTestCase(t, &benchmarkTestServer{badSnapshot: true}, nil)
	if result.Validity != "unknown" || result.ReceiverSnapshot != nil || len(result.Subscribers) != 2 {
		t.Fatal(result)
	}
	if result.Subscribers[0].Received != 50 || result.Subscribers[0].Evidence != nil {
		t.Fatal(result.Subscribers[0])
	}
}

func TestSubscriberHeaderTimeoutIsBounded(t *testing.T) {
	result := runTestCase(t, &benchmarkTestServer{noHeader: true}, nil)
	if result.Validity != "unknown" || result.Metrics.PacketsSent != 0 || result.FailureReason == "" {
		t.Fatal(result)
	}
}

func TestRunSubscriberPCAPNGArtifactRunAndVerify(t *testing.T) {
	dir := t.TempDir()
	pcapDir := filepath.Join(dir, "pcapng")
	result := runTestCase(t, &benchmarkTestServer{wrapEthernet: true}, nil, func(c *RunConfig) {
		c.SubscriberPCAPNGDir = pcapDir
	})
	if !result.ArtifactRun || result.Validity != "complete" || result.Verdict != "PASS" {
		t.Fatalf("unexpected artifact run result: artifact=%t validity=%s verdict=%s reason=%s",
			result.ArtifactRun, result.Validity, result.Verdict, result.FailureReason)
	}
	resPath := filepath.Join(dir, "result.json")
	if err := WriteResult(resPath, result); err != nil {
		t.Fatal(err)
	}
	for _, sub := range result.Subscribers {
		if sub.PCAPNGFile == "" || sub.PCAPNGBytes <= 0 {
			t.Fatalf("expected recorded pcapng for sub %d, got file=%q bytes=%d", sub.Index, sub.PCAPNGFile, sub.PCAPNGBytes)
		}
		for _, mode := range []string{MatchStrict, MatchScan} {
			v, err := VerifyPCAP(VerifyPCAPConfig{
				File:            sub.PCAPNGFile,
				ReceiverPath:    resPath,
				LivePath:        resPath,
				SubscriberIndex: sub.Index,
				MatchMode:       mode,
			})
			if err != nil {
				t.Fatalf("verify sub %d (%s) failed: %v", sub.Index, mode, err)
			}
			if v.Validity != "complete" || v.Received != 50 || v.ScanOnly != 0 || v.StrictOnly != 0 || v.LiveComparison == nil || !v.LiveComparison.Match {
				t.Fatalf("verify sub %d (%s) mismatch: %+v", sub.Index, mode, v)
			}
		}
	}
}
