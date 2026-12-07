package benchmark

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcclient"
	"github.com/quyenhl16/cap-mesh/internal/adapter/pcapng"
	"google.golang.org/grpc"
)

type RunConfig struct {
	Server                 string
	Insecure               bool
	CAFile                 string
	TLSServerName          string
	Token                  string
	Version                string
	GitCommit              string
	RunnerNode             string
	Scenario               string
	Receiver               string
	ReceiverControl        string
	CaptureDisabled        bool
	RPCTimeout             time.Duration
	StreamWait             time.Duration
	Progress               io.Writer
	TargetNamespace        string
	TargetKind             string
	TargetName             string
	PacketSize             int
	PacketRate             int
	Duration               time.Duration
	Warmup                 time.Duration
	Settle                 time.Duration
	Drain                  time.Duration
	Subscribers            int
	SlowSubscriber         int
	SubscriberReadDelay    time.Duration
	IndependentSubscribers bool
	RequireIsolatedServer  bool
	DisableRecording       bool
	SubscriberPCAPNGDir    string
	Snaplen                uint32
	ReorderWindow          time.Duration
	MaxLossPercent         float64
	MaxP99Latency          time.Duration
}

func (c RunConfig) validate() error {
	switch {
	case !c.CaptureDisabled && strings.TrimSpace(c.Server) == "":
		return errors.New("server address is required")
	case strings.TrimSpace(c.Receiver) == "":
		return errors.New("receiver address is required")
	case !c.CaptureDisabled && (c.TargetNamespace == "" || c.TargetName == ""):
		return errors.New("target namespace and name are required")
	case !c.CaptureDisabled && c.TargetKind != "deployment" && c.TargetKind != "statefulset":
		return errors.New("target kind must be deployment or statefulset")
	case c.PacketSize < ethernetIPv4UDPOverhead+HeaderSize || c.PacketSize > 65535:
		return errors.New("invalid packet size")
	case c.PacketRate < 1 || c.Duration <= 0:
		return errors.New("packet rate and duration must be positive")
	case c.Warmup < 0 || c.Settle < 0 || c.Drain < 0 || c.StreamWait < 0 || c.RPCTimeout < 0:
		return errors.New("timeouts must not be negative")
	case !c.CaptureDisabled && (c.Subscribers < 1 || c.Subscribers > 64):
		return errors.New("subscriber count must be between 1 and 64")
	case c.SubscriberReadDelay < 0 || c.SubscriberReadDelay > time.Minute:
		return errors.New("subscriber read delay must be between zero and 1 minute")
	case c.SlowSubscriber < 0:
		return errors.New("slow subscriber index must not be negative")
	case c.SubscriberReadDelay > 0 && (c.CaptureDisabled || c.Subscribers < 2 || c.SlowSubscriber >= c.Subscribers || !c.IndependentSubscribers):
		return errors.New("subscriber pacing requires capture, at least two independent subscribers and a valid slow subscriber index")
	case c.RequireIsolatedServer && c.CaptureDisabled:
		return errors.New("server isolation requires capture")
	case c.SubscriberPCAPNGDir != "" && c.CaptureDisabled:
		return errors.New("subscriber PCAPNG recording requires capture")
	case !c.CaptureDisabled && (c.Snaplen < uint32(c.PacketSize) || c.Snaplen > 65535):
		return errors.New("snaplen must cover the packet and not exceed 65535")
	case c.ReorderWindow < 0 || c.ReorderWindow > 5*time.Second:
		return errors.New("reorder window must be between zero and 5 seconds")
	case c.MaxLossPercent < 0 || c.MaxLossPercent > 100 || math.IsNaN(c.MaxLossPercent):
		return errors.New("maximum loss percent must be between zero and 100")
	case c.MaxP99Latency < 0:
		return errors.New("maximum P99 latency must not be negative")
	}
	total := float64(c.PacketRate) * c.Duration.Seconds()
	if total < 1 || total > maxRunPackets {
		return fmt.Errorf("run must generate 1..%d packets", maxRunPackets)
	}
	// Bound subscriber bitsets plus the latency sample storage.
	if !c.CaptureDisabled && uint64(c.Subscribers)*((uint64(total)+63)/64)*8 > 32<<20 {
		return errors.New("subscriber bitsets exceed 32 MiB budget")
	}
	return nil
}

type subscriberReader struct {
	analyzer *Analyzer
	result   SubscriberResult
	done     chan struct{}
	cancel   context.CancelFunc
}

type captureRun struct {
	connection                        *grpc.ClientConn
	client                            capmeshv1.CaptureServiceClient
	session                           *capmeshv1.CaptureSession
	readers                           []*subscriberReader
	stopping                          atomic.Bool
	pacing                            atomic.Bool
	drain                             chan struct{}
	drainOnce                         sync.Once
	pacingStartedAt, pacingReleasedAt string
}

func startCapture(ctx context.Context, c RunConfig, runID uint32, expected uint64) (*captureRun, error) {
	connection, err := grpcclient.Dial(grpcclient.DialConfig{Address: c.Server, Insecure: c.Insecure, CAFile: c.CAFile, ServerName: c.TLSServerName, Token: c.Token})
	if err != nil {
		return nil, err
	}
	capture := &captureRun{connection: connection, client: capmeshv1.NewCaptureServiceClient(connection), drain: make(chan struct{})}
	if c.RequireIsolatedServer {
		if err := capture.checkIsolation(ctx, c, ""); err != nil {
			connection.Close()
			return nil, err
		}
	}
	_, portText, err := net.SplitHostPort(c.Receiver)
	if err != nil {
		connection.Close()
		return nil, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		connection.Close()
		return nil, errors.New("invalid receiver port")
	}
	ttl := c.Settle + c.Warmup + c.Duration + c.Drain + c.StreamWait + 30*time.Second
	callCtx, cancel := context.WithTimeout(grpcclient.AuthContext(ctx, c.Token), c.RPCTimeout)
	capture.session, err = capture.client.CreateSession(callCtx, &capmeshv1.CreateSessionRequest{
		Filter: fmt.Sprintf("udp dst port %d", port), Snaplen: c.Snaplen, TtlSeconds: uint32(math.Ceil(ttl.Seconds())), ReorderWindowMs: uint32(c.ReorderWindow.Milliseconds()),
		DisableRecording: c.DisableRecording,
		Targets: []*capmeshv1.CaptureTarget{{Id: "benchmark-target", WorkloadTarget: &capmeshv1.WorkloadTarget{
			Namespace: c.TargetNamespace, Kind: c.TargetKind, Name: c.TargetName, Direction: "ingress", Follow: false, MaxPods: 1}}},
	})
	cancel()
	if err != nil {
		connection.Close()
		return nil, fmt.Errorf("create capture session: %w", err)
	}
	for index := 0; index < c.Subscribers; index++ {
		if err := capture.subscribe(ctx, c, runID, expected, index); err != nil {
			capture.close(c)
			return nil, err
		}
	}
	return capture, nil
}

func (capture *captureRun) subscribe(ctx context.Context, c RunConfig, runID uint32, expected uint64, index int) error {
	client := capture.client
	var ownConnection *grpc.ClientConn
	if c.IndependentSubscribers {
		var err error
		ownConnection, err = grpcclient.Dial(grpcclient.DialConfig{Address: c.Server, Insecure: c.Insecure, CAFile: c.CAFile, ServerName: c.TLSServerName, Token: c.Token})
		if err != nil {
			return fmt.Errorf("dial subscriber %d: %w", index, err)
		}
		client = capmeshv1.NewCaptureServiceClient(ownConnection)
	}
	streamCtx, cancel := context.WithCancel(grpcclient.AuthContext(ctx, c.Token))
	headerTimer := time.AfterFunc(c.RPCTimeout, cancel)
	stream, err := client.StreamPackets(streamCtx, &capmeshv1.StreamPacketsRequest{SessionId: capture.session.GetId()})
	if err == nil {
		_, err = stream.Header()
	}
	timely := headerTimer.Stop()
	if err != nil || !timely {
		cancel()
		if ownConnection != nil {
			_ = ownConnection.Close()
		}
		if err == nil {
			err = context.DeadlineExceeded
		}
		return fmt.Errorf("start subscriber %d: %w", index, err)
	}
	var analyzer *Analyzer
	if index == 0 {
		analyzer = NewAnalyzer(runID, expected)
	} else {
		analyzer = NewSequenceAnalyzer(runID, expected)
	}
	reader := &subscriberReader{analyzer: analyzer, result: SubscriberResult{Index: index}, done: make(chan struct{}), cancel: cancel}
	if index == c.SlowSubscriber {
		reader.result.ReadDelay = c.SubscriberReadDelay
	}
	var pcapFile *os.File
	var pcapWriter *pcapng.Writer
	if c.SubscriberPCAPNGDir != "" {
		if err := os.MkdirAll(c.SubscriberPCAPNGDir, 0o755); err != nil {
			cancel()
			if ownConnection != nil {
				_ = ownConnection.Close()
			}
			return fmt.Errorf("create subscriber pcapng dir: %w", err)
		}
		targetPath := filepath.Join(c.SubscriberPCAPNGDir, fmt.Sprintf("sub-%d.pcapng", index))
		file, err := os.Create(targetPath)
		if err != nil {
			cancel()
			if ownConnection != nil {
				_ = ownConnection.Close()
			}
			return fmt.Errorf("create subscriber pcapng %s: %w", targetPath, err)
		}
		pcapFile = file
		pcapWriter = pcapng.NewWriter(file, 256, 50*time.Millisecond)
		reader.result.PCAPNGFile = targetPath
	}
	capture.readers = append(capture.readers, reader)
	go func() {
		defer close(reader.done)
		defer cancel()
		if ownConnection != nil {
			defer ownConnection.Close()
		}
		closePCAPNG := func() {
			if pcapFile == nil {
				return
			}
			flushErr := pcapWriter.Flush()
			bytesWritten := pcapWriter.BytesWritten()
			closeErr := pcapFile.Close()
			pcapFile = nil
			reader.result.PCAPNGBytes = bytesWritten
			if err := errors.Join(flushErr, closeErr); err != nil {
				reader.result.Status = "error"
				if reader.result.Error != "" {
					reader.result.Error += "; "
				}
				reader.result.Error += "close pcapng: " + err.Error()
			}
		}
		defer closePCAPNG()
		for {
			if reader.result.ReadDelay > 0 && capture.pacing.Load() {
				reader.result.DelayedReads++
				if !waitSubscriberRead(streamCtx, reader.result.ReadDelay, capture.drain) {
					reader.result.Status = "canceled"
					reader.result.Error = streamCtx.Err().Error()
					reader.result.EndedAt = time.Now().Format(time.RFC3339Nano)
					return
				}
			}
			batch, err := stream.Recv()
			if err != nil {
				reader.result.EndedAt = time.Now().Format(time.RFC3339Nano)
				switch {
				case errors.Is(err, io.EOF):
					reader.result.Status = "eof"
					reader.result.EarlyEOF = !capture.stopping.Load()
				case streamCtx.Err() != nil:
					reader.result.Status = "canceled"
					reader.result.Error = streamCtx.Err().Error()
				default:
					reader.result.Status = "error"
					reader.result.Error = err.Error()
				}
				return
			}
			receivedAt := time.Now()
			reader.result.BatchesReceived++
			if pcapWriter != nil {
				if err := pcapWriter.WriteBatch(grpcapi.PacketBatchFromProto(batch)); err != nil {
					reader.result.Status = "error"
					reader.result.Error = "write pcapng: " + err.Error()
					reader.result.EndedAt = time.Now().Format(time.RFC3339Nano)
					return
				}
			}
			for _, packet := range batch.GetPackets() {
				analyzer.Observe(packet.GetData(), receivedAt)
			}
		}
	}()
	return nil
}

func (capture *captureRun) stop(c RunConfig) error {
	capture.beginDrain()
	capture.stopping.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), c.RPCTimeout)
	defer cancel()
	_, err := capture.client.StopSession(grpcclient.AuthContext(ctx, c.Token), &capmeshv1.StopSessionRequest{SessionId: capture.session.GetId()})
	return err
}

// ListSessions covers active sessions; other consumers/recorders are checked by
// the lab's process-metric sampling and exclusive-use preflight, not this RPC.
func (capture *captureRun) checkIsolation(ctx context.Context, c RunConfig, own string) error {
	callCtx, cancel := context.WithTimeout(grpcclient.AuthContext(ctx, c.Token), c.RPCTimeout)
	defer cancel()
	response, err := capture.client.ListSessions(callCtx, &capmeshv1.ListSessionsRequest{})
	if err != nil {
		return fmt.Errorf("server isolation inventory: %w", err)
	}
	for _, session := range response.GetSessions() {
		switch session.GetStatus() {
		case "STOPPED", "FAILED":
			continue
		}
		if session.GetId() != own {
			return fmt.Errorf("server isolation: another active session %q (%s)", session.GetId(), session.GetStatus())
		}
	}
	return nil
}

func (capture *captureRun) beginMeasurement(delay time.Duration) {
	if delay > 0 {
		capture.pacingStartedAt = time.Now().Format(time.RFC3339Nano)
		capture.pacing.Store(true)
	}
}

func (capture *captureRun) beginDrain() {
	capture.drainOnce.Do(func() {
		capture.pacing.Store(false)
		if capture.pacingStartedAt != "" {
			capture.pacingReleasedAt = time.Now().Format(time.RFC3339Nano)
		}
		close(capture.drain)
	})
}

func waitSubscriberRead(ctx context.Context, delay time.Duration, drain <-chan struct{}) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-drain:
		return ctx.Err() == nil
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func (capture *captureRun) close(c RunConfig) {
	if !capture.stopping.Load() {
		_ = capture.stop(c)
	}
	for _, reader := range capture.readers {
		reader.cancel()
	}
	for _, reader := range capture.readers {
		<-reader.done
	}
	_ = capture.connection.Close()
}

// Wait all subscribers concurrently, then cancel and join any unfinished readers.
func (capture *captureRun) finish(ctx context.Context, limit time.Duration) {
	done := make(chan struct{})
	go func() {
		for _, reader := range capture.readers {
			<-reader.done
		}
		close(done)
	}()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-ctx.Done():
	case <-timer.C:
	}
	for _, reader := range capture.readers {
		reader.cancel()
	}
	<-done
	for _, reader := range capture.readers {
		if reader.result.Status == "canceled" && ctx.Err() == nil {
			reader.result.Status = "timeout"
		}
	}
}

func Run(ctx context.Context, c RunConfig) (Result, error) {
	return runWithGenerator(ctx, c, Generate)
}

func runWithGenerator(ctx context.Context, c RunConfig, generate func(context.Context, string, uint32, int, int, time.Duration) (GenerateResult, error)) (Result, error) {
	if c.StreamWait == 0 {
		c.StreamWait = 10 * time.Second
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 10 * time.Second
	}
	if err := c.validate(); err != nil {
		return Result{}, err
	}
	if c.CaptureDisabled {
		c.Subscribers = 0
	}
	if c.ReceiverControl == "" {
		host, _, err := net.SplitHostPort(c.Receiver)
		if err != nil {
			return Result{}, err
		}
		c.ReceiverControl = "http://" + net.JoinHostPort(host, "9001")
	}
	progress := c.Progress
	if progress == nil {
		progress = io.Discard
	}
	runID, err := randomRunID()
	if err != nil {
		return Result{}, err
	}
	expected := uint64(float64(c.PacketRate) * c.Duration.Seconds())
	registration := Registration{RunID: runID, WarmupID: runID ^ 0xffffffff, Expected: expected}
	result := Result{SchemaVersion: ResultSchemaVersion, RunID: fmt.Sprintf("%08x", runID), Version: c.Version, GitCommit: c.GitCommit,
		Environment: CurrentEnvironment(), Validity: "unknown", Verdict: "UNKNOWN", StopStatus: "not-applicable",
		Config: ResultConfig{Scenario: c.Scenario, Server: c.Server, Receiver: c.Receiver, ReceiverControl: c.ReceiverControl, CaptureDisabled: c.CaptureDisabled,
			RPCTimeout: c.RPCTimeout, StreamWait: c.StreamWait, TargetNamespace: c.TargetNamespace, TargetKind: c.TargetKind, TargetName: c.TargetName,
			PacketSize: c.PacketSize, PacketRate: c.PacketRate, Duration: c.Duration, Warmup: c.Warmup, Settle: c.Settle, Drain: c.Drain,
			Subscribers: c.Subscribers, Snaplen: c.Snaplen, ReorderWindow: c.ReorderWindow, MaxLossPercent: c.MaxLossPercent, MaxP99Latency: c.MaxP99Latency}}
	result.Config.SlowSubscriber = c.SlowSubscriber
	result.Config.SubscriberReadDelay = c.SubscriberReadDelay
	result.Config.IndependentSubscribers = c.IndependentSubscribers
	result.Config.RequireIsolatedServer = c.RequireIsolatedServer
	result.Config.SubscriberPCAPNGDir = c.SubscriberPCAPNGDir
	result.ArtifactRun = c.SubscriberPCAPNGDir != ""
	result.Environment.RunnerNode = c.RunnerNode
	var ready ReceiverSnapshot
	fmt.Fprintf(progress, "run=%s registering receiver %s\n", result.RunID, c.ReceiverControl)
	if err := receiverRequest(ctx, c.ReceiverControl, "/runs", registration, &ready); err != nil {
		result.FailureReason = "register receiver: " + err.Error()
		return result, errors.New(result.FailureReason)
	}
	if ready.SchemaVersion != 1 || ready.InstanceID == "" || ready.Registration != registration || ready.Frozen {
		result.FailureReason = "invalid receiver registration response"
		return result, errors.New(result.FailureReason)
	}
	var capture *captureRun
	if !c.CaptureDisabled {
		capture, err = startCapture(ctx, c, runID, expected)
		if err != nil {
			result.FailureReason = err.Error()
			return result, err
		}
		defer capture.close(c)
		result.SessionID = capture.session.GetId()
		result.Environment.CaptureNodes = append([]string(nil), capture.session.GetNodes()...)
	}
	fmt.Fprintf(progress, "run=%s session=%s ready; warmup=%s duration=%s drain=%s\n", result.RunID, result.SessionID, c.Warmup, c.Duration, c.Drain)
	var generated GenerateResult
	var generationErr error
	if !waitOrDone(ctx, c.Settle) {
		generationErr = ctx.Err()
	}
	if generationErr == nil && c.Warmup > 0 {
		_, generationErr = generate(ctx, c.Receiver, registration.WarmupID, c.PacketSize, c.PacketRate, c.Warmup)
	}
	if generationErr == nil {
		if ready.Telemetry != nil {
			var started ReceiverSnapshot
			startErr := receiverRequest(ctx, c.ReceiverControl, fmt.Sprintf("/runs/%d/start?instance=%s", runID, ready.InstanceID), nil, &started)
			if startErr == nil && (started.InstanceID != ready.InstanceID || started.Registration != registration || started.Frozen || started.Telemetry == nil || started.Telemetry.Before == nil) {
				startErr = errors.New("invalid receiver counter window acknowledgment")
			}
			if startErr != nil {
				generationErr = fmt.Errorf("start receiver counters: %w", startErr)
			}
		}
	}
	if generationErr == nil {
		if capture != nil && c.RequireIsolatedServer {
			generationErr = capture.checkIsolation(ctx, c, capture.session.GetId())
		}
	}
	if generationErr == nil {
		if capture != nil {
			capture.beginMeasurement(c.SubscriberReadDelay)
		}
		fmt.Fprintf(progress, "run=%s measurement started; subscriber read delay=%s slow index=%d\n", result.RunID, c.SubscriberReadDelay, c.SlowSubscriber)
		generated, generationErr = generate(ctx, c.Receiver, runID, c.PacketSize, c.PacketRate, c.Duration)
	}
	if capture != nil {
		capture.beginDrain()
		result.SubscriberPacingStartedAt = capture.pacingStartedAt
		result.SubscriberPacingReleasedAt = capture.pacingReleasedAt
	}
	fmt.Fprintf(progress, "run=%s drain started; subscriber pacing released\n", result.RunID)
	if generationErr != nil {
		result.Issues = append(result.Issues, "generate: "+generationErr.Error())
	}
	if !waitOrDone(ctx, c.Drain) {
		result.Issues = append(result.Issues, "drain: "+ctx.Err().Error())
	}
	result.StartedAt, result.FinishedAt = generated.Started, generated.Finished
	snapshotCtx, cancelSnapshot := context.WithTimeout(context.Background(), 5*time.Second)
	var snapshot ReceiverSnapshot
	snapshotErr := receiverRequest(snapshotCtx, c.ReceiverControl, fmt.Sprintf("/runs/%d/snapshot?instance=%s", runID, ready.InstanceID), nil, &snapshot)
	cancelSnapshot()
	if snapshotErr == nil {
		snapshotErr = validateSnapshot(snapshot, registration, ready.InstanceID)
	}
	if snapshotErr != nil {
		result.Issues = append(result.Issues, "snapshot: "+snapshotErr.Error())
	} else {
		result.ReceiverSnapshot = &snapshot
	}
	var analyses []Analysis
	if capture != nil {
		if c.RequireIsolatedServer {
			if err := capture.checkIsolation(context.Background(), c, capture.session.GetId()); err != nil {
				result.Issues = append(result.Issues, err.Error())
			}
		}
		result.StopStatus = "ok"
		if err := capture.stop(c); err != nil {
			result.StopStatus = "error"
			result.Issues = append(result.Issues, "stop: "+err.Error())
		}
		waitStarted := time.Now()
		capture.finish(ctx, c.StreamWait)
		result.StreamWaitElapsed = time.Since(waitStarted)
		for _, reader := range capture.readers {
			a := reader.analyzer
			analysis := a.Result()
			analyses = append(analyses, analysis)
			item := reader.result
			item.Seen = append([]uint64(nil), a.seen...)
			item.Received = analysis.Received
			item.Duplicates = analysis.Duplicates
			item.Warmup = analysis.Warmup
			item.UnknownRun = analysis.UnknownRun
			item.Malformed = analysis.Malformed
			item.OutOfRange = analysis.OutOfRange
			if result.ReceiverSnapshot != nil {
				evidence := compareSequences(generated.Packets, snapshot.Seen, a.seen)
				if item.Status != "eof" || item.EarlyEOF || generationErr != nil || generated.Packets != expected || ctx.Err() != nil || result.StopStatus != "ok" {
					evidence.Validity = "partial"
				}
				item.Evidence = &evidence
			}
			if item.Status != "eof" || item.EarlyEOF {
				result.Issues = append(result.Issues, fmt.Sprintf("subscriber %d ended %s (early EOF=%t)", item.Index, item.Status, item.EarlyEOF))
			}
			result.Subscribers = append(result.Subscribers, item)
		}
	}
	result.Metrics = calculateMetrics(c, generated, analyses, generated.Finished.Sub(generated.Started))
	if result.ReceiverSnapshot != nil {
		delivery := DeliveryMetrics{}
		for sequence := uint64(0); sequence < generated.Packets; sequence++ {
			if snapshot.Seen[sequence/64]&(uint64(1)<<(sequence%64)) != 0 {
				delivery.Received++
			}
		}
		delivery.Missing = generated.Packets - delivery.Received
		if generated.Packets > 0 {
			delivery.LossPercent = float64(delivery.Missing) / float64(generated.Packets) * 100
		}
		result.Metrics.ReceiverDelivery = &delivery
	}
	result.Validity = "complete"
	if generated.Packets != expected || len(result.Issues) > 0 {
		result.Validity = "partial"
	}
	if result.ReceiverSnapshot == nil {
		result.Validity = "unknown"
	}
	if result.Validity != "complete" {
		result.FailureReason = strings.Join(result.Issues, "; ")
		if result.FailureReason == "" {
			result.FailureReason = "generation incomplete"
		}
		return result, errors.New(result.FailureReason)
	}
	result.Verdict = "PASS"
	if result.Metrics.ReceiverDelivery.LossPercent > c.MaxLossPercent {
		result.Verdict = "FAIL"
		result.FailureReason = fmt.Sprintf("receiver missing %.4f%% exceeds %.4f%%", result.Metrics.ReceiverDelivery.LossPercent, c.MaxLossPercent)
	}
	if !c.CaptureDisabled && result.Metrics.WorstSubscriberLoss > c.MaxLossPercent {
		result.Verdict = "FAIL"
		result.FailureReason += fmt.Sprintf(" worst subscriber missing %.4f%% exceeds %.4f%%", result.Metrics.WorstSubscriberLoss, c.MaxLossPercent)
	}
	if !c.CaptureDisabled && c.MaxP99Latency > 0 && result.Metrics.LatencyP99 > c.MaxP99Latency {
		result.Verdict = "FAIL"
		result.FailureReason += fmt.Sprintf(" p99 latency %s exceeds %s", result.Metrics.LatencyP99, c.MaxP99Latency)
	}
	return result, nil
}

func calculateMetrics(config RunConfig, generated GenerateResult, analyses []Analysis, duration time.Duration) ResultMetrics {
	var analysis Analysis
	if len(analyses) > 0 {
		analysis = analyses[0]
	}
	lost := uint64(0)
	if generated.Packets > analysis.Received {
		lost = generated.Packets - analysis.Received
	}
	lossPercent := 0.0
	if generated.Packets > 0 {
		lossPercent = float64(lost) / float64(generated.Packets) * 100
	}
	subscriberPackets := make([]uint64, len(analyses))
	worst := 0.0
	for index, subscriber := range analyses {
		subscriberPackets[index] = subscriber.Received
		if generated.Packets > subscriber.Received {
			loss := float64(generated.Packets-subscriber.Received) / float64(generated.Packets) * 100
			if loss > worst {
				worst = loss
			}
		}
	}
	seconds := duration.Seconds()
	actualRate := 0.0
	capturedRate := 0.0
	if seconds > 0 {
		actualRate = float64(generated.Packets) / seconds
		capturedRate = float64(analysis.Received) / seconds
	}
	if config.CaptureDisabled {
		lost = 0
		lossPercent = 0
	}
	return ResultMetrics{PacketsSent: generated.Packets, PacketsCaptured: analysis.Received, PacketsLost: lost, LossPercent: lossPercent,
		SubscriberPackets: subscriberPackets, WorstSubscriberLoss: worst, Duplicates: analysis.Duplicates, OutOfOrder: analysis.OutOfOrder,
		ActualPacketsPerSecond: actualRate, CapturedPacketsPerSec: capturedRate, DataRateBitsPerSecond: capturedRate * float64(config.PacketSize) * 8,
		LatencySamples: analysis.LatencySamples, LatencyP50: analysis.LatencyP50, LatencyP95: analysis.LatencyP95, LatencyP99: analysis.LatencyP99, LatencyMax: analysis.LatencyMax,
		GeneratorSaturated: actualRate < float64(config.PacketRate)*0.95}
}

func randomRunID() (uint32, error) {
	var value [4]byte
	if _, err := rand.Read(value[:]); err != nil {
		return 0, fmt.Errorf("generate run ID: %w", err)
	}
	return binary.BigEndian.Uint32(value[:]), nil
}

func waitOrDone(ctx context.Context, duration time.Duration) bool {
	if duration <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
