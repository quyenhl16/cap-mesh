package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultStreamHandshakeTimeout = 5 * time.Second
	defaultDataStallTimeout       = 5 * time.Second
	defaultDataRecoveryTimeout    = 30 * time.Second
	defaultReattachBackoffBase    = 200 * time.Millisecond
	defaultReattachBackoffMax     = 5 * time.Second

	AgentStateDisconnected        = "DISCONNECTED"
	AgentStateNegotiating         = "NEGOTIATING"
	AgentStateReadyCombined       = "READY_COMBINED"
	AgentStatePreparedSplit       = "PREPARED_SPLIT"
	AgentStateReadySplit          = "READY_SPLIT"
	AgentStateDataDown            = "DATA_DOWN"
	AgentStateControlOnlyDegraded = "CONTROL_ONLY_DEGRADED"
)

type barrierKey struct {
	sessionID  string
	sourceID   string
	captureGen uint64
}

type dataPhase4Metrics interface {
	ObserveDataAttachDuration(d time.Duration)
	ObserveDataDownTransition(reason string)
	ObserveDataRecoveryDuration(d time.Duration)
}

type dataSupervisorConfig struct {
	node                 string
	generation           uint64
	controlGen           uint64
	protocol             string
	limits               grpcapi.TransportLimits
	initialGrant         *capmeshv1.DataAttachGrant
	token                string
	sharedConn           *grpc.ClientConn
	dataDialer           func(ctx context.Context, endpoint string) (*grpc.ClientConn, error)
	handshakeTimeout     time.Duration
	dataStallTimeout     time.Duration
	dataRecoveryTimeout  time.Duration
	reattachBackoffBase  time.Duration
	reattachBackoffMax   time.Duration
	onInitialAttachError func(error)
	onRecoveryTimeout    func()
	requestGrant         func(ctx context.Context, req *capmeshv1.RequestDataGrant) (*capmeshv1.DataAttachGrant, error)
}

func (t *AgentTransport) runDataSupervisor(controlGenCtx context.Context, cfg dataSupervisorConfig) {
	defer func() {
		if t.phase4Metrics != nil {
			t.phase4Metrics.ObserveStreamState("data", "split", false)
		}
	}()

	grant := cfg.initialGrant
	initial := true
	var dataDownSince time.Time
	var recoveryDeadline time.Time
	inControlOnly := false
	lastDataGen := uint64(0)
	lastReason := "eof"
	backoff := cfg.reattachBackoffBase
	if backoff <= 0 {
		backoff = defaultReattachBackoffBase
	}
	backoffMax := cfg.reattachBackoffMax
	if backoffMax <= 0 {
		backoffMax = defaultReattachBackoffMax
	}

	var dataMetrics dataPhase4Metrics
	if dm, ok := t.metrics.(dataPhase4Metrics); ok {
		dataMetrics = dm
	}

	for controlGenCtx.Err() == nil {
		if !initial {
			// Check non-resetting DATA_RECOVERY_TIMEOUT deadline (C3 invariant).
			if !inControlOnly && !recoveryDeadline.IsZero() && !time.Now().Before(recoveryDeadline) {
				inControlOnly = true
				t.reporter.setAgentState(cfg.generation, AgentStateControlOnlyDegraded)
				if cfg.onRecoveryTimeout != nil {
					go cfg.onRecoveryTimeout()
				}
			}

			waitDur := backoff
			if inControlOnly {
				waitDur = backoffMax
			} else if !recoveryDeadline.IsZero() {
				if rem := time.Until(recoveryDeadline); rem < waitDur {
					if rem <= 0 {
						continue
					}
					waitDur = rem
				}
			}
			timer := time.NewTimer(waitDur)
			select {
			case <-timer.C:
			case <-controlGenCtx.Done():
				timer.Stop()
				return
			}
			if !inControlOnly && !recoveryDeadline.IsZero() && !time.Now().Before(recoveryDeadline) {
				inControlOnly = true
				t.reporter.setAgentState(cfg.generation, AgentStateControlOnlyDegraded)
				if cfg.onRecoveryTimeout != nil {
					go cfg.onRecoveryTimeout()
				}
			}

			grantCtx, grantCancel := context.WithTimeout(controlGenCtx, cfg.handshakeTimeout)
			fresh, gErr := cfg.requestGrant(grantCtx, &capmeshv1.RequestDataGrant{
				AttachmentId:           cfg.initialGrant.GetAttachmentId(),
				PreviousDataGeneration: lastDataGen,
				Reason:                 lastReason,
			})
			grantCancel()
			if gErr != nil {
				backoff = nextBackoff(backoff, backoffMax)
				continue
			}
			grant = fresh
		}

		attachStarted := time.Now()
		streamCtx, streamCancel := context.WithCancel(controlGenCtx)
		conn, ownsConn, dialErr := openDataConn(streamCtx, cfg, grant.GetDataEndpoint())
		if dialErr != nil {
			streamCancel()
			if initial {
				if cfg.onInitialAttachError != nil {
					cfg.onInitialAttachError(fmt.Errorf("dial ConnectData: %w", dialErr))
				}
				return
			}
			backoff = nextBackoff(backoff, backoffMax)
			continue
		}

		closeDataConn := func() {
			streamCancel()
			if ownsConn && conn != nil {
				_ = conn.Close()
			}
		}

		dataClient := capmeshv1.NewAgentServiceClient(conn)
		maxMsg := int(cfg.limits.MaxEncodedBytes)
		stream, openErr := dataClient.ConnectData(
			AuthContext(streamCtx, cfg.token),
			grpc.MaxCallSendMsgSize(maxMsg),
			grpc.MaxCallRecvMsgSize(maxMsg),
		)
		if openErr != nil {
			closeDataConn()
			if initial {
				if cfg.onInitialAttachError != nil {
					cfg.onInitialAttachError(fmt.Errorf("open ConnectData: %w", openErr))
				}
				return
			}
			backoff = nextBackoff(backoff, backoffMax)
			continue
		}

		// Execute 1-RTT handshake bounded by CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT (5s).
		accepted, hsErr := performDataHandshake(streamCtx, stream, cfg.node, cfg.controlGen, grant, cfg.handshakeTimeout)
		if hsErr != nil {
			closeDataConn()
			if initial {
				if cfg.onInitialAttachError != nil {
					cfg.onInitialAttachError(fmt.Errorf("ConnectData handshake: %w", hsErr))
				}
				return
			}
			if isTerminalAttachError(hsErr) {
				if cfg.onInitialAttachError != nil {
					cfg.onInitialAttachError(fmt.Errorf("ConnectData terminal auth/protocol error: %w", hsErr))
				}
				return
			}
			backoff = nextBackoff(backoff, backoffMax)
			continue
		}
		if dataMetrics != nil {
			dataMetrics.ObserveDataAttachDuration(time.Since(attachStarted))
		}
		if !initial && !dataDownSince.IsZero() && dataMetrics != nil {
			dataMetrics.ObserveDataRecoveryDuration(time.Since(dataDownSince))
		}

		lastDataGen = accepted.GetDataGeneration()
		initial = false
		inControlOnly = false
		dataDownSince = time.Time{}
		recoveryDeadline = time.Time{}
		backoff = cfg.reattachBackoffBase
		if backoff <= 0 {
			backoff = defaultReattachBackoffBase
		}

		t.reporter.setAgentState(cfg.generation, AgentStateReadySplit)
		if t.phase4Metrics != nil {
			t.phase4Metrics.ObserveStreamState("data", "split", true)
		}

		reason := t.pumpDataStream(streamCtx, closeDataConn, stream, cfg, lastDataGen)
		closeDataConn()
		if t.phase4Metrics != nil {
			t.phase4Metrics.ObserveStreamState("data", "split", false)
		}
		if controlGenCtx.Err() != nil {
			return
		}

		// Transition READY_SPLIT -> DATA_DOWN without calling StopAll()!
		lastReason = reason
		dataDownSince = time.Now()
		recoveryDeadline = dataDownSince.Add(cfg.dataRecoveryTimeout)
		t.reporter.enterDataDown(cfg.generation)
		if dataMetrics != nil {
			dataMetrics.ObserveDataDownTransition(reason)
		}
	}
}

func openDataConn(ctx context.Context, cfg dataSupervisorConfig, endpoint string) (*grpc.ClientConn, bool, error) {
	if cfg.dataDialer != nil {
		hsCtx, cancel := context.WithTimeout(ctx, cfg.handshakeTimeout)
		defer cancel()
		c, err := cfg.dataDialer(hsCtx, endpoint)
		if err != nil {
			return nil, false, err
		}
		return c, true, nil
	}
	return cfg.sharedConn, false, nil
}

func performDataHandshake(
	streamCtx context.Context,
	stream capmeshv1.AgentService_ConnectDataClient,
	node string,
	controlGen uint64,
	grant *capmeshv1.DataAttachGrant,
	timeout time.Duration,
) (*capmeshv1.DataAccepted, error) {
	if timeout <= 0 {
		timeout = defaultStreamHandshakeTimeout
	}
	type result struct {
		acc *capmeshv1.DataAccepted
		err error
	}
	ch := make(chan result, 1)
	go func() {
		if err := stream.Send(&capmeshv1.DataClientMessage{
			Attach: &capmeshv1.AttachData{
				Ticket:            grant.GetTicket(),
				AudienceBootId:    grant.GetAudienceBootId(),
				AttachmentId:      grant.GetAttachmentId(),
				ControlGeneration: controlGen,
				DataGeneration:    grant.GetDataGeneration(),
				NodeName:          node,
			},
		}); err != nil {
			ch <- result{err: err}
			return
		}
		msg, err := stream.Recv()
		if err != nil {
			ch <- result{err: err}
			return
		}
		acc := msg.GetAccepted()
		if acc == nil {
			ch <- result{err: errors.New("expected DataAccepted as first ConnectData server message")}
			return
		}
		if acc.GetAttachmentId() != grant.GetAttachmentId() || acc.GetDataGeneration() != grant.GetDataGeneration() {
			ch <- result{err: fmt.Errorf("DataAccepted mismatch: got (%q, %d), want (%q, %d)",
				acc.GetAttachmentId(), acc.GetDataGeneration(), grant.GetAttachmentId(), grant.GetDataGeneration())}
			return
		}
		ch <- result{acc: acc}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.acc, res.err
	case <-timer.C:
		return nil, status.Error(codes.DeadlineExceeded, "ConnectData handshake timed out waiting for DataAccepted")
	case <-streamCtx.Done():
		return nil, streamCtx.Err()
	}
}

func (t *AgentTransport) pumpDataStream(
	streamCtx context.Context,
	abortConn func(),
	stream capmeshv1.AgentService_ConnectDataClient,
	cfg dataSupervisorConfig,
	dataGen uint64,
) string {
	var tracker sendTracker
	var stallTripped atomic.Bool
	wdDone := make(chan struct{})
	stallTimeout := cfg.dataStallTimeout
	if stallTimeout == 0 {
		stallTimeout = defaultDataStallTimeout
	}
	if stallTimeout > 0 {
		checkInterval := stallTimeout / 5
		if checkInterval < 10*time.Millisecond {
			checkInterval = 10 * time.Millisecond
		}
		if checkInterval > 500*time.Millisecond {
			checkInterval = 500 * time.Millisecond
		}
		go func() {
			defer close(wdDone)
			ticker := time.NewTicker(checkInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if tracker.inProgress.Load() {
						started := tracker.startedAt.Load()
						if started > 0 && time.Since(time.Unix(0, started)) >= stallTimeout {
							stallTripped.Store(true)
							abortConn()
							return
						}
					}
				case <-streamCtx.Done():
					return
				}
			}
		}()
	} else {
		close(wdDone)
	}

	recvErrs := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				recvErrs <- err
				return
			}
			if ack := msg.GetBarrierAck(); ack != nil {
				t.reporter.ackInflightBarrier(ack.GetSessionId(), ack.GetSourceId(), ack.GetCaptureGeneration())
			}
		}
	}()

	sendData := func(msgType string, msg *capmeshv1.DataClientMessage) error {
		started := time.Now()
		tracker.startedAt.Store(started.UnixNano())
		tracker.inProgress.Store(true)
		err := stream.Send(msg)
		tracker.inProgress.Store(false)
		if t.metrics != nil {
			t.metrics.ObserveTransportSend(msgType, time.Since(started), err)
		}
		return err
	}

	classifyReason := func(err error) string {
		if stallTripped.Load() {
			return "stall_timeout"
		}
		if err == nil || errors.Is(err, io.EOF) {
			return "eof"
		}
		return "rpc_error"
	}

	var sentBatchCount uint64
	for {
		select {
		case entry := <-t.reporter.outbound:
			if entry.kind == outboundKindDrainMarker {
				t.reporter.ReleaseMarkerSlot()
				t.reporter.observeQueue()
				if entry.generation != cfg.generation || entry.marker == nil {
					continue
				}
				m := entry.marker
				if drops := t.reporter.SourceDroppedPackets(m.GetSessionId(), m.GetSourceId(), entry.captureGen); drops > m.DroppedPackets {
					m.DroppedPackets = drops
				}
				t.reporter.ClearSourceState(m.GetSessionId(), m.GetSourceId(), entry.captureGen)
				bKey := barrierKey{sessionID: m.GetSessionId(), sourceID: m.GetSourceId(), captureGen: m.GetCaptureGeneration()}
				t.reporter.trackInflightBarrier(bKey, m)
				if err := sendData("source_barrier", &capmeshv1.DataClientMessage{
					Barrier: &capmeshv1.SourceBarrier{
						SessionId:         m.GetSessionId(),
						SourceId:          m.GetSourceId(),
						CommandId:         m.GetCommandId(),
						CaptureGeneration: m.GetCaptureGeneration(),
						DataGeneration:    dataGen,
						DroppedPackets:    m.GetDroppedPackets(),
					},
				}); err != nil {
					return classifyReason(err)
				}
				continue
			}

			t.reporter.releaseDataSlot()
			t.reporter.observeQueue()
			if entry.generation != cfg.generation {
				if t.reporter.metrics != nil {
					t.reporter.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
				}
				t.reporter.recordDrop("generation_discard", len(entry.batch.Packets))
				continue
			}
			key := sourceKey{sessionID: entry.batch.SessionID, sourceID: entry.batch.Source.ID}
			if t.reporter.isSourceFailed(cfg.generation, key, entry.captureGen) {
				t.reporter.recordDrop("source_failed", len(entry.batch.Packets))
				continue
			}

			sentBatchCount++
			sampled := sentBatchCount%agentTransportSampleEvery == 1
			var packStarted time.Time
			if sampled {
				packStarted = time.Now()
			}
			msg, msgType, encodedSize, encodeErr := encodeDataBatch(entry.batch, cfg.protocol, cfg.limits)
			var packDuration time.Duration
			if sampled {
				packDuration = time.Since(packStarted)
			}
			if encodeErr != nil {
				if t.transportMetrics != nil {
					t.transportMetrics.ObserveTransportError("encode", string(grpcapi.TransportErrorReason(encodeErr)))
					t.transportMetrics.ObserveTransportSourceFailure()
				}
				t.reporter.recordDrop("encode_error", len(entry.batch.Packets))
				handledByWatcher := t.reporter.failSource(cfg.generation, key, entry.captureGen, encodeErr)
				if !handledByWatcher {
					_ = t.reporter.SendStatusEvent(context.Background(), ports.CaptureStatusEvent{
						SessionID:         entry.batch.SessionID,
						SourceID:          entry.batch.Source.ID,
						State:             "FAILED",
						Error:             encodeErr.Error(),
						CaptureGeneration: entry.captureGen,
					})
				}
				continue
			}
			if err := sendData(msgType, msg); err != nil {
				t.reporter.recordDrop("inflight_send_error", len(entry.batch.Packets))
				return classifyReason(err)
			}
			if t.transportMetrics != nil {
				t.transportMetrics.ObserveTransportBatchSent(cfg.protocol, len(entry.batch.Packets), encodedSize, packDuration, sampled)
			}
		case err := <-recvErrs:
			return classifyReason(err)
		case <-streamCtx.Done():
			<-wdDone
			return classifyReason(streamCtx.Err())
		}
	}
}

func encodeDataBatch(batch domainBatch, protocol string, limits grpcapi.TransportLimits) (*capmeshv1.DataClientMessage, string, int, error) {
	var msg *capmeshv1.DataClientMessage
	var msgType string
	if protocol == grpcapi.ProtocolV2 {
		packed, _, err := grpcapi.PackPacketBatch(batch, limits)
		if err != nil {
			return nil, "", 0, err
		}
		msg = &capmeshv1.DataClientMessage{PackedBatch: packed}
		msgType = "packed_batch"
	} else {
		if _, err := grpcapi.ValidateDomainBatch(batch, limits, false); err != nil {
			return nil, "", 0, err
		}
		msg = &capmeshv1.DataClientMessage{Batch: grpcapi.PacketBatchToProto(batch)}
		msgType = "batch"
	}
	size, err := grpcapi.ValidateEncodedMessageSize(msg, limits)
	if err != nil {
		return nil, "", size, err
	}
	return msg, msgType, size, nil
}

func isTerminalAttachError(err error) bool {
	code := status.Code(err)
	return code == codes.Unauthenticated
}

func nextBackoff(cur, maxDur time.Duration) time.Duration {
	if cur <= 0 {
		return defaultReattachBackoffBase
	}
	next := cur * 2
	if next > maxDur {
		return maxDur
	}
	return next
}

// inflightBarrierSet tracks unacknowledged SourceBarriers for SIGTERM drain (Rv3-19a)
// and abort-on-DATA_DOWN fast completion (Rv3-24).
type inflightBarrierSet struct {
	mu      sync.Mutex
	items   map[barrierKey]*capmeshv1.CaptureStatus
	waiters []chan struct{}
}

func newInflightBarrierSet() *inflightBarrierSet {
	return &inflightBarrierSet{items: make(map[barrierKey]*capmeshv1.CaptureStatus)}
}

func (s *inflightBarrierSet) add(k barrierKey, st *capmeshv1.CaptureStatus) {
	s.mu.Lock()
	s.items[k] = st
	s.mu.Unlock()
}

func (s *inflightBarrierSet) remove(k barrierKey) {
	s.mu.Lock()
	delete(s.items, k)
	if len(s.items) == 0 {
		s.notifyLocked()
	}
	s.mu.Unlock()
}

func (s *inflightBarrierSet) drainAll() []*capmeshv1.CaptureStatus {
	s.mu.Lock()
	out := make([]*capmeshv1.CaptureStatus, 0, len(s.items))
	for k, st := range s.items {
		out = append(out, st)
		delete(s.items, k)
	}
	s.notifyLocked()
	s.mu.Unlock()
	return out
}

func (s *inflightBarrierSet) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items)
}

func (s *inflightBarrierSet) waitZero(ctx context.Context) error {
	for {
		s.mu.Lock()
		if len(s.items) == 0 {
			s.mu.Unlock()
			return nil
		}
		ch := make(chan struct{})
		s.waiters = append(s.waiters, ch)
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *inflightBarrierSet) notifyLocked() {
	for _, ch := range s.waiters {
		close(ch)
	}
	s.waiters = nil
}
