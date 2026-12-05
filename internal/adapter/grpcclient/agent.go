package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
)

const agentTransportSampleEvery = 64

type sourceKey struct {
	sessionID string
	sourceID  string
}

type queuedBatch struct {
	batch      domain.PacketBatch
	generation uint64
	captureGen uint64
}

type queuedStatus struct {
	generation uint64
	message    *capmeshv1.AgentMessage
}

type sourceWatcher struct {
	captureGen uint64
	errs       chan error
}

type agentTransportMetrics interface {
	ObserveTransportProtocol(protocol string)
	ResetTransportProtocol()
	ObserveTransportBatchSent(protocol string, packets int, encodedBytes int, packDuration time.Duration, sampled bool)
	ObserveTransportError(stage, reason string)
	ObserveTransportDrop(reason string, packets int)
	ObserveTransportSourceFailure()
}

type Reporter struct {
	mu               sync.RWMutex
	connected        bool
	generation       uint64
	nextCaptureGen   uint64
	protocol         string
	protocolLocked   bool
	limits           grpcapi.TransportLimits
	outbound         chan queuedBatch
	statuses         chan queuedStatus
	watchers         map[sourceKey]*sourceWatcher
	failedSources    map[sourceKey]uint64
	metrics          interface {
		ObserveOutboundQueue(int, int)
		ObserveOutboundDiscard(int)
	}
	transportMetrics agentTransportMetrics
}

func NewReporter(queueSize int) *Reporter {
	if queueSize < 1 {
		queueSize = 1
	}
	statusCap := queueSize
	if statusCap < 256 {
		statusCap = 256
	}
	return &Reporter{
		protocol:      grpcapi.ProtocolV1,
		limits:        grpcapi.DefaultTransportLimits(),
		outbound:      make(chan queuedBatch, queueSize),
		statuses:      make(chan queuedStatus, statusCap),
		watchers:      make(map[sourceKey]*sourceWatcher),
		failedSources: make(map[sourceKey]uint64),
	}
}

func (r *Reporter) SetMetrics(metrics interface {
	ObserveOutboundQueue(int, int)
	ObserveOutboundDiscard(int)
}) {
	r.metrics = metrics
	if tm, ok := metrics.(agentTransportMetrics); ok {
		r.transportMetrics = tm
	}
	if metrics != nil {
		metrics.ObserveOutboundQueue(len(r.outbound), cap(r.outbound))
	}
}

func (r *Reporter) NegotiatedProtocol() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.protocol
}

func (r *Reporter) NegotiatedLimits() grpcapi.TransportLimits {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.limits
}

// WatchSourceErrors registers a bounded non-blocking error sink for one active
// capture source generation. Stale events from an older generation never affect
// a restarted source with the same session/source ID.
func (r *Reporter) WatchSourceErrors(sessionID, sourceID string) (uint64, <-chan error, func()) {
	key := sourceKey{sessionID: sessionID, sourceID: sourceID}
	ch := make(chan error, 1)
	r.mu.Lock()
	r.nextCaptureGen++
	captureGen := r.nextCaptureGen
	r.watchers[key] = &sourceWatcher{captureGen: captureGen, errs: ch}
	delete(r.failedSources, key)
	r.mu.Unlock()
	return captureGen, ch, func() {
		r.mu.Lock()
		if current := r.watchers[key]; current != nil && current.captureGen == captureGen {
			delete(r.watchers, key)
		}
		if failedGen, exists := r.failedSources[key]; exists && failedGen == captureGen {
			delete(r.failedSources, key)
		}
		r.mu.Unlock()
	}
}

func (r *Reporter) ValidateSourceLimits(maxPackets, maxBytes int, source domain.CaptureSource) error {
	r.mu.RLock()
	limits := r.limits
	r.mu.RUnlock()
	if err := grpcapi.ValidateBatchConfigAgainstLimits(maxPackets, maxBytes, limits); err != nil {
		return err
	}
	return grpcapi.ValidateSourceMetadata(source)
}

func (r *Reporter) SendBatch(ctx context.Context, batch domain.PacketBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := sourceKey{sessionID: batch.SessionID, sourceID: batch.Source.ID}
	r.mu.RLock()
	connected := r.connected
	generation := r.generation
	protocol := r.protocol
	limits := r.limits
	var captureGen uint64
	if watcher := r.watchers[key]; watcher != nil {
		captureGen = watcher.captureGen
	}
	failedGen, failed := r.failedSources[key]
	r.mu.RUnlock()

	if !connected {
		return ports.ErrUnavailable
	}
	if failed && failedGen == captureGen {
		if r.transportMetrics != nil {
			r.transportMetrics.ObserveTransportDrop("source_failed", len(batch.Packets))
		}
		return ports.ErrUnavailable
	}

	// Pre-enqueue metadata validation without packing or marshaling payload bytes.
	requireUniformLinkType := protocol == grpcapi.ProtocolV2
	if _, err := grpcapi.ValidateDomainBatch(batch, limits, requireUniformLinkType); err != nil {
		if r.transportMetrics != nil {
			r.transportMetrics.ObserveTransportError("pre_enqueue", string(grpcapi.TransportErrorReason(err)))
			r.transportMetrics.ObserveTransportDrop("invalid_metadata", len(batch.Packets))
		}
		r.markSourceFailed(generation, key, captureGen)
		return err
	}

	if len(r.outbound) == cap(r.outbound) {
		return ports.ErrQueueFull
	}
	entry := queuedBatch{batch: batch, generation: generation, captureGen: captureGen}
	select {
	case r.outbound <- entry:
		r.observeQueue()
		return nil
	default:
		return ports.ErrQueueFull
	}
}

func (r *Reporter) SendStatus(ctx context.Context, sessionID, sourceID, state, message string) error {
	r.mu.RLock()
	connected := r.connected
	generation := r.generation
	r.mu.RUnlock()
	if !connected {
		return ports.ErrUnavailable
	}
	item := queuedStatus{
		generation: generation,
		message: &capmeshv1.AgentMessage{
			Status: &capmeshv1.CaptureStatus{
				SessionId: sessionID,
				SourceId:  sourceID,
				State:     state,
				Error:     message,
			},
		},
	}
	select {
	case r.statuses <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Reporter) observeQueue() {
	if r.metrics != nil {
		r.metrics.ObserveOutboundQueue(len(r.outbound), cap(r.outbound))
	}
}

func (r *Reporter) setConnected(value bool) {
	if value {
		r.beginConnection(grpcapi.DefaultTransportLimits())
		return
	}
	r.mu.RLock()
	gen := r.generation
	r.mu.RUnlock()
	r.endConnection(gen)
}

func (r *Reporter) beginConnection(localLimits grpcapi.TransportLimits) uint64 {
	r.mu.Lock()
	r.generation++
	gen := r.generation
	r.connected = true
	r.protocol = grpcapi.ProtocolV1
	r.protocolLocked = false
	r.limits = grpcapi.IntersectTransportLimits(localLimits, grpcapi.LegacyTransportLimits())
	clear(r.failedSources)
	r.mu.Unlock()
	return gen
}

func (r *Reporter) completeNegotiation(generation uint64, protocol string, limits grpcapi.TransportLimits) {
	r.mu.Lock()
	if r.generation == generation {
		r.protocol = protocol
		r.protocolLocked = true
		r.limits = limits
	}
	r.mu.Unlock()
	if r.transportMetrics != nil {
		r.transportMetrics.ObserveTransportProtocol(protocol)
	}
}

func (r *Reporter) endConnection(generation uint64) {
	r.mu.Lock()
	if r.generation != generation {
		r.mu.Unlock()
		return
	}
	r.connected = false
	r.protocol = grpcapi.ProtocolV1
	r.protocolLocked = false
	r.limits = grpcapi.DefaultTransportLimits()
	clear(r.failedSources)
	r.mu.Unlock()

	if r.transportMetrics != nil {
		r.transportMetrics.ResetTransportProtocol()
	}
	for {
		select {
		case entry := <-r.outbound:
			if r.metrics != nil {
				r.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
			}
			r.observeQueue()
		default:
			goto drainStatuses
		}
	}
drainStatuses:
	for {
		select {
		case <-r.statuses:
		default:
			return
		}
	}
}

func (r *Reporter) markSourceFailed(generation uint64, key sourceKey, captureGen uint64) {
	r.mu.Lock()
	if r.generation == generation {
		r.failedSources[key] = captureGen
	}
	r.mu.Unlock()
}

func (r *Reporter) isSourceFailed(generation uint64, key sourceKey, captureGen uint64) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.generation != generation {
		return false
	}
	failedGen, exists := r.failedSources[key]
	return exists && failedGen == captureGen
}

// failSource marks the source failed for the active capture generation and
// delivers the first error non-blockingly to the application watcher. Returns
// true if a watcher was registered to handle CaptureStatus FAILED.
func (r *Reporter) failSource(generation uint64, key sourceKey, captureGen uint64, err error) bool {
	r.mu.Lock()
	if r.generation != generation {
		r.mu.Unlock()
		return false
	}
	if prevGen, exists := r.failedSources[key]; exists && prevGen == captureGen {
		r.mu.Unlock()
		return true
	}
	r.failedSources[key] = captureGen
	watcher := r.watchers[key]
	matched := watcher != nil && watcher.captureGen == captureGen
	r.mu.Unlock()

	if matched {
		select {
		case watcher.errs <- err:
		default:
		}
		return true
	}
	return false
}

type AgentTransport struct {
	client           capmeshv1.AgentServiceClient
	reporter         *Reporter
	token            string
	protocolMode     string
	limits           grpcapi.TransportLimits
	metrics          interface {
		ObserveTransportSend(string, time.Duration, error)
	}
	transportMetrics agentTransportMetrics
}

func NewAgentTransport(connection *grpc.ClientConn, reporter *Reporter, token string) *AgentTransport {
	return &AgentTransport{
		client:       capmeshv1.NewAgentServiceClient(connection),
		reporter:     reporter,
		token:        token,
		protocolMode: grpcapi.ProtocolAuto,
		limits:       grpcapi.DefaultTransportLimits(),
	}
}

func (t *AgentTransport) SetProtocolMode(mode string) error {
	parsed, err := grpcapi.ParseAgentTransportProtocol(mode)
	if err != nil {
		return err
	}
	t.protocolMode = parsed
	return nil
}

func (t *AgentTransport) SetLimits(limits grpcapi.TransportLimits) {
	t.limits = limits
}

func (t *AgentTransport) SetMetrics(metrics interface {
	ObserveTransportSend(string, time.Duration, error)
}) {
	t.metrics = metrics
	if tm, ok := metrics.(agentTransportMetrics); ok {
		t.transportMetrics = tm
	}
}

func (t *AgentTransport) send(stream capmeshv1.AgentService_ConnectClient, messageType string, message *capmeshv1.AgentMessage) error {
	started := time.Now()
	err := stream.Send(message)
	if t.metrics != nil {
		t.metrics.ObserveTransportSend(messageType, time.Since(started), err)
	}
	return err
}

func (t *AgentTransport) Connect(ctx context.Context, node string, interfaces map[string]string, handle func(*capmeshv1.AgentCommand) error) error {
	supported, err := grpcapi.SupportedProtocolsForMode(t.protocolMode)
	if err != nil {
		return err
	}
	limits := grpcapi.IntersectTransportLimits(t.limits, t.limits)
	maxMsg := int(limits.MaxEncodedBytes)
	stream, err := t.client.Connect(
		AuthContext(ctx, t.token),
		grpc.MaxCallSendMsgSize(maxMsg),
		grpc.MaxCallRecvMsgSize(maxMsg),
	)
	if err != nil {
		return err
	}
	if err := t.send(stream, "register", &capmeshv1.AgentMessage{
		Register: &capmeshv1.RegisterAgent{
			NodeName:           node,
			Interfaces:         interfaces,
			SupportedProtocols: supported,
			Limits:             grpcapi.TransportLimitsToProto(limits),
		},
	}); err != nil {
		return err
	}
	generation := t.reporter.beginConnection(limits)
	defer t.reporter.endConnection(generation)

	incoming := make(chan *capmeshv1.AgentCommand)
	receiveErrors := make(chan error, 1)
	go func() {
		for {
			command, err := stream.Recv()
			if err != nil {
				receiveErrors <- err
				return
			}
			select {
			case incoming <- command:
			case <-ctx.Done():
				return
			}
		}
	}()

	protocolLocked := false
	activeProtocol := grpcapi.ProtocolV1
	activeLimits := grpcapi.IntersectTransportLimits(limits, grpcapi.LegacyTransportLimits())
	var sentBatchCount uint64

	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()

	for {
		// Prioritize pending control status messages over data batches so
		// CaptureStatus FAILED/STOPPED cannot be starved behind full data queues.
		select {
		case statusItem := <-t.reporter.statuses:
			if statusItem.generation != generation {
				continue
			}
			if err := t.send(stream, "status", statusItem.message); err != nil {
				return err
			}
			continue
		default:
		}

		var batchCh <-chan queuedBatch
		if protocolLocked {
			batchCh = t.reporter.outbound
		}

		select {
		case statusItem := <-t.reporter.statuses:
			if statusItem.generation != generation {
				continue
			}
			if err := t.send(stream, "status", statusItem.message); err != nil {
				return err
			}
		case entry := <-batchCh:
			t.reporter.observeQueue()
			if entry.generation != generation {
				if t.reporter.metrics != nil {
					t.reporter.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
				}
				continue
			}
			key := sourceKey{sessionID: entry.batch.SessionID, sourceID: entry.batch.Source.ID}
			if t.reporter.isSourceFailed(generation, key, entry.captureGen) {
				if t.transportMetrics != nil {
					t.transportMetrics.ObserveTransportDrop("source_failed", len(entry.batch.Packets))
				}
				continue
			}

			sentBatchCount++
			sampled := sentBatchCount%agentTransportSampleEvery == 1
			var packStarted time.Time
			if sampled {
				packStarted = time.Now()
			}
			msg, msgType, encodedSize, encodeErr := encodeAgentBatch(entry.batch, activeProtocol, activeLimits)
			var packDuration time.Duration
			if sampled {
				packDuration = time.Since(packStarted)
			}
			if encodeErr != nil {
				if t.transportMetrics != nil {
					t.transportMetrics.ObserveTransportError("encode", string(grpcapi.TransportErrorReason(encodeErr)))
					t.transportMetrics.ObserveTransportDrop("encode_error", len(entry.batch.Packets))
					t.transportMetrics.ObserveTransportSourceFailure()
				}
				handledByWatcher := t.reporter.failSource(generation, key, entry.captureGen, encodeErr)
				if !handledByWatcher {
					// Send FAILED directly on stream without blocking on queue.
					_ = t.send(stream, "status", &capmeshv1.AgentMessage{
						Status: &capmeshv1.CaptureStatus{
							SessionId: entry.batch.SessionID,
							SourceId:  entry.batch.Source.ID,
							State:     "FAILED",
							Error:     encodeErr.Error(),
						},
					})
				}
				continue
			}
			if err := t.send(stream, msgType, msg); err != nil {
				if t.transportMetrics != nil {
					t.transportMetrics.ObserveTransportDrop("inflight_send_error", len(entry.batch.Packets))
				}
				return err
			}
			if t.transportMetrics != nil {
				t.transportMetrics.ObserveTransportBatchSent(activeProtocol, len(entry.batch.Packets), encodedSize, packDuration, sampled)
			}
		case command := <-incoming:
			if neg := command.GetTransportNegotiation(); neg != nil {
				if protocolLocked {
					return fmt.Errorf("transport negotiation error: unexpected late or duplicate ack for %q", neg.GetProtocol())
				}
				selected := neg.GetProtocol()
				if !containsString(supported, selected) {
					return fmt.Errorf("transport negotiation error: server selected unsupported protocol %q", selected)
				}
				activeProtocol = selected
				activeLimits = grpcapi.IntersectTransportLimits(limits, grpcapi.TransportLimitsFromProto(neg.GetLimits()))
				protocolLocked = true
				t.reporter.completeNegotiation(generation, activeProtocol, activeLimits)
				if command.GetStart() == nil && command.GetStop() == nil {
					continue
				}
			}
			if command.GetStart() != nil && !protocolLocked {
				// Legacy server started capture without sending TransportNegotiation.
				// Lock this connection to v1 with legacy limits until disconnect.
				activeProtocol = grpcapi.ProtocolV1
				activeLimits = grpcapi.IntersectTransportLimits(limits, grpcapi.LegacyTransportLimits())
				protocolLocked = true
				t.reporter.completeNegotiation(generation, activeProtocol, activeLimits)
			}
			if err := handle(command); err != nil {
				if start := command.GetStart(); start != nil {
					if sendErr := t.send(stream, "status", &capmeshv1.AgentMessage{
						Status: &capmeshv1.CaptureStatus{
							SessionId: start.GetSessionId(),
							SourceId:  start.GetSource().GetId(),
							State:     "FAILED",
							Error:     err.Error(),
						},
					}); sendErr != nil {
						return sendErr
					}
				}
			}
		case <-heartbeat.C:
			if err := t.send(stream, "heartbeat", &capmeshv1.AgentMessage{Heartbeat: &capmeshv1.Heartbeat{TimestampNs: time.Now().UnixNano()}}); err != nil {
				return err
			}
		case err := <-receiveErrors:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func encodeAgentBatch(batch domain.PacketBatch, protocol string, limits grpcapi.TransportLimits) (*capmeshv1.AgentMessage, string, int, error) {
	var msg *capmeshv1.AgentMessage
	var msgType string
	if protocol == grpcapi.ProtocolV2 {
		packed, _, err := grpcapi.PackPacketBatch(batch, limits)
		if err != nil {
			return nil, "", 0, err
		}
		msg = &capmeshv1.AgentMessage{PackedBatch: packed}
		msgType = "packed_batch"
	} else {
		if _, err := grpcapi.ValidateDomainBatch(batch, limits, false); err != nil {
			return nil, "", 0, err
		}
		msg = &capmeshv1.AgentMessage{Batch: grpcapi.PacketBatchToProto(batch)}
		msgType = "batch"
	}
	size, err := grpcapi.ValidateEncodedMessageSize(msg, limits)
	if err != nil {
		return nil, "", size, err
	}
	return msg, msgType, size, nil
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}
