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
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type domainBatch = domain.PacketBatch

const (
	agentTransportSampleEvery    = 64
	defaultHeartbeatInterval     = 10 * time.Second
	defaultControlSendTimeout    = 2 * time.Second
	defaultSenderStallTimeout    = 30 * time.Second
	defaultStatusQueueSize       = 256
	maxTrackedHeartbeatSequences = 64
)

var (
	errQueueFullDropped = fmt.Errorf("%w: %w", ports.ErrBatchDropped, ports.ErrQueueFull)
	errDataDownDropped  = fmt.Errorf("%w: data_down", ports.ErrBatchDropped)
)

type sourceKey struct {
	sessionID string
	sourceID  string
}

type outboundKind uint8

const (
	outboundKindBatch outboundKind = iota + 1
	outboundKindDrainMarker
)

type outboundItem struct {
	kind       outboundKind
	generation uint64
	captureGen uint64
	batch      domain.PacketBatch
	marker     *capmeshv1.CaptureStatus
}

type queuedStatus struct {
	generation uint64
	message    *capmeshv1.AgentMessage
}

type sourceWatcher struct {
	captureGen uint64
	errs       chan error
}

type sourceStatusState struct {
	captureGen      uint64
	droppedPackets  atomic.Uint64
	runningPending  bool
	runningCmdID    string
	degradedPending bool
	degradedSent    uint64
	terminalPending *capmeshv1.CaptureStatus
}

type agentTransportMetrics interface {
	ObserveTransportProtocol(protocol string)
	ResetTransportProtocol()
	ObserveTransportBatchSent(protocol string, packets int, encodedBytes int, packDuration time.Duration, sampled bool)
	ObserveTransportError(stage, reason string)
	ObserveTransportDrop(reason string, packets int)
	ObserveTransportSourceFailure()
}

type agentPhase4Metrics interface {
	ObserveStreamState(stream, mode string, up bool)
	ObserveHeartbeatRTT(mode string, rtt time.Duration)
	ObserveActiveCaptures(count int)
	ObserveControlStatusCoalesced()
	ObserveOutboundDropByReason(reason string, packets int)
}

// ReporterConfig controls bounded queues, dual semaphores, and timeouts on Reporter.
type ReporterConfig struct {
	OutboundQueueSize  int
	MaxActiveCaptures  int
	StatusQueueSize    int
	ControlSendTimeout time.Duration
}

// Reporter buffers outbound PacketBatches and drain markers using independent
// dataSlots and markerSlots semaphores (Rv3-24, Rv3-33) plus non-blocking
// status coalescing via statusWake (Rv3-25, Rv3-35).
type Reporter struct {
	mu                 sync.RWMutex
	connected          bool
	generation         uint64
	nextCaptureGen     uint64
	protocol           string
	protocolLocked     bool
	streamMode         string
	agentState         string
	limits             grpcapi.TransportLimits
	acceptedFeatures   map[string]struct{}
	serverBootID       string
	controlGeneration  uint64
	dataCap            int
	maxActiveCaptures  int
	controlSendTimeout time.Duration
	outbound           chan outboundItem
	dataSlots          chan struct{}
	markerSlots        chan struct{}
	activeCaptures     atomic.Int64
	inflightBarriers   *inflightBarrierSet
	statuses           chan queuedStatus
	statusWake         chan struct{}
	watchers           map[sourceKey]*sourceWatcher
	failedSources      map[sourceKey]uint64
	sourceStates       map[sourceKey]*sourceStatusState
	sessionPending     map[string]*capmeshv1.CaptureStatus
	metrics            interface {
		ObserveOutboundQueue(int, int)
		ObserveOutboundDiscard(int)
	}
	transportMetrics agentTransportMetrics
	phase4Metrics    agentPhase4Metrics
}

var (
	_ ports.AgentReporter          = (*Reporter)(nil)
	_ ports.SourceErrorObserver    = (*Reporter)(nil)
	_ ports.AgentLifecycleReporter = (*Reporter)(nil)
)

// NewReporter constructs a Reporter with the given data batch capacity and
// Phase 4A defaults (MaxActiveCaptures=256, StatusQueueSize>=256, ControlSendTimeout=2s).
func NewReporter(queueSize int) *Reporter {
	return NewReporterWithConfig(ReporterConfig{
		OutboundQueueSize:  queueSize,
		MaxActiveCaptures:  grpcapi.DefaultMaxActiveCaptures,
		StatusQueueSize:    max(queueSize, defaultStatusQueueSize),
		ControlSendTimeout: defaultControlSendTimeout,
	})
}

// NewReporterWithConfig constructs a Reporter with explicit Phase 4A sizing.
func NewReporterWithConfig(cfg ReporterConfig) *Reporter {
	if cfg.OutboundQueueSize < 1 {
		cfg.OutboundQueueSize = 1
	}
	if cfg.MaxActiveCaptures < 1 {
		cfg.MaxActiveCaptures = grpcapi.DefaultMaxActiveCaptures
	}
	if cfg.StatusQueueSize < 1 {
		cfg.StatusQueueSize = defaultStatusQueueSize
	}
	if cfg.ControlSendTimeout <= 0 {
		cfg.ControlSendTimeout = defaultControlSendTimeout
	}
	return &Reporter{
		protocol:           grpcapi.ProtocolV1,
		streamMode:         grpcapi.StreamModeCombined,
		agentState:         AgentStateDisconnected,
		limits:             grpcapi.DefaultTransportLimits(),
		acceptedFeatures:   make(map[string]struct{}),
		dataCap:            cfg.OutboundQueueSize,
		maxActiveCaptures:  cfg.MaxActiveCaptures,
		controlSendTimeout: cfg.ControlSendTimeout,
		outbound:           make(chan outboundItem, cfg.OutboundQueueSize+cfg.MaxActiveCaptures),
		dataSlots:          make(chan struct{}, cfg.OutboundQueueSize),
		markerSlots:        make(chan struct{}, cfg.MaxActiveCaptures),
		inflightBarriers:   newInflightBarrierSet(),
		statuses:           make(chan queuedStatus, cfg.StatusQueueSize),
		statusWake:         make(chan struct{}, 1),
		watchers:           make(map[sourceKey]*sourceWatcher),
		failedSources:      make(map[sourceKey]uint64),
		sourceStates:       make(map[sourceKey]*sourceStatusState),
		sessionPending:     make(map[string]*capmeshv1.CaptureStatus),
	}
}

func (r *Reporter) MaxActiveCaptures() int { return r.maxActiveCaptures }
func (r *Reporter) ActiveCaptures() int    { return int(r.activeCaptures.Load()) }

func (r *Reporter) SetMetrics(metrics interface {
	ObserveOutboundQueue(int, int)
	ObserveOutboundDiscard(int)
}) {
	r.metrics = metrics
	if tm, ok := metrics.(agentTransportMetrics); ok {
		r.transportMetrics = tm
	}
	if pm, ok := metrics.(agentPhase4Metrics); ok {
		r.phase4Metrics = pm
		pm.ObserveActiveCaptures(int(r.activeCaptures.Load()))
	}
	if metrics != nil {
		metrics.ObserveOutboundQueue(len(r.dataSlots), r.dataCap)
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

func (r *Reporter) HasFeature(feature string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.acceptedFeatures[feature]
	return ok
}

func (r *Reporter) ServerBootID() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.serverBootID
}

func (r *Reporter) ControlGeneration() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.controlGeneration
}

func (r *Reporter) StreamMode() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.streamMode == "" {
		return grpcapi.StreamModeCombined
	}
	return r.streamMode
}

func (r *Reporter) AgentState() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.agentState
}

func (r *Reporter) IsDataDown() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.agentState == AgentStateDataDown
}

func (r *Reporter) IsControlOnlyDegraded() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.agentState == AgentStateControlOnlyDegraded
}

func (r *Reporter) InflightBarriers() int {
	return r.inflightBarriers.count()
}

// WaitInflightBarriers blocks until all SourceBarriers sent on ConnectData have
// been acknowledged by SourceBarrierAck, used during graceful SIGTERM (Rv3-19a).
func (r *Reporter) WaitInflightBarriers(ctx context.Context) error {
	return r.inflightBarriers.waitZero(ctx)
}

func (r *Reporter) trackInflightBarrier(k barrierKey, st *capmeshv1.CaptureStatus) {
	r.inflightBarriers.add(k, st)
}

func (r *Reporter) ackInflightBarrier(sessionID, sourceID string, captureGen uint64) {
	r.inflightBarriers.remove(barrierKey{sessionID: sessionID, sourceID: sourceID, captureGen: captureGen})
}

func (r *Reporter) setAgentState(generation uint64, state string) {
	r.mu.Lock()
	if r.generation == generation {
		r.agentState = state
	}
	r.mu.Unlock()
}

// enterDataDown transitions a split connection into DATA_DOWN, discards queued
// data batches (returning dataSlots), releases queued markerSlots, and emits
// STOPPED(data_barrier_aborted=true) immediately over Connect for every discarded
// or unacknowledged barrier so server drainTracker finishes without waiting 5s (Rv3-24).
func (r *Reporter) enterDataDown(generation uint64) {
	r.mu.Lock()
	if r.generation != generation || !r.connected {
		r.mu.Unlock()
		return
	}
	r.agentState = AgentStateDataDown
	r.mu.Unlock()

	var aborted []*capmeshv1.CaptureStatus
	for {
		select {
		case entry := <-r.outbound:
			if entry.kind == outboundKindDrainMarker {
				r.ReleaseMarkerSlot()
				if entry.generation == generation && entry.marker != nil {
					aborted = append(aborted, entry.marker)
				}
			} else {
				r.releaseDataSlot()
				if r.metrics != nil {
					r.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
				}
				r.recordDrop("generation_discard", len(entry.batch.Packets))
			}
			r.observeQueue()
		default:
			goto flushInflight
		}
	}
flushInflight:
	aborted = append(aborted, r.inflightBarriers.drainAll()...)
	for _, st := range aborted {
		if st == nil {
			continue
		}
		drops := st.GetDroppedPackets()
		if cur := r.SourceDroppedPackets(st.GetSessionId(), st.GetSourceId(), st.GetCaptureGeneration()); cur > drops {
			drops = cur
		}
		_ = r.SendStatusEvent(context.Background(), ports.CaptureStatusEvent{
			SessionID:          st.GetSessionId(),
			SourceID:           st.GetSourceId(),
			State:              "STOPPED",
			CommandID:          st.GetCommandId(),
			CaptureGeneration:  st.GetCaptureGeneration(),
			DataDrained:        false,
			DroppedPackets:     drops,
			DataBarrierAborted: true,
		})
	}
}

// AcquireMarkerSlot performs a non-blocking (fail-fast) acquisition of one
// agent-wide capture marker slot (Rv3-24, Rv3-33).
func (r *Reporter) AcquireMarkerSlot() bool {
	select {
	case r.markerSlots <- struct{}{}:
		count := r.activeCaptures.Add(1)
		if r.phase4Metrics != nil {
			r.phase4Metrics.ObserveActiveCaptures(int(count))
		}
		return true
	default:
		return false
	}
}

// ReleaseMarkerSlot returns a previously acquired capture marker slot.
func (r *Reporter) ReleaseMarkerSlot() {
	select {
	case <-r.markerSlots:
		count := r.activeCaptures.Add(-1)
		if count < 0 {
			r.activeCaptures.Store(0)
			count = 0
		}
		if r.phase4Metrics != nil {
			r.phase4Metrics.ObserveActiveCaptures(int(count))
		}
	default:
	}
}

// WatchSourceErrors registers a bounded non-blocking error sink using an
// agent-local monotonic capture generation (kept for backward compatibility).
func (r *Reporter) WatchSourceErrors(sessionID, sourceID string) (uint64, <-chan error, func()) {
	return r.WatchSourceGeneration(sessionID, sourceID, 0)
}

// WatchSourceGeneration registers per-source watcher and cumulative drop state.
// If captureGen == 0, an agent-local monotonic generation is assigned.
func (r *Reporter) WatchSourceGeneration(sessionID, sourceID string, captureGen uint64) (uint64, <-chan error, func()) {
	key := sourceKey{sessionID: sessionID, sourceID: sourceID}
	ch := make(chan error, 1)
	r.mu.Lock()
	if captureGen == 0 {
		r.nextCaptureGen++
		captureGen = r.nextCaptureGen
	} else if captureGen > r.nextCaptureGen {
		r.nextCaptureGen = captureGen
	}
	r.watchers[key] = &sourceWatcher{captureGen: captureGen, errs: ch}
	delete(r.failedSources, key)
	r.sourceStates[key] = &sourceStatusState{captureGen: captureGen}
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

// SourceDroppedPackets returns cumulative dropped packets for (sessionID, sourceID, captureGen).
func (r *Reporter) SourceDroppedPackets(sessionID, sourceID string, captureGen uint64) uint64 {
	key := sourceKey{sessionID: sessionID, sourceID: sourceID}
	r.mu.RLock()
	state := r.sourceStates[key]
	r.mu.RUnlock()
	if state == nil {
		return 0
	}
	if captureGen != 0 && state.captureGen != captureGen {
		return 0
	}
	return state.droppedPackets.Load()
}

// ClearSourceState removes per-source drop/pending state when no terminal status remains.
func (r *Reporter) ClearSourceState(sessionID, sourceID string, captureGen uint64) {
	key := sourceKey{sessionID: sessionID, sourceID: sourceID}
	r.mu.Lock()
	if st := r.sourceStates[key]; st != nil && (captureGen == 0 || st.captureGen == captureGen) && st.terminalPending == nil {
		delete(r.sourceStates, key)
	}
	r.mu.Unlock()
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

// SendBatch acquires a dataSlot non-blockingly before enqueuing batch on r.outbound.
// When dataSlots is full, SendBatch NEVER touches r.statuses (Rv3-25): it adds to
// atomic droppedPackets, flags degradedPending, signals statusWake non-blockingly,
// records metrics, and returns an error matching both ports.ErrBatchDropped and
// ports.ErrQueueFull.
func (r *Reporter) SendBatch(ctx context.Context, batch domain.PacketBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := sourceKey{sessionID: batch.SessionID, sourceID: batch.Source.ID}
	r.mu.RLock()
	connected := r.connected
	generation := r.generation
	protocol := r.protocol
	agentState := r.agentState
	limits := r.limits
	var captureGen uint64
	if watcher := r.watchers[key]; watcher != nil {
		captureGen = watcher.captureGen
	}
	failedGen, failed := r.failedSources[key]
	state := r.sourceStates[key]
	r.mu.RUnlock()

	if !connected {
		return ports.ErrUnavailable
	}
	if failed && failedGen == captureGen {
		r.recordDrop("source_failed", len(batch.Packets))
		return ports.ErrUnavailable
	}

	// Pre-enqueue metadata validation without packing or marshaling payload bytes.
	requireUniformLinkType := protocol == grpcapi.ProtocolV2
	if _, err := grpcapi.ValidateDomainBatch(batch, limits, requireUniformLinkType); err != nil {
		if r.transportMetrics != nil {
			r.transportMetrics.ObserveTransportError("pre_enqueue", string(grpcapi.TransportErrorReason(err)))
		}
		r.recordDrop("invalid_metadata", len(batch.Packets))
		r.markSourceFailed(generation, key, captureGen)
		return err
	}

	// In split DATA_DOWN / CONTROL_ONLY_DEGRADED, drop non-fatally with reason="data_down"
	// and trigger coalesced DEGRADED via statusWake without touching r.statuses (Rv3-14, Rv3-17a).
	if agentState == AgentStateDataDown || agentState == AgentStateControlOnlyDegraded {
		r.noteDropWithReason("data_down", key, captureGen, state, len(batch.Packets))
		return errDataDownDropped
	}

	// Dual semaphore guard (Rv3-24): producers acquire dataSlots non-blockingly
	// so they can NEVER encroach on the markerSlots reserve in r.outbound.
	select {
	case r.dataSlots <- struct{}{}:
	default:
		r.noteDropWithReason("queue_full", key, captureGen, state, len(batch.Packets))
		return errQueueFullDropped
	}

	entry := outboundItem{
		kind:       outboundKindBatch,
		generation: generation,
		captureGen: captureGen,
		batch:      batch,
	}
	r.outbound <- entry
	r.observeQueue()
	return nil
}

func (r *Reporter) noteDropWithReason(reason string, key sourceKey, captureGen uint64, state *sourceStatusState, packets int) {
	if packets < 0 {
		packets = 0
	}
	r.recordDrop(reason, packets)
	if key.sessionID == "" && key.sourceID == "" {
		return
	}
	r.mu.Lock()
	if state == nil || r.sourceStates[key] != state {
		state = r.sourceStates[key]
		if state == nil {
			state = &sourceStatusState{captureGen: captureGen}
			r.sourceStates[key] = state
		}
	}
	state.droppedPackets.Add(uint64(packets))
	state.degradedPending = true
	r.mu.Unlock()
	r.signalStatusWake()
}

func (r *Reporter) recordDrop(reason string, packets int) {
	if r.transportMetrics != nil {
		r.transportMetrics.ObserveTransportDrop(reason, packets)
	}
	if r.phase4Metrics != nil {
		r.phase4Metrics.ObserveOutboundDropByReason(reason, packets)
	}
}

func (r *Reporter) signalStatusWake() {
	select {
	case r.statusWake <- struct{}{}:
	default:
	}
}

// EnqueueDrainMarker consumes the caller's pre-acquired markerSlot by placing a
// kindDrainMarker directly behind all preceding PacketBatches in r.outbound (Rv3-18, Rv3-24).
// The sender releases the markerSlot immediately after popping the marker.
func (r *Reporter) EnqueueDrainMarker(event ports.CaptureStatusEvent) bool {
	key := sourceKey{sessionID: event.SessionID, sourceID: event.SourceID}
	r.mu.RLock()
	connected := r.connected
	generation := r.generation
	agentState := r.agentState
	state := r.sourceStates[key]
	r.mu.RUnlock()

	if !connected || agentState == AgentStateDataDown || agentState == AgentStateControlOnlyDegraded {
		r.ReleaseMarkerSlot()
		return false
	}
	if state != nil && (event.CaptureGeneration == 0 || state.captureGen == event.CaptureGeneration) {
		if drops := state.droppedPackets.Load(); drops > event.DroppedPackets {
			event.DroppedPackets = drops
		}
	}
	item := outboundItem{
		kind:       outboundKindDrainMarker,
		generation: generation,
		captureGen: event.CaptureGeneration,
		marker:     statusEventToProto(event),
	}
	// Guaranteed non-blocking because cap(r.outbound) == cap(dataSlots) + cap(markerSlots)
	// and caller owns 1 token in r.markerSlots.
	select {
	case r.outbound <- item:
		r.observeQueue()
		return true
	default:
		// Defensive fallback if called without a held markerSlot.
		r.ReleaseMarkerSlot()
		return false
	}
}

// SendStatus implements the legacy 5-argument AgentReporter.SendStatus signature.
func (r *Reporter) SendStatus(ctx context.Context, sessionID, sourceID, state, message string) error {
	return r.SendStatusEvent(ctx, ports.CaptureStatusEvent{
		SessionID: sessionID,
		SourceID:  sourceID,
		State:     state,
		Error:     message,
	})
}

// SendStatusEvent enqueues a control CaptureStatus with bounded caller wait
// (CAPMESH_AGENT_CONTROL_SEND_TIMEOUT). It NEVER cancels controlGenCtx on full
// queue (Rv3-35): RUNNING and DEGRADED coalesce immediately via statusWake when
// r.statuses is full, and terminal statuses fall back to per-source pending slot
// after the caller timeout while returning ports.ErrControlStatusQueueFull.
func (r *Reporter) SendStatusEvent(ctx context.Context, event ports.CaptureStatusEvent) error {
	r.mu.RLock()
	connected := r.connected
	generation := r.generation
	timeout := r.controlSendTimeout
	r.mu.RUnlock()
	if !connected {
		return ports.ErrUnavailable
	}

	protoStatus := statusEventToProto(event)
	item := queuedStatus{
		generation: generation,
		message:    &capmeshv1.AgentMessage{Status: protoStatus},
	}

	// Fast non-blocking path when r.statuses has room.
	select {
	case r.statuses <- item:
		return nil
	default:
	}

	// Coalesce RUNNING / DEGRADED immediately without blocking caller (Rv3-25, Rv3-35).
	if event.SourceID != "" && (event.State == "RUNNING" || event.State == "DEGRADED") {
		key := sourceKey{sessionID: event.SessionID, sourceID: event.SourceID}
		r.mu.Lock()
		st := r.ensureSourceStateLocked(key, event.CaptureGeneration)
		if event.State == "RUNNING" {
			st.runningPending = true
			st.runningCmdID = event.CommandID
		} else {
			if event.DroppedPackets > st.droppedPackets.Load() {
				st.droppedPackets.Store(event.DroppedPackets)
			}
			st.degradedPending = true
		}
		r.mu.Unlock()
		if r.phase4Metrics != nil {
			r.phase4Metrics.ObserveControlStatusCoalesced()
		}
		r.signalStatusWake()
		return nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r.statuses <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		// Preserve terminal/session status for delivery once sender drains, without
		// dropping the connection under valid backpressure (Rv3-35).
		r.mu.Lock()
		if r.connected && r.generation == generation {
			if event.SourceID != "" {
				key := sourceKey{sessionID: event.SessionID, sourceID: event.SourceID}
				st := r.ensureSourceStateLocked(key, event.CaptureGeneration)
				st.terminalPending = protoStatus
			} else if event.SessionID != "" {
				r.sessionPending[event.SessionID] = protoStatus
			}
		}
		r.mu.Unlock()
		if r.phase4Metrics != nil {
			r.phase4Metrics.ObserveControlStatusCoalesced()
		}
		r.signalStatusWake()
		return ports.ErrControlStatusQueueFull
	}
}

func (r *Reporter) ensureSourceStateLocked(key sourceKey, captureGen uint64) *sourceStatusState {
	st := r.sourceStates[key]
	if st == nil || (captureGen > 0 && captureGen > st.captureGen) {
		st = &sourceStatusState{captureGen: captureGen}
		r.sourceStates[key] = st
	}
	return st
}

func (r *Reporter) popPendingCoalescedStatuses() []*capmeshv1.CaptureStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.connected {
		return nil
	}
	var out []*capmeshv1.CaptureStatus
	for key, st := range r.sourceStates {
		if st.runningPending {
			st.runningPending = false
			out = append(out, &capmeshv1.CaptureStatus{
				SessionId:         key.sessionID,
				SourceId:          key.sourceID,
				State:             "RUNNING",
				CommandId:         st.runningCmdID,
				CaptureGeneration: st.captureGen,
			})
		}
		if st.degradedPending {
			cum := st.droppedPackets.Load()
			st.degradedPending = false
			if cum > st.degradedSent || st.degradedSent == 0 {
				st.degradedSent = cum
				out = append(out, &capmeshv1.CaptureStatus{
					SessionId:         key.sessionID,
					SourceId:          key.sourceID,
					State:             "DEGRADED",
					CaptureGeneration: st.captureGen,
					DroppedPackets:    cum,
				})
			}
		}
		if st.terminalPending != nil {
			term := st.terminalPending
			st.terminalPending = nil
			if cum := st.droppedPackets.Load(); cum > term.DroppedPackets {
				term.DroppedPackets = cum
			}
			out = append(out, term)
			delete(r.sourceStates, key)
		}
	}
	for sid, msg := range r.sessionPending {
		out = append(out, msg)
		delete(r.sessionPending, sid)
	}
	return out
}

func statusEventToProto(event ports.CaptureStatusEvent) *capmeshv1.CaptureStatus {
	out := &capmeshv1.CaptureStatus{
		SessionId:          event.SessionID,
		NodeName:           event.Node,
		SourceId:           event.SourceID,
		State:              event.State,
		Error:              event.Error,
		CommandId:          event.CommandID,
		CaptureGeneration:  event.CaptureGeneration,
		DataDrained:        event.DataDrained,
		DroppedPackets:     event.DroppedPackets,
		DataBarrierAborted: event.DataBarrierAborted,
	}
	if len(event.StoppedSources) > 0 {
		out.StoppedSources = make([]*capmeshv1.StoppedSourceRef, 0, len(event.StoppedSources))
		for _, ref := range event.StoppedSources {
			out.StoppedSources = append(out.StoppedSources, &capmeshv1.StoppedSourceRef{
				SourceId:          ref.SourceID,
				CaptureGeneration: ref.CaptureGeneration,
			})
		}
	}
	return out
}

func (r *Reporter) observeQueue() {
	if r.metrics != nil {
		r.metrics.ObserveOutboundQueue(len(r.dataSlots), r.dataCap)
	}
}

func (r *Reporter) releaseDataSlot() {
	select {
	case <-r.dataSlots:
	default:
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
	r.streamMode = grpcapi.StreamModeCombined
	r.agentState = AgentStateNegotiating
	r.limits = grpcapi.IntersectTransportLimits(localLimits, grpcapi.LegacyTransportLimits())
	clear(r.acceptedFeatures)
	r.serverBootID = ""
	r.controlGeneration = 0
	clear(r.failedSources)
	clear(r.sourceStates)
	clear(r.sessionPending)
	r.mu.Unlock()
	return gen
}

func (r *Reporter) completeNegotiation(generation uint64, protocol string, limits grpcapi.TransportLimits) {
	r.completeNegotiationWithFeatures(generation, protocol, limits, "", 0, nil)
}

func (r *Reporter) completeNegotiationWithFeatures(generation uint64, protocol string, limits grpcapi.TransportLimits, serverBootID string, controlGen uint64, features []string) {
	r.completeNegotiationFull(generation, protocol, grpcapi.StreamModeCombined, limits, serverBootID, controlGen, features)
}

func (r *Reporter) completeNegotiationFull(generation uint64, protocol, streamMode string, limits grpcapi.TransportLimits, serverBootID string, controlGen uint64, features []string) {
	if streamMode == "" {
		streamMode = grpcapi.StreamModeCombined
	}
	r.mu.Lock()
	if r.generation == generation {
		r.protocol = protocol
		r.protocolLocked = true
		r.streamMode = streamMode
		if streamMode == grpcapi.StreamModeSplit {
			r.agentState = AgentStatePreparedSplit
		} else {
			r.agentState = AgentStateReadyCombined
		}
		r.limits = limits
		r.serverBootID = serverBootID
		r.controlGeneration = controlGen
		clear(r.acceptedFeatures)
		for _, f := range features {
			r.acceptedFeatures[f] = struct{}{}
		}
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
	r.streamMode = grpcapi.StreamModeCombined
	r.agentState = AgentStateDisconnected
	r.limits = grpcapi.DefaultTransportLimits()
	clear(r.acceptedFeatures)
	r.serverBootID = ""
	r.controlGeneration = 0
	clear(r.failedSources)
	clear(r.sourceStates)
	clear(r.sessionPending)
	r.mu.Unlock()
	_ = r.inflightBarriers.drainAll()

	if r.transportMetrics != nil {
		r.transportMetrics.ResetTransportProtocol()
	}
	for {
		select {
		case entry := <-r.outbound:
			if entry.kind == outboundKindDrainMarker {
				r.ReleaseMarkerSlot()
			} else {
				r.releaseDataSlot()
				if r.metrics != nil {
					r.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
				}
				r.recordDrop("generation_discard", len(entry.batch.Packets))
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

// AgentTransport manages a single Connect stream generation.
type AgentTransport struct {
	sharedConn          *grpc.ClientConn
	client              capmeshv1.AgentServiceClient
	reporter            *Reporter
	token               string
	protocolMode        string
	streamMode          string
	limits              grpcapi.TransportLimits
	advertisedFeatures  []string
	heartbeatInterval   time.Duration
	senderStallTimeout  time.Duration
	handshakeTimeout    time.Duration
	dataStallTimeout    time.Duration
	dataRecoveryTimeout time.Duration
	reattachBackoffBase time.Duration
	reattachBackoffMax  time.Duration
	dataDialer          func(ctx context.Context, endpoint string) (*grpc.ClientConn, error)
	onRecoveryTimeout   func()
	onHeartbeatRTT      func(time.Duration)
	metrics             interface {
		ObserveTransportSend(string, time.Duration, error)
	}
	transportMetrics agentTransportMetrics
	phase4Metrics    agentPhase4Metrics
}

func NewAgentTransport(connection *grpc.ClientConn, reporter *Reporter, token string) *AgentTransport {
	limits := grpcapi.DefaultTransportLimits()
	if reporter != nil {
		limits.MaxActiveCaptures = uint32(reporter.MaxActiveCaptures())
	}
	return &AgentTransport{
		sharedConn:          connection,
		client:              capmeshv1.NewAgentServiceClient(connection),
		reporter:            reporter,
		token:               token,
		protocolMode:        grpcapi.ProtocolAuto,
		streamMode:          grpcapi.StreamModeCombined,
		limits:              limits,
		advertisedFeatures:  grpcapi.Phase4AFeatures(),
		heartbeatInterval:   defaultHeartbeatInterval,
		senderStallTimeout:  defaultSenderStallTimeout,
		handshakeTimeout:    defaultStreamHandshakeTimeout,
		dataStallTimeout:    defaultDataStallTimeout,
		dataRecoveryTimeout: defaultDataRecoveryTimeout,
		reattachBackoffBase: defaultReattachBackoffBase,
		reattachBackoffMax:  defaultReattachBackoffMax,
	}
}

func (t *AgentTransport) SetStreamMode(mode string) error {
	parsed, err := grpcapi.ParseAgentStreamMode(mode)
	if err != nil {
		return err
	}
	t.streamMode = parsed
	return nil
}

// SetDataDialer enables separate grpc.ClientConn dialing for ConnectData
// (CAPMESH_AGENT_DATA_SEPARATE_CONN=true, locked as default by Step 3 Gate).
// Passing nil reuses the shared control grpc.ClientConn.
func (t *AgentTransport) SetDataDialer(dialer func(ctx context.Context, endpoint string) (*grpc.ClientConn, error)) {
	t.dataDialer = dialer
}

func (t *AgentTransport) SetHandshakeTimeout(timeout time.Duration) {
	if timeout > 0 {
		t.handshakeTimeout = timeout
	}
}

func (t *AgentTransport) SetDataStallTimeout(timeout time.Duration) {
	if timeout > 0 {
		t.dataStallTimeout = timeout
	}
}

func (t *AgentTransport) SetDataRecoveryTimeout(timeout time.Duration) {
	if timeout > 0 {
		t.dataRecoveryTimeout = timeout
	}
}

func (t *AgentTransport) SetReattachBackoff(base, maxDur time.Duration) {
	if base > 0 {
		t.reattachBackoffBase = base
	}
	if maxDur > 0 {
		t.reattachBackoffMax = maxDur
	}
}

func (t *AgentTransport) OnDataRecoveryTimeout(fn func()) {
	t.onRecoveryTimeout = fn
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
	if limits.MaxActiveCaptures == 0 && t.reporter != nil {
		limits.MaxActiveCaptures = uint32(t.reporter.MaxActiveCaptures())
	}
	t.limits = limits
}

// SetAdvertisedFeatures overrides the Phase 4A features advertised during RegisterAgent
// (e.g. nil to emulate a legacy 0.3.3 agent in mixed-version rolling-upgrade tests).
func (t *AgentTransport) SetAdvertisedFeatures(features []string) {
	t.advertisedFeatures = append([]string(nil), features...)
}

func (t *AgentTransport) SetHeartbeatInterval(interval time.Duration) {
	if interval > 0 {
		t.heartbeatInterval = interval
	}
}

// SetSenderStallTimeout sets the control sender non-progress timeout after which
// Connect cancels its stream context and returns so the agent can reconnect (Rv3-35).
// Set to 0 to keep default (30s). Negative disables the watchdog.
func (t *AgentTransport) SetSenderStallTimeout(timeout time.Duration) {
	t.senderStallTimeout = timeout
}

func (t *AgentTransport) OnHeartbeatRTT(fn func(time.Duration)) {
	t.onHeartbeatRTT = fn
}

func (t *AgentTransport) SetMetrics(metrics interface {
	ObserveTransportSend(string, time.Duration, error)
}) {
	t.metrics = metrics
	if tm, ok := metrics.(agentTransportMetrics); ok {
		t.transportMetrics = tm
	}
	if pm, ok := metrics.(agentPhase4Metrics); ok {
		t.phase4Metrics = pm
	}
}

type sendTracker struct {
	inProgress atomic.Bool
	startedAt  atomic.Int64
}

func (t *AgentTransport) send(stream capmeshv1.AgentService_ConnectClient, tracker *sendTracker, messageType string, message *capmeshv1.AgentMessage) error {
	started := time.Now()
	if tracker != nil {
		tracker.startedAt.Store(started.UnixNano())
		tracker.inProgress.Store(true)
	}
	err := stream.Send(message)
	if tracker != nil {
		tracker.inProgress.Store(false)
	}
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
	supportedModes, err := grpcapi.SupportedStreamModesForMode(t.streamMode)
	if err != nil {
		return err
	}
	limits := grpcapi.IntersectTransportLimits(t.limits, t.limits)
	if limits.MaxActiveCaptures == 0 && t.reporter != nil {
		limits.MaxActiveCaptures = uint32(t.reporter.MaxActiveCaptures())
	}
	maxMsg := int(limits.MaxEncodedBytes)

	connCtx, connCancel := context.WithCancel(ctx)
	defer connCancel()

	stream, err := t.client.Connect(
		AuthContext(connCtx, t.token),
		grpc.MaxCallSendMsgSize(maxMsg),
		grpc.MaxCallRecvMsgSize(maxMsg),
	)
	if err != nil {
		return err
	}

	var tracker sendTracker
	var stallCanceled atomic.Bool
	stallTimeout := t.senderStallTimeout
	if stallTimeout == 0 {
		stallTimeout = defaultSenderStallTimeout
	}
	if stallTimeout > 0 {
		checkInterval := stallTimeout / 4
		if checkInterval < 10*time.Millisecond {
			checkInterval = 10 * time.Millisecond
		}
		if checkInterval > time.Second {
			checkInterval = time.Second
		}
		go func() {
			ticker := time.NewTicker(checkInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if tracker.inProgress.Load() {
						started := tracker.startedAt.Load()
						if started > 0 && time.Since(time.Unix(0, started)) >= stallTimeout {
							stallCanceled.Store(true)
							connCancel()
							return
						}
					}
				case <-connCtx.Done():
					return
				}
			}
		}()
	}

	if err := t.send(stream, &tracker, "register", &capmeshv1.AgentMessage{
		Register: &capmeshv1.RegisterAgent{
			NodeName:             node,
			Interfaces:           interfaces,
			SupportedProtocols:   supported,
			Limits:               grpcapi.TransportLimitsToProto(limits),
			SupportedStreamModes: supportedModes,
			Features:             append([]string(nil), t.advertisedFeatures...),
		},
	}); err != nil {
		return err
	}

	generation := t.reporter.beginConnection(limits)
	defer t.reporter.endConnection(generation)

	activeStreamMode := grpcapi.StreamModeCombined
	if t.phase4Metrics != nil {
		t.phase4Metrics.ObserveStreamState("control", activeStreamMode, true)
		defer func() {
			t.phase4Metrics.ObserveStreamState("control", activeStreamMode, false)
		}()
	}

	grantReqCh := make(chan *capmeshv1.RequestDataGrant, 4)
	grantRespCh := make(chan *capmeshv1.DataAttachGrant, 4)
	dataFatalCh := make(chan error, 1)
	var dataSupWG sync.WaitGroup
	defer func() {
		connCancel()
		dataSupWG.Wait()
	}()

	incoming := make(chan *capmeshv1.AgentCommand, 16)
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
			case <-connCtx.Done():
				return
			}
		}
	}()

	protocolLocked := false
	activeProtocol := grpcapi.ProtocolV1
	activeLimits := grpcapi.IntersectTransportLimits(limits, grpcapi.LegacyTransportLimits())
	var sentBatchCount uint64
	var heartbeatSeq uint64
	hbSentAt := make(map[uint64]time.Time, maxTrackedHeartbeatSequences)

	hbInterval := t.heartbeatInterval
	if hbInterval <= 0 {
		hbInterval = defaultHeartbeatInterval
	}
	heartbeat := time.NewTicker(hbInterval)
	defer heartbeat.Stop()

	flushCoalesced := func() error {
		pending := t.reporter.popPendingCoalescedStatuses()
		for _, st := range pending {
			if err := t.send(stream, &tracker, "status", &capmeshv1.AgentMessage{Status: st}); err != nil {
				return err
			}
		}
		return nil
	}

	wrapExitErr := func(err error) error {
		if stallCanceled.Load() && ctx.Err() == nil {
			return fmt.Errorf("control sender stalled without progress for %s", stallTimeout)
		}
		return err
	}

	for {
		// Prioritize pending direct statuses and coalesced RUNNING/DEGRADED signals
		// ahead of data batches (STOPPED with data_drained=true rides r.outbound).
		select {
		case statusItem := <-t.reporter.statuses:
			if statusItem.generation != generation {
				continue
			}
			if err := t.send(stream, &tracker, "status", statusItem.message); err != nil {
				return wrapExitErr(err)
			}
			continue
		case <-t.reporter.statusWake:
			if err := flushCoalesced(); err != nil {
				return wrapExitErr(err)
			}
			continue
		default:
		}

		var batchCh <-chan outboundItem
		if protocolLocked && activeStreamMode == grpcapi.StreamModeCombined {
			batchCh = t.reporter.outbound
		}

		select {
		case statusItem := <-t.reporter.statuses:
			if statusItem.generation != generation {
				continue
			}
			if err := t.send(stream, &tracker, "status", statusItem.message); err != nil {
				return wrapExitErr(err)
			}
		case <-t.reporter.statusWake:
			if err := flushCoalesced(); err != nil {
				return wrapExitErr(err)
			}
		case reqGrant := <-grantReqCh:
			if err := t.send(stream, &tracker, "request_data_grant", &capmeshv1.AgentMessage{
				RequestDataGrant: reqGrant,
			}); err != nil {
				return wrapExitErr(err)
			}
		case fatalErr := <-dataFatalCh:
			return fatalErr
		case entry := <-batchCh:
			if entry.kind == outboundKindDrainMarker {
				t.reporter.ReleaseMarkerSlot()
				t.reporter.observeQueue()
				if entry.generation != generation || entry.marker == nil {
					continue
				}
				// Refresh cumulative dropped packets and clear source state right as
				// the drain barrier leaves the outbound queue behind the final batch.
				if drops := t.reporter.SourceDroppedPackets(entry.marker.GetSessionId(), entry.marker.GetSourceId(), entry.captureGen); drops > entry.marker.DroppedPackets {
					entry.marker.DroppedPackets = drops
				}
				t.reporter.ClearSourceState(entry.marker.GetSessionId(), entry.marker.GetSourceId(), entry.captureGen)
				if err := t.send(stream, &tracker, "status", &capmeshv1.AgentMessage{Status: entry.marker}); err != nil {
					return wrapExitErr(err)
				}
				continue
			}

			t.reporter.releaseDataSlot()
			t.reporter.observeQueue()
			if entry.generation != generation {
				if t.reporter.metrics != nil {
					t.reporter.metrics.ObserveOutboundDiscard(len(entry.batch.Packets))
				}
				t.reporter.recordDrop("generation_discard", len(entry.batch.Packets))
				continue
			}
			key := sourceKey{sessionID: entry.batch.SessionID, sourceID: entry.batch.Source.ID}
			if t.reporter.isSourceFailed(generation, key, entry.captureGen) {
				t.reporter.recordDrop("source_failed", len(entry.batch.Packets))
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
					t.transportMetrics.ObserveTransportSourceFailure()
				}
				t.reporter.recordDrop("encode_error", len(entry.batch.Packets))
				handledByWatcher := t.reporter.failSource(generation, key, entry.captureGen, encodeErr)
				if !handledByWatcher {
					_ = t.send(stream, &tracker, "status", &capmeshv1.AgentMessage{
						Status: &capmeshv1.CaptureStatus{
							SessionId:         entry.batch.SessionID,
							SourceId:          entry.batch.Source.ID,
							State:             "FAILED",
							Error:             encodeErr.Error(),
							CaptureGeneration: entry.captureGen,
						},
					})
				}
				continue
			}
			if err := t.send(stream, &tracker, msgType, msg); err != nil {
				t.reporter.recordDrop("inflight_send_error", len(entry.batch.Packets))
				return wrapExitErr(err)
			}
			if t.transportMetrics != nil {
				t.transportMetrics.ObserveTransportBatchSent(activeProtocol, len(entry.batch.Packets), encodedSize, packDuration, sampled)
			}
		case command := <-incoming:
			if ack := command.GetHeartbeatAck(); ack != nil {
				if sentAt, ok := hbSentAt[ack.GetSeq()]; ok {
					rtt := time.Since(sentAt)
					delete(hbSentAt, ack.GetSeq())
					if t.phase4Metrics != nil {
						t.phase4Metrics.ObserveHeartbeatRTT(activeStreamMode, rtt)
					}
					if t.onHeartbeatRTT != nil {
						t.onHeartbeatRTT(rtt)
					}
				}
				if command.GetTransportNegotiation() == nil && command.GetDataGrant() == nil && command.GetStart() == nil && command.GetStop() == nil {
					continue
				}
			}
			if grant := command.GetDataGrant(); grant != nil {
				// Replace any unread stale grant with the freshest one.
				select {
				case <-grantRespCh:
				default:
				}
				select {
				case grantRespCh <- grant:
				default:
				}
				if command.GetStart() == nil && command.GetStop() == nil && command.GetTransportNegotiation() == nil {
					continue
				}
			}
			if neg := command.GetTransportNegotiation(); neg != nil {
				if protocolLocked {
					return fmt.Errorf("transport negotiation error: unexpected late or duplicate ack for %q", neg.GetProtocol())
				}
				selected := neg.GetProtocol()
				if !containsString(supported, selected) {
					return fmt.Errorf("transport negotiation error: server selected unsupported protocol %q", selected)
				}
				selectedMode := neg.GetStreamMode()
				if selectedMode == "" {
					selectedMode = grpcapi.StreamModeCombined
				}
				if !containsString(supportedModes, selectedMode) {
					return status.Errorf(codes.FailedPrecondition, "stream mode negotiation error: server selected %q, agent requires %v", selectedMode, supportedModes)
				}
				if selectedMode == grpcapi.StreamModeSplit && neg.GetInitialDataGrant() == nil {
					return status.Error(codes.FailedPrecondition, "server selected split stream mode without initial_data_grant")
				}
				activeProtocol = selected
				if selectedMode != activeStreamMode && t.phase4Metrics != nil {
					t.phase4Metrics.ObserveStreamState("control", activeStreamMode, false)
					t.phase4Metrics.ObserveStreamState("control", selectedMode, true)
				}
				activeStreamMode = selectedMode
				activeLimits = grpcapi.IntersectTransportLimits(limits, grpcapi.TransportLimitsFromProto(neg.GetLimits()))
				protocolLocked = true
				accepted := grpcapi.IntersectFeatures(t.advertisedFeatures, neg.GetAcceptedFeatures())
				t.reporter.completeNegotiationFull(generation, activeProtocol, activeStreamMode, activeLimits, neg.GetServerBootId(), neg.GetControlGeneration(), accepted)
				if activeStreamMode == grpcapi.StreamModeSplit {
					supCfg := dataSupervisorConfig{
						node:                node,
						generation:          generation,
						controlGen:          neg.GetControlGeneration(),
						protocol:            activeProtocol,
						limits:              activeLimits,
						initialGrant:        neg.GetInitialDataGrant(),
						token:               t.token,
						sharedConn:          t.sharedConn,
						dataDialer:          t.dataDialer,
						handshakeTimeout:    t.handshakeTimeout,
						dataStallTimeout:    t.dataStallTimeout,
						dataRecoveryTimeout: t.dataRecoveryTimeout,
						reattachBackoffBase: t.reattachBackoffBase,
						reattachBackoffMax:  t.reattachBackoffMax,
						onInitialAttachError: func(err error) {
							select {
							case dataFatalCh <- err:
							default:
							}
							connCancel()
						},
						onRecoveryTimeout: t.onRecoveryTimeout,
						requestGrant: func(reqCtx context.Context, req *capmeshv1.RequestDataGrant) (*capmeshv1.DataAttachGrant, error) {
							select {
							case <-grantRespCh:
							default:
							}
							select {
							case grantReqCh <- req:
							case <-reqCtx.Done():
								return nil, reqCtx.Err()
							case <-connCtx.Done():
								return nil, connCtx.Err()
							}
							select {
							case g := <-grantRespCh:
								return g, nil
							case <-reqCtx.Done():
								return nil, reqCtx.Err()
							case <-connCtx.Done():
								return nil, connCtx.Err()
							}
						},
					}
					dataSupWG.Add(1)
					go func() {
						defer dataSupWG.Done()
						t.runDataSupervisor(connCtx, supCfg)
					}()
				}
				if command.GetStart() == nil && command.GetStop() == nil {
					continue
				}
			}
			if command.GetStart() != nil && !protocolLocked {
				if t.streamMode == grpcapi.StreamModeSplit {
					return status.Error(codes.FailedPrecondition, "split stream mode required but legacy server does not support TransportNegotiation")
				}
				// Legacy server started capture without sending TransportNegotiation.
				// Lock this connection to v1 + combined with legacy limits and no Phase 4 features.
				activeProtocol = grpcapi.ProtocolV1
				activeStreamMode = grpcapi.StreamModeCombined
				activeLimits = grpcapi.IntersectTransportLimits(limits, grpcapi.LegacyTransportLimits())
				protocolLocked = true
				t.reporter.completeNegotiationFull(generation, activeProtocol, activeStreamMode, activeLimits, "", 0, nil)
			}
			if handle != nil {
				if err := handle(command); err != nil {
					if start := command.GetStart(); start != nil {
						if sendErr := t.send(stream, &tracker, "status", &capmeshv1.AgentMessage{
							Status: &capmeshv1.CaptureStatus{
								SessionId:         start.GetSessionId(),
								SourceId:          start.GetSource().GetId(),
								State:             "FAILED",
								Error:             err.Error(),
								CommandId:         start.GetCommandId(),
								CaptureGeneration: start.GetCaptureGeneration(),
							},
						}); sendErr != nil {
							return wrapExitErr(sendErr)
						}
					}
				}
			}
		case <-heartbeat.C:
			heartbeatSeq++
			if len(hbSentAt) >= maxTrackedHeartbeatSequences {
				cutoff := heartbeatSeq - maxTrackedHeartbeatSequences
				for s := range hbSentAt {
					if s <= cutoff {
						delete(hbSentAt, s)
					}
				}
			}
			now := time.Now()
			if t.reporter.HasFeature(grpcapi.FeatureHeartbeatAck) {
				hbSentAt[heartbeatSeq] = now
			}
			if err := t.send(stream, &tracker, "heartbeat", &capmeshv1.AgentMessage{
				Heartbeat: &capmeshv1.Heartbeat{
					TimestampNs: now.UnixNano(),
					Seq:         heartbeatSeq,
				},
			}); err != nil {
				return wrapExitErr(err)
			}
		case err := <-receiveErrors:
			if stallCanceled.Load() && ctx.Err() == nil {
				return wrapExitErr(err)
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case <-connCtx.Done():
			return wrapExitErr(ctx.Err())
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
