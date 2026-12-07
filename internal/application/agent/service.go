package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/interfacealias"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const defaultStopFlushTimeout = 3 * time.Second

type StartRequest struct {
	SessionID         string
	LogicalInterface  string
	Filter            string
	Snaplen           uint32
	Source            domain.CaptureSource
	CommandID         string
	CaptureGeneration uint64
}

type activeCapture struct {
	sourceID      string
	captureGen    uint64
	stopReading   chan struct{}
	stopOnce      sync.Once
	hardCancel    context.CancelFunc
	done          chan struct{}
	doneOnce      sync.Once
	holdsSlot     bool
	slotReleased  atomic.Bool
	starting      bool
	stopRequested atomic.Bool
	stopCommandID string
}

func (c *activeCapture) closeStopReading() {
	c.stopOnce.Do(func() {
		close(c.stopReading)
	})
}

func (c *activeCapture) markDone() {
	c.doneOnce.Do(func() {
		close(c.done)
	})
}

func (c *activeCapture) takeSlotOwnership() bool {
	return c.holdsSlot && c.slotReleased.CompareAndSwap(false, true)
}

func (c *activeCapture) releaseSlot(lifecycle ports.AgentLifecycleReporter) {
	if lifecycle != nil && c.takeSlotOwnership() {
		lifecycle.ReleaseMarkerSlot()
	}
}

type Service struct {
	mu                sync.Mutex
	nodeName          string
	interfaces        map[string]string
	engine            ports.CaptureEngine
	reporter          ports.AgentReporter
	progress          ports.CaptureProgressReporter
	metrics           ports.AgentPipelineMetrics
	interfaceResolver ports.PodInterfaceResolver
	batchMaxPackets   int
	batchMaxBytes     int
	batchMaxDelay     time.Duration
	progressInterval  time.Duration
	stopFlushTimeout  time.Duration
	captures          map[string]map[string]*activeCapture
}

func (s *Service) SetPodInterfaceResolver(resolver ports.PodInterfaceResolver) {
	s.interfaceResolver = resolver
}

func (s *Service) SetMetrics(metrics ports.AgentPipelineMetrics) {
	s.metrics = metrics
}

func (s *Service) SetBatchMaxBytes(maxBytes int) {
	if maxBytes > 0 {
		s.batchMaxBytes = maxBytes
	}
}

func (s *Service) SetStopFlushTimeout(timeout time.Duration) {
	if timeout > 0 {
		s.stopFlushTimeout = timeout
	}
}

func NewService(nodeName string, interfaces map[string]string, engine ports.CaptureEngine, reporter ports.AgentReporter, progress ports.CaptureProgressReporter, maxPackets int, maxDelay, progressInterval time.Duration) *Service {
	return &Service{
		nodeName:         nodeName,
		interfaces:       interfaces,
		engine:           engine,
		reporter:         reporter,
		progress:         progress,
		batchMaxPackets:  maxPackets,
		batchMaxBytes:    1024 * 1024,
		batchMaxDelay:    maxDelay,
		progressInterval: progressInterval,
		stopFlushTimeout: defaultStopFlushTimeout,
		captures:         make(map[string]map[string]*activeCapture),
	}
}

func (s *Service) lifecycle() ports.AgentLifecycleReporter {
	lc, _ := s.reporter.(ports.AgentLifecycleReporter)
	return lc
}

func (s *Service) sendStatus(ctx context.Context, event ports.CaptureStatusEvent) error {
	if lc := s.lifecycle(); lc != nil {
		return lc.SendStatusEvent(ctx, event)
	}
	return s.reporter.SendStatus(ctx, event.SessionID, event.SourceID, event.State, event.Error)
}

type reservedStart struct {
	entry           *activeCapture
	ctx             context.Context
	cancel          context.CancelFunc
	source          domain.CaptureSource
	iface           string
	needsPodResolve bool
	duplicate       bool
}

func (s *Service) Start(parent context.Context, request StartRequest) error {
	reserved, err := s.reserveStart(parent, request)
	if err != nil {
		return err
	}
	if reserved.duplicate {
		return nil
	}
	return s.completeStart(parent, request, reserved)
}

// reserveStart validates static mapping, enforces fail-fast markerSlot capacity
// (Rv3-33), and registers activeCapture under s.mu without performing any slow I/O.
func (s *Service) reserveStart(parent context.Context, request StartRequest) (*reservedStart, error) {
	source := request.Source
	logicalInterface := source.LogicalInterface
	if logicalInterface == "" {
		logicalInterface = request.LogicalInterface
	}
	iface := source.InterfaceName
	needsPodResolve := iface == "" && source.PodIP != ""
	if iface == "" && !needsPodResolve {
		var err error
		logicalInterface, err = interfacealias.Normalize(logicalInterface)
		if err != nil {
			return nil, err
		}
		var ok bool
		iface, ok = s.interfaces[logicalInterface]
		if !ok || iface == "" {
			return nil, fmt.Errorf("logical interface %q is not configured", logicalInterface)
		}
	}
	if source.ID == "" {
		source.ID = "interface:" + logicalInterface
	}
	if source.TargetType == "" {
		source.TargetType = "interface"
	}
	source.NodeName = s.nodeName
	source.LogicalInterface = logicalInterface

	lifecycle := s.lifecycle()
	if lifecycle != nil && lifecycle.IsControlOnlyDegraded() {
		return nil, ports.ErrDataUnavailable
	}

	s.mu.Lock()
	sources := s.captures[request.SessionID]
	if sources == nil {
		sources = make(map[string]*activeCapture)
		s.captures[request.SessionID] = sources
	}
	var superseded *activeCapture
	if existing, exists := sources[source.ID]; exists {
		if request.CaptureGeneration == 0 || existing.captureGen == request.CaptureGeneration || request.CaptureGeneration < existing.captureGen {
			s.mu.Unlock()
			return &reservedStart{duplicate: true, source: source}, nil
		}
		superseded = existing
	}
	if lifecycle != nil && !lifecycle.AcquireMarkerSlot() {
		if len(sources) == 0 {
			delete(s.captures, request.SessionID)
		}
		s.mu.Unlock()
		return nil, ports.ErrAgentCaptureLimit
	}
	ctx, cancel := context.WithCancel(parent)
	entry := &activeCapture{
		sourceID:    source.ID,
		captureGen:  request.CaptureGeneration,
		stopReading: make(chan struct{}),
		hardCancel:  cancel,
		done:        make(chan struct{}),
		holdsSlot:   lifecycle != nil,
		starting:    true,
	}
	sources[source.ID] = entry
	s.mu.Unlock()
	if superseded != nil {
		superseded.closeStopReading()
		superseded.hardCancel()
	}
	return &reservedStart{
		entry:           entry,
		ctx:             ctx,
		cancel:          cancel,
		source:          source,
		iface:           iface,
		needsPodResolve: needsPodResolve,
	}, nil
}

func (s *Service) completeStart(parent context.Context, request StartRequest, res *reservedStart) error {
	lifecycle := s.lifecycle()
	entry := res.entry
	ctx := res.ctx
	cancel := res.cancel
	source := res.source
	iface := res.iface
	needsPodResolve := res.needsPodResolve

	finishEarlyStop := func() error {
		s.removeEntry(request.SessionID, source.ID, entry)
		cancel()
		entry.releaseSlot(lifecycle)
		s.mu.Lock()
		stopCmdID := entry.stopCommandID
		s.mu.Unlock()
		// Clean STOPPED without spurious FAILED when canceled by StopCapture before reading packets (Rv3-31).
		_ = s.sendStatus(parent, ports.CaptureStatusEvent{
			SessionID:         request.SessionID,
			SourceID:          source.ID,
			State:             "STOPPED",
			CommandID:         stopCmdID,
			CaptureGeneration: entry.captureGen,
			DataDrained:       true,
			DroppedPackets:    0,
		})
		entry.markDone()
		return nil
	}

	failStart := func(err error) error {
		if entry.stopRequested.Load() {
			return finishEarlyStop()
		}
		s.removeEntry(request.SessionID, source.ID, entry)
		cancel()
		entry.releaseSlot(lifecycle)
		entry.markDone()
		return err
	}

	if needsPodResolve {
		if s.interfaceResolver == nil {
			return failStart(fmt.Errorf("Calico interface for pod IP %s is unresolved", source.PodIP))
		}
		resolved, err := s.interfaceResolver.Resolve(ctx, source.PodIP)
		if err != nil {
			return failStart(fmt.Errorf("resolve interface for pod IP %s: %w", source.PodIP, err))
		}
		iface = resolved
	}
	if entry.stopRequested.Load() {
		return finishEarlyStop()
	}
	source.InterfaceName = iface
	if observer, ok := s.reporter.(ports.SourceErrorObserver); ok {
		if err := observer.ValidateSourceLimits(s.batchMaxPackets, s.batchMaxBytes, source); err != nil {
			return failStart(err)
		}
	}

	var sourceErrors <-chan error
	unwatch := func() {}
	effectiveGen := entry.captureGen
	if lifecycle != nil {
		effectiveGen, sourceErrors, unwatch = lifecycle.WatchSourceGeneration(request.SessionID, source.ID, request.CaptureGeneration)
	} else if observer, ok := s.reporter.(ports.SourceErrorObserver); ok {
		effectiveGen, sourceErrors, unwatch = observer.WatchSourceErrors(request.SessionID, source.ID)
	}

	batches, captureErrors, err := s.engine.Capture(ctx, ports.CaptureRequest{
		InterfaceName: iface,
		Filter:        request.Filter,
		Snaplen:       request.Snaplen,
		MaxPackets:    s.batchMaxPackets,
		MaxBytes:      s.batchMaxBytes,
		MaxDelay:      s.batchMaxDelay,
		StopReading:   entry.stopReading,
	})
	if err != nil {
		unwatch()
		return failStart(err)
	}
	if entry.stopRequested.Load() {
		unwatch()
		if lifecycle != nil {
			lifecycle.ClearSourceState(request.SessionID, source.ID, effectiveGen)
		}
		return finishEarlyStop()
	}

	s.mu.Lock()
	entry.starting = false
	stoppedRightNow := entry.stopRequested.Load()
	s.mu.Unlock()
	if stoppedRightNow {
		entry.closeStopReading()
	} else {
		if err := s.sendStatus(parent, ports.CaptureStatusEvent{
			SessionID:         request.SessionID,
			SourceID:          source.ID,
			State:             "RUNNING",
			CommandID:         request.CommandID,
			CaptureGeneration: entry.captureGen,
		}); err != nil && !errors.Is(err, ports.ErrControlStatusQueueFull) {
			unwatch()
			if lifecycle != nil {
				lifecycle.ClearSourceState(request.SessionID, source.ID, effectiveGen)
			}
			return failStart(err)
		}
	}

	go func() {
		defer entry.markDone()
		defer unwatch()
		defer cancel()
		defer s.removeEntry(request.SessionID, source.ID, entry)
		defer entry.releaseSlot(lifecycle)
		s.forwardBatches(parent, ctx, cancel, entry, effectiveGen, request.SessionID, source, batches, captureErrors, sourceErrors)
	}()
	return nil
}

// Stop keeps the legacy 3-argument signature delegating to StopWithOptions.
func (s *Service) Stop(ctx context.Context, sessionID, sourceID string) error {
	return s.StopWithOptions(ctx, sessionID, sourceID, "", 0)
}

// StopWithOptions triggers graceful StopReading flush bounded by stopFlushTimeout
// and supports both per-source and session-level (sourceID == "") restore stops (Rv3-01, Rv3-30, Rv3-31).
func (s *Service) StopWithOptions(ctx context.Context, sessionID, sourceID, commandID string, captureGen uint64) error {
	lifecycle := s.lifecycle()

	s.mu.Lock()
	sources := s.captures[sessionID]
	var targets []*activeCapture
	if sourceID == "" {
		for _, entry := range sources {
			if captureGen == 0 || entry.captureGen == captureGen {
				entry.stopCommandID = commandID
				entry.stopRequested.Store(true)
				targets = append(targets, entry)
			}
		}
		delete(s.captures, sessionID)
	} else if entry, exists := sources[sourceID]; exists {
		if captureGen == 0 || entry.captureGen == captureGen {
			entry.stopCommandID = commandID
			entry.stopRequested.Store(true)
			targets = append(targets, entry)
			delete(sources, sourceID)
			if len(sources) == 0 {
				delete(s.captures, sessionID)
			}
		} else {
			// Stale Stop targeting an older generation while a newer generation runs.
			s.mu.Unlock()
			return nil
		}
	}
	flushTimeout := s.stopFlushTimeout
	s.mu.Unlock()

	if len(targets) == 0 {
		return s.sendStatus(ctx, ports.CaptureStatusEvent{
			SessionID:         sessionID,
			SourceID:          sourceID,
			State:             "STOPPED",
			CommandID:         commandID,
			CaptureGeneration: captureGen,
			DataDrained:       true,
		})
	}

	if sourceID == "" {
		refs := make([]ports.StoppedSourceRef, 0, len(targets))
		for _, entry := range targets {
			refs = append(refs, ports.StoppedSourceRef{
				SourceID:          entry.sourceID,
				CaptureGeneration: entry.captureGen,
			})
		}
		_ = s.sendStatus(ctx, ports.CaptureStatusEvent{
			SessionID:      sessionID,
			SourceID:       "",
			State:          "STOPPED",
			CommandID:      commandID,
			DataDrained:    false,
			StoppedSources: refs,
		})
	}

	if flushTimeout <= 0 {
		flushTimeout = defaultStopFlushTimeout
	}
	var timers []*time.Timer
	for _, entry := range targets {
		s.mu.Lock()
		isStarting := entry.starting
		s.mu.Unlock()
		if isStarting {
			entry.hardCancel()
			continue
		}
		entry.closeStopReading()
		t := time.AfterFunc(flushTimeout, entry.hardCancel)
		timers = append(timers, t)
	}
	defer func() {
		for _, t := range timers {
			t.Stop()
		}
	}()

	for _, entry := range targets {
		select {
		case <-entry.done:
		case <-ctx.Done():
			entry.hardCancel()
			return ctx.Err()
		}
	}

	if lifecycle == nil && sourceID != "" {
		return s.reporter.SendStatus(ctx, sessionID, sourceID, "STOPPED", "")
	}
	return nil
}

func (s *Service) StopAll() {
	s.mu.Lock()
	var entries []*activeCapture
	for sessionID, sources := range s.captures {
		for _, entry := range sources {
			entries = append(entries, entry)
		}
		delete(s.captures, sessionID)
	}
	s.mu.Unlock()
	for _, entry := range entries {
		entry.closeStopReading()
		entry.hardCancel()
	}
}

// FailAllWithReason stops all running captures (e.g. when DATA_RECOVERY_TIMEOUT
// expires in split mode) while Connect remains alive, emitting FAILED(reason) for each.
func (s *Service) FailAllWithReason(reason string) {
	type victim struct {
		sessionID string
		entry     *activeCapture
	}
	s.mu.Lock()
	var victims []victim
	for sid, sources := range s.captures {
		for _, entry := range sources {
			victims = append(victims, victim{sessionID: sid, entry: entry})
		}
		delete(s.captures, sid)
	}
	s.mu.Unlock()

	lifecycle := s.lifecycle()
	for _, v := range victims {
		v.entry.closeStopReading()
		v.entry.hardCancel()
		v.entry.releaseSlot(lifecycle)
		var drops uint64
		if lifecycle != nil {
			drops = lifecycle.SourceDroppedPackets(v.sessionID, v.entry.sourceID, v.entry.captureGen)
			lifecycle.ClearSourceState(v.sessionID, v.entry.sourceID, v.entry.captureGen)
		}
		_ = s.sendStatus(context.Background(), ports.CaptureStatusEvent{
			SessionID:         v.sessionID,
			SourceID:          v.entry.sourceID,
			State:             "FAILED",
			Error:             reason,
			CaptureGeneration: v.entry.captureGen,
			DroppedPackets:    drops,
		})
	}
}

func (s *Service) forwardBatches(
	parentCtx context.Context,
	ctx context.Context,
	cancel context.CancelFunc,
	entry *activeCapture,
	effectiveGen uint64,
	sessionID string,
	source domain.CaptureSource,
	batches <-chan domain.CapturedBatch,
	captureErrors <-chan error,
	sourceErrors <-chan error,
) {
	lifecycle := s.lifecycle()
	startedAt := time.Now()
	lastReportAt := startedAt
	var packetsTotal, bytesTotal, packetsInterval, bytesInterval uint64
	failedSent := false
	emitStoppedMarker := func(aborted bool) {
		if lifecycle == nil {
			return
		}
		if parentCtx.Err() != nil {
			return
		}
		s.mu.Lock()
		stopCmdID := entry.stopCommandID
		s.mu.Unlock()
		cumDrops := lifecycle.SourceDroppedPackets(sessionID, source.ID, effectiveGen)
		if lifecycle.StreamMode() == "split" {
			if aborted || lifecycle.IsDataDown() || lifecycle.IsControlOnlyDegraded() {
				entry.releaseSlot(lifecycle)
				lifecycle.ClearSourceState(sessionID, source.ID, effectiveGen)
				_ = lifecycle.SendStatusEvent(context.Background(), ports.CaptureStatusEvent{
					SessionID:          sessionID,
					SourceID:           source.ID,
					State:              "STOPPED",
					CommandID:          stopCmdID,
					CaptureGeneration:  entry.captureGen,
					DataDrained:        false,
					DroppedPackets:     cumDrops,
					DataBarrierAborted: true,
				})
				return
			}
			// Split mode: send STOPPED(data_drained=false) on Connect AND push SourceBarrier
			// behind trailing PacketBatches on ConnectData via markerSlot (Section 7.1).
			_ = lifecycle.SendStatusEvent(context.Background(), ports.CaptureStatusEvent{
				SessionID:         sessionID,
				SourceID:          source.ID,
				State:             "STOPPED",
				CommandID:         stopCmdID,
				CaptureGeneration: entry.captureGen,
				DataDrained:       false,
				DroppedPackets:    cumDrops,
			})
			barrierEvent := ports.CaptureStatusEvent{
				SessionID:         sessionID,
				SourceID:          source.ID,
				State:             "STOPPED",
				CommandID:         stopCmdID,
				CaptureGeneration: entry.captureGen,
				DataDrained:       true,
				DroppedPackets:    cumDrops,
			}
			if entry.takeSlotOwnership() {
				if !lifecycle.EnqueueDrainMarker(barrierEvent) {
					_ = lifecycle.SendStatusEvent(context.Background(), ports.CaptureStatusEvent{
						SessionID:          sessionID,
						SourceID:           source.ID,
						State:              "STOPPED",
						CommandID:          stopCmdID,
						CaptureGeneration:  entry.captureGen,
						DataDrained:        false,
						DroppedPackets:     cumDrops,
						DataBarrierAborted: true,
					})
				}
			}
			return
		}
		event := ports.CaptureStatusEvent{
			SessionID:          sessionID,
			SourceID:           source.ID,
			State:              "STOPPED",
			CommandID:          stopCmdID,
			CaptureGeneration:  entry.captureGen,
			DataDrained:        !aborted,
			DroppedPackets:     cumDrops,
			DataBarrierAborted: aborted,
		}
		if entry.takeSlotOwnership() {
			lifecycle.EnqueueDrainMarker(event)
		} else {
			_ = lifecycle.SendStatusEvent(context.Background(), event)
		}
	}
	reportFailed := func(err error) {
		if failedSent || err == nil {
			return
		}
		if entry.stopRequested.Load() {
			emitStoppedMarker(false)
			return
		}
		failedSent = true
		cancel()
		entry.releaseSlot(lifecycle)
		var cumDrops uint64
		if lifecycle != nil {
			cumDrops = lifecycle.SourceDroppedPackets(sessionID, source.ID, effectiveGen)
		}
		_ = s.sendStatus(context.Background(), ports.CaptureStatusEvent{
			SessionID:         sessionID,
			SourceID:          source.ID,
			State:             "FAILED",
			Error:             err.Error(),
			CaptureGeneration: entry.captureGen,
			DroppedPackets:    cumDrops,
		})
	}
	reportProgress := func(final bool) {
		if s.progress == nil {
			return
		}
		now := time.Now()
		s.progress.ReportCaptureProgress(ports.CaptureProgress{
			SessionID:       sessionID,
			SourceID:        source.ID,
			NodeName:        s.nodeName,
			InterfaceName:   source.InterfaceName,
			PacketsTotal:    packetsTotal,
			BytesTotal:      bytesTotal,
			PacketsInterval: packetsInterval,
			BytesInterval:   bytesInterval,
			StartedAt:       startedAt,
			ObservedAt:      now,
			Interval:        now.Sub(lastReportAt),
			Final:           final,
		})
		packetsInterval = 0
		bytesInterval = 0
		lastReportAt = now
	}
	defer reportProgress(true)
	var progressTicker *time.Ticker
	var progressC <-chan time.Time
	if s.progress != nil && s.progressInterval > 0 {
		progressTicker = time.NewTicker(s.progressInterval)
		progressC = progressTicker.C
		defer progressTicker.Stop()
	}
	errorsChannel := captureErrors
	for {
		select {
		case err, ok := <-sourceErrors:
			if ok && err != nil {
				reportFailed(err)
			}
			return
		case <-ctx.Done():
			if entry.stopRequested.Load() && parentCtx.Err() == nil {
				// Hard stopFlushTimeout expired before engine closed batches; abort barrier honestly.
				emitStoppedMarker(true)
			}
			return
		case batch, ok := <-batches:
			if !ok {
				if entry.stopRequested.Load() {
					emitStoppedMarker(false)
					return
				}
				select {
				case err, ok := <-errorsChannel:
					if ok && err != nil && !errors.Is(err, context.Canceled) {
						reportFailed(err)
					}
				default:
				}
				return
			}
			if len(batch.Packets) == 0 {
				continue
			}
			batchBytes := batch.CapturedBytes
			if batchBytes == 0 {
				for _, packet := range batch.Packets {
					batchBytes += int(packet.CapturedLength)
				}
			}
			packetsTotal += uint64(len(batch.Packets))
			bytesTotal += uint64(batchBytes)
			packetsInterval += uint64(len(batch.Packets))
			bytesInterval += uint64(batchBytes)
			if s.metrics != nil {
				age := batch.BuildDuration
				if age <= 0 && !batch.StartedAt.IsZero() {
					age = time.Since(batch.StartedAt)
				}
				reason := batch.FlushReason
				if reason == "" {
					reason = "engine"
				}
				s.metrics.ObserveBatch(len(batch.Packets), batchBytes, age, reason)
			}
			out := domain.PacketBatch{SessionID: sessionID, NodeName: s.nodeName, InterfaceName: source.InterfaceName, Source: source, Packets: batch.Packets}
			if err := s.reporter.SendBatch(ctx, out); err != nil {
				// Non-fatal drop policy (Rv3-14, Rv3-25): queue_full / data_down never kills the capture.
				if errors.Is(err, ports.ErrBatchDropped) {
					continue
				}
				select {
				case asyncErr, ok := <-sourceErrors:
					if ok && asyncErr != nil {
						reportFailed(asyncErr)
						return
					}
				default:
				}
				reportFailed(err)
				return
			}
		case <-progressC:
			reportProgress(false)
		case err, ok := <-errorsChannel:
			if !ok {
				errorsChannel = nil
				continue
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				reportFailed(err)
			}
			return
		}
	}
}

func (s *Service) removeEntry(sessionID, sourceID string, target *activeCapture) {
	s.mu.Lock()
	if sources := s.captures[sessionID]; sources != nil && sources[sourceID] == target {
		delete(sources, sourceID)
		if len(sources) == 0 {
			delete(s.captures, sessionID)
		}
	}
	s.mu.Unlock()
}
