package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/interfacealias"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const (
	defaultMaxPods           = 100
	defaultReconcileInterval = 5 * time.Second
	defaultStopDrainTimeout  = 5 * time.Second
	defaultLegacyStopGrace   = 200 * time.Millisecond
	maxTargetsPerSession     = 110
	maxSourcesPerNode        = 50 // per-session distribution cap; agent-wide cap is advertised via RegisterAgent.limits (Rv3-33)
)

// Phase4Metrics records low-cardinality server-side control/drain metrics.
type Phase4Metrics interface {
	ObserveCommandRoundtrip(kind, mode string, duration time.Duration)
	ObserveStopDrain(mode, outcome string, duration time.Duration)
	SessionDegraded(reason string)
}

type CreateInput struct {
	Nodes            []string
	LogicalInterface string
	Targets          []domain.CaptureTarget
	Filter           string
	Snaplen          uint32
	TTL              time.Duration
	ReorderWindow    time.Duration
	Continuous       bool
	DisableRecording bool
	RequireRecording bool
}

type ListInput struct {
	Status string
	Mode   string
}

type runtimeSession struct {
	ctx            context.Context
	cancel         context.CancelFunc
	sources        map[string]domain.CaptureSource
	sourceGens     map[string]uint64
	retryScheduled bool
}

type Service struct {
	repository        ports.SessionRepository
	agents            ports.AgentCommander
	packets           ports.PacketPublisher
	recorder          ports.CaptureRecorder
	resolver          ports.WorkloadResolver
	phase4Metrics     Phase4Metrics
	subscriberSize    int
	reconcileInterval time.Duration
	stopDrainTimeout  time.Duration
	legacyStopGrace   time.Duration
	now               func() time.Time
	nextCaptureGen    atomic.Uint64
	nextCommandSeq    atomic.Uint64
	reconcileMu       sync.Mutex
	mu                sync.Mutex
	runtime           map[string]*runtimeSession
	drains            map[string]*sessionDrain
	incomplete        map[string]string
	cmdSentAt         map[string]time.Time
}

func NewService(repository ports.SessionRepository, agents ports.AgentCommander, packets ports.PacketPublisher, recorder ports.CaptureRecorder, subscriberSize int) *Service {
	return &Service{
		repository:        repository,
		agents:            agents,
		packets:           packets,
		recorder:          recorder,
		subscriberSize:    subscriberSize,
		reconcileInterval: defaultReconcileInterval,
		stopDrainTimeout:  defaultStopDrainTimeout,
		legacyStopGrace:   defaultLegacyStopGrace,
		now:               time.Now,
		runtime:           make(map[string]*runtimeSession),
		drains:            make(map[string]*sessionDrain),
		incomplete:        make(map[string]string),
		cmdSentAt:         make(map[string]time.Time),
	}
}

func (s *Service) SetStopDrainTimeout(timeout time.Duration) {
	if timeout > 0 {
		s.stopDrainTimeout = timeout
	}
}

func (s *Service) SetLegacyStopGrace(grace time.Duration) {
	if grace >= 0 {
		s.legacyStopGrace = grace
	}
}

func (s *Service) SetPhase4Metrics(m Phase4Metrics) {
	s.phase4Metrics = m
}

func (s *Service) SetWorkloadResolver(resolver ports.WorkloadResolver, interval time.Duration) {
	s.resolver = resolver
	if interval > 0 {
		s.reconcileInterval = interval
	}
}

func (s *Service) Create(ctx context.Context, input CreateInput) (domain.Session, error) {
	targets, logicalInterface, err := normalizeTargets(input)
	if err != nil {
		return domain.Session{}, err
	}
	input.Targets = targets
	input.LogicalInterface = logicalInterface
	if err := validate(input); err != nil {
		return domain.Session{}, err
	}
	if input.DisableRecording && input.RequireRecording {
		return domain.Session{}, errors.New("disable_recording and require_recording are mutually exclusive")
	}
	if input.Continuous && input.DisableRecording {
		return domain.Session{}, errors.New("disable_recording cannot be used with continuous capture")
	}
	if input.RequireRecording && s.recorder == nil {
		return domain.Session{}, &ports.RecordingAdmissionError{Reason: "recording_disabled", Detail: "server-side recording is not enabled"}
	}
	if !input.Continuous && !input.DisableRecording {
		if catalog, ok := s.recorder.(ports.SessionRecordingCatalog); ok {
			if err := catalog.CheckNormalRecordingCapacity(ctx); err != nil {
				return domain.Session{}, err
			}
		}
	}

	connected := s.schedulableNodes()
	sources, err := s.resolveInitialSources(ctx, targets, connected)
	if err != nil {
		return domain.Session{}, err
	}
	if err := s.checkNodeCaptureCapacity(sources); err != nil {
		return domain.Session{}, err
	}
	now := s.now()
	mode := domain.SessionModeNormal
	var expiresAt time.Time
	if input.Continuous {
		mode = domain.SessionModeContinuous
	} else {
		expiresAt = now.Add(input.TTL)
	}
	session := domain.Session{
		ID:               newID(),
		Nodes:            sourceNodes(sources),
		LogicalInterface: logicalInterface,
		Targets:          targets,
		Filter:           input.Filter,
		Snaplen:          input.Snaplen,
		ReorderWindow:    input.ReorderWindow,
		CreatedAt:        now,
		ExpiresAt:        expiresAt,
		Status:           domain.SessionStarting,
		Mode:             mode,
	}
	if err := s.repository.Create(ctx, session); err != nil {
		return domain.Session{}, err
	}
	if err := s.packets.OpenSession(session.ID, input.ReorderWindow, s.subscriberSize); err != nil {
		return domain.Session{}, err
	}
	if input.DisableRecording {
		session.RecordingStatus = domain.RecordingStatusDisabledByRequest
	} else if s.recorder != nil {
		session.RecordingStatus = domain.RecordingStatusEnabled
		if err := s.recorder.Start(session); err != nil {
			var admissionErr *ports.RecordingAdmissionError
			if errors.As(err, &admissionErr) && !input.Continuous && !input.RequireRecording {
				// Phase 5A (P5-01): degrade normal session to live-only when
				// memory admission or runtime capacity guard rejects recording.
				session.RecordingStatus = domain.RecordingStatusDisabledCapacity
				session.RecordingWarning = admissionErr.Error()
			} else {
				session.RecordingStatus = ""
				s.packets.CloseSession(session.ID)
				_ = session.Transition(domain.SessionFailed)
				session.Message = "start recorder: " + err.Error()
				_ = s.repository.Update(ctx, session)
				return domain.Session{}, fmt.Errorf("start recorder: %w", err)
			}
		}
	}

	runtimeCtx, cancel := context.WithCancel(context.Background())
	runtime := &runtimeSession{
		ctx:        runtimeCtx,
		cancel:     cancel,
		sources:    make(map[string]domain.CaptureSource),
		sourceGens: make(map[string]uint64),
	}
	s.mu.Lock()
	s.runtime[session.ID] = runtime
	s.mu.Unlock()

	started := 0
	var failures []string
	for _, source := range sources {
		gen, err := s.startSource(ctx, session, source)
		if err != nil {
			failures = append(failures, source.ID+": "+err.Error())
			continue
		}
		s.setRuntimeSource(session.ID, source, gen)
		started++
	}
	hasFollower := hasFollowingWorkload(targets)
	if started == 0 && !hasFollower {
		_ = s.setDesiredState(session.ID, "STOPPED")
		cancel()
		s.removeRuntime(session.ID)
		_ = session.Transition(domain.SessionFailed)
		if len(failures) == 0 {
			session.Message = "no capture sources resolved"
		} else {
			session.Message = strings.Join(failures, "; ")
		}
		s.packets.CloseSession(session.ID)
	} else {
		_ = session.Transition(domain.SessionRunning)
		if len(failures) > 0 {
			session.Message = "partial: " + strings.Join(failures, "; ")
		} else if started == 0 {
			session.Message = "waiting for workload pods"
		}
	}
	if err := s.repository.Update(ctx, session); err != nil {
		_ = s.setDesiredState(session.ID, "STOPPED")
		cancel()
		s.removeRuntime(session.ID)
		return domain.Session{}, err
	}
	if session.Status == domain.SessionRunning {
		if hasFollower {
			go s.reconcileLoop(runtimeCtx, session.ID)
		}
		if !input.Continuous {
			time.AfterFunc(input.TTL, func() { _, _ = s.Stop(context.Background(), session.ID) })
		}
	}
	return session, nil
}

// Restore rebuilds the in-memory pipeline for a session whose persisted desired
// state is RUNNING. Agents may not have reconnected yet, so source commands are
// reconciled again from AgentConnected.
func (s *Service) Restore(ctx context.Context, persisted domain.Session) (domain.Session, error) {
	if persisted.ID == "" || len(persisted.Targets) == 0 || persisted.Snaplen == 0 {
		return domain.Session{}, errors.New("invalid persisted session")
	}
	now := s.now()
	if persisted.Mode != domain.SessionModeContinuous && !persisted.ExpiresAt.IsZero() && !persisted.ExpiresAt.After(now) {
		_ = s.setDesiredState(persisted.ID, "STOPPED")
		return domain.Session{}, fmt.Errorf("session %s expired while server was unavailable", persisted.ID)
	}
	persisted.Status = domain.SessionStarting
	persisted.Message = "recovering after server restart"
	if err := s.repository.Create(ctx, persisted); err != nil {
		return domain.Session{}, err
	}
	if err := s.packets.OpenSession(persisted.ID, persisted.ReorderWindow, s.subscriberSize); err != nil {
		return domain.Session{}, err
	}
	if s.recorder != nil {
		persisted.RecordingStatus = domain.RecordingStatusEnabled
		if err := s.recorder.Start(persisted); err != nil {
			persisted.RecordingStatus = ""
			s.packets.CloseSession(persisted.ID)
			_ = persisted.Transition(domain.SessionFailed)
			persisted.Message = "restore recorder: " + err.Error()
			_ = s.repository.Update(ctx, persisted)
			return domain.Session{}, fmt.Errorf("restore recorder: %w", err)
		}
	}
	runtimeCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.runtime[persisted.ID] = &runtimeSession{
		ctx:        runtimeCtx,
		cancel:     cancel,
		sources:    make(map[string]domain.CaptureSource),
		sourceGens: make(map[string]uint64),
	}
	s.mu.Unlock()
	_ = persisted.Transition(domain.SessionRunning)
	if err := s.repository.Update(ctx, persisted); err != nil {
		cancel()
		s.removeRuntime(persisted.ID)
		return domain.Session{}, err
	}
	s.reconcileRecovered(ctx, persisted.ID)
	if hasFollowingWorkload(persisted.Targets) {
		go s.reconcileLoop(runtimeCtx, persisted.ID)
	}
	if persisted.Mode != domain.SessionModeContinuous && !persisted.ExpiresAt.IsZero() {
		remaining := persisted.ExpiresAt.Sub(now)
		if remaining > 0 {
			time.AfterFunc(remaining, func() { _, _ = s.Stop(context.Background(), persisted.ID) })
		}
	}
	return s.repository.Get(ctx, persisted.ID)
}

func (s *Service) Stop(ctx context.Context, id string) (domain.Session, error) {
	session, err := s.repository.Get(ctx, id)
	if err != nil {
		return domain.Session{}, err
	}
	if session.Status == domain.SessionStopped || session.Status == domain.SessionFailed {
		return session, nil
	}
	if session.Status == domain.SessionStopping {
		s.mu.Lock()
		existing := s.drains[id]
		s.mu.Unlock()
		if existing != nil {
			select {
			case <-existing.done:
			case <-ctx.Done():
				return domain.Session{}, ctx.Err()
			}
		}
		return s.repository.Get(ctx, id)
	}
	if session.RecordingStatus != domain.RecordingStatusDisabledByRequest &&
		session.RecordingStatus != domain.RecordingStatusDisabledCapacity {
		if err := s.setDesiredState(id, "STOPPED"); err != nil {
			return domain.Session{}, fmt.Errorf("persist stopped state: %w", err)
		}
	}
	if err := session.Transition(domain.SessionStopping); err != nil {
		return domain.Session{}, err
	}
	_ = s.repository.Update(ctx, session)

	drain := newSessionDrain()
	type stopTarget struct {
		node       string
		sourceID   string
		captureGen uint64
		commandID  string
		supportsV1 bool
	}
	var targets []stopTarget
	var touchedNodes []string
	meta, hasMeta := s.agents.(ports.AgentMetadataProvider)

	s.mu.Lock()
	runtime := s.runtime[id]
	delete(s.runtime, id)
	if runtime != nil {
		for _, source := range runtime.sources {
			gen := runtime.sourceGens[source.ID]
			supports := hasMeta && meta.NodeHasFeature(source.NodeName, featureStopDrainV1)
			isSplit := hasMeta && meta.NodeStreamMode(source.NodeName) == streamModeSplit
			cmdID := s.allocateCommandID()
			s.cmdSentAt[cmdID] = time.Now()
			targets = append(targets, stopTarget{
				node:       source.NodeName,
				sourceID:   source.ID,
				captureGen: gen,
				commandID:  cmdID,
				supportsV1: supports || isSplit,
			})
			touchedNodes = append(touchedNodes, source.NodeName)
			if supports || isSplit {
				drain.addSource(source.NodeName, source.ID, gen, isSplit)
			} else {
				drain.markLegacyPeer()
			}
		}
	} else {
		for _, node := range session.Nodes {
			supports := hasMeta && meta.NodeHasFeature(node, featureStopDrainV1)
			isSplit := hasMeta && meta.NodeStreamMode(node) == streamModeSplit
			cmdID := s.allocateCommandID()
			s.cmdSentAt[cmdID] = time.Now()
			targets = append(targets, stopTarget{
				node:       node,
				sourceID:   "",
				captureGen: 0,
				commandID:  cmdID,
				supportsV1: supports || isSplit,
			})
			touchedNodes = append(touchedNodes, node)
			if supports || isSplit {
				drain.addWildcardNode(node, isSplit)
			} else {
				drain.markLegacyPeer()
			}
		}
	}
	s.drains[id] = drain
	for _, n := range touchedNodes {
		s.syncNodeActiveCapturesLocked(n)
	}
	s.mu.Unlock()

	if runtime != nil {
		runtime.cancel()
	}

	drainStarted := time.Now()
	for _, t := range targets {
		sendErr := s.agents.Send(ctx, t.node, ports.AgentCommand{
			Kind:              "stop",
			SessionID:         session.ID,
			SourceID:          t.sourceID,
			CommandID:         t.commandID,
			CaptureGeneration: t.captureGen,
		})
		if sendErr != nil {
			s.deleteCommandTimer(t.commandID)
			if t.supportsV1 {
				drain.markSendFailed(t.node, t.sourceID)
			} else {
				s.recordIncomplete(id, "stop_send_failed")
			}
		}
	}

	timedOut := false
	needsWait := drain.finalizeRegistration()
	_, hasLegacy, _, _, _, _, _ := drain.snapshot()
	if needsWait {
		drainTimeout := s.stopDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultStopDrainTimeout
		}
		waitCtx, waitCancel := context.WithTimeout(ctx, drainTimeout)
		select {
		case <-drain.done:
		case <-waitCtx.Done():
			timedOut = true
		}
		waitCancel()
	} else if hasLegacy && len(targets) > 0 && s.legacyStopGrace > 0 {
		timer := time.NewTimer(s.legacyStopGrace)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
	drainDur := time.Since(drainStarted)

	drainReason, hasLegacy, hasSplit, hadTargets, sendFailed, aborted, remaining := drain.snapshot()
	s.mu.Lock()
	delete(s.drains, id)
	priorReason := s.incomplete[id]
	delete(s.incomplete, id)
	for _, t := range targets {
		delete(s.cmdSentAt, t.commandID)
	}
	s.mu.Unlock()

	combinedReason := mergeReason(priorReason, drainReason)
	if timedOut && remaining > 0 {
		combinedReason = mergeReason(combinedReason, "drain_timeout")
		if s.phase4Metrics != nil {
			s.phase4Metrics.SessionDegraded("drain_timeout")
		}
	}

	outcome := "complete"
	switch {
	case timedOut && remaining > 0:
		outcome = "timeout"
	case sendFailed:
		outcome = "send_failed"
	case aborted:
		outcome = "aborted"
	case hasLegacy && !hadTargets:
		outcome = "legacy_no_drain"
	}
	modeLabel := streamModeCombined
	if hasSplit {
		modeLabel = streamModeSplit
	}
	if s.phase4Metrics != nil {
		s.phase4Metrics.ObserveStopDrain(modeLabel, outcome, drainDur)
	}

	// MUST invoke RecordingIntegrityMarker BEFORE packets.CloseSession (Rv3-20, Rv3-29).
	if marker, ok := s.recorder.(ports.RecordingIntegrityMarker); ok {
		if combinedReason != "" {
			marker.MarkIncomplete(id, combinedReason)
			marker.SetDrainVerified(id, false, combinedReason)
		} else if hasLegacy {
			// Legacy 0.3.3 peer: keep COMPLETED (no false PARTIAL), but mark drain_verified=false (Rv3-29).
			marker.SetDrainVerified(id, false, "legacy_agent_no_drain")
		} else {
			marker.SetDrainVerified(id, true, "")
		}
	}

	s.packets.CloseSession(id)
	_ = session.Transition(domain.SessionStopped)
	if combinedReason != "" && session.Message == "" {
		session.Message = "partial: " + combinedReason
	}
	if err := s.repository.Update(ctx, session); err != nil {
		return domain.Session{}, err
	}
	return session, nil
}

func (s *Service) setDesiredState(sessionID, desired string) error {
	store, ok := s.recorder.(ports.CaptureRecoveryStore)
	if !ok {
		return nil
	}
	return store.SetSessionDesiredState(sessionID, desired)
}

// AgentConnected replays desired capture commands after a server restart.
func (s *Service) AgentConnected(ctx context.Context, _ string) {
	sessions, err := s.repository.List(ctx)
	if err != nil {
		return
	}
	for _, captureSession := range sessions {
		if captureSession.Status == domain.SessionRunning {
			s.reconcileRecovered(ctx, captureSession.ID)
		}
	}
}

func (s *Service) reconcileRecovered(ctx context.Context, sessionID string) {
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	captureSession, err := s.repository.Get(ctx, sessionID)
	if err != nil || captureSession.Status != domain.SessionRunning {
		return
	}
	connected := s.schedulableNodes()
	ifaceProvider, hasIfaceProvider := s.agents.(ports.AgentInterfaceProvider)
	var desired []domain.CaptureSource
	needsRetry := false
	for _, target := range captureSession.Targets {
		if target.Interface != nil {
			explicitNodes := len(target.Interface.Nodes) > 0
			nodes := target.Interface.Nodes
			if !explicitNodes {
				nodes = connected
			}
			for _, node := range nodes {
				if !slices.Contains(connected, node) {
					continue
				}
				if !explicitNodes && hasIfaceProvider && !ifaceProvider.NodeHasInterface(node, target.Interface.LogicalInterface) {
					continue
				}
				desired = append(desired, domain.CaptureSource{ID: interfaceSourceID(target.ID, node, target.Interface.LogicalInterface), TargetID: target.ID, TargetType: "interface", NodeName: node, LogicalInterface: target.Interface.LogicalInterface})
			}
			continue
		}
		if target.Workload != nil && s.resolver != nil {
			if len(connected) == 0 {
				continue
			}
			resolved, resolveErr := s.resolver.Resolve(ctx, *target.Workload, target.ID)
			if resolveErr != nil {
				needsRetry = true
				continue
			}
			for _, source := range resolved {
				if slices.Contains(connected, source.NodeName) {
					desired = append(desired, source)
				}
			}
		}
	}
	desired = uniqueSources(desired)
	if validateSourceDistribution(desired) != nil {
		return
	}
	for _, source := range desired {
		if s.hasRuntimeSource(sessionID, source.ID) {
			continue
		}
		if s.checkNodeCaptureCapacity([]domain.CaptureSource{source}) != nil {
			continue
		}
		if gen, err := s.startSource(ctx, captureSession, source); err == nil {
			s.setRuntimeSource(sessionID, source, gen)
		}
	}
	s.updateSessionNodes(ctx, sessionID)
	if s.runtimeSourceCount(sessionID) == 0 {
		captureSession, err = s.repository.Get(ctx, sessionID)
		if err == nil && captureSession.Status == domain.SessionRunning {
			captureSession.Message = "waiting for capture agents after recovery"
			_ = s.repository.Update(ctx, captureSession)
		}
	} else {
		captureSession, err = s.repository.Get(ctx, sessionID)
		if err == nil && (captureSession.Message == "recovering after server restart" ||
			captureSession.Message == "waiting for capture agents after recovery" ||
			captureSession.Message == "waiting for capture agents after disconnect" ||
			strings.HasPrefix(captureSession.Message, "waiting for capture agents after source failure")) {
			captureSession.Message = ""
			_ = s.repository.Update(ctx, captureSession)
		}
	}
	if needsRetry {
		s.scheduleRecoveryRetry(sessionID)
	}
}

func (s *Service) scheduleRecoveryRetry(sessionID string) {
	delay := s.reconcileInterval
	if delay <= 0 {
		delay = defaultReconcileInterval
	}
	s.mu.Lock()
	rt := s.runtime[sessionID]
	if rt == nil || rt.retryScheduled || (rt.ctx != nil && rt.ctx.Err() != nil) {
		s.mu.Unlock()
		return
	}
	rt.retryScheduled = true
	rtCtx := rt.ctx
	s.mu.Unlock()

	time.AfterFunc(delay, func() {
		s.mu.Lock()
		if cur := s.runtime[sessionID]; cur == rt {
			cur.retryScheduled = false
		}
		s.mu.Unlock()
		if rtCtx != nil && rtCtx.Err() != nil {
			return
		}
		s.reconcileRecovered(context.Background(), sessionID)
	})
}

func (s *Service) hasRuntimeSource(sessionID, sourceID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	runtime := s.runtime[sessionID]
	if runtime == nil {
		return false
	}
	_, exists := runtime.sources[sourceID]
	return exists
}

func (s *Service) Get(ctx context.Context, id string) (domain.Session, error) {
	return s.repository.Get(ctx, id)
}

func (s *Service) List(ctx context.Context, input ListInput) ([]domain.Session, error) {
	status := domain.SessionStatus(strings.ToUpper(strings.TrimSpace(input.Status)))
	mode := domain.SessionMode(strings.ToUpper(strings.TrimSpace(input.Mode)))
	if status != "" && status != domain.SessionStarting && status != domain.SessionRunning && status != domain.SessionStopping && status != domain.SessionStopped && status != domain.SessionFailed {
		return nil, fmt.Errorf("invalid session status %q", input.Status)
	}
	if mode != "" && mode != domain.SessionModeNormal && mode != domain.SessionModeContinuous {
		return nil, fmt.Errorf("invalid session mode %q", input.Mode)
	}
	sessions, err := s.repository.List(ctx)
	if err != nil {
		return nil, err
	}
	filtered := make([]domain.Session, 0, len(sessions))
	for _, captureSession := range sessions {
		if status != "" && captureSession.Status != status {
			continue
		}
		if mode != "" && captureSession.Mode != mode {
			continue
		}
		filtered = append(filtered, captureSession)
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].CreatedAt.Equal(filtered[j].CreatedAt) {
			return filtered[i].ID < filtered[j].ID
		}
		return filtered[i].CreatedAt.After(filtered[j].CreatedAt)
	})
	return filtered, nil
}

func (s *Service) AgentDisconnected(ctx context.Context, node string) {
	s.mu.Lock()
	for sid, runtime := range s.runtime {
		removedAny := false
		for sourceID, source := range runtime.sources {
			if source.NodeName == node {
				delete(runtime.sources, sourceID)
				delete(runtime.sourceGens, sourceID)
				removedAny = true
			}
		}
		if removedAny {
			s.incomplete[sid] = mergeReason(s.incomplete[sid], "agent_disconnect")
		}
	}
	drains := make([]*sessionDrain, 0, len(s.drains))
	for _, d := range s.drains {
		drains = append(drains, d)
	}
	s.syncNodeActiveCapturesLocked(node)
	s.mu.Unlock()
	for _, d := range drains {
		d.markNodeDisconnected(node)
	}
	sessions, err := s.repository.List(ctx)
	if err != nil {
		return
	}
	for _, captureSession := range sessions {
		if captureSession.Status != domain.SessionRunning || !slices.Contains(captureSession.Nodes, node) {
			continue
		}
		s.markRecorderIncomplete(captureSession.ID, "agent_disconnect")
		if s.phase4Metrics != nil {
			s.phase4Metrics.SessionDegraded("agent_disconnect")
		}
		captureSession.Message = "partial: agent disconnected: " + node
		connected := s.agents.ConnectedNodes()
		hasActiveNode := false
		for _, sessionNode := range captureSession.Nodes {
			hasActiveNode = hasActiveNode || slices.Contains(connected, sessionNode)
		}
		if !hasActiveNode && !hasFollowingWorkload(captureSession.Targets) {
			if captureSession.Mode == domain.SessionModeContinuous {
				captureSession.Nodes = nil
				captureSession.Message = "waiting for capture agents after disconnect"
				_ = s.repository.Update(ctx, captureSession)
				continue
			}
			_ = captureSession.Transition(domain.SessionFailed)
			captureSession.Message = "all capture agents disconnected"
			_ = s.setDesiredState(captureSession.ID, "STOPPED")
			s.packets.CloseSession(captureSession.ID)
		}
		_ = s.repository.Update(ctx, captureSession)
	}
}

// AgentDataDown marks all active sessions with sources on node as incomplete
// with reason="data_stream_eof" (possible in-flight packet loss during transient
// ConnectData EOF/reset) while keeping sessions RUNNING for seamless reattach (Rv3-16, Rv3-32b).
func (s *Service) AgentDataDown(ctx context.Context, node string) {
	s.mu.Lock()
	var affected []string
	for sid, rt := range s.runtime {
		for _, src := range rt.sources {
			if src.NodeName == node {
				affected = append(affected, sid)
				s.incomplete[sid] = mergeReason(s.incomplete[sid], "data_stream_eof")
				break
			}
		}
	}
	s.mu.Unlock()
	for _, sid := range affected {
		s.markRecorderIncomplete(sid, "data_stream_eof")
		if s.phase4Metrics != nil {
			s.phase4Metrics.SessionDegraded("data_stream_eof")
		}
		if sess, err := s.repository.Get(ctx, sid); err == nil && sess.Status == domain.SessionRunning && sess.Message == "" {
			sess.Message = "partial: data_stream_eof on " + node
			_ = s.repository.Update(ctx, sess)
		}
	}
}

// AgentDataRecovered triggers recovery reconciliation when a node transitions
// from CONTROL_ONLY_DEGRADED back to READY (Table 6.4.B).
func (s *Service) AgentDataRecovered(ctx context.Context, node string) {
	s.AgentConnected(ctx, node)
}

// SourceBarrier feeds trailing ConnectData SourceBarrier arrivals into the
// session drainTracker (Rv3-19, Section 7.1).
func (s *Service) SourceBarrier(_ context.Context, event ports.SourceBarrierEvent) {
	if event.DroppedPackets > 0 {
		s.recordIncomplete(event.SessionID, "agent_drop")
		s.markRecorderIncomplete(event.SessionID, "agent_drop")
	}
	s.mu.Lock()
	drain := s.drains[event.SessionID]
	s.mu.Unlock()
	if drain != nil {
		drain.observeBarrier(event)
	}
}

// CaptureStatus handles all Phase 4 lifecycle transitions (RUNNING, DEGRADED,
// STOPPED, FAILED) and routes generation-checked drain completions (Rv3-26, Rv3-30).
func (s *Service) CaptureStatus(ctx context.Context, event ports.CaptureStatusEvent) {
	if event.CommandID != "" && (event.State == "RUNNING" || event.State == "STOPPED") {
		if startedAt, ok := s.popCommandTimer(event.CommandID); ok && s.phase4Metrics != nil {
			kind := "start"
			if event.State == "STOPPED" {
				kind = "stop"
			}
			modeLabel := streamModeCombined
			if meta, ok := s.agents.(ports.AgentMetadataProvider); ok && meta.NodeStreamMode(event.Node) == streamModeSplit {
				modeLabel = streamModeSplit
			}
			s.phase4Metrics.ObserveCommandRoundtrip(kind, modeLabel, time.Since(startedAt))
		}
	}

	s.mu.Lock()
	drain := s.drains[event.SessionID]
	s.mu.Unlock()
	if drain != nil {
		drain.observeStatus(event)
	}

	if event.DroppedPackets > 0 || event.State == "DEGRADED" {
		s.recordIncomplete(event.SessionID, "agent_drop")
		s.markRecorderIncomplete(event.SessionID, "agent_drop")
		if event.State == "DEGRADED" {
			if s.phase4Metrics != nil {
				s.phase4Metrics.SessionDegraded("agent_drop")
			}
			if sess, err := s.repository.Get(ctx, event.SessionID); err == nil && sess.Status == domain.SessionRunning {
				sess.Message = fmt.Sprintf("partial: agent %s dropped %d packets on %s", event.Node, event.DroppedPackets, event.SourceID)
				_ = s.repository.Update(ctx, sess)
			}
			return
		}
	}

	if event.State != "FAILED" || event.SourceID == "" {
		return
	}
	if !s.deleteRuntimeSourceIfGen(event.SessionID, event.SourceID, event.CaptureGeneration) {
		return
	}
	s.recordIncomplete(event.SessionID, "source_failed")
	s.markRecorderIncomplete(event.SessionID, "source_failed")
	session, err := s.repository.Get(ctx, event.SessionID)
	if err != nil || session.Status != domain.SessionRunning {
		return
	}
	session.Message = "partial: source " + event.SourceID + " on " + event.Node + " failed: " + event.Error
	if s.runtimeSourceCount(event.SessionID) == 0 && !hasFollowingWorkload(session.Targets) {
		if session.Mode == domain.SessionModeContinuous {
			session.Message = "waiting for capture agents after source failure: " + event.Error
		} else {
			_ = session.Transition(domain.SessionFailed)
			session.Message = "all capture sources failed: " + event.Error
			s.packets.CloseSession(event.SessionID)
			_ = s.setDesiredState(event.SessionID, "STOPPED")
			s.removeRuntime(event.SessionID)
		}
	}
	_ = s.repository.Update(ctx, session)
	s.updateSessionNodes(ctx, event.SessionID)
}

func (s *Service) runtimeSourceCount(sessionID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if runtime := s.runtime[sessionID]; runtime != nil {
		return len(runtime.sources)
	}
	return 0
}

func (s *Service) resolveInitialSources(ctx context.Context, targets []domain.CaptureTarget, connected []string) ([]domain.CaptureSource, error) {
	var sources []domain.CaptureSource
	workloadPods := 0
	ifaceProvider, hasIfaceProvider := s.agents.(ports.AgentInterfaceProvider)
	for _, target := range targets {
		if target.Interface != nil {
			explicitNodes := len(target.Interface.Nodes) > 0
			nodes := append([]string(nil), target.Interface.Nodes...)
			if !explicitNodes {
				if hasIfaceProvider {
					for _, node := range connected {
						if ifaceProvider.NodeHasInterface(node, target.Interface.LogicalInterface) {
							nodes = append(nodes, node)
						}
					}
					if len(nodes) == 0 {
						nodes = append(nodes, connected...)
					}
				} else {
					nodes = append(nodes, connected...)
				}
			}
			if len(nodes) == 0 {
				return nil, fmt.Errorf("%w: no agents connected", ports.ErrUnavailable)
			}
			for _, node := range nodes {
				if !slices.Contains(connected, node) {
					return nil, fmt.Errorf("%w: agent %q is not connected", ports.ErrUnavailable, node)
				}
				sources = append(sources, domain.CaptureSource{ID: interfaceSourceID(target.ID, node, target.Interface.LogicalInterface), TargetID: target.ID, TargetType: "interface", NodeName: node, LogicalInterface: target.Interface.LogicalInterface})
			}
			continue
		}
		if target.Workload != nil {
			if s.resolver == nil {
				return nil, errors.New("workload capture is not configured on the server")
			}
			resolved, err := s.resolver.Resolve(ctx, *target.Workload, target.ID)
			if err != nil {
				return nil, fmt.Errorf("resolve workload target %q: %w", target.ID, err)
			}
			if len(resolved) > int(target.Workload.MaxPods) {
				return nil, fmt.Errorf("workload target %q resolved %d pods, maximum is %d", target.ID, len(resolved), target.Workload.MaxPods)
			}
			workloadPods += len(resolved)
			if workloadPods > defaultMaxPods {
				return nil, fmt.Errorf("workload targets resolved %d pods, session maximum is %d", workloadPods, defaultMaxPods)
			}
			sources = append(sources, resolved...)
		}
	}
	result := uniqueSources(sources)
	if err := validateSourceDistribution(result); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Service) schedulableNodes() []string {
	if meta, ok := s.agents.(ports.AgentMetadataProvider); ok {
		return meta.CaptureReadyNodes()
	}
	return s.agents.ConnectedNodes()
}

func (s *Service) startSource(ctx context.Context, session domain.Session, source domain.CaptureSource) (uint64, error) {
	if !slices.Contains(s.schedulableNodes(), source.NodeName) {
		return 0, fmt.Errorf("%w: agent %q is not ready for capture", ports.ErrUnavailable, source.NodeName)
	}
	filter := session.Filter
	if source.TargetType == "workload" {
		target := findTarget(session.Targets, source.TargetID)
		if target == nil || target.Workload == nil {
			return 0, fmt.Errorf("workload target %q not found", source.TargetID)
		}
		filter = workloadFilter(target.Workload.Direction, source.PodIP, filter)
	}
	gen := s.nextCaptureGen.Add(1)
	cmdID := s.allocateCommandID()
	s.mu.Lock()
	s.cmdSentAt[cmdID] = time.Now()
	s.mu.Unlock()
	err := s.agents.Send(ctx, source.NodeName, ports.AgentCommand{
		Kind:              "start",
		SessionID:         session.ID,
		SourceID:          source.ID,
		LogicalInterface:  source.LogicalInterface,
		Filter:            filter,
		Snaplen:           session.Snaplen,
		Source:            source,
		CommandID:         cmdID,
		CaptureGeneration: gen,
	})
	if err != nil {
		s.deleteCommandTimer(cmdID)
		return 0, err
	}
	return gen, nil
}

func (s *Service) reconcileLoop(ctx context.Context, sessionID string) {
	ticker := time.NewTicker(s.reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.reconcile(ctx, sessionID)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Service) reconcile(ctx context.Context, sessionID string) {
	session, err := s.repository.Get(ctx, sessionID)
	if err != nil || session.Status != domain.SessionRunning {
		return
	}
	for _, target := range session.Targets {
		if target.Workload == nil || !target.Workload.Follow {
			continue
		}
		resolved, err := s.resolver.Resolve(ctx, *target.Workload, target.ID)
		if err != nil || len(resolved) > int(target.Workload.MaxPods) || s.workloadSourceCountExcluding(sessionID, target.ID)+len(resolved) > defaultMaxPods {
			continue
		}
		projected := s.runtimeSourcesExcluding(sessionID, target.ID)
		projected = append(projected, resolved...)
		if validateSourceDistribution(projected) != nil {
			continue
		}
		desired := make(map[string]domain.CaptureSource, len(resolved))
		for _, source := range resolved {
			desired[source.ID] = source
		}
		current := s.runtimeSources(sessionID, target.ID)
		for id, source := range current {
			wanted, exists := desired[id]
			if exists && wanted.NodeName == source.NodeName && wanted.InterfaceName == source.InterfaceName && wanted.PodIP == source.PodIP {
				delete(desired, id)
				continue
			}
			gen := s.runtimeSourceGen(sessionID, source.ID)
			_ = s.agents.Send(ctx, source.NodeName, ports.AgentCommand{
				Kind:              "stop",
				SessionID:         sessionID,
				SourceID:          source.ID,
				CommandID:         s.allocateCommandID(),
				CaptureGeneration: gen,
			})
			s.deleteRuntimeSource(sessionID, source.ID)
		}
		for _, source := range desired {
			if s.checkNodeCaptureCapacity([]domain.CaptureSource{source}) != nil {
				continue
			}
			if gen, err := s.startSource(ctx, session, source); err == nil {
				s.setRuntimeSource(sessionID, source, gen)
			}
		}
	}
	s.updateSessionNodes(ctx, sessionID)
}

func (s *Service) workloadSourceCountExcluding(sessionID, targetID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	if runtime := s.runtime[sessionID]; runtime != nil {
		for _, source := range runtime.sources {
			if source.TargetType == "workload" && source.TargetID != targetID {
				count++
			}
		}
	}
	return count
}

func (s *Service) runtimeSourcesExcluding(sessionID, targetID string) []domain.CaptureSource {
	s.mu.Lock()
	defer s.mu.Unlock()
	var sources []domain.CaptureSource
	if runtime := s.runtime[sessionID]; runtime != nil {
		for _, source := range runtime.sources {
			if source.TargetID != targetID {
				sources = append(sources, source)
			}
		}
	}
	return sources
}

func (s *Service) runtimeSources(sessionID, targetID string) map[string]domain.CaptureSource {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]domain.CaptureSource)
	if runtime := s.runtime[sessionID]; runtime != nil {
		for id, source := range runtime.sources {
			if source.TargetID == targetID {
				out[id] = source
			}
		}
	}
	return out
}

func (s *Service) setRuntimeSource(sessionID string, source domain.CaptureSource, captureGen uint64) {
	s.mu.Lock()
	if runtime := s.runtime[sessionID]; runtime != nil {
		runtime.sources[source.ID] = source
		if runtime.sourceGens == nil {
			runtime.sourceGens = make(map[string]uint64)
		}
		runtime.sourceGens[source.ID] = captureGen
		s.syncNodeActiveCapturesLocked(source.NodeName)
	}
	s.mu.Unlock()
}

func (s *Service) runtimeSourceGen(sessionID, sourceID string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if runtime := s.runtime[sessionID]; runtime != nil {
		return runtime.sourceGens[sourceID]
	}
	return 0
}

func (s *Service) deleteRuntimeSource(sessionID, sourceID string) {
	_ = s.deleteRuntimeSourceIfGen(sessionID, sourceID, 0)
}

func (s *Service) deleteRuntimeSourceIfGen(sessionID, sourceID string, captureGen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	runtime := s.runtime[sessionID]
	if runtime == nil {
		return true
	}
	src, exists := runtime.sources[sourceID]
	if !exists {
		return captureGen == 0
	}
	if curGen := runtime.sourceGens[sourceID]; captureGen > 0 && curGen > 0 && captureGen != curGen {
		return false
	}
	delete(runtime.sources, sourceID)
	delete(runtime.sourceGens, sourceID)
	s.syncNodeActiveCapturesLocked(src.NodeName)
	return true
}

func (s *Service) removeRuntime(sessionID string) {
	s.mu.Lock()
	runtime := s.runtime[sessionID]
	delete(s.runtime, sessionID)
	var nodes []string
	if runtime != nil {
		runtime.cancel()
		for _, src := range runtime.sources {
			nodes = append(nodes, src.NodeName)
		}
	}
	for _, n := range nodes {
		s.syncNodeActiveCapturesLocked(n)
	}
	s.mu.Unlock()
}

func (s *Service) checkNodeCaptureCapacity(newSources []domain.CaptureSource) error {
	meta, ok := s.agents.(ports.AgentMetadataProvider)
	if !ok || len(newSources) == 0 {
		return nil
	}
	adding := make(map[string]int)
	for _, src := range newSources {
		if src.NodeName != "" {
			adding[src.NodeName]++
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for node, addCount := range adding {
		limit := meta.NodeMaxActiveCaptures(node)
		if limit == 0 {
			continue
		}
		active := s.countActiveSourcesOnNodeLocked(node)
		if active+addCount > int(limit) {
			return fmt.Errorf("%w: node %q has %d active captures, adding %d exceeds agent limit %d", ports.ErrAgentCaptureLimit, node, active, addCount, limit)
		}
	}
	return nil
}

func (s *Service) countActiveSourcesOnNodeLocked(node string) int {
	total := 0
	for _, rt := range s.runtime {
		for _, src := range rt.sources {
			if src.NodeName == node {
				total++
			}
		}
	}
	return total
}

func (s *Service) syncNodeActiveCapturesLocked(node string) {
	if node == "" {
		return
	}
	meta, ok := s.agents.(ports.AgentMetadataProvider)
	if !ok {
		return
	}
	meta.SetNodeActiveCaptures(node, uint32(s.countActiveSourcesOnNodeLocked(node)))
}

func (s *Service) allocateCommandID() string {
	return fmt.Sprintf("cmd-%d", s.nextCommandSeq.Add(1))
}

func (s *Service) popCommandTimer(commandID string) (time.Time, bool) {
	s.mu.Lock()
	t, ok := s.cmdSentAt[commandID]
	if ok {
		delete(s.cmdSentAt, commandID)
	}
	s.mu.Unlock()
	return t, ok
}

func (s *Service) deleteCommandTimer(commandID string) {
	s.mu.Lock()
	delete(s.cmdSentAt, commandID)
	s.mu.Unlock()
}

func (s *Service) recordIncomplete(sessionID, reason string) {
	if sessionID == "" || reason == "" {
		return
	}
	s.mu.Lock()
	s.incomplete[sessionID] = mergeReason(s.incomplete[sessionID], reason)
	s.mu.Unlock()
}

func (s *Service) markRecorderIncomplete(sessionID, reason string) {
	if marker, ok := s.recorder.(ports.RecordingIntegrityMarker); ok && sessionID != "" {
		marker.MarkIncomplete(sessionID, reason)
	}
}

func (s *Service) updateSessionNodes(ctx context.Context, sessionID string) {
	s.mu.Lock()
	runtime := s.runtime[sessionID]
	var sources []domain.CaptureSource
	if runtime != nil {
		for _, source := range runtime.sources {
			sources = append(sources, source)
		}
	}
	s.mu.Unlock()
	session, err := s.repository.Get(ctx, sessionID)
	if err != nil {
		return
	}
	session.Nodes = sourceNodes(sources)
	if len(session.Nodes) == 0 && hasFollowingWorkload(session.Targets) && (session.Message == "" || session.Message == "waiting for workload pods") {
		session.Message = "waiting for workload pods"
	} else if session.Message == "waiting for workload pods" {
		session.Message = ""
	}
	_ = s.repository.Update(ctx, session)
}

func normalizeTargets(input CreateInput) ([]domain.CaptureTarget, string, error) {
	targets := append([]domain.CaptureTarget(nil), input.Targets...)
	if len(targets) == 0 {
		logical, err := interfacealias.Normalize(input.LogicalInterface)
		if err != nil {
			return nil, "", err
		}
		return []domain.CaptureTarget{{ID: "legacy-interface", Interface: &domain.InterfaceTarget{Nodes: append([]string(nil), input.Nodes...), LogicalInterface: logical}}}, logical, nil
	}
	logicalInterface := ""
	ids := make(map[string]struct{})
	for i := range targets {
		if targets[i].ID == "" {
			targets[i].ID = fmt.Sprintf("target-%d", i+1)
		}
		if _, exists := ids[targets[i].ID]; exists {
			return nil, "", fmt.Errorf("duplicate target ID %q", targets[i].ID)
		}
		ids[targets[i].ID] = struct{}{}
		if (targets[i].Interface == nil) == (targets[i].Workload == nil) {
			return nil, "", fmt.Errorf("target %q must contain exactly one target type", targets[i].ID)
		}
		if targets[i].Interface != nil {
			alias, err := interfacealias.Normalize(targets[i].Interface.LogicalInterface)
			if err != nil {
				return nil, "", fmt.Errorf("target %q: %w", targets[i].ID, err)
			}
			targets[i].Interface.LogicalInterface = alias
			if logicalInterface == "" {
				logicalInterface = alias
			}
		}
		if targets[i].Workload != nil {
			workload := targets[i].Workload
			workload.Namespace = strings.TrimSpace(workload.Namespace)
			workload.Kind = strings.ToLower(strings.TrimSpace(workload.Kind))
			workload.Name = strings.TrimSpace(workload.Name)
			workload.Direction = strings.ToLower(strings.TrimSpace(workload.Direction))
			if workload.Direction == "" {
				workload.Direction = "egress"
			}
			if workload.MaxPods == 0 {
				workload.MaxPods = defaultMaxPods
			}
		}
	}
	return targets, logicalInterface, nil
}

func validate(input CreateInput) error {
	switch {
	case input.Snaplen < 1 || input.Snaplen > 65535:
		return errors.New("snaplen must be between 1 and 65535")
	case !input.Continuous && (input.TTL < time.Second || input.TTL > 24*time.Hour):
		return errors.New("TTL must be between 1 second and 24 hours")
	case input.ReorderWindow < 0 || input.ReorderWindow > 5*time.Second:
		return errors.New("reorder window must be between 0 and 5 seconds")
	case len(input.Filter) > 4096:
		return errors.New("filter is too long")
	case len(input.Targets) == 0:
		return errors.New("at least one capture target is required")
	case len(input.Targets) > maxTargetsPerSession:
		return fmt.Errorf("too many capture targets: maximum is %d", maxTargetsPerSession)
	}
	for _, target := range input.Targets {
		if target.Interface != nil {
			if len(target.Interface.Nodes) > 100 {
				return fmt.Errorf("target %q has too many nodes", target.ID)
			}
			continue
		}
		workload := target.Workload
		if workload.Namespace == "" || workload.Name == "" {
			return fmt.Errorf("target %q requires workload namespace and name", target.ID)
		}
		if workload.Kind != "statefulset" && workload.Kind != "deployment" {
			return fmt.Errorf("target %q workload kind must be statefulset or deployment", target.ID)
		}
		if workload.Direction != "egress" && workload.Direction != "ingress" && workload.Direction != "both" {
			return fmt.Errorf("target %q direction must be egress, ingress, or both", target.ID)
		}
		if workload.MaxPods > defaultMaxPods {
			return fmt.Errorf("target %q max pods must not exceed %d", target.ID, defaultMaxPods)
		}
	}
	return nil
}

func interfaceSourceID(targetID, node, alias string) string {
	return "interface:" + targetID + ":" + node + ":" + alias
}

func workloadFilter(direction, podIP, extra string) string {
	base := "host " + podIP
	switch direction {
	case "egress":
		base = "src host " + podIP
	case "ingress":
		base = "dst host " + podIP
	}
	if strings.TrimSpace(extra) == "" {
		return base
	}
	return "(" + base + ") and (" + extra + ")"
}

func findTarget(targets []domain.CaptureTarget, id string) *domain.CaptureTarget {
	for i := range targets {
		if targets[i].ID == id {
			return &targets[i]
		}
	}
	return nil
}

func hasFollowingWorkload(targets []domain.CaptureTarget) bool {
	for _, target := range targets {
		if target.Workload != nil && target.Workload.Follow {
			return true
		}
	}
	return false
}

func uniqueSources(input []domain.CaptureSource) []domain.CaptureSource {
	seen := make(map[string]struct{}, len(input))
	out := make([]domain.CaptureSource, 0, len(input))
	for _, source := range input {
		if source.ID == "" {
			continue
		}
		if _, exists := seen[source.ID]; exists {
			continue
		}
		seen[source.ID] = struct{}{}
		out = append(out, source)
	}
	return out
}

func sourceNodes(sources []domain.CaptureSource) []string {
	seen := make(map[string]struct{})
	for _, source := range sources {
		if source.NodeName != "" {
			seen[source.NodeName] = struct{}{}
		}
	}
	nodes := make([]string, 0, len(seen))
	for node := range seen {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	return nodes
}

func validateSourceDistribution(sources []domain.CaptureSource) error {
	counts := make(map[string]int)
	for _, source := range sources {
		counts[source.NodeName]++
		if counts[source.NodeName] > maxSourcesPerNode {
			return fmt.Errorf("node %q has %d capture sources, maximum is %d", source.NodeName, counts[source.NodeName], maxSourcesPerNode)
		}
	}
	return nil
}

func newID() string {
	var value [8]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return "session-" + hex.EncodeToString(value[:])
}
