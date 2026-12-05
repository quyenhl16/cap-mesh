package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/interfacealias"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type StartRequest struct {
	SessionID        string
	LogicalInterface string
	Filter           string
	Snaplen          uint32
	Source           domain.CaptureSource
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
	captures          map[string]map[string]context.CancelFunc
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

func NewService(nodeName string, interfaces map[string]string, engine ports.CaptureEngine, reporter ports.AgentReporter, progress ports.CaptureProgressReporter, maxPackets int, maxDelay, progressInterval time.Duration) *Service {
	return &Service{nodeName: nodeName, interfaces: interfaces, engine: engine, reporter: reporter, progress: progress, batchMaxPackets: maxPackets, batchMaxBytes: 1024 * 1024, batchMaxDelay: maxDelay, progressInterval: progressInterval, captures: make(map[string]map[string]context.CancelFunc)}
}

func (s *Service) Start(parent context.Context, request StartRequest) error {
	source := request.Source
	logicalInterface := source.LogicalInterface
	if logicalInterface == "" {
		logicalInterface = request.LogicalInterface
	}
	iface := source.InterfaceName
	if iface == "" && source.PodIP != "" {
		if s.interfaceResolver == nil {
			return fmt.Errorf("Calico interface for pod IP %s is unresolved", source.PodIP)
		}
		var err error
		iface, err = s.interfaceResolver.Resolve(parent, source.PodIP)
		if err != nil {
			return fmt.Errorf("resolve interface for pod IP %s: %w", source.PodIP, err)
		}
	}
	if iface == "" {
		var err error
		logicalInterface, err = interfacealias.Normalize(logicalInterface)
		if err != nil {
			return err
		}
		var ok bool
		iface, ok = s.interfaces[logicalInterface]
		if !ok || iface == "" {
			return fmt.Errorf("logical interface %q is not configured", logicalInterface)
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
	source.InterfaceName = iface
	if observer, ok := s.reporter.(ports.SourceErrorObserver); ok {
		if err := observer.ValidateSourceLimits(s.batchMaxPackets, s.batchMaxBytes, source); err != nil {
			return err
		}
	}
	s.mu.Lock()
	sources := s.captures[request.SessionID]
	if sources == nil {
		sources = make(map[string]context.CancelFunc)
		s.captures[request.SessionID] = sources
	}
	if _, exists := sources[source.ID]; exists {
		s.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	sources[source.ID] = cancel
	s.mu.Unlock()

	var sourceErrors <-chan error
	unwatch := func() {}
	if observer, ok := s.reporter.(ports.SourceErrorObserver); ok {
		_, sourceErrors, unwatch = observer.WatchSourceErrors(request.SessionID, source.ID)
	}

	batches, captureErrors, err := s.engine.Capture(ctx, ports.CaptureRequest{InterfaceName: iface, Filter: request.Filter, Snaplen: request.Snaplen, MaxPackets: s.batchMaxPackets, MaxBytes: s.batchMaxBytes, MaxDelay: s.batchMaxDelay})
	if err != nil {
		unwatch()
		s.remove(request.SessionID, source.ID)
		cancel()
		return err
	}
	if err := s.reporter.SendStatus(parent, request.SessionID, source.ID, "RUNNING", ""); err != nil {
		unwatch()
		cancel()
		s.remove(request.SessionID, source.ID)
		return err
	}
	go func() {
		defer unwatch()
		defer cancel()
		s.forwardBatches(ctx, cancel, request.SessionID, source, batches, captureErrors, sourceErrors)
	}()
	return nil
}

func (s *Service) Stop(ctx context.Context, sessionID, sourceID string) error {
	s.mu.Lock()
	sources := s.captures[sessionID]
	var cancels []context.CancelFunc
	if sourceID == "" {
		for _, cancel := range sources {
			cancels = append(cancels, cancel)
		}
		delete(s.captures, sessionID)
	} else if cancel, exists := sources[sourceID]; exists {
		cancels = append(cancels, cancel)
		delete(sources, sourceID)
		if len(sources) == 0 {
			delete(s.captures, sessionID)
		}
	}
	s.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return s.reporter.SendStatus(ctx, sessionID, sourceID, "STOPPED", "")
}

func (s *Service) StopAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for sessionID, sources := range s.captures {
		for _, cancel := range sources {
			cancel()
		}
		delete(s.captures, sessionID)
	}
}

func (s *Service) forwardBatches(ctx context.Context, cancel context.CancelFunc, sessionID string, source domain.CaptureSource, batches <-chan domain.CapturedBatch, captureErrors <-chan error, sourceErrors <-chan error) {
	defer s.remove(sessionID, source.ID)
	startedAt := time.Now()
	lastReportAt := startedAt
	var packetsTotal, bytesTotal, packetsInterval, bytesInterval uint64
	failedSent := false
	reportFailed := func(err error) {
		if failedSent || err == nil {
			return
		}
		failedSent = true
		cancel()
		_ = s.reporter.SendStatus(context.Background(), sessionID, source.ID, "FAILED", err.Error())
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
			return
		case batch, ok := <-batches:
			if !ok {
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
				// If an asynchronous sender error already arrived, prefer its message.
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

func (s *Service) remove(sessionID, sourceID string) {
	s.mu.Lock()
	if sources := s.captures[sessionID]; sources != nil {
		delete(sources, sourceID)
		if len(sources) == 0 {
			delete(s.captures, sessionID)
		}
	}
	s.mu.Unlock()
}
