package agent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const defaultCommandQueueSize = 128

// CommandExecutorMetrics records low-cardinality agent command executor telemetry.
type CommandExecutorMetrics interface {
	ObserveCommandQueueDepth(depth int)
	ObserveCommandExecDuration(kind string, duration time.Duration)
}

type executorKey struct {
	sessionID string
	sourceID  string
}

type execItem struct {
	kind      string // "start" | "stop"
	ctx       context.Context
	start     StartRequest
	sessionID string
	sourceID  string
	commandID string
	gen       uint64
}

// CommandExecutor executes StartCapture and StopCapture asynchronously outside
// AgentTransport.Connect's loop so slow PodInterfaceResolver / dumpcap -ddd /
// mmap initialization never blocks Heartbeat or concurrent sessions (Rv3-08,
// Rv3-31, Rv3-33). Concurrency is bounded globally by the agent-wide capture
// limit (CAPMESH_AGENT_MAX_ACTIVE_CAPTURES, default 256) rather than per-session
// maxSourcesPerNode=50.
type CommandExecutor struct {
	service   *Service
	metrics   CommandExecutorMetrics
	queue     chan execItem
	depth     atomic.Int64
	mu        sync.Mutex
	knownGen  map[executorKey]uint64
	activeGen map[executorKey]uint64
	closed    bool
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// NewCommandExecutor constructs and starts an asynchronous CommandExecutor.
func NewCommandExecutor(service *Service, queueSize int, metrics CommandExecutorMetrics) *CommandExecutor {
	if queueSize < 1 {
		queueSize = defaultCommandQueueSize
	}
	e := &CommandExecutor{
		service:   service,
		metrics:   metrics,
		queue:     make(chan execItem, queueSize),
		knownGen:  make(map[executorKey]uint64),
		activeGen: make(map[executorKey]uint64),
		stopCh:    make(chan struct{}),
	}
	e.wg.Add(1)
	go e.dispatchLoop()
	return e
}

// EnqueueStart schedules StartCapture non-blockingly under controlGenCtx.
func (e *CommandExecutor) EnqueueStart(controlGenCtx context.Context, req StartRequest) error {
	sourceID := req.Source.ID
	if sourceID == "" {
		logical := req.Source.LogicalInterface
		if logical == "" {
			logical = req.LogicalInterface
		}
		sourceID = "interface:" + logical
	}
	if req.CaptureGeneration > 0 {
		key := executorKey{sessionID: req.SessionID, sourceID: sourceID}
		e.mu.Lock()
		if cur, ok := e.activeGen[key]; ok && cur == req.CaptureGeneration {
			e.mu.Unlock()
			return nil // idempotent duplicate StartCapture
		}
		if prev, ok := e.knownGen[key]; ok && req.CaptureGeneration < prev {
			e.mu.Unlock()
			return nil // stale out-of-order StartCapture
		}
		e.knownGen[key] = req.CaptureGeneration
		e.activeGen[key] = req.CaptureGeneration
		e.mu.Unlock()
	}

	item := execItem{
		kind:      "start",
		ctx:       controlGenCtx,
		start:     req,
		sessionID: req.SessionID,
		sourceID:  sourceID,
		commandID: req.CommandID,
		gen:       req.CaptureGeneration,
	}
	return e.enqueue(item)
}

// EnqueueStop schedules StopCapture non-blockingly under controlGenCtx.
func (e *CommandExecutor) EnqueueStop(controlGenCtx context.Context, sessionID, sourceID, commandID string, captureGen uint64) error {
	if sourceID != "" && captureGen > 0 {
		key := executorKey{sessionID: sessionID, sourceID: sourceID}
		e.mu.Lock()
		if prev, ok := e.knownGen[key]; ok && captureGen < prev {
			e.mu.Unlock()
			return nil // stale StopCapture
		}
		e.knownGen[key] = captureGen
		if cur, ok := e.activeGen[key]; ok && cur == captureGen {
			delete(e.activeGen, key)
		}
		e.mu.Unlock()
	} else if sourceID == "" {
		e.mu.Lock()
		for k := range e.activeGen {
			if k.sessionID == sessionID {
				delete(e.activeGen, k)
			}
		}
		e.mu.Unlock()
	}

	item := execItem{
		kind:      "stop",
		ctx:       controlGenCtx,
		sessionID: sessionID,
		sourceID:  sourceID,
		commandID: commandID,
		gen:       captureGen,
	}
	return e.enqueue(item)
}

func (e *CommandExecutor) enqueue(item execItem) error {
	select {
	case <-e.stopCh:
		return ports.ErrUnavailable
	default:
	}
	select {
	case e.queue <- item:
		d := e.depth.Add(1)
		if e.metrics != nil {
			e.metrics.ObserveCommandQueueDepth(int(d))
		}
		return nil
	default:
		// If start queue is momentarily saturated, run in a bounded fallback only for
		// Stop so StopCapture is never dropped behind a burst of Starts.
		if item.kind == "stop" {
			e.wg.Add(1)
			go func() {
				defer e.wg.Done()
				e.runItem(item)
			}()
			return nil
		}
		e.clearActiveGen(item.sessionID, item.sourceID, item.gen)
		return errors.New("agent command queue full")
	}
}

// Reset clears the capture_generation idempotency table whenever Connect closes
// (paired with Service.StopAll) so a restarted server issuing capture_generation=1
// is accepted cleanly (Rv3-08).
func (e *CommandExecutor) Reset() {
	e.mu.Lock()
	clear(e.knownGen)
	clear(e.activeGen)
	e.mu.Unlock()
	for {
		select {
		case <-e.queue:
			d := e.depth.Add(-1)
			if d < 0 {
				e.depth.Store(0)
				d = 0
			}
			if e.metrics != nil {
				e.metrics.ObserveCommandQueueDepth(int(d))
			}
		default:
			return
		}
	}
}

// Close shuts down the dispatcher loop and waits for in-flight workers.
func (e *CommandExecutor) Close() {
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.stopCh)
	}
	e.mu.Unlock()
	e.wg.Wait()
}

func (e *CommandExecutor) dispatchLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case item := <-e.queue:
			d := e.depth.Add(-1)
			if d < 0 {
				e.depth.Store(0)
				d = 0
			}
			if e.metrics != nil {
				e.metrics.ObserveCommandQueueDepth(int(d))
			}
			if item.kind == "start" {
				if item.ctx.Err() != nil {
					continue
				}
				started := time.Now()
				reserved, err := e.service.reserveStart(item.ctx, item.start)
				if err != nil {
					e.clearActiveGen(item.sessionID, item.sourceID, item.gen)
					e.wg.Add(1)
					go func(cmd execItem, startErr error, t0 time.Time) {
						defer e.wg.Done()
						defer func() {
							if e.metrics != nil {
								e.metrics.ObserveCommandExecDuration(cmd.kind, time.Since(t0))
							}
						}()
						if cmd.ctx.Err() != nil {
							return
						}
						_ = e.service.sendStatus(cmd.ctx, ports.CaptureStatusEvent{
							SessionID:         cmd.sessionID,
							SourceID:          cmd.sourceID,
							State:             "FAILED",
							Error:             startErr.Error(),
							CommandID:         cmd.commandID,
							CaptureGeneration: cmd.gen,
						})
					}(item, err, started)
					continue
				}
				if reserved.duplicate {
					if e.metrics != nil {
						e.metrics.ObserveCommandExecDuration(item.kind, time.Since(started))
					}
					continue
				}
				e.wg.Add(1)
				go func(cmd execItem, res *reservedStart, t0 time.Time) {
					defer e.wg.Done()
					defer func() {
						if e.metrics != nil {
							e.metrics.ObserveCommandExecDuration(cmd.kind, time.Since(t0))
						}
					}()
					if err := e.service.completeStart(cmd.ctx, cmd.start, res); err != nil {
						e.clearActiveGen(cmd.sessionID, cmd.sourceID, cmd.gen)
						if cmd.ctx.Err() != nil {
							return
						}
						_ = e.service.sendStatus(cmd.ctx, ports.CaptureStatusEvent{
							SessionID:         cmd.sessionID,
							SourceID:          res.source.ID,
							State:             "FAILED",
							Error:             err.Error(),
							CommandID:         cmd.commandID,
							CaptureGeneration: cmd.gen,
						})
					}
				}(item, reserved, started)
				continue
			}
			e.wg.Add(1)
			go func(cmd execItem) {
				defer e.wg.Done()
				e.runItem(cmd)
			}(item)
		}
	}
}

func (e *CommandExecutor) runItem(item execItem) {
	started := time.Now()
	defer func() {
		if e.metrics != nil {
			e.metrics.ObserveCommandExecDuration(item.kind, time.Since(started))
		}
	}()
	if item.ctx.Err() != nil {
		return
	}
	switch item.kind {
	case "start":
		if err := e.service.Start(item.ctx, item.start); err != nil {
			e.clearActiveGen(item.sessionID, item.sourceID, item.gen)
			if item.ctx.Err() != nil {
				return
			}
			_ = e.service.sendStatus(item.ctx, ports.CaptureStatusEvent{
				SessionID:         item.sessionID,
				SourceID:          item.sourceID,
				State:             "FAILED",
				Error:             err.Error(),
				CommandID:         item.commandID,
				CaptureGeneration: item.gen,
			})
		}
	case "stop":
		_ = e.service.StopWithOptions(item.ctx, item.sessionID, item.sourceID, item.commandID, item.gen)
	}
}

func (e *CommandExecutor) clearActiveGen(sessionID, sourceID string, gen uint64) {
	if gen == 0 {
		return
	}
	key := executorKey{sessionID: sessionID, sourceID: sourceID}
	e.mu.Lock()
	if cur, ok := e.activeGen[key]; ok && cur == gen {
		delete(e.activeGen, key)
	}
	e.mu.Unlock()
}
