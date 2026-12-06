package stallharness

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

// SyntheticEngineConfig configures a deterministic ports.CaptureEngine that
// reproduces AFPacket's 0.3.3 batching and channel buffering behavior
// (afpacket_linux.go:62, 136-214) without requiring Linux raw sockets.
type SyntheticEngineConfig struct {
	PacketsPerSecond int
	PacketSizeBytes  int
	ChannelCapacity  int
	// StartDelay simulates slow PodInterfaceResolver / dumpcap -ddd / mmap work
	// inside Capture() for baseline synchronous-blocking and Phase 4A A2 tests.
	StartDelay time.Duration
	// StartDelayByInterface optionally overrides StartDelay for specific interfaces.
	StartDelayByInterface map[string]time.Duration
}

// SyntheticEngineStats reports exact per-packet accounting across engine stages.
type SyntheticEngineStats struct {
	TotalStarts             uint64 `json:"totalStarts"`
	TotalStops              uint64 `json:"totalStops"`
	ActiveCaptures          int64  `json:"activeCaptures"`
	GeneratedPackets        uint64 `json:"generatedPackets"`
	EmittedUpToServerStop   uint64 `json:"emittedUpToServerStop"`
	EmittedUpToAgentStop    uint64 `json:"emittedUpToAgentStop"`
	FlushedPacketsToChannel uint64 `json:"flushedPacketsToChannel"`
	UnflushedAtCancel       uint64 `json:"unflushedAtCancel"`
	LeftInChannelAtExit     uint64 `json:"leftInChannelAtExit"`
	BlockedSendAtCancel     uint64 `json:"blockedSendAtCancel"`
}

// SyntheticEngine implements ports.CaptureEngine with exact sequence tracking.
type SyntheticEngine struct {
	cfg SyntheticEngineConfig

	serverStopNano atomic.Int64
	agentStopNano  atomic.Int64

	totalStarts      atomic.Uint64
	totalStops       atomic.Uint64
	activeCaptures   atomic.Int64
	generatedPackets atomic.Uint64
	emittedSrvStop   atomic.Uint64
	emittedAgtStop   atomic.Uint64
	flushedToChan    atomic.Uint64
	unflushedCancel  atomic.Uint64
	blockedAtCancel  atomic.Uint64
	leftInChanAtExit atomic.Uint64

	mu       sync.Mutex
	seqTimes map[uint64]int64 // optional exact per-seq wall timestamp for single-stream tail check
	trackSeq bool
	started  chan struct{}
	canceled chan struct{}
	wg       sync.WaitGroup
}

// NewSyntheticEngine builds a deterministic SyntheticEngine. When trackSeq is
// true, every generated packet sequence timestamp is kept so callers can verify
// exact packet-by-packet delivery against arbitrary stop timestamps.
func NewSyntheticEngine(cfg SyntheticEngineConfig, trackSeq bool) *SyntheticEngine {
	if cfg.PacketsPerSecond <= 0 {
		cfg.PacketsPerSecond = 10000
	}
	if cfg.PacketSizeBytes < 16 {
		cfg.PacketSizeBytes = 512
	}
	if cfg.ChannelCapacity <= 0 {
		cfg.ChannelCapacity = 16 // matches afpacket_linux.go:62
	}
	e := &SyntheticEngine{
		cfg:      cfg,
		trackSeq: trackSeq,
		started:  make(chan struct{}, 16),
		canceled: make(chan struct{}, 16),
	}
	if trackSeq {
		e.seqTimes = make(map[uint64]int64, cfg.PacketsPerSecond)
	}
	return e
}

// MarkServerStop records the wall-clock instant StopSession was invoked on the server.
func (e *SyntheticEngine) MarkServerStop(at time.Time) {
	e.serverStopNano.CompareAndSwap(0, at.UnixNano())
}

// AgentStopTime returns the instant the first capture ctx was canceled at the agent.
func (e *SyntheticEngine) AgentStopTime() time.Time {
	ns := e.agentStopNano.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// WaitStarted blocks until a capture goroutine has started or ctx expires.
func (e *SyntheticEngine) WaitStarted(ctx context.Context) error {
	select {
	case <-e.started:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitAllStopped waits until all capture goroutines spawned by this engine exit.
func (e *SyntheticEngine) WaitAllStopped() {
	e.wg.Wait()
}

// CountGeneratedUpTo returns how many tracked sequences have timestamp <= cutoff.
func (e *SyntheticEngine) CountGeneratedUpTo(cutoff time.Time) (count uint64, maxSeq uint64) {
	cutoffNano := cutoff.UnixNano()
	e.mu.Lock()
	defer e.mu.Unlock()
	for seq, ts := range e.seqTimes {
		if ts <= cutoffNano {
			count++
			if seq > maxSeq {
				maxSeq = seq
			}
		}
	}
	return count, maxSeq
}

// MissingUpTo returns how many generated sequences with timestamp <= cutoff are
// absent from receivedSeqs.
func (e *SyntheticEngine) MissingUpTo(cutoff time.Time, receivedSeqs map[uint64]struct{}) (emitted uint64, received uint64, missing uint64) {
	cutoffNano := cutoff.UnixNano()
	e.mu.Lock()
	defer e.mu.Unlock()
	for seq, ts := range e.seqTimes {
		if ts > cutoffNano {
			continue
		}
		emitted++
		if _, ok := receivedSeqs[seq]; ok {
			received++
		} else {
			missing++
		}
	}
	return emitted, received, missing
}

// Stats returns a snapshot of the engine's packet accounting counters.
func (e *SyntheticEngine) Stats() SyntheticEngineStats {
	return SyntheticEngineStats{
		TotalStarts:             e.totalStarts.Load(),
		TotalStops:              e.totalStops.Load(),
		ActiveCaptures:          e.activeCaptures.Load(),
		GeneratedPackets:        e.generatedPackets.Load(),
		EmittedUpToServerStop:   e.emittedSrvStop.Load(),
		EmittedUpToAgentStop:    e.emittedAgtStop.Load(),
		FlushedPacketsToChannel: e.flushedToChan.Load(),
		UnflushedAtCancel:       e.unflushedCancel.Load(),
		LeftInChannelAtExit:     e.leftInChanAtExit.Load(),
		BlockedSendAtCancel:     e.blockedAtCancel.Load(),
	}
}

// Capture implements ports.CaptureEngine.
func (e *SyntheticEngine) Capture(ctx context.Context, request ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	delay := e.cfg.StartDelay
	if custom, ok := e.cfg.StartDelayByInterface[request.InterfaceName]; ok {
		delay = custom
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, ctx.Err()
		}
	}

	maxPackets := request.MaxPackets
	if maxPackets <= 0 {
		maxPackets = 64
	}
	maxBytes := request.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	maxDelay := request.MaxDelay
	if maxDelay <= 0 {
		maxDelay = 10 * time.Millisecond
	}

	batches := make(chan domain.CapturedBatch, e.cfg.ChannelCapacity)
	errs := make(chan error, 1)
	e.totalStarts.Add(1)
	e.activeCaptures.Add(1)
	select {
	case e.started <- struct{}{}:
	default:
	}

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer e.activeCaptures.Add(-1)
		defer e.totalStops.Add(1)
		defer close(batches)
		defer close(errs)

		e.runLoop(ctx, request.StopReading, maxPackets, maxBytes, maxDelay, batches)

		// Snapshot packets still unread in the engine channel right when the
		// producer closes batches on cancel (not destructive — only checks len).
		if remainingBatches := len(batches); remainingBatches > 0 {
			e.leftInChanAtExit.Add(uint64(remainingBatches * maxPackets))
		}
	}()

	return batches, errs, nil
}

func (e *SyntheticEngine) runLoop(
	ctx context.Context,
	stopReading <-chan struct{},
	maxPackets int,
	maxBytes int,
	maxDelay time.Duration,
	batches chan<- domain.CapturedBatch,
) {
	tickInterval := 2 * time.Millisecond
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	template := make([]byte, e.cfg.PacketSizeBytes)
	for i := range template {
		template[i] = byte(i)
	}

	pending := make([]domain.Packet, 0, maxPackets)
	pendingBytes := 0
	var batchStarted time.Time
	var sequence uint64
	startedAt := time.Now()
	var emittedTotal float64

	recordCancel := func() {
		now := time.Now()
		e.agentStopNano.CompareAndSwap(0, now.UnixNano())
		if len(pending) > 0 {
			e.unflushedCancel.Add(uint64(len(pending)))
		}
		select {
		case e.canceled <- struct{}{}:
		default:
		}
	}

	flush := func(reason string) bool {
		if len(pending) == 0 {
			return true
		}
		out := make([]domain.Packet, len(pending))
		copy(out, pending)
		captured := domain.CapturedBatch{
			Packets:       out,
			CapturedBytes: pendingBytes,
			StartedAt:     batchStarted,
			BuildDuration: time.Since(batchStarted),
			FlushReason:   reason,
		}
		pending = pending[:0]
		pendingBytes = 0
		select {
		case batches <- captured:
			e.flushedToChan.Add(uint64(len(out)))
			return true
		case <-ctx.Done():
			e.blockedAtCancel.Add(uint64(len(out)))
			recordCancel()
			return false
		}
	}

	for {
		select {
		case <-stopReading:
			now := time.Now()
			e.agentStopNano.CompareAndSwap(0, now.UnixNano())
			_ = flush("stop")
			select {
			case e.canceled <- struct{}{}:
			default:
			}
			return
		case <-ctx.Done():
			recordCancel()
			return
		case now := <-ticker.C:
			if stopReading != nil {
				select {
				case <-stopReading:
					e.agentStopNano.CompareAndSwap(0, time.Now().UnixNano())
					_ = flush("stop")
					select {
					case e.canceled <- struct{}{}:
					default:
					}
					return
				default:
				}
			}
			if ctx.Err() != nil {
				recordCancel()
				return
			}
			elapsedSec := now.Sub(startedAt).Seconds()
			wantTotal := elapsedSec * float64(e.cfg.PacketsPerSecond)
			toGenerate := int(wantTotal - emittedTotal)
			if toGenerate <= 0 {
				if len(pending) > 0 && now.Sub(batchStarted) >= maxDelay {
					if !flush("timeout") {
						return
					}
				}
				continue
			}
			emittedTotal += float64(toGenerate)

			srvStop := e.serverStopNano.Load()
			agtStop := e.agentStopNano.Load()
			for i := 0; i < toGenerate; i++ {
				if stopReading != nil {
					select {
					case <-stopReading:
						e.agentStopNano.CompareAndSwap(0, time.Now().UnixNano())
						_ = flush("stop")
						select {
						case e.canceled <- struct{}{}:
						default:
						}
						return
					default:
					}
				}
				if ctx.Err() != nil {
					recordCancel()
					return
				}
				pktTime := time.Now()
				pktNano := pktTime.UnixNano()
				if len(pending) > 0 && pendingBytes+len(template) > maxBytes {
					if !flush("bytes") {
						return
					}
				}
				if len(pending) == 0 {
					batchStarted = pktTime
				}
				sequence++
				payload := make([]byte, len(template))
				copy(payload, template)
				binary.BigEndian.PutUint64(payload[0:8], sequence)
				pending = append(pending, domain.Packet{
					Timestamp:      pktTime,
					CapturedLength: uint32(len(payload)),
					OriginalLength: uint32(len(payload)),
					LinkType:       1, // Ethernet
					SequenceNumber: sequence,
					Data:           payload,
				})
				pendingBytes += len(payload)
				e.generatedPackets.Add(1)
				if srvStop == 0 || pktNano <= srvStop {
					e.emittedSrvStop.Add(1)
				}
				if agtStop == 0 || pktNano <= agtStop {
					e.emittedAgtStop.Add(1)
				}
				if e.trackSeq {
					e.mu.Lock()
					e.seqTimes[sequence] = pktNano
					e.mu.Unlock()
				}
				if len(pending) >= maxPackets || pendingBytes >= maxBytes {
					reason := "packets"
					if pendingBytes >= maxBytes {
						reason = "bytes"
					}
					if !flush(reason) {
						return
					}
				}
			}
			if len(pending) > 0 && time.Since(batchStarted) >= maxDelay {
				if !flush("timeout") {
					return
				}
			}
		}
	}
}
