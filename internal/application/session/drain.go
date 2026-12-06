package session

import (
	"strings"
	"sync"

	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const (
	featureStopDrainV1 = "stop_drain_v1"
	streamModeSplit    = "split"
	streamModeCombined = "combined"
)

type drainKey struct {
	node     string
	sourceID string
}

type drainTarget struct {
	captureGen uint64
	isSplit    bool
	gotStopped bool
	gotBarrier bool
}

type earlyState struct {
	captureGen uint64
	gotStopped bool
	gotBarrier bool
	aborted    bool
}

type sessionDrain struct {
	mu               sync.Mutex
	pending          map[drainKey]*drainTarget
	wildcardNodes    map[string]bool // node -> isSplit
	early            map[drainKey]*earlyState
	hasLegacyPeer    bool
	hasSplitPeer     bool
	hadDrainTargets  bool
	incompleteReason string
	sendFailed       bool
	aborted          bool
	done             chan struct{}
	closed           bool
}

func newSessionDrain() *sessionDrain {
	return &sessionDrain{
		pending:       make(map[drainKey]*drainTarget),
		wildcardNodes: make(map[string]bool),
		early:         make(map[drainKey]*earlyState),
		done:          make(chan struct{}),
	}
}

func (d *sessionDrain) addSource(node, sourceID string, captureGen uint64, isSplit bool) {
	d.mu.Lock()
	d.pending[drainKey{node: node, sourceID: sourceID}] = &drainTarget{
		captureGen: captureGen,
		isSplit:    isSplit,
	}
	if isSplit {
		d.hasSplitPeer = true
	}
	d.hadDrainTargets = true
	d.mu.Unlock()
}

func (d *sessionDrain) addWildcardNode(node string, isSplit bool) {
	d.mu.Lock()
	d.wildcardNodes[node] = isSplit
	if isSplit {
		d.hasSplitPeer = true
	}
	d.hadDrainTargets = true
	d.mu.Unlock()
}

func (d *sessionDrain) markLegacyPeer() {
	d.mu.Lock()
	d.hasLegacyPeer = true
	d.mu.Unlock()
}

func (d *sessionDrain) finalizeRegistration() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checkDoneLocked()
	return !d.closed
}

func (d *sessionDrain) markSendFailed(node, sourceID string) {
	d.mu.Lock()
	if sourceID == "" {
		delete(d.wildcardNodes, node)
	} else {
		delete(d.pending, drainKey{node: node, sourceID: sourceID})
	}
	d.sendFailed = true
	d.recordReasonLocked("stop_send_failed")
	d.checkDoneLocked()
	d.mu.Unlock()
}

func (d *sessionDrain) markNodeDisconnected(node string) {
	d.mu.Lock()
	_, matched := d.wildcardNodes[node]
	delete(d.wildcardNodes, node)
	for k := range d.pending {
		if k.node == node {
			delete(d.pending, k)
			matched = true
		}
	}
	if matched {
		d.aborted = true
		d.recordReasonLocked("agent_disconnect")
		d.checkDoneLocked()
	}
	d.mu.Unlock()
}

// observeBarrier records arrival of a trailing SourceBarrier on ConnectData (Phase 4B).
// Handles BOTH arrival orders: SourceBarrier before STOPPED and STOPPED before SourceBarrier (C4).
func (d *sessionDrain) observeBarrier(event ports.SourceBarrierEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if event.DroppedPackets > 0 {
		d.recordReasonLocked("agent_drop")
	}
	k := drainKey{node: event.Node, sourceID: event.SourceID}
	if target, ok := d.pending[k]; ok {
		if genMatches(target.captureGen, event.CaptureGeneration) {
			target.gotBarrier = true
			if !target.isSplit || target.gotStopped {
				delete(d.pending, k)
				d.checkDoneLocked()
			}
		}
		return
	}
	if _, isWildcard := d.wildcardNodes[event.Node]; isWildcard {
		es := d.ensureEarlyLocked(k, event.CaptureGeneration)
		es.gotBarrier = true
	}
}

func (d *sessionDrain) observeStatus(event ports.CaptureStatusEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if event.DroppedPackets > 0 {
		d.recordReasonLocked("agent_drop")
	}
	switch event.State {
	case "DEGRADED":
		d.recordReasonLocked("agent_drop")
	case "FAILED":
		if event.SourceID != "" {
			k := drainKey{node: event.Node, sourceID: event.SourceID}
			if target, ok := d.pending[k]; ok && genMatches(target.captureGen, event.CaptureGeneration) {
				delete(d.pending, k)
				d.recordReasonLocked("source_failed")
				d.checkDoneLocked()
			}
		}
	case "STOPPED":
		if event.DataBarrierAborted {
			d.aborted = true
			d.recordReasonLocked("barrier_aborted")
		}
		if event.SourceID == "" {
			if len(event.StoppedSources) > 0 {
				isSplit := d.wildcardNodes[event.Node]
				delete(d.wildcardNodes, event.Node)
				for _, ref := range event.StoppedSources {
					k := drainKey{node: event.Node, sourceID: ref.SourceID}
					target := &drainTarget{captureGen: ref.CaptureGeneration, isSplit: isSplit}
					if es, ok := d.early[k]; ok && genMatches(ref.CaptureGeneration, es.captureGen) {
						delete(d.early, k)
						if es.aborted {
							continue
						}
						target.gotStopped = es.gotStopped
						target.gotBarrier = es.gotBarrier
					}
					if (!isSplit && target.gotStopped) || (isSplit && target.gotStopped && target.gotBarrier) {
						continue
					}
					d.pending[k] = target
				}
				d.checkDoneLocked()
				return
			}
			if event.DataDrained || event.DataBarrierAborted {
				delete(d.wildcardNodes, event.Node)
				d.checkDoneLocked()
			}
			return
		}

		k := drainKey{node: event.Node, sourceID: event.SourceID}
		if target, ok := d.pending[k]; ok {
			if !genMatches(target.captureGen, event.CaptureGeneration) {
				return
			}
			if event.DataBarrierAborted {
				delete(d.pending, k)
				d.checkDoneLocked()
				return
			}
			if !target.isSplit {
				if event.DataDrained {
					delete(d.pending, k)
					d.checkDoneLocked()
				}
				return
			}
			// Split mode: early-canceled Start emits DataDrained=true with no SourceBarrier needed (Rv3-31).
			target.gotStopped = true
			if event.DataDrained {
				target.gotBarrier = true
			}
			if target.gotStopped && target.gotBarrier {
				delete(d.pending, k)
				d.checkDoneLocked()
			}
			return
		}
		if isSplit, isWildcard := d.wildcardNodes[event.Node]; isWildcard {
			es := d.ensureEarlyLocked(k, event.CaptureGeneration)
			if event.DataBarrierAborted {
				es.aborted = true
			} else if !isSplit {
				if event.DataDrained {
					es.gotStopped = true
				}
			} else {
				es.gotStopped = true
				if event.DataDrained {
					es.gotBarrier = true
				}
			}
		}
	}
}

func (d *sessionDrain) ensureEarlyLocked(k drainKey, gen uint64) *earlyState {
	es := d.early[k]
	if es == nil {
		es = &earlyState{captureGen: gen}
		d.early[k] = es
	} else if gen > 0 && es.captureGen == 0 {
		es.captureGen = gen
	}
	return es
}

func (d *sessionDrain) snapshot() (reason string, hasLegacy bool, hasSplit bool, hadTargets bool, sendFailed bool, aborted bool, remaining int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.incompleteReason, d.hasLegacyPeer, d.hasSplitPeer, d.hadDrainTargets, d.sendFailed, d.aborted, len(d.pending) + len(d.wildcardNodes)
}

func (d *sessionDrain) recordReasonLocked(reason string) {
	d.incompleteReason = mergeReason(d.incompleteReason, reason)
}

func (d *sessionDrain) checkDoneLocked() {
	if !d.closed && len(d.pending) == 0 && len(d.wildcardNodes) == 0 {
		d.closed = true
		close(d.done)
	}
}

func genMatches(expected, actual uint64) bool {
	return expected == 0 || actual == 0 || expected == actual
}

func mergeReason(existing, addition string) string {
	if addition == "" {
		return existing
	}
	if existing == "" {
		return addition
	}
	if strings.Contains(existing, addition) {
		return existing
	}
	return existing + "; " + addition
}
