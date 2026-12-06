package session

import (
	"strings"
	"sync"

	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

const featureStopDrainV1 = "stop_drain_v1"

type drainKey struct {
	node     string
	sourceID string
}

type sessionDrain struct {
	mu               sync.Mutex
	pending          map[drainKey]uint64
	wildcardNodes    map[string]bool
	earlyCompleted   map[drainKey]uint64
	hasLegacyPeer    bool
	hadDrainTargets  bool
	incompleteReason string
	sendFailed       bool
	aborted          bool
	done             chan struct{}
	closed           bool
}

func newSessionDrain() *sessionDrain {
	return &sessionDrain{
		pending:        make(map[drainKey]uint64),
		wildcardNodes:  make(map[string]bool),
		earlyCompleted: make(map[drainKey]uint64),
		done:           make(chan struct{}),
	}
}

func (d *sessionDrain) addSource(node, sourceID string, captureGen uint64) {
	d.mu.Lock()
	d.pending[drainKey{node: node, sourceID: sourceID}] = captureGen
	d.hadDrainTargets = true
	d.mu.Unlock()
}

func (d *sessionDrain) addWildcardNode(node string) {
	d.mu.Lock()
	d.wildcardNodes[node] = true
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
	matched := d.wildcardNodes[node]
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
			if expectedGen, ok := d.pending[k]; ok && genMatches(expectedGen, event.CaptureGeneration) {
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
				delete(d.wildcardNodes, event.Node)
				for _, ref := range event.StoppedSources {
					k := drainKey{node: event.Node, sourceID: ref.SourceID}
					if earlyGen, already := d.earlyCompleted[k]; already && genMatches(ref.CaptureGeneration, earlyGen) {
						delete(d.earlyCompleted, k)
						continue
					}
					d.pending[k] = ref.CaptureGeneration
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
		if !event.DataDrained && !event.DataBarrierAborted {
			return
		}
		k := drainKey{node: event.Node, sourceID: event.SourceID}
		if expectedGen, ok := d.pending[k]; ok {
			if genMatches(expectedGen, event.CaptureGeneration) {
				delete(d.pending, k)
				d.checkDoneLocked()
			}
		} else if d.wildcardNodes[event.Node] {
			d.earlyCompleted[k] = event.CaptureGeneration
		}
	}
}

func (d *sessionDrain) snapshot() (reason string, hasLegacy bool, hadTargets bool, sendFailed bool, aborted bool, remaining int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.incompleteReason, d.hasLegacyPeer, d.hadDrainTargets, d.sendFailed, d.aborted, len(d.pending) + len(d.wildcardNodes)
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
