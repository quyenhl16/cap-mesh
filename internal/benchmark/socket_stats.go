package benchmark

import "time"

// SocketCounters is a point-in-time sample, not a per-packet attribution.
type SocketCounters struct {
	SampledAt         time.Time `json:"sampledAt"`
	SocketStatus      string    `json:"socketStatus"`
	SocketError       string    `json:"socketError,omitempty"`
	SocketInode       uint64    `json:"socketInode"`
	ReadBufferBytes   int       `json:"readBufferBytes"`
	SocketDrops       uint64    `json:"socketDrops"`
	ReceiveQueueBytes uint64    `json:"receiveQueueBytes"`
	NamespaceStatus   string    `json:"namespaceStatus"`
	NamespaceError    string    `json:"namespaceError,omitempty"`
	NamespaceInode    uint64    `json:"namespaceInode"`
	UdpRcvbufErrors   uint64    `json:"udpRcvbufErrors"`
}

type CounterDelta struct {
	Status string `json:"status"`
	Scope  string `json:"scope"`
	Value  uint64 `json:"value"`
	Reason string `json:"reason,omitempty"`
}

type ReceiverTelemetry struct {
	RequestedReadBuffer int             `json:"requestedReadBuffer"`
	ReadDelay           time.Duration   `json:"readDelay"`
	Before              *SocketCounters `json:"before,omitempty"`
	After               *SocketCounters `json:"after,omitempty"`
	SocketDrops         CounterDelta    `json:"socketDrops"`
	UdpRcvbufErrors     CounterDelta    `json:"udpRcvbufErrors"`
}

func (t *ReceiverTelemetry) calculateDeltas() {
	t.SocketDrops = CounterDelta{Status: "unknown", Scope: "receiver-socket", Reason: "measurement start sample unavailable"}
	t.UdpRcvbufErrors = CounterDelta{Status: "unknown", Scope: "receiver-network-namespace", Reason: "measurement start sample unavailable"}
	if t.Before == nil || t.After == nil {
		return
	}
	before, after := t.Before, t.After
	t.SocketDrops = counterDifference("receiver-socket", before.SocketStatus == "known" && after.SocketStatus == "known",
		before.SocketInode == after.SocketInode && before.SocketInode != 0, before.SocketDrops, after.SocketDrops)
	t.UdpRcvbufErrors = counterDifference("receiver-network-namespace", before.NamespaceStatus == "known" && after.NamespaceStatus == "known",
		before.NamespaceInode == after.NamespaceInode && before.NamespaceInode != 0, before.UdpRcvbufErrors, after.UdpRcvbufErrors)
}

func counterDifference(scope string, available, sameIdentity bool, before, after uint64) CounterDelta {
	result := CounterDelta{Status: "unknown", Scope: scope}
	switch {
	case !available:
		result.Reason = "counter unavailable; inspect point samples"
	case !sameIdentity:
		result.Reason = "counter identity changed"
	case after < before:
		result.Reason = "counter decreased or reset"
	default:
		result.Status = "known"
		result.Value = after - before
	}
	return result
}
