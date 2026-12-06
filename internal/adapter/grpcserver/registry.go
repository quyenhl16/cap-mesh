package grpcserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type registryMetrics interface {
	AgentHeartbeatExpired()
	AgentConnectionFenced()
}

type agentConnection struct {
	node                string
	controlGen          uint64
	commands            chan ports.AgentCommand // Single FIFO queue for all ordered control commands (Rv3-10)
	pendingHeartbeatAck atomic.Uint64           // Coalesced latest Heartbeat.seq (Rv3-32)
	ackWake             chan struct{}           // Non-blocking cap=1 signal for sender goroutine
	revoked             atomic.Bool             // Set true BEFORE replacing r.agents[node] (epoch fencing)
	cancelConn          context.CancelFunc
	interfaces          map[string]string
	features            map[string]struct{}
	maxActiveCaptures   uint32
	activeCaptures      atomic.Uint32
	connectedAt         time.Time
	lastSeenNano        atomic.Int64
	recvHandoffPending  atomic.Bool // Protects healthy agents when server consumer stalls on unbuffered incoming (Rv3-23)
	incomingLen         func() int

	genMu      sync.RWMutex
	sourceGens map[string]uint64 // "sessionID/sourceID" -> latest started capture_generation (Rv3-03)
}

func (c *agentConnection) hasFeature(feature string) bool {
	if c == nil || len(c.features) == 0 {
		return false
	}
	_, ok := c.features[feature]
	return ok
}

func (c *agentConnection) currentIncomingLen() int {
	if c == nil || c.incomingLen == nil {
		return 0
	}
	return c.incomingLen()
}

func (c *agentConnection) enqueueHeartbeatAck(seq uint64) {
	if seq == 0 {
		return
	}
	c.pendingHeartbeatAck.Store(seq)
	select {
	case c.ackWake <- struct{}{}:
	default:
	}
}

func (c *agentConnection) recordSourceGen(sessionID, sourceID string, captureGen uint64) {
	if captureGen == 0 || sessionID == "" {
		return
	}
	key := sessionID + "/" + sourceID
	c.genMu.Lock()
	c.sourceGens[key] = captureGen
	c.genMu.Unlock()
}

func (c *agentConnection) lookupSourceGen(sessionID, sourceID string) uint64 {
	c.genMu.RLock()
	gen := c.sourceGens[sessionID+"/"+sourceID]
	c.genMu.RUnlock()
	return gen
}

type ConnectedAgent struct {
	NodeName          string
	Interfaces        map[string]string
	ConnectedAt       time.Time
	LastSeenAt        time.Time
	ControlGeneration uint64
	ActiveCaptures    uint32
	MaxActiveCaptures uint32
	AcceptedFeatures  []string
}

type AgentRegistry struct {
	mu             sync.RWMutex
	serverBootID   string
	nextControlGen atomic.Uint64
	agents         map[string]*agentConnection
	onConnect      func(string)
	onDisconnect   func(string)
	metrics        registryMetrics
}

var (
	_ ports.AgentCommander        = (*AgentRegistry)(nil)
	_ ports.AgentMetadataProvider = (*AgentRegistry)(nil)
)

func NewAgentRegistry() *AgentRegistry {
	return &AgentRegistry{
		serverBootID: newBootID(),
		agents:       make(map[string]*agentConnection),
	}
}

func newBootID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("boot-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}

func (r *AgentRegistry) ServerBootID() string {
	return r.serverBootID
}

func (r *AgentRegistry) SetMetrics(m registryMetrics) {
	r.mu.Lock()
	r.metrics = m
	r.mu.Unlock()
}

func (r *AgentRegistry) allocateControlGeneration() uint64 {
	return r.nextControlGen.Add(1)
}

func (r *AgentRegistry) register(node string, interfaces map[string]string) *agentConnection {
	return r.registerConnection(node, interfaces, 0, nil, 0, nil, nil)
}

func (r *AgentRegistry) registerConnection(
	node string,
	interfaces map[string]string,
	controlGen uint64,
	acceptedFeatures []string,
	maxActiveCaptures uint32,
	cancelConn context.CancelFunc,
	incomingLen func() int,
) *agentConnection {
	if controlGen == 0 {
		controlGen = r.allocateControlGeneration()
	}
	now := time.Now().UTC()
	featSet := make(map[string]struct{}, len(acceptedFeatures))
	for _, f := range acceptedFeatures {
		featSet[f] = struct{}{}
	}
	connection := &agentConnection{
		node:              node,
		controlGen:        controlGen,
		commands:          make(chan ports.AgentCommand, 512),
		ackWake:           make(chan struct{}, 1),
		cancelConn:        cancelConn,
		interfaces:        cloneInterfaces(interfaces),
		features:          featSet,
		maxActiveCaptures: maxActiveCaptures,
		connectedAt:       now,
		incomingLen:       incomingLen,
		sourceGens:        make(map[string]uint64),
	}
	connection.lastSeenNano.Store(now.UnixNano())

	r.mu.Lock()
	old := r.agents[node]
	if old != nil {
		// Fence old owner BEFORE exposing newConn so stale batches/statuses are
		// rejected immediately and unregister(old) cannot touch newConn (Rv3-07).
		old.revoked.Store(true)
	}
	r.agents[node] = connection
	handler := r.onConnect
	metrics := r.metrics
	r.mu.Unlock()

	if old != nil {
		if metrics != nil {
			metrics.AgentConnectionFenced()
		}
		if old.cancelConn != nil {
			old.cancelConn()
		}
	}
	if handler != nil {
		go handler(node)
	}
	return connection
}

func (r *AgentRegistry) touch(_ string, connection *agentConnection) {
	if connection == nil {
		return
	}
	connection.lastSeenNano.Store(time.Now().UTC().UnixNano())
}

func (r *AgentRegistry) unregister(node string, connection *agentConnection) {
	r.mu.Lock()
	removed := false
	if r.agents[node] == connection {
		delete(r.agents, node)
		removed = true
	}
	handler := r.onDisconnect
	r.mu.Unlock()
	if removed && handler != nil {
		handler(node)
	}
}

// StartWatchdog periodically expires idle connections whose lastSeenNano exceeds
// timeout while skipping any connection currently waiting to hand off an incoming
// message (recvHandoffPending) or holding unread backlog (Rv3-07, Rv3-23).
func (r *AgentRegistry) StartWatchdog(ctx context.Context, timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	interval := timeout / 4
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	if interval > 2*time.Second {
		interval = 2 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case now := <-ticker.C:
				r.SweepExpired(now, timeout)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// SweepExpired checks all registered connections once and fences any truly idle
// agent exceeding timeout. Exported for deterministic unit testing (A4a/A4b).
func (r *AgentRegistry) SweepExpired(now time.Time, timeout time.Duration) int {
	if timeout <= 0 {
		return 0
	}
	nowNano := now.UnixNano()
	timeoutNano := timeout.Nanoseconds()

	type evicted struct {
		node string
		conn *agentConnection
	}
	var toEvict []evicted

	r.mu.Lock()
	for node, conn := range r.agents {
		if conn.revoked.Load() {
			continue
		}
		// Never evict an agent whose message is already received by stream.Recv()
		// and waiting on server-side consumption (Rv3-23).
		if conn.recvHandoffPending.Load() || conn.currentIncomingLen() > 0 {
			continue
		}
		lastSeen := conn.lastSeenNano.Load()
		if nowNano-lastSeen > timeoutNano {
			conn.revoked.Store(true)
			delete(r.agents, node)
			toEvict = append(toEvict, evicted{node: node, conn: conn})
		}
	}
	handler := r.onDisconnect
	metrics := r.metrics
	r.mu.Unlock()

	for _, item := range toEvict {
		if metrics != nil {
			metrics.AgentHeartbeatExpired()
		}
		if item.conn.cancelConn != nil {
			item.conn.cancelConn()
		}
		if handler != nil {
			handler(item.node)
		}
	}
	return len(toEvict)
}

func (r *AgentRegistry) OnDisconnect(handler func(string)) {
	r.mu.Lock()
	r.onDisconnect = handler
	r.mu.Unlock()
}

func (r *AgentRegistry) OnConnect(handler func(string)) {
	r.mu.Lock()
	r.onConnect = handler
	r.mu.Unlock()
}

func (r *AgentRegistry) ConnectedNodes() []string {
	r.mu.RLock()
	nodes := make([]string, 0, len(r.agents))
	for node := range r.agents {
		nodes = append(nodes, node)
	}
	r.mu.RUnlock()
	sort.Strings(nodes)
	return nodes
}

func (r *AgentRegistry) NodeHasFeature(node, feature string) bool {
	r.mu.RLock()
	conn := r.agents[node]
	r.mu.RUnlock()
	return conn.hasFeature(feature)
}

func (r *AgentRegistry) NodeMaxActiveCaptures(node string) uint32 {
	r.mu.RLock()
	conn := r.agents[node]
	r.mu.RUnlock()
	if conn == nil {
		return 0
	}
	return conn.maxActiveCaptures
}

func (r *AgentRegistry) SetNodeActiveCaptures(node string, active uint32) {
	r.mu.RLock()
	conn := r.agents[node]
	r.mu.RUnlock()
	if conn != nil {
		conn.activeCaptures.Store(active)
	}
}

func (r *AgentRegistry) ConnectedAgents() []ConnectedAgent {
	r.mu.RLock()
	agents := make([]ConnectedAgent, 0, len(r.agents))
	for node, connection := range r.agents {
		feats := make([]string, 0, len(connection.features))
		for f := range connection.features {
			feats = append(feats, f)
		}
		sort.Strings(feats)
		agents = append(agents, ConnectedAgent{
			NodeName:          node,
			Interfaces:        cloneInterfaces(connection.interfaces),
			ConnectedAt:       connection.connectedAt,
			LastSeenAt:        time.Unix(0, connection.lastSeenNano.Load()).UTC(),
			ControlGeneration: connection.controlGen,
			ActiveCaptures:    connection.activeCaptures.Load(),
			MaxActiveCaptures: connection.maxActiveCaptures,
			AcceptedFeatures:  feats,
		})
	}
	r.mu.RUnlock()
	sort.Slice(agents, func(i, j int) bool { return agents[i].NodeName < agents[j].NodeName })
	return agents
}

func (r *AgentRegistry) Send(ctx context.Context, node string, command ports.AgentCommand) error {
	r.mu.RLock()
	connection := r.agents[node]
	r.mu.RUnlock()
	if connection == nil || connection.revoked.Load() {
		return ports.ErrUnavailable
	}
	if command.Kind == "start" && command.CaptureGeneration > 0 {
		sourceID := command.SourceID
		if sourceID == "" {
			sourceID = command.Source.ID
		}
		connection.recordSourceGen(command.SessionID, sourceID, command.CaptureGeneration)
	}
	select {
	case connection.commands <- command:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ports.ErrUnavailable
	}
}

func cloneInterfaces(interfaces map[string]string) map[string]string {
	cloned := make(map[string]string, len(interfaces))
	for alias, physical := range interfaces {
		cloned[alias] = physical
	}
	return cloned
}
