package grpcserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultMaxPreparedConns          = 256
	defaultAttachTicketTTL           = 5 * time.Second
	defaultServerDataRecoveryTimeout = 35 * time.Second // DATA_RECOVERY_TIMEOUT (30s) + 5s grace

	AgentStatusConnectedLegacy     = "CONNECTED"
	AgentStatusPrepared            = "PREPARED"
	AgentStatusReadyCombined       = "READY_COMBINED"
	AgentStatusReady               = "READY"
	AgentStatusDataDown            = "DATA_DOWN"
	AgentStatusControlOnlyDegraded = "CONTROL_ONLY_DEGRADED"
	AgentStatusClosed              = "CLOSED"
)

type registryMetrics interface {
	AgentHeartbeatExpired()
	AgentConnectionFenced()
}

type dataAttachMetrics interface {
	ObserveDataAttach(result string)
	AddEstimatedInflightLost(packets uint64)
}

type pendingTicket struct {
	ticket       string
	conn         *agentConnection
	node         string
	attachmentID string
	controlGen   uint64
	dataGen      uint64
	expiresAt    time.Time // monotonic clock preserved by time.Now().Add(...)
	isInitial    bool
}

type agentConnection struct {
	node                string
	controlGen          uint64
	attachmentID        string
	streamMode          string
	protocol            string
	limits              grpcapi.TransportLimits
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

	// Protected by AgentRegistry.mu:
	state         string
	nextDataGen   uint64
	activeDataGen uint64
	cancelData    context.CancelFunc
	prepareTimer  *time.Timer
	recoveryTimer *time.Timer

	genMu      sync.RWMutex
	sourceGens map[string]uint64 // "sessionID/sourceID" -> latest started capture_generation (Rv3-03)

	// Connection-scoped sequence tracking across ConnectData reattaches (Rv3-16, Rv3-27).
	seqMu           sync.Mutex
	sequences       map[string]uint64 // "sessionID/sourceID/captureGen/iface" -> last sequence
	seqGapTotals    map[string]uint64 // "sessionID/sourceID/captureGen" -> total gap observed by server
	agentDropTotals map[string]uint64 // "sessionID/sourceID/captureGen" -> highest cumulative drop reported by agent
	inflightCounted map[string]uint64 // "sessionID/sourceID/captureGen" -> inflight loss already emitted to metric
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

func (c *agentConnection) observeSequence(sessionID, sourceID, iface string, captureGen, seq uint64) (gap uint64, expected uint64, hasGap bool) {
	fullKey := sessionID + "/" + sourceID + "/" + strconv.FormatUint(captureGen, 10) + "/" + iface
	srcKey := sessionID + "/" + sourceID + "/" + strconv.FormatUint(captureGen, 10)
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	prev := c.sequences[fullKey]
	if prev != 0 && seq != prev+1 {
		hasGap = true
		expected = prev + 1
		if seq > prev+1 {
			gap = seq - prev - 1
			c.seqGapTotals[srcKey] += gap
		}
	}
	c.sequences[fullKey] = seq
	return gap, expected, hasGap
}

func (c *agentConnection) reconcileInflightLoss(sessionID, sourceID string, captureGen, reportedDrops uint64) uint64 {
	if sessionID == "" || sourceID == "" {
		return 0
	}
	srcKey := sessionID + "/" + sourceID + "/" + strconv.FormatUint(captureGen, 10)
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	if reportedDrops > c.agentDropTotals[srcKey] {
		c.agentDropTotals[srcKey] = reportedDrops
	}
	gapTotal := c.seqGapTotals[srcKey]
	dropTotal := c.agentDropTotals[srcKey]
	if gapTotal <= dropTotal {
		return 0
	}
	est := gapTotal - dropTotal
	prev := c.inflightCounted[srcKey]
	if est <= prev {
		return 0
	}
	c.inflightCounted[srcKey] = est
	return est - prev
}

type ConnectedAgent struct {
	NodeName          string
	Interfaces        map[string]string
	ConnectedAt       time.Time
	LastSeenAt        time.Time
	Status            string
	StreamMode        string
	ControlGeneration uint64
	DataGeneration    uint64
	ActiveCaptures    uint32
	MaxActiveCaptures uint32
	AcceptedFeatures  []string
}

type AgentRegistry struct {
	mu                  sync.RWMutex
	serverBootID        string
	nextControlGen      atomic.Uint64
	agents              map[string]*agentConnection
	prepared            map[string]*agentConnection // attachmentID -> PREPARED split conn (never exposed to ConnectedNodes)
	tickets             map[string]*pendingTicket   // one-time ticket -> pendingTicket
	maxPreparedConns    int
	ticketTTL           time.Duration
	dataRecoveryTimeout time.Duration
	onConnect           func(string)
	onDisconnect        func(string)
	onDataDown          func(string)
	onDataRecovered     func(string)
	metrics             registryMetrics
	attachMetrics       dataAttachMetrics
}

var (
	_ ports.AgentCommander        = (*AgentRegistry)(nil)
	_ ports.AgentMetadataProvider = (*AgentRegistry)(nil)
)

func NewAgentRegistry() *AgentRegistry {
	return &AgentRegistry{
		serverBootID:        newRandomHex128(),
		agents:              make(map[string]*agentConnection),
		prepared:            make(map[string]*agentConnection),
		tickets:             make(map[string]*pendingTicket),
		maxPreparedConns:    defaultMaxPreparedConns,
		ticketTTL:           defaultAttachTicketTTL,
		dataRecoveryTimeout: defaultServerDataRecoveryTimeout,
	}
}

func newRandomHex128() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("rnd-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}

func (r *AgentRegistry) ServerBootID() string { return r.serverBootID }

func (r *AgentRegistry) SetMetrics(m registryMetrics) {
	r.mu.Lock()
	r.metrics = m
	if am, ok := m.(dataAttachMetrics); ok {
		r.attachMetrics = am
	}
	r.mu.Unlock()
}

func (r *AgentRegistry) SetMaxPreparedConns(limit int) {
	if limit > 0 {
		r.mu.Lock()
		r.maxPreparedConns = limit
		r.mu.Unlock()
	}
}

func (r *AgentRegistry) SetTicketTTL(ttl time.Duration) {
	if ttl > 0 {
		r.mu.Lock()
		r.ticketTTL = ttl
		r.mu.Unlock()
	}
}

func (r *AgentRegistry) SetDataRecoveryTimeout(timeout time.Duration) {
	if timeout > 0 {
		r.mu.Lock()
		r.dataRecoveryTimeout = timeout
		r.mu.Unlock()
	}
}

func (r *AgentRegistry) OnDataDown(handler func(string)) {
	r.mu.Lock()
	r.onDataDown = handler
	r.mu.Unlock()
}

func (r *AgentRegistry) OnDataRecovered(handler func(string)) {
	r.mu.Lock()
	r.onDataRecovered = handler
	r.mu.Unlock()
}

func (r *AgentRegistry) PreparedCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.prepared)
}

func (r *AgentRegistry) recordAttachMetric(result string) {
	r.mu.RLock()
	am := r.attachMetrics
	r.mu.RUnlock()
	if am != nil {
		am.ObserveDataAttach(result)
	}
}

func (r *AgentRegistry) recordInflightLost(delta uint64) {
	if delta == 0 {
		return
	}
	r.mu.RLock()
	am := r.attachMetrics
	r.mu.RUnlock()
	if am != nil {
		am.AddEstimatedInflightLost(delta)
	}
}

func (r *AgentRegistry) allocateControlGeneration() uint64 {
	return r.nextControlGen.Add(1)
}

func (r *AgentRegistry) newAgentConnection(
	node string,
	interfaces map[string]string,
	controlGen uint64,
	streamMode string,
	protocol string,
	limits grpcapi.TransportLimits,
	acceptedFeatures []string,
	maxActiveCaptures uint32,
	cancelConn context.CancelFunc,
	incomingLen func() int,
	initialState string,
) *agentConnection {
	if controlGen == 0 {
		controlGen = r.allocateControlGeneration()
	}
	if streamMode == "" {
		streamMode = grpcapi.StreamModeCombined
	}
	now := time.Now().UTC()
	featSet := make(map[string]struct{}, len(acceptedFeatures))
	for _, f := range acceptedFeatures {
		featSet[f] = struct{}{}
	}
	conn := &agentConnection{
		node:              node,
		controlGen:        controlGen,
		attachmentID:      fmt.Sprintf("node:%s/ctrl:%d", node, controlGen),
		streamMode:        streamMode,
		protocol:          protocol,
		limits:            limits,
		commands:          make(chan ports.AgentCommand, 512),
		ackWake:           make(chan struct{}, 1),
		cancelConn:        cancelConn,
		interfaces:        cloneInterfaces(interfaces),
		features:          featSet,
		maxActiveCaptures: maxActiveCaptures,
		connectedAt:       now,
		incomingLen:       incomingLen,
		state:             initialState,
		sourceGens:        make(map[string]uint64),
		sequences:         make(map[string]uint64),
		seqGapTotals:      make(map[string]uint64),
		agentDropTotals:   make(map[string]uint64),
		inflightCounted:   make(map[string]uint64),
	}
	conn.lastSeenNano.Store(now.UnixNano())
	return conn
}

func (r *AgentRegistry) register(node string, interfaces map[string]string) *agentConnection {
	return r.registerConnection(node, interfaces, 0, grpcapi.ProtocolV1, grpcapi.DefaultTransportLimits(), nil, 0, nil, nil, true)
}

func (r *AgentRegistry) registerConnection(
	node string,
	interfaces map[string]string,
	controlGen uint64,
	protocol string,
	limits grpcapi.TransportLimits,
	acceptedFeatures []string,
	maxActiveCaptures uint32,
	cancelConn context.CancelFunc,
	incomingLen func() int,
	legacyStatus bool,
) *agentConnection {
	st := AgentStatusReadyCombined
	if legacyStatus {
		st = AgentStatusConnectedLegacy
	}
	connection := r.newAgentConnection(node, interfaces, controlGen, grpcapi.StreamModeCombined, protocol, limits, acceptedFeatures, maxActiveCaptures, cancelConn, incomingLen, st)

	r.mu.Lock()
	old := r.agents[node]
	var oldCancelData context.CancelFunc
	if old != nil {
		old.revoked.Store(true)
		old.state = AgentStatusClosed
		oldCancelData = old.cancelData
		old.cancelData = nil
		stopTimer(old.recoveryTimer)
		old.recoveryTimer = nil
		r.deleteTicketsForConnLocked(old)
	}
	r.agents[node] = connection
	handler := r.onConnect
	metrics := r.metrics
	r.mu.Unlock()

	if old != nil {
		if metrics != nil {
			metrics.AgentConnectionFenced()
		}
		if oldCancelData != nil {
			oldCancelData()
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

// prepareSplitConnection stores a newly negotiating split connection inside the
// isolated preparedConns table (max 256) and mints its initial one-time attach ticket.
// It is NOT added to r.agents until ConnectData verifies the ticket and sends DataAccepted(1).
func (r *AgentRegistry) prepareSplitConnection(
	node string,
	interfaces map[string]string,
	controlGen uint64,
	protocol string,
	limits grpcapi.TransportLimits,
	acceptedFeatures []string,
	maxActiveCaptures uint32,
	cancelConn context.CancelFunc,
	incomingLen func() int,
) (*agentConnection, *ports.DataAttachGrant, error) {
	conn := r.newAgentConnection(node, interfaces, controlGen, grpcapi.StreamModeSplit, protocol, limits, acceptedFeatures, maxActiveCaptures, cancelConn, incomingLen, AgentStatusPrepared)

	r.mu.Lock()
	if len(r.prepared) >= r.maxPreparedConns {
		r.mu.Unlock()
		r.recordAttachMetric("limit_exceeded")
		return nil, nil, status.Error(codes.ResourceExhausted, "too many prepared split agent connections")
	}
	ttl := r.ticketTTL
	conn.nextDataGen = 1
	ticketStr := newRandomHex128()
	expiresAt := time.Now().Add(ttl)
	r.prepared[conn.attachmentID] = conn
	r.tickets[ticketStr] = &pendingTicket{
		ticket:       ticketStr,
		conn:         conn,
		node:         node,
		attachmentID: conn.attachmentID,
		controlGen:   conn.controlGen,
		dataGen:      1,
		expiresAt:    expiresAt,
		isInitial:    true,
	}
	conn.prepareTimer = time.AfterFunc(ttl, func() {
		r.expirePrepared(conn)
	})
	r.mu.Unlock()

	grant := &ports.DataAttachGrant{
		Ticket:          ticketStr,
		AudienceBootID:  r.serverBootID,
		AttachmentID:    conn.attachmentID,
		DataGeneration:  1,
		ExpiresUnixNano: expiresAt.UnixNano(),
		DataEndpoint:    "", // Phase 4: reuse Connect address; Phase 6 supplies target ingest endpoint
	}
	return conn, grant, nil
}

func (r *AgentRegistry) expirePrepared(conn *agentConnection) {
	r.mu.Lock()
	cur, ok := r.prepared[conn.attachmentID]
	if !ok || cur != conn {
		r.mu.Unlock()
		return
	}
	delete(r.prepared, conn.attachmentID)
	conn.revoked.Store(true)
	conn.state = AgentStatusClosed
	r.deleteTicketsForConnLocked(conn)
	cancel := conn.cancelConn
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// issueReattachGrant mints a fresh one-time ticket for an existing split connection
// without resetting its DATA_DOWN recovery timer (C3 invariant).
func (r *AgentRegistry) issueReattachGrant(conn *agentConnection) (*ports.DataAttachGrant, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if conn == nil || conn.revoked.Load() || conn.streamMode != grpcapi.StreamModeSplit {
		return nil, status.Error(codes.Aborted, "control connection is no longer active")
	}
	if r.agents[conn.node] != conn {
		return nil, status.Error(codes.Aborted, "control connection is not the active owner")
	}
	// Replace any older unredeemed reattach ticket for this connection.
	r.deleteTicketsForConnLocked(conn)
	conn.nextDataGen++
	dataGen := conn.nextDataGen
	ticketStr := newRandomHex128()
	expiresAt := time.Now().Add(r.ticketTTL)
	r.tickets[ticketStr] = &pendingTicket{
		ticket:       ticketStr,
		conn:         conn,
		node:         conn.node,
		attachmentID: conn.attachmentID,
		controlGen:   conn.controlGen,
		dataGen:      dataGen,
		expiresAt:    expiresAt,
		isInitial:    false,
	}
	return &ports.DataAttachGrant{
		Ticket:          ticketStr,
		AudienceBootID:  r.serverBootID,
		AttachmentID:    conn.attachmentID,
		DataGeneration:  dataGen,
		ExpiresUnixNano: expiresAt.UnixNano(),
		DataEndpoint:    "",
	}, nil
}

func (r *AgentRegistry) attachDataStream(req *capmeshv1.AttachData, cancelData context.CancelFunc) (conn *agentConnection, dataGen uint64, wasInitial bool, wasControlOnly bool, err error) {
	if req == nil || req.GetTicket() == "" {
		r.recordAttachMetric("invalid_ticket")
		return nil, 0, false, false, status.Error(codes.Unauthenticated, "missing attach ticket")
	}
	if req.GetAudienceBootId() != r.serverBootID {
		r.recordAttachMetric("wrong_boot")
		return nil, 0, false, false, status.Error(codes.FailedPrecondition, "attach audience_boot_id does not match server")
	}

	now := time.Now()
	r.mu.Lock()
	pt, exists := r.tickets[req.GetTicket()]
	if !exists {
		r.mu.Unlock()
		r.recordAttachMetric("invalid_ticket")
		return nil, 0, false, false, status.Error(codes.PermissionDenied, "invalid or already used attach ticket")
	}
	// Consume ticket strictly once upon lookup (replay attempts hit !exists above).
	delete(r.tickets, req.GetTicket())

	if now.After(pt.expiresAt) {
		r.mu.Unlock()
		r.recordAttachMetric("expired")
		return nil, 0, false, false, status.Error(codes.DeadlineExceeded, "attach ticket expired")
	}
	c := pt.conn
	if c == nil || c.revoked.Load() {
		r.mu.Unlock()
		r.recordAttachMetric("fenced")
		return nil, 0, false, false, status.Error(codes.Aborted, "control connection has been fenced or closed")
	}
	if req.GetControlGeneration() != pt.controlGen || req.GetAttachmentId() != pt.attachmentID || req.GetDataGeneration() != pt.dataGen {
		r.mu.Unlock()
		r.recordAttachMetric("fenced")
		return nil, 0, false, false, status.Error(codes.PermissionDenied, "attach generation or attachment_id mismatch")
	}
	if req.GetNodeName() != "" && req.GetNodeName() != pt.node {
		r.mu.Unlock()
		r.recordAttachMetric("invalid_ticket")
		return nil, 0, false, false, status.Error(codes.PermissionDenied, "attach node_name mismatch")
	}
	if pt.dataGen <= c.activeDataGen {
		r.mu.Unlock()
		r.recordAttachMetric("fenced")
		return nil, 0, false, false, status.Error(codes.Aborted, "stale data_generation")
	}
	if pt.isInitial {
		if r.prepared[c.attachmentID] != c {
			r.mu.Unlock()
			r.recordAttachMetric("fenced")
			return nil, 0, false, false, status.Error(codes.Aborted, "prepared connection no longer present")
		}
		stopTimer(c.prepareTimer)
		c.prepareTimer = nil
	} else if r.agents[c.node] != c {
		r.mu.Unlock()
		r.recordAttachMetric("fenced")
		return nil, 0, false, false, status.Error(codes.Aborted, "control connection superseded")
	}

	oldCancelData := c.cancelData
	c.activeDataGen = pt.dataGen
	c.cancelData = cancelData
	stopTimer(c.recoveryTimer)
	c.recoveryTimer = nil
	if !pt.isInitial {
		wasControlOnly = c.state == AgentStatusControlOnlyDegraded
		c.state = AgentStatusReady
	}
	r.mu.Unlock()

	if oldCancelData != nil {
		oldCancelData()
	}
	r.recordAttachMetric("accepted")
	return c, pt.dataGen, pt.isInitial, wasControlOnly, nil
}

// promotePrepared publishes a split connection into r.agents[node] AFTER DataAccepted(1)
// has been sent synchronously on ConnectData (Rv3-10, Rv3-12).
func (r *AgentRegistry) promotePrepared(conn *agentConnection) bool {
	r.mu.Lock()
	cur, ok := r.prepared[conn.attachmentID]
	if !ok || cur != conn || conn.revoked.Load() {
		r.mu.Unlock()
		return false
	}
	delete(r.prepared, conn.attachmentID)
	stopTimer(conn.prepareTimer)
	conn.prepareTimer = nil
	conn.state = AgentStatusReady

	old := r.agents[conn.node]
	var oldCancelData context.CancelFunc
	if old != nil && old != conn {
		old.revoked.Store(true)
		old.state = AgentStatusClosed
		oldCancelData = old.cancelData
		old.cancelData = nil
		stopTimer(old.recoveryTimer)
		old.recoveryTimer = nil
		r.deleteTicketsForConnLocked(old)
	}
	r.agents[conn.node] = conn
	onConnect := r.onConnect
	metrics := r.metrics
	r.mu.Unlock()

	if old != nil && old != conn {
		if metrics != nil {
			metrics.AgentConnectionFenced()
		}
		if oldCancelData != nil {
			oldCancelData()
		}
		if old.cancelConn != nil {
			old.cancelConn()
		}
	}
	if onConnect != nil {
		go onConnect(conn.node)
	}
	return true
}

func (r *AgentRegistry) isActiveDataGen(conn *agentConnection, dataGen uint64) bool {
	if conn == nil || conn.revoked.Load() {
		return false
	}
	r.mu.RLock()
	active := conn.activeDataGen == dataGen
	r.mu.RUnlock()
	return active
}

func (r *AgentRegistry) onDataStreamClosed(conn *agentConnection, dataGen uint64) {
	if conn == nil {
		return
	}
	r.mu.Lock()
	if conn.revoked.Load() || conn.activeDataGen != dataGen || r.agents[conn.node] != conn {
		// If still prepared (failed before promotion), clean it up & close Connect.
		if r.prepared[conn.attachmentID] == conn {
			delete(r.prepared, conn.attachmentID)
			conn.revoked.Store(true)
			conn.state = AgentStatusClosed
			r.deleteTicketsForConnLocked(conn)
			cancel := conn.cancelConn
			r.mu.Unlock()
			if cancel != nil {
				cancel()
			}
			return
		}
		r.mu.Unlock()
		return
	}
	conn.cancelData = nil
	if conn.state == AgentStatusReady {
		conn.state = AgentStatusDataDown
		stopTimer(conn.recoveryTimer)
		timeout := r.dataRecoveryTimeout
		conn.recoveryTimer = time.AfterFunc(timeout, func() {
			r.markControlOnlyDegraded(conn)
		})
	}
	onDown := r.onDataDown
	node := conn.node
	r.mu.Unlock()

	if onDown != nil {
		onDown(node)
	}
}

func (r *AgentRegistry) markControlOnlyDegraded(conn *agentConnection) {
	if conn == nil {
		return
	}
	r.mu.Lock()
	if !conn.revoked.Load() && r.agents[conn.node] == conn && (conn.state == AgentStatusDataDown || conn.state == AgentStatusReady) {
		conn.state = AgentStatusControlOnlyDegraded
		stopTimer(conn.recoveryTimer)
		conn.recoveryTimer = nil
	}
	r.mu.Unlock()
}

func (r *AgentRegistry) notifyDataRecovered(node string) {
	r.mu.RLock()
	fn := r.onDataRecovered
	r.mu.RUnlock()
	if fn != nil {
		go fn(node)
	}
}

func (r *AgentRegistry) deleteTicketsForConnLocked(conn *agentConnection) {
	for tok, pt := range r.tickets {
		if pt.conn == conn {
			delete(r.tickets, tok)
		}
	}
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

func (r *AgentRegistry) touch(_ string, connection *agentConnection) {
	if connection == nil {
		return
	}
	connection.lastSeenNano.Store(time.Now().UTC().UnixNano())
}

func (r *AgentRegistry) unregister(node string, connection *agentConnection) {
	if connection == nil {
		return
	}
	r.mu.Lock()
	if r.prepared[connection.attachmentID] == connection {
		delete(r.prepared, connection.attachmentID)
	}
	stopTimer(connection.prepareTimer)
	connection.prepareTimer = nil
	stopTimer(connection.recoveryTimer)
	connection.recoveryTimer = nil
	cancelData := connection.cancelData
	connection.cancelData = nil
	connection.revoked.Store(true)
	connection.state = AgentStatusClosed
	r.deleteTicketsForConnLocked(connection)

	removed := false
	if r.agents[node] == connection {
		delete(r.agents, node)
		removed = true
	}
	handler := r.onDisconnect
	r.mu.Unlock()

	if cancelData != nil {
		cancelData()
	}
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
		node       string
		conn       *agentConnection
		cancelData context.CancelFunc
	}
	var toEvict []evicted

	r.mu.Lock()
	for node, conn := range r.agents {
		if conn.revoked.Load() {
			continue
		}
		if conn.recvHandoffPending.Load() || conn.currentIncomingLen() > 0 {
			continue
		}
		lastSeen := conn.lastSeenNano.Load()
		if nowNano-lastSeen > timeoutNano {
			conn.revoked.Store(true)
			conn.state = AgentStatusClosed
			cd := conn.cancelData
			conn.cancelData = nil
			stopTimer(conn.recoveryTimer)
			conn.recoveryTimer = nil
			r.deleteTicketsForConnLocked(conn)
			delete(r.agents, node)
			toEvict = append(toEvict, evicted{node: node, conn: conn, cancelData: cd})
		}
	}
	handler := r.onDisconnect
	metrics := r.metrics
	r.mu.Unlock()

	for _, item := range toEvict {
		if metrics != nil {
			metrics.AgentHeartbeatExpired()
		}
		if item.cancelData != nil {
			item.cancelData()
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

// CaptureReadyNodes returns nodes eligible for new session scheduling (Rv3-16, Rv3-17a):
// includes READY, READY_COMBINED, CONNECTED, and transient DATA_DOWN (< 30s);
// excludes PREPARED and CONTROL_ONLY_DEGRADED.
func (r *AgentRegistry) CaptureReadyNodes() []string {
	r.mu.RLock()
	nodes := make([]string, 0, len(r.agents))
	for node, conn := range r.agents {
		if conn.revoked.Load() {
			continue
		}
		switch conn.state {
		case AgentStatusReady, AgentStatusReadyCombined, AgentStatusConnectedLegacy, AgentStatusDataDown:
			nodes = append(nodes, node)
		}
	}
	r.mu.RUnlock()
	sort.Strings(nodes)
	return nodes
}

func (r *AgentRegistry) NodeStreamMode(node string) string {
	r.mu.RLock()
	conn := r.agents[node]
	r.mu.RUnlock()
	if conn == nil {
		return grpcapi.StreamModeCombined
	}
	return conn.streamMode
}

func (r *AgentRegistry) NodeHasFeature(node, feature string) bool {
	r.mu.RLock()
	conn := r.agents[node]
	r.mu.RUnlock()
	return conn.hasFeature(feature)
}

func (r *AgentRegistry) NodeHasInterface(node, logicalInterface string) bool {
	r.mu.RLock()
	conn := r.agents[node]
	if conn == nil {
		r.mu.RUnlock()
		return false
	}
	phys, ok := conn.interfaces[logicalInterface]
	r.mu.RUnlock()
	return ok && strings.TrimSpace(phys) != ""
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
		st := connection.state
		if st == "" {
			st = AgentStatusConnectedLegacy
		}
		agents = append(agents, ConnectedAgent{
			NodeName:          node,
			Interfaces:        cloneInterfaces(connection.interfaces),
			ConnectedAt:       connection.connectedAt,
			LastSeenAt:        time.Unix(0, connection.lastSeenNano.Load()).UTC(),
			Status:            st,
			StreamMode:        connection.streamMode,
			ControlGeneration: connection.controlGen,
			DataGeneration:    connection.activeDataGen,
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
	return r.sendToConnection(ctx, connection, command)
}

func (r *AgentRegistry) sendToConnection(ctx context.Context, connection *agentConnection, command ports.AgentCommand) error {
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
