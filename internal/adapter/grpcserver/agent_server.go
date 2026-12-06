package grpcserver

import (
	"context"
	"io"
	"log/slog"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const serverTransportSampleEvery = 64

type agentTransportMetrics interface {
	TransportConnectionOpened(protocol string)
	TransportConnectionClosed(protocol string)
	ObserveTransportBatch(protocol string, packets int, encodedBytes int, decodeDuration time.Duration, sampled bool)
	TransportValidationError(reason string)
}

type AgentServer struct {
	capmeshv1.UnimplementedAgentServiceServer
	registry               *AgentRegistry
	packets                ports.PacketPublisher
	logger                 *slog.Logger
	onStatus               func(context.Context, ports.CaptureStatusEvent)
	onBarrier              func(context.Context, ports.SourceBarrierEvent)
	metrics                ports.Metrics
	transportMetrics       agentTransportMetrics
	packedTransportEnabled bool
	splitStreamEnabled     bool
	limits                 grpcapi.TransportLimits
	supportedFeatures      []string
}

func (s *AgentServer) OnCaptureStatus(handler func(context.Context, ports.CaptureStatusEvent)) {
	s.onStatus = handler
}

func (s *AgentServer) OnSourceBarrier(handler func(context.Context, ports.SourceBarrierEvent)) {
	s.onBarrier = handler
}

func (s *AgentServer) SetMetrics(metrics ports.Metrics) {
	s.metrics = metrics
	if tm, ok := metrics.(agentTransportMetrics); ok {
		s.transportMetrics = tm
	}
}

func (s *AgentServer) SetPackedTransportEnabled(enabled bool) {
	s.packedTransportEnabled = enabled
}

// SetSplitStreamEnabled enables or disables Phase 4B split stream negotiation
// (CAPMESH_SERVER_SPLIT_STREAM_ENABLED, default false).
func (s *AgentServer) SetSplitStreamEnabled(enabled bool) {
	s.splitStreamEnabled = enabled
}

func (s *AgentServer) SetTransportLimits(limits grpcapi.TransportLimits) {
	s.limits = limits
}

// SetSupportedFeatures overrides the Phase 4A features advertised during negotiation
// (e.g. nil to emulate a 0.3.3 server in mixed-version rolling upgrade tests).
func (s *AgentServer) SetSupportedFeatures(features []string) {
	s.supportedFeatures = append([]string(nil), features...)
}

func NewAgentServer(registry *AgentRegistry, packets ports.PacketPublisher, logger *slog.Logger) *AgentServer {
	return &AgentServer{
		registry:               registry,
		packets:                packets,
		logger:                 logger,
		packedTransportEnabled: true,
		splitStreamEnabled:     false,
		limits:                 grpcapi.DefaultTransportLimits(),
		supportedFeatures:      grpcapi.Phase4AFeatures(),
	}
}

func (s *AgentServer) Connect(stream capmeshv1.AgentService_ConnectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	registration := first.GetRegister()
	if registration == nil || registration.GetNodeName() == "" {
		return status.Error(codes.InvalidArgument, "first agent message must register a node")
	}
	node := registration.GetNodeName()
	if len(node) > grpcapi.DefaultMaxMetadataStringLen {
		return s.rejectWireBatch(node, grpcapi.ErrKindLimitExceeded, codes.ResourceExhausted, "registered node_name exceeds metadata limit")
	}
	for alias, phys := range registration.GetInterfaces() {
		if len(alias) > grpcapi.DefaultMaxMetadataStringLen || len(phys) > grpcapi.DefaultMaxMetadataStringLen {
			return s.rejectWireBatch(node, grpcapi.ErrKindLimitExceeded, codes.ResourceExhausted, "registered interface mapping exceeds metadata limit")
		}
	}

	controlGen := s.registry.allocateControlGeneration()
	negotiatedProtocol := grpcapi.ProtocolV1
	negotiatedStreamMode := grpcapi.StreamModeCombined
	negotiatedLimits := grpcapi.IntersectTransportLimits(s.limits, grpcapi.LegacyTransportLimits())
	var acceptedFeatures []string
	var maxActiveCaptures uint32

	connCtx, cancelConn := context.WithCancel(stream.Context())
	defer cancelConn()

	incoming := make(chan *capmeshv1.AgentMessage)
	receiveErrors := make(chan error, 1)
	sendErrors := make(chan error, 1)

	peerProtocols := registration.GetSupportedProtocols()
	isLegacyPrePhase3 := len(peerProtocols) == 0
	var connection *agentConnection

	if !isLegacyPrePhase3 {
		supportsV1 := containsProtocol(peerProtocols, grpcapi.ProtocolV1)
		supportsV2 := containsProtocol(peerProtocols, grpcapi.ProtocolV2)
		if !supportsV1 && !supportsV2 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "agent advertised no supported transport protocol")
		}
		peerLimits := grpcapi.TransportLimitsFromProto(registration.GetLimits())
		maxActiveCaptures = peerLimits.MaxActiveCaptures
		negotiatedLimits = grpcapi.IntersectTransportLimits(s.limits, peerLimits)
		if s.packedTransportEnabled && supportsV2 {
			negotiatedProtocol = grpcapi.ProtocolV2
		} else if !supportsV1 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.FailedPrecondition, "packed transport is disabled and agent does not support v1")
		}

		// Negotiate stream_mode independently of packet protocol v1/v2 (Section 6.2).
		peerModes := registration.GetSupportedStreamModes()
		if len(peerModes) > 0 {
			supportsCombined := containsProtocol(peerModes, grpcapi.StreamModeCombined)
			supportsSplit := containsProtocol(peerModes, grpcapi.StreamModeSplit)
			if !supportsCombined && !supportsSplit {
				return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "agent advertised no supported stream mode")
			}
			if s.splitStreamEnabled && supportsSplit {
				negotiatedStreamMode = grpcapi.StreamModeSplit
			} else if supportsCombined {
				negotiatedStreamMode = grpcapi.StreamModeCombined
			} else {
				return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.FailedPrecondition, "split stream mode is disabled on server and agent does not support combined")
			}
		}

		acceptedFeatures = grpcapi.IntersectFeatures(s.supportedFeatures, registration.GetFeatures())

		var initialGrantProto *capmeshv1.DataAttachGrant
		if negotiatedStreamMode == grpcapi.StreamModeSplit {
			var grant *ports.DataAttachGrant
			connection, grant, err = s.registry.prepareSplitConnection(
				node,
				registration.GetInterfaces(),
				controlGen,
				negotiatedProtocol,
				negotiatedLimits,
				acceptedFeatures,
				maxActiveCaptures,
				cancelConn,
				func() int { return len(incoming) },
			)
			if err != nil {
				return err
			}
			initialGrantProto = dataGrantToProto(grant)
		}

		// Send TransportNegotiation synchronously BEFORE registering in r.agents
		// so OnConnect callbacks can never enqueue StartCapture ahead of the ack.
		ack := &capmeshv1.AgentCommand{
			TransportNegotiation: &capmeshv1.TransportNegotiation{
				Protocol:          negotiatedProtocol,
				Limits:            grpcapi.TransportLimitsToProto(negotiatedLimits),
				StreamMode:        negotiatedStreamMode,
				ServerBootId:      s.registry.ServerBootID(),
				ControlGeneration: controlGen,
				InitialDataGrant:  initialGrantProto,
				AcceptedFeatures:  acceptedFeatures,
			},
		}
		if err := stream.Send(ack); err != nil {
			if connection != nil {
				s.registry.unregister(node, connection)
			}
			return err
		}
	}

	if s.transportMetrics != nil {
		s.transportMetrics.TransportConnectionOpened(negotiatedProtocol)
		defer s.transportMetrics.TransportConnectionClosed(negotiatedProtocol)
	}

	if connection == nil {
		legacyStatus := isLegacyPrePhase3 || (len(registration.GetFeatures()) == 0 && len(registration.GetSupportedStreamModes()) == 0)
		connection = s.registry.registerConnection(
			node,
			registration.GetInterfaces(),
			controlGen,
			negotiatedProtocol,
			negotiatedLimits,
			acceptedFeatures,
			maxActiveCaptures,
			cancelConn,
			func() int { return len(incoming) },
			legacyStatus,
		)
	}
	defer s.registry.unregister(node, connection)

	s.logger.Info("agent control stream opened",
		"node", node,
		"protocol", negotiatedProtocol,
		"stream_mode", negotiatedStreamMode,
		"control_generation", controlGen,
		"features", acceptedFeatures,
		"max_active_captures", maxActiveCaptures,
		"interfaces", registration.GetInterfaces(),
	)
	defer s.logger.Info("agent disconnected", "node", node, "protocol", negotiatedProtocol, "stream_mode", negotiatedStreamMode, "control_generation", controlGen)

	// Dedicated sender goroutine decoupled from Unpack/Publish contention (Rv3-10, Rv3-32).
	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		for {
			select {
			case <-connection.ackWake:
				if seq := connection.pendingHeartbeatAck.Swap(0); seq > 0 {
					if err := stream.Send(&capmeshv1.AgentCommand{
						HeartbeatAck: &capmeshv1.HeartbeatAck{Seq: seq},
					}); err != nil {
						select {
						case sendErrors <- err:
						default:
						}
						cancelConn()
						return
					}
				}
				continue
			default:
			}
			select {
			case <-connection.ackWake:
				if seq := connection.pendingHeartbeatAck.Swap(0); seq > 0 {
					if err := stream.Send(&capmeshv1.AgentCommand{
						HeartbeatAck: &capmeshv1.HeartbeatAck{Seq: seq},
					}); err != nil {
						select {
						case sendErrors <- err:
						default:
						}
						cancelConn()
						return
					}
				}
			case command := <-connection.commands:
				if err := stream.Send(commandToProto(command)); err != nil {
					select {
					case sendErrors <- err:
					default:
					}
					cancelConn()
					return
				}
			case <-connCtx.Done():
				return
			}
		}
	}()
	defer func() {
		cancelConn()
		<-senderDone
	}()

	// Reader goroutine sets recvHandoffPending around unbuffered incoming <- msg
	// and updates lastSeenNano BEFORE clearing recvHandoffPending (Rv3-23).
	go func() {
		for {
			message, err := stream.Recv()
			if err != nil {
				receiveErrors <- err
				return
			}
			now := time.Now().UTC().UnixNano()
			connection.lastSeenNano.Store(now)
			connection.recvHandoffPending.Store(true)
			select {
			case incoming <- message:
				connection.lastSeenNano.Store(time.Now().UTC().UnixNano())
				connection.recvHandoffPending.Store(false)
			case <-connCtx.Done():
				connection.recvHandoffPending.Store(false)
				return
			}
		}
	}()

	var batchCount uint64
	supportsHeartbeatAck := connection.hasFeature(grpcapi.FeatureHeartbeatAck)
	isSplit := negotiatedStreamMode == grpcapi.StreamModeSplit
	for {
		select {
		case message := <-incoming:
			if connection.revoked.Load() {
				return nil
			}
			if isSplit {
				// Strict wire separation & 64 KiB cap on Connect in split mode (Section 4.2, B5).
				if proto.Size(message) > grpcapi.MaxControlMessageBytes {
					return s.rejectWireBatch(node, grpcapi.ErrKindLimitExceeded, codes.ResourceExhausted, "control message exceeds 64 KiB limit in split stream mode")
				}
				if message.GetBatch() != nil || message.GetPackedBatch() != nil {
					return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "packet batches are forbidden on Connect when stream_mode=split")
				}
			}
			if hb := message.GetHeartbeat(); hb != nil && supportsHeartbeatAck && hb.GetSeq() > 0 {
				connection.enqueueHeartbeatAck(hb.GetSeq())
			}
			if reqGrant := message.GetRequestDataGrant(); reqGrant != nil {
				if !isSplit {
					return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "request_data_grant is only valid in split stream mode")
				}
				if reqGrant.GetAttachmentId() != "" && reqGrant.GetAttachmentId() != connection.attachmentID {
					return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.PermissionDenied, "request_data_grant attachment_id mismatch")
				}
				grant, gErr := s.registry.issueReattachGrant(connection)
				if gErr != nil {
					return gErr
				}
				_ = s.registry.sendToConnection(connCtx, connection, ports.AgentCommand{
					Kind:      "data_grant",
					DataGrant: grant,
				})
			}
			if !isSplit {
				if err := s.handleWireBatch(node, connection, negotiatedProtocol, negotiatedLimits, &batchCount, message, message.GetBatch(), message.GetPackedBatch()); err != nil {
					return err
				}
			}
			if captureStatus := message.GetStatus(); captureStatus != nil {
				if connection.revoked.Load() {
					return nil
				}
				event := statusProtoToEvent(node, captureStatus)
				if isSplit && event.State == "FAILED" && event.Error == "data_recovery_timeout" {
					s.registry.markControlOnlyDegraded(connection)
				}
				if event.DroppedPackets > 0 && event.SourceID != "" {
					delta := connection.reconcileInflightLoss(event.SessionID, event.SourceID, event.CaptureGeneration, event.DroppedPackets)
					s.registry.recordInflightLost(delta)
				}
				s.logger.Info("agent capture status",
					"node", node,
					"session_id", event.SessionID,
					"source_id", event.SourceID,
					"state", event.State,
					"capture_generation", event.CaptureGeneration,
					"data_drained", event.DataDrained,
					"dropped_packets", event.DroppedPackets,
					"data_barrier_aborted", event.DataBarrierAborted,
					"error", event.Error,
				)
				if s.onStatus != nil {
					s.onStatus(connCtx, event)
				}
			}
		case err := <-sendErrors:
			return err
		case err := <-receiveErrors:
			if connection.revoked.Load() {
				return status.Error(codes.Aborted, "agent connection fenced or expired")
			}
			if err == io.EOF {
				return nil
			}
			return err
		case <-connCtx.Done():
			if connection.revoked.Load() {
				return status.Error(codes.Aborted, "agent connection fenced or expired")
			}
			return stream.Context().Err()
		}
	}
}

// ConnectData handles the dedicated Phase 4B data plane stream with 1-RTT
// AttachData -> DataAccepted handshake and SourceBarrier/SourceBarrierAck (Section 6.1, 7.1).
func (s *AgentServer) ConnectData(stream capmeshv1.AgentService_ConnectDataServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	attach := first.GetAttach()
	if attach == nil || first.GetBatch() != nil || first.GetPackedBatch() != nil || first.GetBarrier() != nil {
		s.registry.recordAttachMetric("invalid_ticket")
		return status.Error(codes.InvalidArgument, "first ConnectData message must contain only AttachData")
	}

	dataCtx, cancelData := context.WithCancel(stream.Context())
	defer cancelData()

	conn, dataGen, wasInitial, wasControlOnly, err := s.registry.attachDataStream(attach, cancelData)
	if err != nil {
		return err
	}
	defer s.registry.onDataStreamClosed(conn, dataGen)

	// Send DataAccepted synchronously BEFORE promoting PREPARED -> READY (Rv3-10, Rv3-12).
	if err := stream.Send(&capmeshv1.DataServerMessage{
		Accepted: &capmeshv1.DataAccepted{
			AttachmentId:   conn.attachmentID,
			DataGeneration: dataGen,
			Limits:         grpcapi.TransportLimitsToProto(conn.limits),
		},
	}); err != nil {
		return err
	}

	if wasInitial {
		if !s.registry.promotePrepared(conn) {
			return status.Error(codes.Aborted, "prepared connection expired before promotion")
		}
	} else if wasControlOnly {
		s.registry.notifyDataRecovered(conn.node)
	}

	s.logger.Info("agent data stream attached",
		"node", conn.node,
		"attachment_id", conn.attachmentID,
		"control_generation", conn.controlGen,
		"data_generation", dataGen,
		"initial", wasInitial,
	)

	incoming := make(chan *capmeshv1.DataClientMessage)
	recvErrs := make(chan error, 1)
	go func() {
		for {
			msg, rErr := stream.Recv()
			if rErr != nil {
				recvErrs <- rErr
				return
			}
			select {
			case incoming <- msg:
			case <-dataCtx.Done():
				return
			}
		}
	}()

	var batchCount uint64
	for {
		select {
		case msg := <-incoming:
			if !s.registry.isActiveDataGen(conn, dataGen) {
				return status.Error(codes.Aborted, "data stream fenced by newer generation or control close")
			}
			if msg.GetAttach() != nil {
				return s.rejectWireBatch(conn.node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "duplicate AttachData on active ConnectData stream")
			}
			if msg.GetBatch() != nil || msg.GetPackedBatch() != nil {
				if err := s.handleWireBatch(conn.node, conn, conn.protocol, conn.limits, &batchCount, msg, msg.GetBatch(), msg.GetPackedBatch()); err != nil {
					return err
				}
			}
			if barrier := msg.GetBarrier(); barrier != nil {
				if !s.registry.isActiveDataGen(conn, dataGen) {
					return status.Error(codes.Aborted, "data stream fenced")
				}
				delta := conn.reconcileInflightLoss(barrier.GetSessionId(), barrier.GetSourceId(), barrier.GetCaptureGeneration(), barrier.GetDroppedPackets())
				s.registry.recordInflightLost(delta)
				if s.onBarrier != nil {
					s.onBarrier(dataCtx, ports.SourceBarrierEvent{
						Node:              conn.node,
						SessionID:         barrier.GetSessionId(),
						SourceID:          barrier.GetSourceId(),
						CommandID:         barrier.GetCommandId(),
						CaptureGeneration: barrier.GetCaptureGeneration(),
						DataGeneration:    dataGen,
						DroppedPackets:    barrier.GetDroppedPackets(),
					})
				}
				if err := stream.Send(&capmeshv1.DataServerMessage{
					BarrierAck: &capmeshv1.SourceBarrierAck{
						SessionId:         barrier.GetSessionId(),
						SourceId:          barrier.GetSourceId(),
						CommandId:         barrier.GetCommandId(),
						CaptureGeneration: barrier.GetCaptureGeneration(),
					},
				}); err != nil {
					return err
				}
			}
		case rErr := <-recvErrs:
			if rErr == io.EOF {
				return nil
			}
			return rErr
		case <-dataCtx.Done():
			return status.Error(codes.Aborted, "data stream canceled or fenced")
		}
	}
}

func (s *AgentServer) handleWireBatch(
	node string,
	connection *agentConnection,
	negotiatedProtocol string,
	negotiatedLimits grpcapi.TransportLimits,
	batchCount *uint64,
	envelope proto.Message,
	v1Batch *capmeshv1.PacketBatch,
	v2Batch *capmeshv1.PackedPacketBatch,
) error {
	if v1Batch != nil && v2Batch != nil {
		return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "agent message must not contain both batch and packed_batch")
	}
	if v1Batch != nil {
		if negotiatedProtocol != grpcapi.ProtocolV1 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "received v1 batch on v2 negotiated connection")
		}
		if v1Batch.GetNodeName() != "" && v1Batch.GetNodeName() != node {
			return s.rejectWireBatch(node, grpcapi.ErrKindNodeMismatch, codes.InvalidArgument, "v1 batch node_name does not match registered node")
		}
		encodedSize, err := grpcapi.ValidateEncodedMessageSize(envelope, negotiatedLimits)
		if err != nil {
			return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), codes.ResourceExhausted, err.Error())
		}
		*batchCount++
		sampled := *batchCount%serverTransportSampleEvery == 1
		var decodeStarted time.Time
		if sampled {
			decodeStarted = time.Now()
		}
		capturedBytes, err := grpcapi.ValidateV1ProtoBatch(v1Batch, negotiatedLimits)
		if err != nil {
			return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), grpcCodeForTransportError(err), err.Error())
		}
		domainBatch := grpcapi.PacketBatchFromProto(v1Batch)
		var decodeDuration time.Duration
		if sampled {
			decodeDuration = time.Since(decodeStarted)
		}
		if connection.revoked.Load() {
			return nil
		}
		s.publishBatch(node, connection, domainBatch, capturedBytes, grpcapi.ProtocolV1, encodedSize, decodeDuration, sampled)
	}
	if v2Batch != nil {
		if negotiatedProtocol != grpcapi.ProtocolV2 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "received packed batch on v1 negotiated connection")
		}
		if v2Batch.GetNodeName() != node {
			return s.rejectWireBatch(node, grpcapi.ErrKindNodeMismatch, codes.InvalidArgument, "packed batch node_name does not match registered node")
		}
		encodedSize, err := grpcapi.ValidateEncodedMessageSize(envelope, negotiatedLimits)
		if err != nil {
			return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), codes.ResourceExhausted, err.Error())
		}
		*batchCount++
		sampled := *batchCount%serverTransportSampleEvery == 1
		var decodeStarted time.Time
		if sampled {
			decodeStarted = time.Now()
		}
		domainBatch, capturedBytes, err := grpcapi.UnpackPacketBatch(v2Batch, negotiatedLimits)
		if err != nil {
			return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), grpcCodeForTransportError(err), err.Error())
		}
		var decodeDuration time.Duration
		if sampled {
			decodeDuration = time.Since(decodeStarted)
		}
		if connection.revoked.Load() {
			return nil
		}
		s.publishBatch(node, connection, domainBatch, capturedBytes, grpcapi.ProtocolV2, encodedSize, decodeDuration, sampled)
	}
	return nil
}

func statusProtoToEvent(node string, st *capmeshv1.CaptureStatus) ports.CaptureStatusEvent {
	event := ports.CaptureStatusEvent{
		Node:               node,
		SessionID:          st.GetSessionId(),
		SourceID:           st.GetSourceId(),
		State:              st.GetState(),
		Error:              st.GetError(),
		CommandID:          st.GetCommandId(),
		CaptureGeneration:  st.GetCaptureGeneration(),
		DataDrained:        st.GetDataDrained(),
		DroppedPackets:     st.GetDroppedPackets(),
		DataBarrierAborted: st.GetDataBarrierAborted(),
	}
	if refs := st.GetStoppedSources(); len(refs) > 0 {
		event.StoppedSources = make([]ports.StoppedSourceRef, 0, len(refs))
		for _, ref := range refs {
			event.StoppedSources = append(event.StoppedSources, ports.StoppedSourceRef{
				SourceID:          ref.GetSourceId(),
				CaptureGeneration: ref.GetCaptureGeneration(),
			})
		}
	}
	return event
}

func (s *AgentServer) publishBatch(node string, connection *agentConnection, batch domain.PacketBatch, capturedBytes int, protocol string, encodedBytes int, decodeDuration time.Duration, sampled bool) {
	if s.metrics != nil {
		s.metrics.BatchReceived(len(batch.Packets), capturedBytes)
	}
	if s.transportMetrics != nil {
		s.transportMetrics.ObserveTransportBatch(protocol, len(batch.Packets), encodedBytes, decodeDuration, sampled)
	}
	var captureGen uint64
	if connection != nil {
		captureGen = connection.lookupSourceGen(batch.SessionID, batch.Source.ID)
	}
	for _, packet := range batch.Packets {
		gap, expected, hasGap := connection.observeSequence(batch.SessionID, batch.Source.ID, batch.InterfaceName, captureGen, packet.SequenceNumber)
		if hasGap {
			s.logger.Warn("packet sequence gap", "node", node, "session_id", batch.SessionID, "source_id", batch.Source.ID, "capture_generation", captureGen, "interface", batch.InterfaceName, "expected", expected, "actual", packet.SequenceNumber)
			if s.metrics != nil {
				s.metrics.SequenceGap(gap)
			}
		}
	}
	s.packets.Publish(batch)
}

func (s *AgentServer) rejectWireBatch(node string, reason grpcapi.TransportErrorKind, code codes.Code, message string) error {
	if s.transportMetrics != nil {
		s.transportMetrics.TransportValidationError(string(reason))
	}
	if s.logger != nil {
		s.logger.Warn("closing agent stream due to transport validation error", "node", node, "reason", reason, "code", code.String(), "error", message)
	}
	return status.Error(code, message)
}

func grpcCodeForTransportError(err error) codes.Code {
	if grpcapi.IsLimitExceededError(err) {
		return codes.ResourceExhausted
	}
	return codes.InvalidArgument
}

func containsProtocol(protocols []string, target string) bool {
	for _, value := range protocols {
		if value == target {
			return true
		}
	}
	return false
}

func dataGrantToProto(grant *ports.DataAttachGrant) *capmeshv1.DataAttachGrant {
	if grant == nil {
		return nil
	}
	return &capmeshv1.DataAttachGrant{
		Ticket:          grant.Ticket,
		AudienceBootId:  grant.AudienceBootID,
		AttachmentId:    grant.AttachmentID,
		DataGeneration:  grant.DataGeneration,
		ExpiresUnixNano: grant.ExpiresUnixNano,
		DataEndpoint:    grant.DataEndpoint,
	}
}

func commandToProto(command ports.AgentCommand) *capmeshv1.AgentCommand {
	switch command.Kind {
	case "data_grant":
		return &capmeshv1.AgentCommand{
			DataGrant: dataGrantToProto(command.DataGrant),
		}
	case "stop":
		return &capmeshv1.AgentCommand{
			Stop: &capmeshv1.StopCapture{
				SessionId:         command.SessionID,
				SourceId:          command.SourceID,
				CommandId:         command.CommandID,
				CaptureGeneration: command.CaptureGeneration,
			},
		}
	default:
		return &capmeshv1.AgentCommand{
			Start: &capmeshv1.StartCapture{
				SessionId:         command.SessionID,
				LogicalInterface:  command.LogicalInterface,
				Filter:            command.Filter,
				Snaplen:           command.Snaplen,
				Source:            grpcapi.CaptureSourceToProto(command.Source),
				CommandId:         command.CommandID,
				CaptureGeneration: command.CaptureGeneration,
			},
		}
	}
}
