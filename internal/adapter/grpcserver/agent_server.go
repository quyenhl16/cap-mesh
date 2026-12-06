package grpcserver

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	metrics                ports.Metrics
	transportMetrics       agentTransportMetrics
	packedTransportEnabled bool
	limits                 grpcapi.TransportLimits
	supportedFeatures      []string
}

func (s *AgentServer) OnCaptureStatus(handler func(context.Context, ports.CaptureStatusEvent)) {
	s.onStatus = handler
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
	negotiatedLimits := grpcapi.IntersectTransportLimits(s.limits, grpcapi.LegacyTransportLimits())
	var acceptedFeatures []string
	var maxActiveCaptures uint32

	peerProtocols := registration.GetSupportedProtocols()
	if len(peerProtocols) > 0 {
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
		acceptedFeatures = grpcapi.IntersectFeatures(s.supportedFeatures, registration.GetFeatures())
		// Send negotiation ack synchronously BEFORE registering in AgentRegistry so
		// OnConnect callbacks cannot enqueue StartCapture ahead of the ack.
		ack := &capmeshv1.AgentCommand{
			TransportNegotiation: &capmeshv1.TransportNegotiation{
				Protocol:          negotiatedProtocol,
				Limits:            grpcapi.TransportLimitsToProto(negotiatedLimits),
				ServerBootId:      s.registry.ServerBootID(),
				ControlGeneration: controlGen,
				AcceptedFeatures:  acceptedFeatures,
			},
		}
		if err := stream.Send(ack); err != nil {
			return err
		}
	}

	if s.transportMetrics != nil {
		s.transportMetrics.TransportConnectionOpened(negotiatedProtocol)
		defer s.transportMetrics.TransportConnectionClosed(negotiatedProtocol)
	}

	connCtx, cancelConn := context.WithCancel(stream.Context())
	defer cancelConn()

	incoming := make(chan *capmeshv1.AgentMessage)
	receiveErrors := make(chan error, 1)
	sendErrors := make(chan error, 1)

	sequences := make(map[string]uint64)
	connection := s.registry.registerConnection(
		node,
		registration.GetInterfaces(),
		controlGen,
		acceptedFeatures,
		maxActiveCaptures,
		cancelConn,
		func() int { return len(incoming) },
	)
	defer s.registry.unregister(node, connection)

	s.logger.Info("agent connected",
		"node", node,
		"protocol", negotiatedProtocol,
		"control_generation", controlGen,
		"features", acceptedFeatures,
		"max_active_captures", maxActiveCaptures,
		"interfaces", registration.GetInterfaces(),
	)
	defer s.logger.Info("agent disconnected", "node", node, "protocol", negotiatedProtocol, "control_generation", controlGen)

	// Dedicated sender goroutine decoupled from Unpack/Publish contention (Rv3-10, Rv3-32).
	// Ordered commands strictly traverse connection.commands FIFO; HeartbeatAck is coalesced via ackWake.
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
	for {
		select {
		case message := <-incoming:
			if connection.revoked.Load() {
				return nil
			}
			if hb := message.GetHeartbeat(); hb != nil && supportsHeartbeatAck && hb.GetSeq() > 0 {
				connection.enqueueHeartbeatAck(hb.GetSeq())
			}
			v1Batch := message.GetBatch()
			v2Batch := message.GetPackedBatch()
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
				encodedSize, err := grpcapi.ValidateEncodedMessageSize(message, negotiatedLimits)
				if err != nil {
					return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), codes.ResourceExhausted, err.Error())
				}
				batchCount++
				sampled := batchCount%serverTransportSampleEvery == 1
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
				s.publishBatch(node, connection, sequences, domainBatch, capturedBytes, grpcapi.ProtocolV1, encodedSize, decodeDuration, sampled)
			}
			if v2Batch != nil {
				if negotiatedProtocol != grpcapi.ProtocolV2 {
					return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "received packed batch on v1 negotiated connection")
				}
				if v2Batch.GetNodeName() != node {
					return s.rejectWireBatch(node, grpcapi.ErrKindNodeMismatch, codes.InvalidArgument, "packed batch node_name does not match registered node")
				}
				encodedSize, err := grpcapi.ValidateEncodedMessageSize(message, negotiatedLimits)
				if err != nil {
					return s.rejectWireBatch(node, grpcapi.TransportErrorReason(err), codes.ResourceExhausted, err.Error())
				}
				batchCount++
				sampled := batchCount%serverTransportSampleEvery == 1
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
				s.publishBatch(node, connection, sequences, domainBatch, capturedBytes, grpcapi.ProtocolV2, encodedSize, decodeDuration, sampled)
			}
			if captureStatus := message.GetStatus(); captureStatus != nil {
				if connection.revoked.Load() {
					return nil
				}
				event := statusProtoToEvent(node, captureStatus)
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

func (s *AgentServer) publishBatch(node string, connection *agentConnection, sequences map[string]uint64, batch domain.PacketBatch, capturedBytes int, protocol string, encodedBytes int, decodeDuration time.Duration, sampled bool) {
	if s.metrics != nil {
		s.metrics.BatchReceived(len(batch.Packets), capturedBytes)
	}
	if s.transportMetrics != nil {
		s.transportMetrics.ObserveTransportBatch(protocol, len(batch.Packets), encodedBytes, decodeDuration, sampled)
	}
	// Include capture_generation in the sequence gap key so restarting the same
	// source (resetting engine sequence numbers to 1) never reports false gaps (Rv3-03).
	var captureGen uint64
	if connection != nil {
		captureGen = connection.lookupSourceGen(batch.SessionID, batch.Source.ID)
	}
	key := batch.SessionID + "/" + batch.Source.ID + "/" + strconv.FormatUint(captureGen, 10) + "/" + batch.InterfaceName
	for _, packet := range batch.Packets {
		if previous := sequences[key]; previous != 0 && packet.SequenceNumber != previous+1 {
			s.logger.Warn("packet sequence gap", "node", node, "session_id", batch.SessionID, "source_id", batch.Source.ID, "capture_generation", captureGen, "interface", batch.InterfaceName, "expected", previous+1, "actual", packet.SequenceNumber)
			if s.metrics != nil {
				missing := uint64(0)
				if packet.SequenceNumber > previous+1 {
					missing = packet.SequenceNumber - previous - 1
				}
				s.metrics.SequenceGap(missing)
			}
		}
		sequences[key] = packet.SequenceNumber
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

func commandToProto(command ports.AgentCommand) *capmeshv1.AgentCommand {
	if command.Kind == "stop" {
		return &capmeshv1.AgentCommand{
			Stop: &capmeshv1.StopCapture{
				SessionId:         command.SessionID,
				SourceId:          command.SourceID,
				CommandId:         command.CommandID,
				CaptureGeneration: command.CaptureGeneration,
			},
		}
	}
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
