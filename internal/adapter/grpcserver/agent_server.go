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
	onStatus               func(context.Context, string, string, string, string, string)
	metrics                ports.Metrics
	transportMetrics       agentTransportMetrics
	packedTransportEnabled bool
	limits                 grpcapi.TransportLimits
}

func (s *AgentServer) OnCaptureStatus(handler func(context.Context, string, string, string, string, string)) {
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

func NewAgentServer(registry *AgentRegistry, packets ports.PacketPublisher, logger *slog.Logger) *AgentServer {
	return &AgentServer{
		registry:               registry,
		packets:                packets,
		logger:                 logger,
		packedTransportEnabled: true,
		limits:                 grpcapi.DefaultTransportLimits(),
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

	negotiatedProtocol := grpcapi.ProtocolV1
	negotiatedLimits := grpcapi.IntersectTransportLimits(s.limits, grpcapi.LegacyTransportLimits())
	peerProtocols := registration.GetSupportedProtocols()
	if len(peerProtocols) > 0 {
		supportsV1 := containsProtocol(peerProtocols, grpcapi.ProtocolV1)
		supportsV2 := containsProtocol(peerProtocols, grpcapi.ProtocolV2)
		if !supportsV1 && !supportsV2 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.InvalidArgument, "agent advertised no supported transport protocol")
		}
		negotiatedLimits = grpcapi.IntersectTransportLimits(s.limits, grpcapi.TransportLimitsFromProto(registration.GetLimits()))
		if s.packedTransportEnabled && supportsV2 {
			negotiatedProtocol = grpcapi.ProtocolV2
		} else if !supportsV1 {
			return s.rejectWireBatch(node, grpcapi.ErrKindProtocolMismatch, codes.FailedPrecondition, "packed transport is disabled and agent does not support v1")
		}
		// Send negotiation ack synchronously BEFORE registering in AgentRegistry so
		// OnConnect callbacks cannot enqueue StartCapture ahead of the ack.
		ack := &capmeshv1.AgentCommand{
			TransportNegotiation: &capmeshv1.TransportNegotiation{
				Protocol: negotiatedProtocol,
				Limits:   grpcapi.TransportLimitsToProto(negotiatedLimits),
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

	sequences := make(map[string]uint64)
	connection := s.registry.register(node, registration.GetInterfaces())
	defer s.registry.unregister(node, connection)
	s.logger.Info("agent connected", "node", node, "protocol", negotiatedProtocol, "interfaces", registration.GetInterfaces())
	defer s.logger.Info("agent disconnected", "node", node, "protocol", negotiatedProtocol)

	incoming := make(chan *capmeshv1.AgentMessage)
	receiveErrors := make(chan error, 1)
	go func() {
		for {
			message, err := stream.Recv()
			if err != nil {
				receiveErrors <- err
				return
			}
			select {
			case incoming <- message:
			case <-stream.Context().Done():
				return
			}
		}
	}()

	var batchCount uint64
	for {
		select {
		case command := <-connection.commands:
			if err := stream.Send(commandToProto(command)); err != nil {
				return err
			}
		case message := <-incoming:
			s.registry.touch(node, connection)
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
				s.publishBatch(node, sequences, domainBatch, capturedBytes, grpcapi.ProtocolV1, encodedSize, decodeDuration, sampled)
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
				s.publishBatch(node, sequences, domainBatch, capturedBytes, grpcapi.ProtocolV2, encodedSize, decodeDuration, sampled)
			}
			if captureStatus := message.GetStatus(); captureStatus != nil {
				s.logger.Info("agent capture status", "node", node, "session_id", captureStatus.GetSessionId(), "source_id", captureStatus.GetSourceId(), "state", captureStatus.GetState(), "error", captureStatus.GetError())
				if s.onStatus != nil {
					s.onStatus(stream.Context(), node, captureStatus.GetSessionId(), captureStatus.GetSourceId(), captureStatus.GetState(), captureStatus.GetError())
				}
			}
		case err := <-receiveErrors:
			if err == io.EOF {
				return nil
			}
			return err
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *AgentServer) publishBatch(node string, sequences map[string]uint64, batch domain.PacketBatch, capturedBytes int, protocol string, encodedBytes int, decodeDuration time.Duration, sampled bool) {
	if s.metrics != nil {
		s.metrics.BatchReceived(len(batch.Packets), capturedBytes)
	}
	if s.transportMetrics != nil {
		s.transportMetrics.ObserveTransportBatch(protocol, len(batch.Packets), encodedBytes, decodeDuration, sampled)
	}
	key := batch.SessionID + "/" + batch.Source.ID + "/" + batch.InterfaceName
	for _, packet := range batch.Packets {
		if previous := sequences[key]; previous != 0 && packet.SequenceNumber != previous+1 {
			s.logger.Warn("packet sequence gap", "node", node, "session_id", batch.SessionID, "interface", batch.InterfaceName, "expected", previous+1, "actual", packet.SequenceNumber)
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
		return &capmeshv1.AgentCommand{Stop: &capmeshv1.StopCapture{SessionId: command.SessionID, SourceId: command.SourceID}}
	}
	return &capmeshv1.AgentCommand{Start: &capmeshv1.StartCapture{SessionId: command.SessionID, LogicalInterface: command.LogicalInterface, Filter: command.Filter, Snaplen: command.Snaplen, Source: grpcapi.CaptureSourceToProto(command.Source)}}
}
