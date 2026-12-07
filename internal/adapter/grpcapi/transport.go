package grpcapi

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"google.golang.org/protobuf/proto"
)

const (
	ProtocolV1   = "v1"
	ProtocolV2   = "v2"
	ProtocolAuto = "auto"

	// Phase 4B stream modes negotiated independently of packet protocol v1/v2.
	StreamModeCombined = "combined"
	StreamModeSplit    = "split"
	StreamModeAuto     = "auto"

	// MaxControlMessageBytes bounds messages arriving on Connect once split mode is active.
	MaxControlMessageBytes = 64 << 10

	// Phase 4A negotiated control/drain features on Connect.
	FeatureHeartbeatAck = "heartbeat_ack"
	FeatureCommandID    = "command_id"
	FeatureStopDrainV1  = "stop_drain_v1"

	// DefaultMaxActiveCaptures is the default agent-wide concurrent capture cap (Rv3-33).
	DefaultMaxActiveCaptures = 256

	// DefaultMaxGRPCMessageBytes matches the legacy gRPC 4 MiB default receive limit.
	DefaultMaxGRPCMessageBytes  = 4 << 20
	DefaultMaxBatchPackets      = 4096
	DefaultMaxPayloadBytes      = 3 << 20
	DefaultMaxMetadataStringLen = 1024

	// Conservative protobuf envelope bounds used for startup/negotiation validation.
	maxV1PacketOverheadBytes = 64
	maxV2PacketOverheadBytes = 36
	maxBatchEnvelopeBytes    = 16 << 10
)

type TransportErrorKind string

const (
	ErrKindInvalidMetadata  TransportErrorKind = "invalid_metadata"
	ErrKindInvalidStructure TransportErrorKind = "invalid_structure"
	ErrKindMixedLinkType    TransportErrorKind = "mixed_link_type"
	ErrKindPayloadMismatch  TransportErrorKind = "payload_mismatch"
	ErrKindLimitExceeded    TransportErrorKind = "limit_exceeded"
	ErrKindNodeMismatch     TransportErrorKind = "node_mismatch"
	ErrKindProtocolMismatch TransportErrorKind = "protocol_mismatch"
)

type TransportError struct {
	Kind TransportErrorKind
	Msg  string
}

func (e *TransportError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s", e.Kind, e.Msg)
}

func TransportErrorReason(err error) TransportErrorKind {
	var target *TransportError
	if errors.As(err, &target) && target.Kind != "" {
		return target.Kind
	}
	return ErrKindInvalidStructure
}

func IsLimitExceededError(err error) bool {
	return TransportErrorReason(err) == ErrKindLimitExceeded
}

type TransportLimits struct {
	MaxPackets        uint32
	MaxPayloadBytes   uint32
	MaxEncodedBytes   uint32
	MaxActiveCaptures uint32
}

func DefaultTransportLimits() TransportLimits {
	return TransportLimits{
		MaxPackets:      DefaultMaxBatchPackets,
		MaxPayloadBytes: DefaultMaxPayloadBytes,
		MaxEncodedBytes: DefaultMaxGRPCMessageBytes,
	}
}

func LegacyTransportLimits() TransportLimits {
	return TransportLimits{
		MaxPackets:      DefaultMaxBatchPackets,
		MaxPayloadBytes: DefaultMaxPayloadBytes,
		MaxEncodedBytes: DefaultMaxGRPCMessageBytes,
	}
}

func (l TransportLimits) normalized() TransportLimits {
	def := DefaultTransportLimits()
	if l.MaxPackets == 0 {
		l.MaxPackets = def.MaxPackets
	}
	if l.MaxPayloadBytes == 0 {
		l.MaxPayloadBytes = def.MaxPayloadBytes
	}
	if l.MaxEncodedBytes == 0 {
		l.MaxEncodedBytes = def.MaxEncodedBytes
	}
	return l
}

func IntersectTransportLimits(local, peer TransportLimits) TransportLimits {
	local = local.normalized()
	out := local
	if peer.MaxPackets > 0 && peer.MaxPackets < out.MaxPackets {
		out.MaxPackets = peer.MaxPackets
	}
	if peer.MaxPayloadBytes > 0 && peer.MaxPayloadBytes < out.MaxPayloadBytes {
		out.MaxPayloadBytes = peer.MaxPayloadBytes
	}
	if peer.MaxEncodedBytes > 0 && peer.MaxEncodedBytes < out.MaxEncodedBytes {
		out.MaxEncodedBytes = peer.MaxEncodedBytes
	}
	if peer.MaxActiveCaptures > 0 {
		if out.MaxActiveCaptures == 0 || peer.MaxActiveCaptures < out.MaxActiveCaptures {
			out.MaxActiveCaptures = peer.MaxActiveCaptures
		}
	}
	return out
}

func TransportLimitsToProto(limits TransportLimits) *capmeshv1.TransportLimits {
	limits = limits.normalized()
	return &capmeshv1.TransportLimits{
		MaxPackets:        limits.MaxPackets,
		MaxPayloadBytes:   limits.MaxPayloadBytes,
		MaxEncodedBytes:   limits.MaxEncodedBytes,
		MaxActiveCaptures: limits.MaxActiveCaptures,
	}
}

func TransportLimitsFromProto(limits *capmeshv1.TransportLimits) TransportLimits {
	if limits == nil {
		return TransportLimits{}
	}
	return TransportLimits{
		MaxPackets:        limits.GetMaxPackets(),
		MaxPayloadBytes:   limits.GetMaxPayloadBytes(),
		MaxEncodedBytes:   limits.GetMaxEncodedBytes(),
		MaxActiveCaptures: limits.GetMaxActiveCaptures(),
	}
}

// Phase4AFeatures returns the ordered feature flags advertised by Phase 4A peers.
func Phase4AFeatures() []string {
	return []string{FeatureHeartbeatAck, FeatureCommandID, FeatureStopDrainV1}
}

// IntersectFeatures returns the ordered subset of local features also present in peer.
func IntersectFeatures(local, peer []string) []string {
	if len(local) == 0 || len(peer) == 0 {
		return nil
	}
	peerSet := make(map[string]struct{}, len(peer))
	for _, f := range peer {
		peerSet[f] = struct{}{}
	}
	var out []string
	seen := make(map[string]struct{}, len(local))
	for _, f := range local {
		if _, ok := peerSet[f]; !ok {
			continue
		}
		if _, dup := seen[f]; dup {
			continue
		}
		seen[f] = struct{}{}
		out = append(out, f)
	}
	return out
}

// HasFeature reports whether target is contained in features.
func HasFeature(features []string, target string) bool {
	for _, f := range features {
		if f == target {
			return true
		}
	}
	return false
}

func ParseAgentTransportProtocol(value string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(value))
	switch normalized {
	case "", ProtocolAuto:
		return ProtocolAuto, nil
	case ProtocolV1:
		return ProtocolV1, nil
	default:
		return "", fmt.Errorf("invalid agent transport protocol %q (supported: auto, v1)", value)
	}
}

func SupportedProtocolsForMode(mode string) ([]string, error) {
	parsed, err := ParseAgentTransportProtocol(mode)
	if err != nil {
		return nil, err
	}
	if parsed == ProtocolV1 {
		return []string{ProtocolV1}, nil
	}
	return []string{ProtocolV2, ProtocolV1}, nil
}

// ParseAgentStreamMode validates CAPMESH_AGENT_STREAM_MODE (combined | auto | split).
func ParseAgentStreamMode(value string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(value))
	switch normalized {
	case "", StreamModeCombined:
		return StreamModeCombined, nil
	case StreamModeAuto:
		return StreamModeAuto, nil
	case StreamModeSplit:
		return StreamModeSplit, nil
	default:
		return "", fmt.Errorf("invalid agent stream mode %q (supported: combined, auto, split)", value)
	}
}

// SupportedStreamModesForMode returns the ordered stream modes advertised in RegisterAgent.
func SupportedStreamModesForMode(mode string) ([]string, error) {
	parsed, err := ParseAgentStreamMode(mode)
	if err != nil {
		return nil, err
	}
	switch parsed {
	case StreamModeSplit:
		return []string{StreamModeSplit}, nil
	case StreamModeAuto:
		return []string{StreamModeSplit, StreamModeCombined}, nil
	default:
		return []string{StreamModeCombined}, nil
	}
}

func EstimateMaxV1MessageBytes(maxPackets, maxBytes int) int64 {
	return int64(maxBytes) + int64(maxPackets)*maxV1PacketOverheadBytes + maxBatchEnvelopeBytes
}

func EstimateMaxV2MessageBytes(maxPackets, maxBytes int) int64 {
	return int64(maxBytes) + int64(maxPackets)*maxV2PacketOverheadBytes + maxBatchEnvelopeBytes
}

func ValidateBatchConfigAgainstLimits(maxPackets, maxBytes int, limits TransportLimits) error {
	limits = limits.normalized()
	if maxPackets < 1 || maxBytes < 1 {
		return &TransportError{Kind: ErrKindInvalidMetadata, Msg: "batch max packets and max bytes must be positive"}
	}
	if uint64(maxPackets) > uint64(limits.MaxPackets) {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("batch max packets %d exceeds transport limit %d", maxPackets, limits.MaxPackets)}
	}
	if uint64(maxBytes) > uint64(limits.MaxPayloadBytes) {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("batch max bytes %d exceeds transport payload limit %d", maxBytes, limits.MaxPayloadBytes)}
	}
	if est := EstimateMaxV1MessageBytes(maxPackets, maxBytes); est > int64(limits.MaxEncodedBytes) {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("worst-case v1 batch message size %d exceeds encoded limit %d", est, limits.MaxEncodedBytes)}
	}
	if est := EstimateMaxV2MessageBytes(maxPackets, maxBytes); est > int64(limits.MaxEncodedBytes) {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("worst-case v2 batch message size %d exceeds encoded limit %d", est, limits.MaxEncodedBytes)}
	}
	return nil
}

func ValidateSourceMetadata(source domain.CaptureSource) error {
	fields := []struct {
		name  string
		value string
	}{
		{"source.id", source.ID},
		{"source.target_id", source.TargetID},
		{"source.target_type", source.TargetType},
		{"source.node_name", source.NodeName},
		{"source.logical_interface", source.LogicalInterface},
		{"source.interface_name", source.InterfaceName},
		{"source.namespace", source.Namespace},
		{"source.pod_name", source.PodName},
		{"source.pod_uid", source.PodUID},
		{"source.pod_ip", source.PodIP},
	}
	for _, field := range fields {
		if len(field.value) > DefaultMaxMetadataStringLen {
			return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("%s length %d exceeds limit %d", field.name, len(field.value), DefaultMaxMetadataStringLen)}
		}
	}
	return nil
}

func validateBatchMetadataStrings(sessionID, nodeName, interfaceName string, source domain.CaptureSource) error {
	if len(sessionID) > DefaultMaxMetadataStringLen {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("session_id length %d exceeds limit %d", len(sessionID), DefaultMaxMetadataStringLen)}
	}
	if len(nodeName) > DefaultMaxMetadataStringLen {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("node_name length %d exceeds limit %d", len(nodeName), DefaultMaxMetadataStringLen)}
	}
	if len(interfaceName) > DefaultMaxMetadataStringLen {
		return &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("interface_name length %d exceeds limit %d", len(interfaceName), DefaultMaxMetadataStringLen)}
	}
	return ValidateSourceMetadata(source)
}

// ValidateDomainBatch validates packet metadata, bounds, and (when required)
// uniform link type without packing or marshaling payload bytes.
func ValidateDomainBatch(batch domain.PacketBatch, limits TransportLimits, requireUniformLinkType bool) (int, error) {
	limits = limits.normalized()
	if err := validateBatchMetadataStrings(batch.SessionID, batch.NodeName, batch.InterfaceName, batch.Source); err != nil {
		return 0, err
	}
	n := len(batch.Packets)
	if n == 0 {
		return 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: "packet batch must not be empty"}
	}
	if uint64(n) > uint64(limits.MaxPackets) {
		return 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("batch packet count %d exceeds limit %d", n, limits.MaxPackets)}
	}
	maxPayload := uint64(limits.MaxPayloadBytes)
	var totalPayload uint64
	expectedLinkType := batch.Packets[0].LinkType
	for i, packet := range batch.Packets {
		dataLen := len(packet.Data)
		if uint64(packet.CapturedLength) != uint64(dataLen) {
			return 0, &TransportError{Kind: ErrKindPayloadMismatch, Msg: fmt.Sprintf("packet %d captured_length %d does not match data length %d", i, packet.CapturedLength, dataLen)}
		}
		if packet.OriginalLength < packet.CapturedLength {
			return 0, &TransportError{Kind: ErrKindInvalidMetadata, Msg: fmt.Sprintf("packet %d captured_length %d exceeds original_length %d", i, packet.CapturedLength, packet.OriginalLength)}
		}
		if requireUniformLinkType && packet.LinkType != expectedLinkType {
			return 0, &TransportError{Kind: ErrKindMixedLinkType, Msg: fmt.Sprintf("packet %d link_type %d differs from batch link_type %d", i, packet.LinkType, expectedLinkType)}
		}
		d := uint64(dataLen)
		if d > maxPayload-totalPayload {
			return 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("batch payload bytes exceed limit %d", limits.MaxPayloadBytes)}
		}
		totalPayload += d
	}
	if totalPayload > math.MaxInt {
		return 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: "batch payload exceeds platform integer limit"}
	}
	return int(totalPayload), nil
}

// PackPacketBatch validates batch invariants and packs all payloads into one
// contiguous byte slice alongside packed proto3 metadata arrays.
func PackPacketBatch(batch domain.PacketBatch, limits TransportLimits) (*capmeshv1.PackedPacketBatch, int, error) {
	totalPayload, err := ValidateDomainBatch(batch, limits, true)
	if err != nil {
		return nil, 0, err
	}
	n := len(batch.Packets)
	timestamps := make([]int64, n)
	capturedLengths := make([]uint32, n)
	originalLengths := make([]uint32, n)
	sequenceNumbers := make([]uint64, n)
	var payload []byte
	if totalPayload > 0 {
		payload = make([]byte, totalPayload)
	}
	offset := 0
	for i, packet := range batch.Packets {
		timestamps[i] = packet.Timestamp.UnixNano()
		capturedLengths[i] = packet.CapturedLength
		originalLengths[i] = packet.OriginalLength
		sequenceNumbers[i] = packet.SequenceNumber
		if len(packet.Data) > 0 {
			offset += copy(payload[offset:], packet.Data)
		}
	}
	return &capmeshv1.PackedPacketBatch{
		SessionId:       batch.SessionID,
		NodeName:        batch.NodeName,
		InterfaceName:   batch.InterfaceName,
		Source:          CaptureSourceToProto(batch.Source),
		TimestampNs:     timestamps,
		CapturedLengths: capturedLengths,
		OriginalLengths: originalLengths,
		LinkType:        batch.Packets[0].LinkType,
		SequenceNumbers: sequenceNumbers,
		Payload:         payload,
	}, totalPayload, nil
}

// UnpackPacketBatch strictly validates a PackedPacketBatch before allocating
// the domain packet slice. Returned Packet.Data slices reference packed.Payload
// with 3-index bounds and must be treated as immutable.
func UnpackPacketBatch(packed *capmeshv1.PackedPacketBatch, limits TransportLimits) (domain.PacketBatch, int, error) {
	limits = limits.normalized()
	if packed == nil {
		return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: "packed batch is nil"}
	}
	source := CaptureSourceFromProto(packed.GetSource())
	if err := validateBatchMetadataStrings(packed.GetSessionId(), packed.GetNodeName(), packed.GetInterfaceName(), source); err != nil {
		return domain.PacketBatch{}, 0, err
	}
	timestamps := packed.GetTimestampNs()
	capturedLengths := packed.GetCapturedLengths()
	originalLengths := packed.GetOriginalLengths()
	sequenceNumbers := packed.GetSequenceNumbers()
	n := len(timestamps)
	if n == 0 {
		return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: "packed batch contains no packets"}
	}
	if uint64(n) > uint64(limits.MaxPackets) {
		return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("packed batch packet count %d exceeds limit %d", n, limits.MaxPackets)}
	}
	if len(capturedLengths) != n || len(originalLengths) != n || len(sequenceNumbers) != n {
		return domain.PacketBatch{}, 0, &TransportError{
			Kind: ErrKindInvalidStructure,
			Msg:  fmt.Sprintf("packed batch metadata array lengths differ (ts=%d cap=%d orig=%d seq=%d)", n, len(capturedLengths), len(originalLengths), len(sequenceNumbers)),
		}
	}
	payload := packed.GetPayload()
	payloadLen := uint64(len(payload))
	if payloadLen > uint64(limits.MaxPayloadBytes) {
		return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("packed batch payload size %d exceeds limit %d", payloadLen, limits.MaxPayloadBytes)}
	}
	// Pass 1: validate lengths and overflow before allocating domain.Packet slice.
	var total uint64
	for i := 0; i < n; i++ {
		capLen := capturedLengths[i]
		origLen := originalLengths[i]
		if capLen > origLen {
			return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindInvalidMetadata, Msg: fmt.Sprintf("packet %d captured_length %d exceeds original_length %d", i, capLen, origLen)}
		}
		cl := uint64(capLen)
		if cl > payloadLen-total {
			return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindPayloadMismatch, Msg: fmt.Sprintf("packet %d captured_length %d exceeds remaining payload %d", i, capLen, payloadLen-total)}
		}
		total += cl
	}
	if total != payloadLen {
		return domain.PacketBatch{}, 0, &TransportError{Kind: ErrKindPayloadMismatch, Msg: fmt.Sprintf("packed batch has %d trailing payload bytes", payloadLen-total)}
	}
	// Pass 2: construct domain batch with 3-index slices into shared immutable payload.
	// Attach a single shared PayloadArena so downstream rebatch/queues can measure
	// exact backing retention and copy-detach when small slices pin a large arena (P5-04).
	packets := make([]domain.Packet, n)
	var arena *domain.PayloadArena
	if len(payload) > 0 {
		arenaSize := cap(payload)
		if arenaSize < len(payload) {
			arenaSize = len(payload)
		}
		arena = &domain.PayloadArena{Size: arenaSize}
	}
	linkType := packed.GetLinkType()
	offset := 0
	for i := 0; i < n; i++ {
		capLen := int(capturedLengths[i])
		var data []byte
		var pktArena *domain.PayloadArena
		if capLen > 0 {
			data = payload[offset : offset+capLen : offset+capLen]
			pktArena = arena
		}
		offset += capLen
		packets[i] = domain.Packet{
			Timestamp:      time.Unix(0, timestamps[i]),
			CapturedLength: capturedLengths[i],
			OriginalLength: originalLengths[i],
			LinkType:       linkType,
			SequenceNumber: sequenceNumbers[i],
			Data:           data,
			Arena:          pktArena,
		}
	}
	return domain.PacketBatch{
		SessionID:     packed.GetSessionId(),
		NodeName:      packed.GetNodeName(),
		InterfaceName: packed.GetInterfaceName(),
		Source:        source,
		Packets:       packets,
	}, len(payload), nil
}

// ValidateV1ProtoBatch validates a v1 protobuf PacketBatch against limits.
func ValidateV1ProtoBatch(batch *capmeshv1.PacketBatch, limits TransportLimits) (int, error) {
	limits = limits.normalized()
	if batch == nil {
		return 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: "v1 batch is nil"}
	}
	source := CaptureSourceFromProto(batch.GetSource())
	if err := validateBatchMetadataStrings(batch.GetSessionId(), batch.GetNodeName(), batch.GetInterfaceName(), source); err != nil {
		return 0, err
	}
	packets := batch.GetPackets()
	if len(packets) == 0 {
		return 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: "v1 batch contains no packets"}
	}
	if uint64(len(packets)) > uint64(limits.MaxPackets) {
		return 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("v1 batch packet count %d exceeds limit %d", len(packets), limits.MaxPackets)}
	}
	maxPayload := uint64(limits.MaxPayloadBytes)
	var total uint64
	for i, packet := range packets {
		if packet == nil {
			return 0, &TransportError{Kind: ErrKindInvalidStructure, Msg: fmt.Sprintf("v1 batch packet %d is nil", i)}
		}
		dataLen := uint64(len(packet.GetData()))
		if uint64(packet.GetCapturedLength()) != dataLen {
			return 0, &TransportError{Kind: ErrKindPayloadMismatch, Msg: fmt.Sprintf("v1 packet %d captured_length %d does not match data length %d", i, packet.GetCapturedLength(), dataLen)}
		}
		if packet.GetOriginalLength() < packet.GetCapturedLength() {
			return 0, &TransportError{Kind: ErrKindInvalidMetadata, Msg: fmt.Sprintf("v1 packet %d captured_length %d exceeds original_length %d", i, packet.GetCapturedLength(), packet.GetOriginalLength())}
		}
		if dataLen > maxPayload-total {
			return 0, &TransportError{Kind: ErrKindLimitExceeded, Msg: fmt.Sprintf("v1 batch payload bytes exceed limit %d", limits.MaxPayloadBytes)}
		}
		total += dataLen
	}
	return int(total), nil
}

func ValidateEncodedMessageSize(message proto.Message, limits TransportLimits) (int, error) {
	limits = limits.normalized()
	size := proto.Size(message)
	if uint64(size) > uint64(limits.MaxEncodedBytes) {
		return size, &TransportError{
			Kind: ErrKindLimitExceeded,
			Msg:  fmt.Sprintf("encoded AgentMessage size %d exceeds limit %d", size, limits.MaxEncodedBytes),
		}
	}
	return size, nil
}
