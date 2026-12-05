package grpcapi

import (
	"bytes"
	"math"
	"strings"
	"testing"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"google.golang.org/protobuf/proto"
)

func sampleDomainBatch(packetCount, payloadSize int) domain.PacketBatch {
	baseTime := time.Unix(1700000000, 123456789)
	packets := make([]domain.Packet, packetCount)
	for i := 0; i < packetCount; i++ {
		data := make([]byte, payloadSize)
		for j := range data {
			data[j] = byte((i*31 + j*17) & 0xff)
		}
		packets[i] = domain.Packet{
			Timestamp:      baseTime.Add(time.Duration(i) * time.Microsecond),
			CapturedLength: uint32(payloadSize),
			OriginalLength: uint32(payloadSize + 14),
			LinkType:       1,
			SequenceNumber: uint64(i + 1),
			Data:           data,
		}
	}
	return domain.PacketBatch{
		SessionID:     "sess-001",
		NodeName:      "worker-1",
		InterfaceName: "eth0",
		Source: domain.CaptureSource{
			ID:               "interface:A",
			TargetID:         "target-1",
			TargetType:       "interface",
			NodeName:         "worker-1",
			LogicalInterface: "A",
			InterfaceName:    "eth0",
		},
		Packets: packets,
	}
}

func assertBatchesEqual(t *testing.T, got, want domain.PacketBatch) {
	t.Helper()
	if got.SessionID != want.SessionID || got.NodeName != want.NodeName || got.InterfaceName != want.InterfaceName || got.Source != want.Source {
		t.Fatalf("batch metadata mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
	if len(got.Packets) != len(want.Packets) {
		t.Fatalf("packet count = %d, want %d", len(got.Packets), len(want.Packets))
	}
	for i := range want.Packets {
		gp, wp := got.Packets[i], want.Packets[i]
		if !gp.Timestamp.Equal(wp.Timestamp) ||
			gp.CapturedLength != wp.CapturedLength ||
			gp.OriginalLength != wp.OriginalLength ||
			gp.LinkType != wp.LinkType ||
			gp.SequenceNumber != wp.SequenceNumber ||
			!bytes.Equal(gp.Data, wp.Data) {
			t.Fatalf("packet %d mismatch:\ngot:  %+v\nwant: %+v", i, gp, wp)
		}
		if len(gp.Data) > 0 && cap(gp.Data) != len(gp.Data) {
			t.Fatalf("packet %d cap(Data)=%d != len(Data)=%d (missing 3-index slice bound)", i, cap(gp.Data), len(gp.Data))
		}
	}
}

func TestV1PacketBatchFromProtoOwnershipAndImmutability(t *testing.T) {
	firstBatch := sampleDomainBatch(8, 64)
	secondBatch := sampleDomainBatch(8, 64)
	for i := range secondBatch.Packets {
		for j := range secondBatch.Packets[i].Data {
			secondBatch.Packets[i].Data[j] ^= 0xff
		}
	}

	wire1, err := proto.Marshal(&capmeshv1.AgentMessage{Batch: PacketBatchToProto(firstBatch)})
	if err != nil {
		t.Fatal(err)
	}
	wire2, err := proto.Marshal(&capmeshv1.AgentMessage{Batch: PacketBatchToProto(secondBatch)})
	if err != nil {
		t.Fatal(err)
	}

	var msg1 capmeshv1.AgentMessage
	if err := proto.Unmarshal(wire1, &msg1); err != nil {
		t.Fatal(err)
	}
	decoded1 := PacketBatchFromProto(msg1.GetBatch())

	var msg2 capmeshv1.AgentMessage
	if err := proto.Unmarshal(wire2, &msg2); err != nil {
		t.Fatal(err)
	}
	decoded2 := PacketBatchFromProto(msg2.GetBatch())

	assertBatchesEqual(t, decoded1, firstBatch)
	assertBatchesEqual(t, decoded2, secondBatch)

	// Appending to decoded1.Packets[0].Data must reallocate due to 3-index slice cap==len
	// and never corrupt any adjacent buffer.
	snapshot := append([]byte(nil), decoded1.Packets[1].Data...)
	_ = append(decoded1.Packets[0].Data, 0x99)
	if !bytes.Equal(decoded1.Packets[1].Data, snapshot) {
		t.Fatal("append to packet 0 corrupted packet 1")
	}
}

func TestPackedPacketBatchRoundTripEdgeCases(t *testing.T) {
	limits := DefaultTransportLimits()

	t.Run("single packet small snaplen", func(t *testing.T) {
		batch := sampleDomainBatch(1, 16)
		batch.Packets[0].OriginalLength = 1500
		packed, nBytes, err := PackPacketBatch(batch, limits)
		if err != nil {
			t.Fatal(err)
		}
		if nBytes != 16 {
			t.Fatalf("packed bytes = %d, want 16", nBytes)
		}
		raw, err := proto.Marshal(&capmeshv1.AgentMessage{PackedBatch: packed})
		if err != nil {
			t.Fatal(err)
		}
		var wire capmeshv1.AgentMessage
		if err := proto.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		decoded, decodedBytes, err := UnpackPacketBatch(wire.GetPackedBatch(), limits)
		if err != nil {
			t.Fatal(err)
		}
		if decodedBytes != 16 {
			t.Fatalf("decoded bytes = %d, want 16", decodedBytes)
		}
		assertBatchesEqual(t, decoded, batch)
	})

	t.Run("multi packet mixed lengths and non-monotonic metadata", func(t *testing.T) {
		batch := sampleDomainBatch(4, 10)
		batch.Packets[0].CapturedLength = 0
		batch.Packets[0].OriginalLength = 64
		batch.Packets[0].Data = nil
		batch.Packets[1].Timestamp = batch.Packets[3].Timestamp.Add(time.Second)
		batch.Packets[1].SequenceNumber = 99
		batch.Packets[2].Data = []byte{1, 2, 3, 4, 5}
		batch.Packets[2].CapturedLength = 5
		batch.Packets[2].OriginalLength = 5
		batch.Packets[3].SequenceNumber = 42
		packed, _, err := PackPacketBatch(batch, limits)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := proto.Marshal(packed)
		if err != nil {
			t.Fatal(err)
		}
		var out capmeshv1.PackedPacketBatch
		if err := proto.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		decoded, _, err := UnpackPacketBatch(&out, limits)
		if err != nil {
			t.Fatal(err)
		}
		assertBatchesEqual(t, decoded, batch)
	})

	t.Run("near payload limit", func(t *testing.T) {
		batch := sampleDomainBatch(256, 4096) // 1 MiB
		packed, total, err := PackPacketBatch(batch, limits)
		if err != nil {
			t.Fatal(err)
		}
		if total != 256*4096 {
			t.Fatalf("total = %d, want %d", total, 256*4096)
		}
		msg := &capmeshv1.AgentMessage{PackedBatch: packed}
		if _, err := ValidateEncodedMessageSize(msg, limits); err != nil {
			t.Fatalf("ValidateEncodedMessageSize failed: %v", err)
		}
		raw, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		var wire capmeshv1.AgentMessage
		if err := proto.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		decoded, _, err := UnpackPacketBatch(wire.GetPackedBatch(), limits)
		if err != nil {
			t.Fatal(err)
		}
		assertBatchesEqual(t, decoded, batch)
	})
}

func TestPackRejectsMixedLinkTypesAndInvalidDomainBatch(t *testing.T) {
	limits := DefaultTransportLimits()

	mixed := sampleDomainBatch(2, 32)
	mixed.Packets[1].LinkType = 113 // LINUX_SLL mixed with Ethernet
	if _, _, err := PackPacketBatch(mixed, limits); TransportErrorReason(err) != ErrKindMixedLinkType {
		t.Fatalf("mixed link type error = %v, want %s", err, ErrKindMixedLinkType)
	}

	// v1 validation allows mixed link types while v2 rejects them.
	if _, err := ValidateDomainBatch(mixed, limits, false); err != nil {
		t.Fatalf("v1 ValidateDomainBatch unexpectedly rejected mixed link types: %v", err)
	}

	empty := sampleDomainBatch(0, 0)
	if _, _, err := PackPacketBatch(empty, limits); TransportErrorReason(err) != ErrKindInvalidStructure {
		t.Fatalf("empty batch error = %v, want %s", err, ErrKindInvalidStructure)
	}

	mismatch := sampleDomainBatch(1, 32)
	mismatch.Packets[0].CapturedLength = 16
	if _, _, err := PackPacketBatch(mismatch, limits); TransportErrorReason(err) != ErrKindPayloadMismatch {
		t.Fatalf("captured/data mismatch error = %v, want %s", err, ErrKindPayloadMismatch)
	}

	origSmaller := sampleDomainBatch(1, 32)
	origSmaller.Packets[0].OriginalLength = 16
	if _, _, err := PackPacketBatch(origSmaller, limits); TransportErrorReason(err) != ErrKindInvalidMetadata {
		t.Fatalf("captured > original error = %v, want %s", err, ErrKindInvalidMetadata)
	}
}

func TestUnpackRejectsMalformedAndOversizedPackedBatches(t *testing.T) {
	limits := DefaultTransportLimits()
	cases := []struct {
		name     string
		batch    *capmeshv1.PackedPacketBatch
		limits   TransportLimits
		wantKind TransportErrorKind
	}{
		{
			name:     "nil batch",
			batch:    nil,
			limits:   limits,
			wantKind: ErrKindInvalidStructure,
		},
		{
			name:     "empty arrays",
			batch:    &capmeshv1.PackedPacketBatch{SessionId: "s1", NodeName: "n1", InterfaceName: "eth0"},
			limits:   limits,
			wantKind: ErrKindInvalidStructure,
		},
		{
			name: "mismatched metadata array lengths",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1, 2},
				CapturedLengths: []uint32{4},
				OriginalLengths: []uint32{4, 4},
				SequenceNumbers: []uint64{1, 2},
				Payload:         []byte{1, 2, 3, 4},
			},
			limits:   limits,
			wantKind: ErrKindInvalidStructure,
		},
		{
			name: "captured length overflow sum",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1, 2},
				CapturedLengths: []uint32{math.MaxUint32, 2},
				OriginalLengths: []uint32{math.MaxUint32, 2},
				SequenceNumbers: []uint64{1, 2},
				Payload:         []byte{1, 2},
			},
			limits:   limits,
			wantKind: ErrKindPayloadMismatch,
		},
		{
			name: "truncated payload",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1, 2},
				CapturedLengths: []uint32{4, 4},
				OriginalLengths: []uint32{4, 4},
				SequenceNumbers: []uint64{1, 2},
				Payload:         []byte{1, 2, 3, 4, 5},
			},
			limits:   limits,
			wantKind: ErrKindPayloadMismatch,
		},
		{
			name: "trailing payload bytes",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1},
				CapturedLengths: []uint32{3},
				OriginalLengths: []uint32{3},
				SequenceNumbers: []uint64{1},
				Payload:         []byte{1, 2, 3, 4},
			},
			limits:   limits,
			wantKind: ErrKindPayloadMismatch,
		},
		{
			name: "captured exceeds original",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1},
				CapturedLengths: []uint32{4},
				OriginalLengths: []uint32{2},
				SequenceNumbers: []uint64{1},
				Payload:         []byte{1, 2, 3, 4},
			},
			limits:   limits,
			wantKind: ErrKindInvalidMetadata,
		},
		{
			name: "packet count limit exceeded",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1, 2, 3},
				CapturedLengths: []uint32{1, 1, 1},
				OriginalLengths: []uint32{1, 1, 1},
				SequenceNumbers: []uint64{1, 2, 3},
				Payload:         []byte{1, 2, 3},
			},
			limits:   TransportLimits{MaxPackets: 2, MaxPayloadBytes: 1024, MaxEncodedBytes: 4096},
			wantKind: ErrKindLimitExceeded,
		},
		{
			name: "payload limit exceeded",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       "s1",
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1},
				CapturedLengths: []uint32{8},
				OriginalLengths: []uint32{8},
				SequenceNumbers: []uint64{1},
				Payload:         []byte{1, 2, 3, 4, 5, 6, 7, 8},
			},
			limits:   TransportLimits{MaxPackets: 10, MaxPayloadBytes: 4, MaxEncodedBytes: 4096},
			wantKind: ErrKindLimitExceeded,
		},
		{
			name: "oversized metadata string",
			batch: &capmeshv1.PackedPacketBatch{
				SessionId:       strings.Repeat("a", DefaultMaxMetadataStringLen+1),
				NodeName:        "n1",
				InterfaceName:   "eth0",
				TimestampNs:     []int64{1},
				CapturedLengths: []uint32{1},
				OriginalLengths: []uint32{1},
				SequenceNumbers: []uint64{1},
				Payload:         []byte{1},
			},
			limits:   limits,
			wantKind: ErrKindLimitExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := UnpackPacketBatch(tc.batch, tc.limits)
			if err == nil {
				t.Fatalf("expected error %s, got nil", tc.wantKind)
			}
			if got := TransportErrorReason(err); got != tc.wantKind {
				t.Fatalf("error kind = %s (err=%v), want %s", got, err, tc.wantKind)
			}
		})
	}
}

func TestConfigUpperBoundAndEncodedSizeLimits(t *testing.T) {
	limits := DefaultTransportLimits()
	if err := ValidateBatchConfigAgainstLimits(256, 1<<20, limits); err != nil {
		t.Fatalf("default config rejected: %v", err)
	}
	if err := ValidateBatchConfigAgainstLimits(256, 5<<20, limits); !IsLimitExceededError(err) {
		t.Fatalf("oversized batch bytes error = %v, want limit_exceeded", err)
	}
	tight := TransportLimits{MaxPackets: 10, MaxPayloadBytes: 1024, MaxEncodedBytes: 64}
	batch := sampleDomainBatch(2, 64)
	packed, _, err := PackPacketBatch(batch, tight)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateEncodedMessageSize(&capmeshv1.AgentMessage{PackedBatch: packed}, tight); !IsLimitExceededError(err) {
		t.Fatalf("ValidateEncodedMessageSize error = %v, want limit_exceeded", err)
	}

	intersected := IntersectTransportLimits(
		TransportLimits{MaxPackets: 4096, MaxPayloadBytes: 3 << 20, MaxEncodedBytes: 4 << 20},
		TransportLimits{MaxPackets: 128, MaxPayloadBytes: 5 << 20, MaxEncodedBytes: 2 << 20},
	)
	if intersected.MaxPackets != 128 || intersected.MaxPayloadBytes != 3<<20 || intersected.MaxEncodedBytes != 2<<20 {
		t.Fatalf("unexpected intersected limits: %+v", intersected)
	}
}

func FuzzUnpackPacketBatch(f *testing.F) {
	valid, _, err := PackPacketBatch(sampleDomainBatch(4, 32), DefaultTransportLimits())
	if err == nil {
		if raw, err := proto.Marshal(valid); err == nil {
			f.Add(raw)
		}
	}
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff})

	limits := DefaultTransportLimits()
	f.Fuzz(func(t *testing.T, data []byte) {
		var packed capmeshv1.PackedPacketBatch
		if err := proto.Unmarshal(data, &packed); err != nil {
			return
		}
		batch, totalBytes, err := UnpackPacketBatch(&packed, limits)
		if err != nil {
			return
		}
		if len(batch.Packets) == 0 || len(batch.Packets) > int(limits.MaxPackets) {
			t.Fatalf("invalid packet count published: %d", len(batch.Packets))
		}
		sum := 0
		for i, p := range batch.Packets {
			if int(p.CapturedLength) != len(p.Data) {
				t.Fatalf("packet %d captured_length=%d != len(Data)=%d", i, p.CapturedLength, len(p.Data))
			}
			if p.CapturedLength > p.OriginalLength {
				t.Fatalf("packet %d captured_length=%d > original_length=%d", i, p.CapturedLength, p.OriginalLength)
			}
			sum += len(p.Data)
		}
		if sum != totalBytes || sum != len(packed.GetPayload()) {
			t.Fatalf("payload sum mismatch: sum=%d total=%d wire=%d", sum, totalBytes, len(packed.GetPayload()))
		}
	})
}
