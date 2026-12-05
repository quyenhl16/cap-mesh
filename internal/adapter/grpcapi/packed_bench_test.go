package grpcapi

import (
	"fmt"
	"testing"
	"time"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"google.golang.org/protobuf/proto"
)

// legacyPacketBatchToProto reproduces pre-Phase-3 v1 encoding (one heap object per packet).
func legacyPacketBatchToProto(batch domain.PacketBatch) *capmeshv1.PacketBatch {
	out := &capmeshv1.PacketBatch{
		SessionId:     batch.SessionID,
		NodeName:      batch.NodeName,
		InterfaceName: batch.InterfaceName,
		Source:        CaptureSourceToProto(batch.Source),
		Packets:       make([]*capmeshv1.Packet, 0, len(batch.Packets)),
	}
	for _, packet := range batch.Packets {
		out.Packets = append(out.Packets, &capmeshv1.Packet{
			TimestampNs:    packet.Timestamp.UnixNano(),
			CapturedLength: packet.CapturedLength,
			OriginalLength: packet.OriginalLength,
			LinkType:       packet.LinkType,
			SequenceNumber: packet.SequenceNumber,
			Data:           packet.Data,
		})
	}
	return out
}

// legacyPacketBatchFromProtoCopy reproduces pre-Phase-3 v1 decoding (per-packet payload copy).
func legacyPacketBatchFromProtoCopy(batch *capmeshv1.PacketBatch) domain.PacketBatch {
	out := domain.PacketBatch{
		SessionID:     batch.GetSessionId(),
		NodeName:      batch.GetNodeName(),
		InterfaceName: batch.GetInterfaceName(),
		Source:        CaptureSourceFromProto(batch.GetSource()),
		Packets:       make([]domain.Packet, 0, len(batch.GetPackets())),
	}
	for _, packet := range batch.GetPackets() {
		out.Packets = append(out.Packets, domain.Packet{
			Timestamp:      time.Unix(0, packet.GetTimestampNs()),
			CapturedLength: packet.GetCapturedLength(),
			OriginalLength: packet.GetOriginalLength(),
			LinkType:       packet.GetLinkType(),
			SequenceNumber: packet.GetSequenceNumber(),
			Data:           append([]byte(nil), packet.GetData()...),
		})
	}
	return out
}

var benchSinkBatch domain.PacketBatch

func BenchmarkTransportCodecPipeline(b *testing.B) {
	limits := DefaultTransportLimits()
	configs := []struct {
		packets int
		size    int
	}{
		{packets: 1, size: 512},
		{packets: 64, size: 512},
		{packets: 256, size: 64},
		{packets: 256, size: 512},
		{packets: 256, size: 1500},
	}

	for _, cfg := range configs {
		batch := sampleDomainBatch(cfg.packets, cfg.size)
		prefix := fmt.Sprintf("pkts=%d/size=%dB", cfg.packets, cfg.size)

		b.Run(prefix+"/v1_copy", func(b *testing.B) {
			var wireBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				msg := &capmeshv1.AgentMessage{Batch: legacyPacketBatchToProto(batch)}
				raw, err := proto.Marshal(msg)
				if err != nil {
					b.Fatal(err)
				}
				wireBytes = len(raw)
				var decoded capmeshv1.AgentMessage
				if err := proto.Unmarshal(raw, &decoded); err != nil {
					b.Fatal(err)
				}
				benchSinkBatch = legacyPacketBatchFromProtoCopy(decoded.GetBatch())
			}
			b.ReportMetric(float64(wireBytes), "wire_B/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*cfg.packets), "ns/pkt")
		})

		b.Run(prefix+"/v1_opt", func(b *testing.B) {
			var wireBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := ValidateDomainBatch(batch, limits, false); err != nil {
					b.Fatal(err)
				}
				msg := &capmeshv1.AgentMessage{Batch: PacketBatchToProto(batch)}
				if _, err := ValidateEncodedMessageSize(msg, limits); err != nil {
					b.Fatal(err)
				}
				raw, err := proto.Marshal(msg)
				if err != nil {
					b.Fatal(err)
				}
				wireBytes = len(raw)
				var decoded capmeshv1.AgentMessage
				if err := proto.Unmarshal(raw, &decoded); err != nil {
					b.Fatal(err)
				}
				if _, err := ValidateV1ProtoBatch(decoded.GetBatch(), limits); err != nil {
					b.Fatal(err)
				}
				benchSinkBatch = PacketBatchFromProto(decoded.GetBatch())
			}
			b.ReportMetric(float64(wireBytes), "wire_B/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*cfg.packets), "ns/pkt")
		})

		b.Run(prefix+"/v2_packed", func(b *testing.B) {
			var wireBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				packed, _, err := PackPacketBatch(batch, limits)
				if err != nil {
					b.Fatal(err)
				}
				msg := &capmeshv1.AgentMessage{PackedBatch: packed}
				if _, err := ValidateEncodedMessageSize(msg, limits); err != nil {
					b.Fatal(err)
				}
				raw, err := proto.Marshal(msg)
				if err != nil {
					b.Fatal(err)
				}
				wireBytes = len(raw)
				var decoded capmeshv1.AgentMessage
				if err := proto.Unmarshal(raw, &decoded); err != nil {
					b.Fatal(err)
				}
				out, _, err := UnpackPacketBatch(decoded.GetPackedBatch(), limits)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkBatch = out
			}
			b.ReportMetric(float64(wireBytes), "wire_B/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*cfg.packets), "ns/pkt")
		})
	}
}
