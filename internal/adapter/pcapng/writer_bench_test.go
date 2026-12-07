package pcapng

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func makeBenchBatch(n, pktSize int) domain.PacketBatch {
	payload := make([]byte, pktSize)
	now := time.Now()
	pkts := make([]domain.Packet, n)
	for i := range pkts {
		pkts[i] = domain.Packet{
			Timestamp:      now.Add(time.Duration(i) * time.Microsecond),
			CapturedLength: uint32(pktSize),
			OriginalLength: uint32(pktSize),
			LinkType:       1,
			SequenceNumber: uint64(i + 1),
			Data:           payload,
		}
	}
	return domain.PacketBatch{
		SessionID:     "bench-session",
		NodeName:      "node-d",
		InterfaceName: "cali1234567890a",
		Source: domain.CaptureSource{
			TargetType: "workload",
			Namespace:  "capmesh",
			PodName:    "capmesh-benchmark-receiver-abcde",
		},
		Packets: pkts,
	}
}

func BenchmarkWriter_256Pkt512B_Discard(b *testing.B) {
	batch := makeBenchBatch(256, 512)
	w := NewWriterWithBufferSize(io.Discard, 256*1024, 4096, time.Second)
	b.ReportAllocs()
	b.SetBytes(int64(256 * 512))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, pkt := range batch.Packets {
			if err := w.WritePacket(batch, pkt); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := w.Flush(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkWriter_256Pkt512B_TempFile(b *testing.B) {
	batch := makeBenchBatch(256, 512)
	p := filepath.Join(b.TempDir(), "bench.pcapng")
	f, err := os.Create(p)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	w := NewWriterWithBufferSize(f, 256*1024, 4096, time.Second)
	b.ReportAllocs()
	b.SetBytes(int64(256 * 512))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, pkt := range batch.Packets {
			if err := w.WritePacket(batch, pkt); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := w.Flush(); err != nil {
		b.Fatal(err)
	}
}
