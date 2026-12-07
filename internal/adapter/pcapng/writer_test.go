package pcapng

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestWriterProducesMultiInterfacePCAPNG(t *testing.T) {
	var output bytes.Buffer
	writer := NewWriter(&output, 64, time.Hour)
	now := time.Now()
	for index, node := range []string{"worker-1", "worker-2"} {
		packet := domain.Packet{Timestamp: now.Add(time.Duration(index) * time.Millisecond), CapturedLength: 4, OriginalLength: 4, LinkType: 1, Data: []byte{0, 1, 2, 3}}
		if err := writer.WriteBatch(domain.PacketBatch{NodeName: node, InterfaceName: "eth0", Packets: []domain.Packet{packet}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	reader, err := pcapgo.NewNgReader(bytes.NewReader(output.Bytes()), pcapgo.DefaultNgReaderOptions)
	if err != nil {
		t.Fatal(err)
	}
	var interfaces []int
	for {
		_, info, err := reader.ReadPacketData()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		interfaces = append(interfaces, info.InterfaceIndex)
	}
	if len(interfaces) != 2 || interfaces[0] != 0 || interfaces[1] != 1 {
		t.Fatalf("unexpected interface IDs: %v", interfaces)
	}
}

func TestWriterReportsBufferedSize(t *testing.T) {
	var output bytes.Buffer
	writer := NewWriter(&output, 4096, time.Hour)
	packet := domain.Packet{Timestamp: time.Now(), CapturedLength: 4, OriginalLength: 4, LinkType: 1, Data: []byte{0, 1, 2, 3}}
	if err := writer.WriteBatch(domain.PacketBatch{NodeName: "worker-1", InterfaceName: "eth0", Packets: []domain.Packet{packet}}); err != nil {
		t.Fatal(err)
	}
	if writer.BytesWritten() == 0 {
		t.Fatal("expected buffered PCAPNG size")
	}
	if output.Len() != 0 {
		t.Fatal("test requires data to still be buffered")
	}
}

func TestWriterCachedInterfaceStillRejectsLinkTypeChange(t *testing.T) {
	var output bytes.Buffer
	writer := NewWriter(&output, 4096, time.Hour)
	batch := domain.PacketBatch{
		NodeName:      "node-a",
		InterfaceName: "eth0",
		Source:        domain.CaptureSource{TargetType: "workload", Namespace: "default", PodName: "app-1"},
	}
	p1 := domain.Packet{Timestamp: time.Now(), CapturedLength: 4, OriginalLength: 4, LinkType: 1, Data: []byte{1, 2, 3, 4}}
	if err := writer.WritePacket(batch, p1); err != nil {
		t.Fatal(err)
	}
	// Repeat to verify cached fast-path rejects link-type mutation.
	p2 := p1
	p2.LinkType = 113
	if err := writer.WritePacket(batch, p2); err == nil {
		t.Fatal("expected error when link type changes on cached interface")
	}
	// Also test secondary keyCache hit after switching interface and back.
	other := domain.PacketBatch{NodeName: "node-b", InterfaceName: "eth1"}
	if err := writer.WritePacket(other, p1); err != nil {
		t.Fatal(err)
	}
	if err := writer.WritePacket(batch, p2); err == nil {
		t.Fatal("expected error when link type changes on keyCache hit")
	}
	// Equivalent trimmed display name with different whitespace key still shares ID & checks linkType.
	wsBatch := batch
	wsBatch.NodeName = " node-a "
	if err := writer.WritePacket(wsBatch, p2); err == nil {
		t.Fatal("expected error when link type changes on equivalent trimmed display name")
	}
}

func TestWriterHonorsTimeFlushInsideLongBatchAndShortBatch(t *testing.T) {
	var output bytes.Buffer
	now := time.Date(2026, 12, 7, 8, 0, 0, 0, time.UTC)
	writer := NewWriter(&output, 4096, 50*time.Millisecond)
	writer.nowFn = func() time.Time { return now }
	writer.lastFlush = now

	batch := domain.PacketBatch{NodeName: "node-a", InterfaceName: "eth0"}
	pkt := domain.Packet{Timestamp: now, CapturedLength: 4, OriginalLength: 4, LinkType: 1, Data: []byte{1, 2, 3, 4}}
	// Write 63 packets within deadline -> remains buffered.
	for i := 0; i < clockCheckStride-1; i++ {
		if err := writer.WritePacket(batch, pkt); err != nil {
			t.Fatal(err)
		}
	}
	if output.Len() != 0 {
		t.Fatalf("flushed early before deadline: %d bytes", output.Len())
	}
	// Advance clock past flushInterval -> 64th packet inside long batch must flush.
	now = now.Add(60 * time.Millisecond)
	if err := writer.WritePacket(batch, pkt); err != nil {
		t.Fatal(err)
	}
	if output.Len() == 0 {
		t.Fatal("long batch did not flush at clockCheckStride after flushInterval elapsed")
	}

	// Short WriteBatch (<64 packets) also flushes at end of batch once deadline passes.
	before := output.Len()
	now = now.Add(60 * time.Millisecond)
	short := domain.PacketBatch{NodeName: "node-a", InterfaceName: "eth0", Packets: []domain.Packet{pkt, pkt}}
	if err := writer.WriteBatch(short); err != nil {
		t.Fatal(err)
	}
	if output.Len() <= before {
		t.Fatal("short WriteBatch did not flush after flushInterval elapsed")
	}
}
