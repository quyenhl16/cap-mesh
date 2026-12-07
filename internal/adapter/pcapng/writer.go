package pcapng

import (
	"bufio"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

type Writer struct {
	output        *bufio.Writer
	byteCounter   *byteCounter
	writer        *pcapgo.NgWriter
	interfaces    map[string]int
	linkTypes     map[string]uint32
	packetCount   int
	flushPackets  int
	flushInterval time.Duration
	lastFlush     time.Time
}

type byteCounter struct {
	output  io.Writer
	written int64
}

func (w *byteCounter) Write(data []byte) (int, error) {
	n, err := w.output.Write(data)
	w.written += int64(n)
	return n, err
}

// DefaultWriteBufferSize preserves the 256 KiB streaming default for clients
// and baseline server recordings.
const DefaultWriteBufferSize = 256 * 1024

func NewWriter(output io.Writer, flushPackets int, flushInterval time.Duration) *Writer {
	return NewWriterWithBufferSize(output, DefaultWriteBufferSize, flushPackets, flushInterval)
}

// NewWriterWithBufferSize creates a PCAPNG writer with an explicit bufio size.
// Non-positive bufferSize falls back to DefaultWriteBufferSize (256 KiB).
func NewWriterWithBufferSize(output io.Writer, bufferSize, flushPackets int, flushInterval time.Duration) *Writer {
	if bufferSize <= 0 {
		bufferSize = DefaultWriteBufferSize
	}
	counter := &byteCounter{output: output}
	return &Writer{output: bufio.NewWriterSize(counter, bufferSize), byteCounter: counter, interfaces: make(map[string]int), linkTypes: make(map[string]uint32), flushPackets: flushPackets, flushInterval: flushInterval, lastFlush: time.Now()}
}

// BytesWritten returns the encoded PCAPNG size, including bytes that are still
// buffered and have not reached the underlying writer yet.
func (w *Writer) BytesWritten() int64 {
	return w.byteCounter.written + int64(w.output.Buffered())
}

func (w *Writer) WriteBatch(batch domain.PacketBatch) error {
	for _, packet := range batch.Packets {
		if err := w.WritePacket(batch, packet); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) WritePacket(batch domain.PacketBatch, packet domain.Packet) error {
	key := interfaceDisplayName(batch)
	interfaceID, err := w.ensureInterface(key, packet.LinkType)
	if err != nil {
		return err
	}
	if packet.LinkType != w.linkTypes[key] {
		return fmt.Errorf("link type changed for interface %s", key)
	}
	ci := gopacket.CaptureInfo{Timestamp: packet.Timestamp, CaptureLength: int(packet.CapturedLength), Length: int(packet.OriginalLength), InterfaceIndex: interfaceID}
	if err := w.writer.WritePacket(ci, packet.Data); err != nil {
		return fmt.Errorf("write PCAPNG packet: %w", err)
	}
	w.packetCount++
	if w.packetCount >= w.flushPackets || time.Since(w.lastFlush) >= w.flushInterval {
		return w.Flush()
	}
	return nil
}

func interfaceDisplayName(batch domain.PacketBatch) string {
	parts := []string{batch.NodeName}
	if batch.Source.TargetType == "workload" {
		parts = append(parts, batch.Source.Namespace, batch.Source.PodName)
	} else if batch.Source.LogicalInterface != "" {
		parts = append(parts, batch.Source.LogicalInterface)
	}
	parts = append(parts, batch.InterfaceName)
	var clean []string
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			clean = append(clean, part)
		}
	}
	return strings.Join(clean, "/")
}

func (w *Writer) ensureInterface(name string, rawLinkType uint32) (int, error) {
	if id, exists := w.interfaces[name]; exists {
		return id, nil
	}
	iface := pcapgo.NgInterface{Name: name, LinkType: layers.LinkType(rawLinkType), SnapLength: 65535, TimestampResolution: 9}
	if w.writer == nil {
		writer, err := pcapgo.NewNgWriterInterface(w.output, iface, pcapgo.DefaultNgWriterOptions)
		if err != nil {
			return 0, fmt.Errorf("write PCAPNG header: %w", err)
		}
		w.writer = writer
		w.interfaces[name] = 0
		w.linkTypes[name] = rawLinkType
		return 0, nil
	}
	id, err := w.writer.AddInterface(iface)
	if err != nil {
		return 0, fmt.Errorf("write PCAPNG interface: %w", err)
	}
	w.interfaces[name] = id
	w.linkTypes[name] = rawLinkType
	return id, nil
}

func (w *Writer) Flush() error {
	if w.writer != nil {
		if err := w.writer.Flush(); err != nil {
			return fmt.Errorf("flush PCAPNG writer: %w", err)
		}
	}
	if err := w.output.Flush(); err != nil {
		return fmt.Errorf("flush output: %w", err)
	}
	w.packetCount = 0
	w.lastFlush = time.Now()
	return nil
}
