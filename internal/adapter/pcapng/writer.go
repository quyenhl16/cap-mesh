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

const clockCheckStride = 64

type interfaceCacheKey struct {
	nodeName         string
	targetType       string
	namespace        string
	podName          string
	logicalInterface string
	interfaceName    string
}

type cachedInterface struct {
	id       int
	linkType uint32
	name     string
}

type Writer struct {
	output        *bufio.Writer
	byteCounter   *byteCounter
	writer        *pcapgo.NgWriter
	interfaces    map[string]int
	linkTypes     map[string]uint32
	keyCache      map[interfaceCacheKey]cachedInterface
	hasLastKey    bool
	lastKey       interfaceCacheKey
	lastIface     cachedInterface
	packetCount   int
	flushPackets  int
	flushInterval time.Duration
	lastFlush     time.Time
	nowFn         func() time.Time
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
	nowFn := time.Now
	return &Writer{
		output:        bufio.NewWriterSize(counter, bufferSize),
		byteCounter:   counter,
		interfaces:    make(map[string]int),
		linkTypes:     make(map[string]uint32),
		keyCache:      make(map[interfaceCacheKey]cachedInterface),
		flushPackets:  flushPackets,
		flushInterval: flushInterval,
		lastFlush:     nowFn(),
		nowFn:         nowFn,
	}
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
	if w.packetCount > 0 && w.flushInterval > 0 && w.nowFn().Sub(w.lastFlush) >= w.flushInterval {
		return w.Flush()
	}
	return nil
}

func (w *Writer) WritePacket(batch domain.PacketBatch, packet domain.Packet) error {
	interfaceID, err := w.resolveInterface(batch, packet.LinkType)
	if err != nil {
		return err
	}
	ci := gopacket.CaptureInfo{Timestamp: packet.Timestamp, CaptureLength: int(packet.CapturedLength), Length: int(packet.OriginalLength), InterfaceIndex: interfaceID}
	if err := w.writer.WritePacket(ci, packet.Data); err != nil {
		return fmt.Errorf("write PCAPNG packet: %w", err)
	}
	w.packetCount++
	if w.packetCount >= w.flushPackets {
		return w.Flush()
	}
	if w.flushInterval > 0 && (w.packetCount == 1 || w.flushPackets < clockCheckStride || w.packetCount%clockCheckStride == 0) {
		if w.nowFn().Sub(w.lastFlush) >= w.flushInterval {
			return w.Flush()
		}
	}
	return nil
}

func (w *Writer) resolveInterface(batch domain.PacketBatch, linkType uint32) (int, error) {
	ck := interfaceCacheKey{
		nodeName:         batch.NodeName,
		targetType:       batch.Source.TargetType,
		namespace:        batch.Source.Namespace,
		podName:          batch.Source.PodName,
		logicalInterface: batch.Source.LogicalInterface,
		interfaceName:    batch.InterfaceName,
	}
	if w.hasLastKey && ck == w.lastKey {
		if linkType != w.lastIface.linkType {
			return 0, fmt.Errorf("link type changed for interface %s", w.lastIface.name)
		}
		return w.lastIface.id, nil
	}
	if entry, ok := w.keyCache[ck]; ok {
		if linkType != entry.linkType {
			return 0, fmt.Errorf("link type changed for interface %s", entry.name)
		}
		w.lastKey = ck
		w.lastIface = entry
		w.hasLastKey = true
		return entry.id, nil
	}
	name := interfaceDisplayName(batch)
	id, err := w.ensureInterface(name, linkType)
	if err != nil {
		return 0, err
	}
	registeredLinkType := w.linkTypes[name]
	if linkType != registeredLinkType {
		return 0, fmt.Errorf("link type changed for interface %s", name)
	}
	entry := cachedInterface{id: id, linkType: registeredLinkType, name: name}
	w.keyCache[ck] = entry
	w.lastKey = ck
	w.lastIface = entry
	w.hasLastKey = true
	return id, nil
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
	w.lastFlush = w.nowFn()
	return nil
}
