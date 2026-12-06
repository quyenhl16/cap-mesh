//go:build linux

package capture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/afpacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func (a *AFPacket) Capture(ctx context.Context, request ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	if err := validateCaptureRequest(request); err != nil {
		return nil, nil, err
	}
	if a.Config.BlockTimeout > request.MaxDelay {
		return nil, nil, fmt.Errorf("%w: AF_PACKET block timeout %s exceeds batch delay %s", ErrInvalidCapture, a.Config.BlockTimeout, request.MaxDelay)
	}
	if a.Config.PollTimeout > request.MaxDelay {
		return nil, nil, fmt.Errorf("%w: AF_PACKET poll timeout %s exceeds batch delay %s", ErrInvalidCapture, a.Config.PollTimeout, request.MaxDelay)
	}
	instructions, err := a.Compiler.Compile(ctx, request.InterfaceName, request.Filter, request.Snaplen)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrFilterCompile, err)
	}
	releaseBudget, err := a.Budget.acquire(int64(a.Config.RingSize))
	if err != nil {
		return nil, nil, err
	}
	handle, err := afpacket.NewTPacket(
		afpacket.OptInterface(request.InterfaceName),
		afpacket.OptFrameSize(a.Config.FrameSize),
		afpacket.OptBlockSize(a.Config.BlockSize),
		afpacket.OptNumBlocks(a.Config.RingSize/a.Config.BlockSize),
		afpacket.OptBlockTimeout(a.Config.BlockTimeout),
		afpacket.OptPollTimeout(a.Config.PollTimeout),
		afpacket.OptTPacketVersion(afpacket.TPacketVersion3),
		afpacket.OptSocketType(afpacket.SocketRaw),
		afpacket.OptAddVLANHeader(false),
	)
	if err != nil {
		releaseBudget()
		return nil, nil, fmt.Errorf("%w: open ring on %s: %v", ErrAFPacketInitialize, request.InterfaceName, err)
	}
	if err := handle.SetBPF(instructions); err != nil {
		handle.Close()
		releaseBudget()
		return nil, nil, fmt.Errorf("%w: attach filter: %v", ErrAFPacketInitialize, err)
	}
	if err := handle.SetPromiscuous(true); err != nil {
		handle.Close()
		releaseBudget()
		return nil, nil, fmt.Errorf("%w: enable promiscuous mode on %s: %v", ErrAFPacketInitialize, request.InterfaceName, err)
	}

	batches := make(chan domain.CapturedBatch, 16)
	captureErrors := make(chan error, 1)
	if a.Metrics != nil {
		a.Metrics.AFPacketRingOpened(a.Config.RingSize)
	}
	go func() {
		defer close(batches)
		defer close(captureErrors)
		defer func() {
			handle.Close()
			releaseBudget()
			if a.Metrics != nil {
				a.Metrics.AFPacketRingClosed(a.Config.RingSize)
			}
		}()
		if err := a.captureLoop(ctx, handle, request, batches); err != nil && !errors.Is(err, context.Canceled) {
			captureErrors <- err
		}
	}()
	return batches, captureErrors, nil
}

type afpacketStats struct {
	packets uint64
	drops   uint64
	freezes uint64
	polls   uint64
}

type afpacketReader interface {
	ZeroCopyReadPacketData() ([]byte, gopacket.CaptureInfo, error)
	SocketStats() (afpacket.SocketStats, afpacket.SocketStatsV3, error)
	Stats() (afpacket.Stats, error)
}

func (a *AFPacket) observeStats(handle afpacketReader, previous *afpacketStats) {
	if a.Metrics == nil {
		return
	}
	_, socket, err := handle.SocketStats()
	if err != nil {
		return
	}
	stats, err := handle.Stats()
	if err != nil {
		return
	}
	current := afpacketStats{
		packets: uint64(socket.Packets()),
		drops:   uint64(socket.Drops()),
		freezes: uint64(socket.QueueFreezes()),
		polls:   uint64(stats.Polls),
	}
	a.Metrics.ObserveAFPacketStats(
		counterDelta(current.packets, previous.packets),
		counterDelta(current.drops, previous.drops),
		counterDelta(current.freezes, previous.freezes),
		counterDelta(current.polls, previous.polls),
	)
	*previous = current
}

func counterDelta(current, previous uint64) uint64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (a *AFPacket) captureLoop(ctx context.Context, handle afpacketReader, request ports.CaptureRequest, batches chan<- domain.CapturedBatch) error {
	var sequence uint64
	var stats afpacketStats
	defer a.observeStats(handle, &stats)
	nextStats := time.Now().Add(a.Config.StatsInterval)
	batch := newAFPacketBatch(request)
	flush := func(reason string) bool {
		if len(batch.packets) == 0 {
			return true
		}
		captured := domain.CapturedBatch{
			Packets:       batch.takePackets(),
			CapturedBytes: batch.bytes,
			StartedAt:     batch.startedAt,
			BuildDuration: time.Since(batch.startedAt),
			FlushReason:   reason,
		}
		batch.resetAfterFlush()
		select {
		case batches <- captured:
			return true
		case <-ctx.Done():
			return false
		}
	}
	stopping := false
	var stopTs time.Time
	var stopTsUnixNano int64
	checkStopReading := func() {
		if stopping || request.StopReading == nil {
			return
		}
		select {
		case <-request.StopReading:
			stopping = true
			stopTs = time.Now()
			stopTsUnixNano = stopTs.UnixNano()
		default:
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		checkStopReading()
		now := time.Now()
		if !now.Before(nextStats) {
			a.observeStats(handle, &stats)
			nextStats = now.Add(a.Config.StatsInterval)
		}
		data, captureInfo, err := handle.ZeroCopyReadPacketData()
		checkStopReading()
		if errors.Is(err, afpacket.ErrTimeout) {
			if stopping && shouldFinishAFPacketDrainOnTimeout(stopTs, time.Now(), a.Config.BlockTimeout, a.Config.PollTimeout) {
				if !flush("stop") {
					return ctx.Err()
				}
				return nil
			}
			if len(batch.packets) > 0 && time.Since(batch.startedAt) >= request.MaxDelay && !flush("timeout") {
				return ctx.Err()
			}
			continue
		}
		if err != nil {
			_ = flush("capture_end")
			return fmt.Errorf("read AF_PACKET ring: %w", err)
		}
		// Only retain kernel CLOCK_REALTIME packets captured at or before stopTs (Rv3-28, Rv3-34).
		if stopping && isPacketAfterStopCutoff(captureInfo.Timestamp, stopTsUnixNano) {
			if !flush("stop") {
				return ctx.Err()
			}
			return nil
		}
		packetLength := capturedPacketLength(data, captureInfo, request.Snaplen)
		if len(batch.packets) > 0 && time.Since(batch.startedAt) >= request.MaxDelay {
			if !flush("timeout") {
				return ctx.Err()
			}
		}
		if len(batch.packets) > 0 && batch.bytes+packetLength > request.MaxBytes {
			if !flush("bytes") {
				return ctx.Err()
			}
		}
		if len(batch.packets) == 0 {
			batch.startedAt = time.Now()
		}
		packetData := batch.copyPacket(data, captureInfo, request.Snaplen, packetLength)
		originalLength := captureInfo.Length
		if originalLength < len(packetData) {
			originalLength = len(packetData)
		}
		sequence++
		batch.appendPacket(domain.Packet{
			Timestamp:      captureInfo.Timestamp,
			CapturedLength: uint32(len(packetData)),
			OriginalLength: uint32(originalLength),
			LinkType:       uint32(layers.LinkTypeEthernet),
			SequenceNumber: sequence,
			Data:           packetData,
		})
		batch.bytes += len(packetData)
		if len(batch.packets) >= request.MaxPackets || batch.bytes >= request.MaxBytes {
			reason := "packets"
			if batch.bytes >= request.MaxBytes {
				reason = "bytes"
			}
			if !flush(reason) {
				return ctx.Err()
			}
		}
	}
}

func capturedPacketLength(data []byte, captureInfo gopacket.CaptureInfo, snaplen uint32) int {
	length := len(data)
	if packetVLAN(captureInfo) >= 0 && len(data) >= 12 {
		length += 4
	}
	if length > int(snaplen) {
		return int(snaplen)
	}
	return length
}

func appendCapturedPacket(arena, data []byte, captureInfo gopacket.CaptureInfo, snaplen uint32) ([]byte, []byte) {
	start := len(arena)
	limit := int(snaplen)
	vlan := packetVLAN(captureInfo)
	if vlan >= 0 && len(data) >= 12 {
		if limit <= 12 {
			arena = append(arena, data[:limit]...)
		} else {
			arena = append(arena, data[:12]...)
			tag := [4]byte{0x81, 0x00, byte(vlan >> 8), byte(vlan)}
			rem := limit - 12
			if rem < 4 {
				arena = append(arena, tag[:rem]...)
			} else {
				arena = append(arena, tag[:]...)
				rest := data[12:]
				if len(rest) > rem-4 {
					rest = rest[:rem-4]
				}
				arena = append(arena, rest...)
			}
		}
	} else {
		if len(data) > limit {
			data = data[:limit]
		}
		arena = append(arena, data...)
	}
	end := len(arena)
	return arena, arena[start:end:end]
}

func packetVLAN(captureInfo gopacket.CaptureInfo) int {
	for _, value := range captureInfo.AncillaryData {
		if vlan, ok := value.(afpacket.AncillaryVLAN); ok {
			return vlan.VLAN
		}
	}
	return -1
}

const defaultByteSlabCapacity = 256 * 1024

type afpacketBatch struct {
	packets    []domain.Packet
	arena      []byte
	pktSlabCap int
	arenaCap   int
	bytes      int
	startedAt  time.Time
}

func newAFPacketBatch(request ports.CaptureRequest) afpacketBatch {
	packetCapacity := request.MaxPackets
	if packetCapacity < 256 {
		packetCapacity = 256
	}
	if packetCapacity > 1024 {
		packetCapacity = 1024
	}
	arenaCapacity := request.MaxBytes
	if arenaCapacity <= 0 || arenaCapacity > defaultByteSlabCapacity {
		arenaCapacity = defaultByteSlabCapacity
	}
	if int(request.Snaplen) > arenaCapacity {
		arenaCapacity = int(request.Snaplen)
	}
	return afpacketBatch{
		pktSlabCap: packetCapacity,
		arenaCap:   arenaCapacity,
	}
}

func (b *afpacketBatch) copyPacket(data []byte, captureInfo gopacket.CaptureInfo, snaplen uint32, needed int) []byte {
	if cap(b.arena)-len(b.arena) < needed {
		alloc := b.arenaCap
		if needed > alloc {
			alloc = needed
		}
		b.arena = make([]byte, 0, alloc)
	}
	var packetData []byte
	b.arena, packetData = appendCapturedPacket(b.arena, data, captureInfo, snaplen)
	return packetData
}

func (b *afpacketBatch) appendPacket(packet domain.Packet) {
	if len(b.packets) == 0 && cap(b.packets) < 1 {
		b.packets = make([]domain.Packet, 0, b.pktSlabCap)
	}
	b.packets = append(b.packets, packet)
}

func (b *afpacketBatch) takePackets() []domain.Packet {
	n := len(b.packets)
	return b.packets[:n:n]
}

func (b *afpacketBatch) resetAfterFlush() {
	b.packets = b.packets[len(b.packets):]
	b.arena = b.arena[len(b.arena):]
	b.bytes = 0
	b.startedAt = time.Time{}
}
