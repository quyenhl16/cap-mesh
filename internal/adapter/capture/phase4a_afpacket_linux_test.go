//go:build linux

package capture

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/afpacket"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type fakeStopReader struct {
	mu       sync.Mutex
	stepFn   func() ([]byte, gopacket.CaptureInfo, error)
}

func (f *fakeStopReader) ZeroCopyReadPacketData() ([]byte, gopacket.CaptureInfo, error) {
	return f.stepFn()
}

func (f *fakeStopReader) SocketStats() (afpacket.SocketStats, afpacket.SocketStatsV3, error) {
	return afpacket.SocketStats{}, afpacket.SocketStatsV3{}, nil
}

func (f *fakeStopReader) Stats() (afpacket.Stats, error) {
	return afpacket.Stats{}, nil
}

func TestA0_AFPacketCaptureLoopStopsAtStopTsWithoutDroppingPriorPackets(t *testing.T) {
	cfg := DefaultAFPacketConfig()
	cfg.BlockTimeout = 10 * time.Millisecond
	cfg.PollTimeout = 10 * time.Millisecond
	engine := &AFPacket{Config: cfg}

	stopReading := make(chan struct{})
	base := time.Now()
	idx := 0
	reader := &fakeStopReader{
		stepFn: func() ([]byte, gopacket.CaptureInfo, error) {
			idx++
			switch idx {
			case 1:
				return []byte{1, 1, 1, 1}, gopacket.CaptureInfo{Timestamp: base.Add(-2 * time.Millisecond), CaptureLength: 4, Length: 4}, nil
			case 2:
				close(stopReading)
				return []byte{2, 2, 2, 2}, gopacket.CaptureInfo{Timestamp: base.Add(-1 * time.Millisecond), CaptureLength: 4, Length: 4}, nil
			case 3:
				// Still <= stopTs after StopReading closed: must be retained.
				return []byte{3, 3, 3, 3}, gopacket.CaptureInfo{Timestamp: base, CaptureLength: 4, Length: 4}, nil
			default:
				// Strictly after stopTs: must halt drain without appending.
				return []byte{9, 9, 9, 9}, gopacket.CaptureInfo{Timestamp: time.Now().Add(time.Second), CaptureLength: 4, Length: 4}, nil
			}
		},
	}

	batches := make(chan domain.CapturedBatch, 8)
	err := engine.captureLoop(context.Background(), reader, ports.CaptureRequest{
		InterfaceName: "eth0",
		Snaplen:       256,
		MaxPackets:    64,
		MaxBytes:      64 * 1024,
		MaxDelay:      time.Hour,
		StopReading:   stopReading,
	}, batches)
	close(batches)
	if err != nil {
		t.Fatalf("captureLoop returned error: %v", err)
	}
	var total []domain.Packet
	var reasons []string
	for b := range batches {
		reasons = append(reasons, b.FlushReason)
		total = append(total, b.Packets...)
	}
	if len(total) != 3 {
		t.Fatalf("got %d packets, want 3 (all <= stopTs)", len(total))
	}
	if len(reasons) != 1 || reasons[0] != "stop" {
		t.Fatalf("flush reasons = %v, want [stop]", reasons)
	}
}

func TestA0b_AFPacketWaitsForBlockRetireWhenPollTimeoutLessThanBlockTimeout(t *testing.T) {
	cfg := DefaultAFPacketConfig()
	cfg.PollTimeout = 1 * time.Millisecond
	cfg.BlockTimeout = 15 * time.Millisecond
	engine := &AFPacket{Config: cfg}

	stopReading := make(chan struct{})
	stopClosedAt := time.Now()
	close(stopReading)
	emittedLateBlock := 0

	reader := &fakeStopReader{
		stepFn: func() ([]byte, gopacket.CaptureInfo, error) {
			elapsed := time.Since(stopClosedAt)
			if elapsed < 6*time.Millisecond {
				time.Sleep(1 * time.Millisecond)
				return nil, gopacket.CaptureInfo{}, afpacket.ErrTimeout
			}
			if emittedLateBlock < 3 {
				emittedLateBlock++
				// Packet captured BEFORE stopReading closed, exposed only after TPACKET_V3 block retired.
				return []byte{byte(emittedLateBlock), 0, 0, 0}, gopacket.CaptureInfo{
					Timestamp:     stopClosedAt.Add(-time.Millisecond),
					CaptureLength: 4,
					Length:        4,
				}, nil
			}
			time.Sleep(1 * time.Millisecond)
			return nil, gopacket.CaptureInfo{}, afpacket.ErrTimeout
		},
	}

	batches := make(chan domain.CapturedBatch, 8)
	err := engine.captureLoop(context.Background(), reader, ports.CaptureRequest{
		InterfaceName: "eth0",
		Snaplen:       256,
		MaxPackets:    64,
		MaxBytes:      64 * 1024,
		MaxDelay:      time.Hour,
		StopReading:   stopReading,
	}, batches)
	close(batches)
	if err != nil {
		t.Fatalf("captureLoop returned error: %v", err)
	}
	var got int
	for b := range batches {
		got += len(b.Packets)
	}
	if got != 3 {
		t.Fatalf("recovered %d packets from late-retired TPACKET_V3 block, want 3", got)
	}
}
