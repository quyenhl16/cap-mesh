package capture

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func TestA0b_TPacketV3DrainTimeoutRequiresBlockPlusPollTimeout(t *testing.T) {
	blockTimeout := 10 * time.Millisecond
	pollTimeout := 1 * time.Millisecond
	stopTs := time.Unix(1700000000, 0)

	cases := []struct {
		elapsed time.Duration
		want    bool
	}{
		{0, false},
		{1 * time.Millisecond, false},
		{5 * time.Millisecond, false},
		{10 * time.Millisecond, false},
		{10999 * time.Microsecond, false},
		{11 * time.Millisecond, true},
		{20 * time.Millisecond, true},
	}
	for _, tc := range cases {
		got := shouldFinishAFPacketDrainOnTimeout(stopTs, stopTs.Add(tc.elapsed), blockTimeout, pollTimeout)
		if got != tc.want {
			t.Fatalf("elapsed=%v: got %v, want %v", tc.elapsed, got, tc.want)
		}
	}
	if shouldFinishAFPacketDrainOnTimeout(time.Time{}, stopTs, blockTimeout, pollTimeout) {
		t.Fatal("zero stopTs must not signal drain completion")
	}
}

func TestA0_StopCutoffUsesWallClockUnixNano(t *testing.T) {
	stopTs := time.Unix(1700000000, 500_000_000)
	cutoff := stopTs.UnixNano()

	if isPacketAfterStopCutoff(time.Unix(1700000000, 499_999_999), cutoff) {
		t.Fatal("packet before stopTs must be retained")
	}
	if isPacketAfterStopCutoff(time.Unix(1700000000, 500_000_000), cutoff) {
		t.Fatal("packet equal to stopTs must be retained")
	}
	if !isPacketAfterStopCutoff(time.Unix(1700000000, 500_000_001), cutoff) {
		t.Fatal("packet after stopTs must stop drain")
	}
	if isPacketAfterStopCutoff(time.Time{}, cutoff) {
		t.Fatal("zero packet timestamp must not prematurely cut off drain")
	}
}

func TestA0_DumpcapBatcherFlushesTrailingPartialBatchOnSoftStop(t *testing.T) {
	packets := make(chan domain.Packet, 4)
	readDone := make(chan error, 1)
	batches := make(chan domain.CapturedBatch, 4)
	errs := make(chan error, 1)
	var softStopped atomic.Bool

	go batchCapturedPacketsWithStop(context.Background(), ports.CaptureRequest{
		MaxPackets: 10,
		MaxBytes:   4096,
		MaxDelay:   time.Hour,
	}, packets, readDone, &softStopped, batches, errs)

	packets <- domain.Packet{SequenceNumber: 1, CapturedLength: 4, OriginalLength: 4, Data: []byte{1, 2, 3, 4}}
	packets <- domain.Packet{SequenceNumber: 2, CapturedLength: 4, OriginalLength: 4, Data: []byte{5, 6, 7, 8}}
	softStopped.Store(true)
	close(packets)
	readDone <- nil

	var got []domain.CapturedBatch
	for b := range batches {
		got = append(got, b)
	}
	if len(got) != 1 || len(got[0].Packets) != 2 || got[0].FlushReason != "stop" {
		t.Fatalf("expected 1 flushed stop batch of 2 packets, got %+v", got)
	}
	if err := <-errs; err != nil {
		t.Fatalf("unexpected capture error: %v", err)
	}
}
