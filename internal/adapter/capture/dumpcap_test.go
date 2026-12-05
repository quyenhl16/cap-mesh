package capture

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func TestMain(m *testing.M) {
	mode := os.Getenv("CAPMESH_TEST_DUMPCAP_MODE")
	if mode != "" {
		os.Exit(runFakeDumpcap(mode))
	}
	os.Exit(m.Run())
}

func runFakeDumpcap(mode string) int {
	// Burn a tiny amount of CPU so ProcessState user/system time is exercised.
	var acc uint64
	for i := uint64(0); i < 500_000; i++ {
		acc += i * 3
	}
	if acc == 0 {
		fmt.Fprintln(os.Stderr, "unexpected zero")
	}
	switch mode {
	case "bad_header":
		_, _ = os.Stdout.Write([]byte("not-a-pcap"))
		fmt.Fprintln(os.Stderr, "bad interface")
		return 1
	case "bad_packet":
		writer := pcapgo.NewWriter(os.Stdout)
		if err := writer.WriteFileHeader(256, layers.LinkTypeEthernet); err != nil {
			return 2
		}
		// Write a truncated packet record header (10 bytes instead of 16).
		_, _ = os.Stdout.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
		return 0
	case "normal_eof":
		writer := pcapgo.NewWriter(os.Stdout)
		if err := writer.WriteFileHeader(256, layers.LinkTypeEthernet); err != nil {
			return 2
		}
		payload := []byte{0x00, 0x01, 0x02, 0x03}
		info := gopacket.CaptureInfo{Timestamp: time.Unix(1_700_000_000, 0), CaptureLength: len(payload), Length: len(payload)}
		for i := 0; i < 2; i++ {
			if err := writer.WritePacket(info, payload); err != nil {
				return 2
			}
		}
		return 0
	case "ctx_cancel_read":
		writer := pcapgo.NewWriter(os.Stdout)
		if err := writer.WriteFileHeader(256, layers.LinkTypeEthernet); err != nil {
			return 2
		}
		payload := []byte{0xaa, 0xbb, 0xcc, 0xdd}
		info := gopacket.CaptureInfo{Timestamp: time.Unix(1_700_000_000, 0), CaptureLength: len(payload), Length: len(payload)}
		if err := writer.WritePacket(info, payload); err != nil {
			return 2
		}
		// Keep running until cancelled by exec.CommandContext.
		time.Sleep(30 * time.Second)
		return 0
	case "ctx_cancel_blocked":
		writer := pcapgo.NewWriter(os.Stdout)
		if err := writer.WriteFileHeader(256, layers.LinkTypeEthernet); err != nil {
			return 2
		}
		payload := bytes.Repeat([]byte{0x42}, 64)
		info := gopacket.CaptureInfo{Timestamp: time.Unix(1_700_000_000, 0), CaptureLength: len(payload), Length: len(payload)}
		// Emit enough packets to saturate both batches (cap 16) and packets (cap 256) channels.
		for i := 0; i < 600; i++ {
			if err := writer.WritePacket(info, payload); err != nil {
				return 0
			}
		}
		time.Sleep(30 * time.Second)
		return 0
	default:
		return 3
	}
}

func TestNewPacketReaderSupportsPCAPAndPCAPNG(t *testing.T) {
	timestamp := time.Unix(1_700_000_000, 123_000_000)
	data := []byte{0, 1, 2, 3}
	info := gopacket.CaptureInfo{
		Timestamp:     timestamp,
		CaptureLength: len(data),
		Length:        len(data),
	}

	tests := []struct {
		name  string
		build func(*testing.T) []byte
	}{
		{
			name: "pcap",
			build: func(t *testing.T) []byte {
				t.Helper()
				var output bytes.Buffer
				writer := pcapgo.NewWriter(&output)
				if err := writer.WriteFileHeader(256, layers.LinkTypeEthernet); err != nil {
					t.Fatal(err)
				}
				if err := writer.WritePacket(info, data); err != nil {
					t.Fatal(err)
				}
				return output.Bytes()
			},
		},
		{
			name: "pcapng",
			build: func(t *testing.T) []byte {
				t.Helper()
				var output bytes.Buffer
				writer, err := pcapgo.NewNgWriter(&output, layers.LinkTypeEthernet)
				if err != nil {
					t.Fatal(err)
				}
				if err := writer.WritePacket(info, data); err != nil {
					t.Fatal(err)
				}
				if err := writer.Flush(); err != nil {
					t.Fatal(err)
				}
				return output.Bytes()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reader, err := newPacketReader(bytes.NewReader(test.build(t)))
			if err != nil {
				t.Fatal(err)
			}
			if reader.LinkType() != layers.LinkTypeEthernet {
				t.Fatalf("unexpected link type: %v", reader.LinkType())
			}
			gotData, gotInfo, err := reader.ReadPacketData()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotData, data) {
				t.Fatalf("unexpected packet data: %v", gotData)
			}
			if gotInfo.CaptureLength != len(data) || gotInfo.Length != len(data) {
				t.Fatalf("unexpected capture info: %+v", gotInfo)
			}
		})
	}
}

func TestBatchCapturedPacketsHonorsPacketLimit(t *testing.T) {
	packets := make(chan domain.Packet, 3)
	packets <- domain.Packet{CapturedLength: 10}
	packets <- domain.Packet{CapturedLength: 20}
	packets <- domain.Packet{CapturedLength: 30}
	close(packets)
	readDone := make(chan error, 1)
	readDone <- nil
	batches := make(chan domain.CapturedBatch, 2)
	errorsChannel := make(chan error, 1)
	go batchCapturedPackets(context.Background(), ports.CaptureRequest{MaxPackets: 2, MaxBytes: 1024, MaxDelay: time.Second}, packets, readDone, batches, errorsChannel)

	first := <-batches
	second := <-batches
	if len(first.Packets) != 2 || first.CapturedBytes != 30 || first.FlushReason != "packets" {
		t.Fatalf("unexpected first batch: %#v", first)
	}
	if len(second.Packets) != 1 || second.CapturedBytes != 30 || second.FlushReason != "capture_end" {
		t.Fatalf("unexpected second batch: %#v", second)
	}
	if err := <-errorsChannel; err != nil {
		t.Fatal(err)
	}
}

func TestBatchCapturedPacketsHonorsByteAndDelayLimits(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		packets := make(chan domain.Packet, 2)
		packets <- domain.Packet{CapturedLength: 8}
		packets <- domain.Packet{CapturedLength: 8}
		close(packets)
		readDone := make(chan error, 1)
		readDone <- nil
		batches := make(chan domain.CapturedBatch, 2)
		errorsChannel := make(chan error, 1)
		go batchCapturedPackets(context.Background(), ports.CaptureRequest{MaxPackets: 10, MaxBytes: 10, MaxDelay: time.Second}, packets, readDone, batches, errorsChannel)
		if batch := <-batches; len(batch.Packets) != 1 || batch.FlushReason != "bytes" {
			t.Fatalf("unexpected byte-limited batch: %#v", batch)
		}
	})

	t.Run("delay", func(t *testing.T) {
		packets := make(chan domain.Packet, 1)
		readDone := make(chan error, 1)
		batches := make(chan domain.CapturedBatch, 1)
		errorsChannel := make(chan error, 1)
		go batchCapturedPackets(context.Background(), ports.CaptureRequest{MaxPackets: 10, MaxBytes: 1024, MaxDelay: 5 * time.Millisecond}, packets, readDone, batches, errorsChannel)
		packets <- domain.Packet{CapturedLength: 8}
		select {
		case batch := <-batches:
			if len(batch.Packets) != 1 || batch.FlushReason != "timeout" {
				t.Fatalf("unexpected timeout batch: %#v", batch)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for delayed batch")
		}
		close(packets)
		readDone <- nil
	})
}

func TestWithDumpcapOutput(t *testing.T) {
	err := withDumpcapOutput(errors.New("capture failed"), " Capturing failed: bad filter\n")
	if got, want := err.Error(), "capture failed: dumpcap output: Capturing failed: bad filter"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

type dumpcapMetricsSpy struct {
	mu      sync.Mutex
	started int
	exited  int
	active  int
	cpu     float64
	done    chan struct{}
}

func newDumpcapMetricsSpy() *dumpcapMetricsSpy {
	return &dumpcapMetricsSpy{done: make(chan struct{})}
}

func (s *dumpcapMetricsSpy) DumpcapStarted() {
	s.mu.Lock()
	s.started++
	s.active++
	s.mu.Unlock()
}

func (s *dumpcapMetricsSpy) DumpcapExited(cpuSeconds float64) {
	s.mu.Lock()
	s.exited++
	s.active--
	s.cpu += cpuSeconds
	first := s.exited == 1
	s.mu.Unlock()
	if first {
		close(s.done)
	}
}

func (s *dumpcapMetricsSpy) waitExited(t *testing.T) (started, exited, active int, cpu float64) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for DumpcapExited")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started, s.exited, s.active, s.cpu
}

func TestDumpcapWaitAndAccountAllPaths(t *testing.T) {
	req := ports.CaptureRequest{
		InterfaceName: "eth0",
		Snaplen:       256,
		MaxPackets:    1,
		MaxBytes:      1024,
		MaxDelay:      5 * time.Millisecond,
	}

	t.Run("normal_eof", func(t *testing.T) {
		t.Setenv("CAPMESH_TEST_DUMPCAP_MODE", "normal_eof")
		spy := newDumpcapMetricsSpy()
		batches, errs, err := (Dumpcap{Binary: os.Args[0], Metrics: spy}).Capture(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		var count int
		for batch := range batches {
			count += len(batch.Packets)
		}
		if err := <-errs; err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		started, exited, active, cpu := spy.waitExited(t)
		if count != 2 || started != 1 || exited != 1 || active != 0 || cpu < 0 {
			t.Fatalf("unexpected stats: count=%d started=%d exited=%d active=%d cpu=%v", count, started, exited, active, cpu)
		}
	})

	t.Run("ctx_cancel_during_read", func(t *testing.T) {
		t.Setenv("CAPMESH_TEST_DUMPCAP_MODE", "ctx_cancel_read")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		spy := newDumpcapMetricsSpy()
		batches, errs, err := (Dumpcap{Binary: os.Args[0], Metrics: spy}).Capture(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case batch, ok := <-batches:
			if !ok || len(batch.Packets) != 1 {
				t.Fatalf("expected 1 packet before cancel, got ok=%v len=%d", ok, len(batch.Packets))
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for initial packet")
		}
		cancel()
		started, exited, active, cpu := spy.waitExited(t)
		for range batches {
		}
		for range errs {
		}
		if started != 1 || exited != 1 || active != 0 || cpu < 0 {
			t.Fatalf("unexpected stats on ctx cancel read: started=%d exited=%d active=%d cpu=%v", started, exited, active, cpu)
		}
	})

	t.Run("ctx_cancel_blocked_packets", func(t *testing.T) {
		t.Setenv("CAPMESH_TEST_DUMPCAP_MODE", "ctx_cancel_blocked")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		spy := newDumpcapMetricsSpy()
		batches, errs, err := (Dumpcap{Binary: os.Args[0], Metrics: spy}).Capture(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		// Do NOT drain batches so packets channel fills up and blocks on `case packets <- packet:`.
		time.Sleep(100 * time.Millisecond)
		cancel()
		started, exited, active, cpu := spy.waitExited(t)
		for range batches {
		}
		for range errs {
		}
		if started != 1 || exited != 1 || active != 0 || cpu < 0 {
			t.Fatalf("unexpected stats on ctx cancel blocked: started=%d exited=%d active=%d cpu=%v", started, exited, active, cpu)
		}
	})

	t.Run("bad_header", func(t *testing.T) {
		t.Setenv("CAPMESH_TEST_DUMPCAP_MODE", "bad_header")
		spy := newDumpcapMetricsSpy()
		batches, errs, err := (Dumpcap{Binary: os.Args[0], Metrics: spy}).Capture(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		for range batches {
		}
		capErr := <-errs
		if capErr == nil || !strings.Contains(capErr.Error(), "bad interface") {
			t.Fatalf("expected bad interface error, got %v", capErr)
		}
		started, exited, active, _ := spy.waitExited(t)
		if started != 1 || exited != 1 || active != 0 {
			t.Fatalf("unexpected stats on bad_header: started=%d exited=%d active=%d", started, exited, active)
		}
	})

	t.Run("bad_packet", func(t *testing.T) {
		t.Setenv("CAPMESH_TEST_DUMPCAP_MODE", "bad_packet")
		spy := newDumpcapMetricsSpy()
		batches, errs, err := (Dumpcap{Binary: os.Args[0], Metrics: spy}).Capture(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		for range batches {
		}
		capErr := <-errs
		if capErr == nil {
			t.Fatal("expected truncated packet read error, got nil")
		}
		started, exited, active, _ := spy.waitExited(t)
		if started != 1 || exited != 1 || active != 0 {
			t.Fatalf("unexpected stats on bad_packet: started=%d exited=%d active=%d", started, exited, active)
		}
	})
}
