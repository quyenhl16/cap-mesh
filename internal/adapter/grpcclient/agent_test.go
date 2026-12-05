package grpcclient

import (
	"context"
	"errors"
	"testing"

	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func TestReporterDropsBatchWhenBoundedQueueIsFull(t *testing.T) {
	reporter := NewReporter(1)
	reporter.setConnected(true)
	batch := domain.PacketBatch{Packets: []domain.Packet{{SequenceNumber: 1}}}
	if err := reporter.SendBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if err := reporter.SendBatch(context.Background(), batch); !errors.Is(err, ports.ErrQueueFull) {
		t.Fatalf("error = %v, want %v", err, ports.ErrQueueFull)
	}
	if got := len(reporter.outbound); got != 1 {
		t.Fatalf("queue depth = %d, want 1", got)
	}
}

func TestReporterStatusDoesNotDeadlockWhenBatchQueueIsFull(t *testing.T) {
	reporter := NewReporter(1)
	reporter.setConnected(true)
	batch := domain.PacketBatch{Packets: []domain.Packet{{SequenceNumber: 1}}}
	if err := reporter.SendBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	// Batch queue is completely full; SendStatus must succeed without blocking.
	if err := reporter.SendStatus(context.Background(), "s1", "src1", "FAILED", "encode error"); err != nil {
		t.Fatalf("SendStatus blocked/failed with full batch queue: %v", err)
	}
	if got := len(reporter.statuses); got != 1 {
		t.Fatalf("status queue depth = %d, want 1", got)
	}
}

func TestReporterPreEnqueueRejectsMixedLinkTypesInV2(t *testing.T) {
	reporter := NewReporter(4)
	gen := reporter.beginConnection(grpcapi.DefaultTransportLimits())
	reporter.completeNegotiation(gen, grpcapi.ProtocolV2, grpcapi.DefaultTransportLimits())

	batch := domain.PacketBatch{
		SessionID: "s1", NodeName: "n1", InterfaceName: "eth0",
		Source: domain.CaptureSource{ID: "interface:A"},
		Packets: []domain.Packet{
			{CapturedLength: 2, OriginalLength: 2, LinkType: 1, SequenceNumber: 1, Data: []byte{1, 2}},
			{CapturedLength: 2, OriginalLength: 2, LinkType: 113, SequenceNumber: 2, Data: []byte{3, 4}},
		},
	}
	err := reporter.SendBatch(context.Background(), batch)
	if grpcapi.TransportErrorReason(err) != grpcapi.ErrKindMixedLinkType {
		t.Fatalf("error = %v, want %s", err, grpcapi.ErrKindMixedLinkType)
	}
	if got := len(reporter.outbound); got != 0 {
		t.Fatalf("invalid batch was enqueued: depth=%d", got)
	}
}

func TestReporterRestartedSourceIsNotPoisonedByOldFailure(t *testing.T) {
	reporter := NewReporter(4)
	gen := reporter.beginConnection(grpcapi.DefaultTransportLimits())
	reporter.completeNegotiation(gen, grpcapi.ProtocolV2, grpcapi.DefaultTransportLimits())

	gen1, errs1, cancel1 := reporter.WatchSourceErrors("s1", "src1")
	reporter.failSource(gen, sourceKey{sessionID: "s1", sourceID: "src1"}, gen1, errors.New("boom"))
	select {
	case err := <-errs1:
		if err == nil {
			t.Fatal("expected error on first capture generation")
		}
	default:
		t.Fatal("expected non-blocking error delivery")
	}
	cancel1()

	// Restart same (s1, src1): new generation must accept batches cleanly.
	gen2, errs2, cancel2 := reporter.WatchSourceErrors("s1", "src1")
	defer cancel2()
	if gen2 <= gen1 {
		t.Fatalf("capture generation did not advance: gen1=%d gen2=%d", gen1, gen2)
	}
	// Stale failure from gen1 must NOT affect gen2.
	reporter.failSource(gen, sourceKey{sessionID: "s1", sourceID: "src1"}, gen1, errors.New("stale"))
	select {
	case err := <-errs2:
		t.Fatalf("stale error leaked to restarted source: %v", err)
	default:
	}
	if err := reporter.SendBatch(context.Background(), domain.PacketBatch{
		SessionID: "s1", NodeName: "n1", InterfaceName: "eth0",
		Source:  domain.CaptureSource{ID: "src1"},
		Packets: []domain.Packet{{CapturedLength: 2, OriginalLength: 2, LinkType: 1, SequenceNumber: 1, Data: []byte{1, 2}}},
	}); err != nil {
		t.Fatalf("restarted source SendBatch failed: %v", err)
	}
}
