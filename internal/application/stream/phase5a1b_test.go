package stream

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestPhase5A_ArenaDetachOnRebatch(t *testing.T) {
	svc := NewServiceWithRebatch(metricadapter.Noop{}, RebatchConfig{MaxPackets: 1, MaxBytes: 1024 * 1024, MaxDelay: 0})
	var detachCount atomic.Int32
	svc.SetOnArenaDetach(func() { detachCount.Add(1) })
	if err := svc.OpenSession("s-detach", 0, 16); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := svc.Subscribe(ctx, "s-detach")
	if err != nil {
		t.Fatal(err)
	}
	hugeArena := &domain.PayloadArena{Size: 1024 * 1024}
	payload := []byte("hello-capmesh-v2")
	svc.Publish(domain.PacketBatch{
		SessionID:     "s-detach",
		NodeName:      "n1",
		InterfaceName: "eth0",
		Packets: []domain.Packet{{
			Timestamp:      time.Now().Add(-time.Second),
			CapturedLength: uint32(len(payload)),
			OriginalLength: uint32(len(payload)),
			Data:           payload,
			Arena:          hugeArena,
		}},
	})
	svc.CloseSession("s-detach")
	got := <-ch
	if detachCount.Load() != 1 {
		t.Fatalf("detachCount = %d, want 1", detachCount.Load())
	}
	if got.Packets[0].Arena == hugeArena {
		t.Fatal("emitted packet still pinned hugeArena")
	}
	if string(got.Packets[0].Data) != "hello-capmesh-v2" {
		t.Fatalf("payload = %q", got.Packets[0].Data)
	}
}

func TestPhase5A_SubscribeLossAwareBytesDropsSlowAndReleasesHealthy(t *testing.T) {
	svc := NewServiceWithRebatch(metricadapter.Noop{}, RebatchConfig{MaxPackets: 1, MaxBytes: 1024 * 1024, MaxDelay: 0})
	if err := svc.OpenSession("s-bytes", 0, 64); err != nil {
		t.Fatal(err)
	}
	defer svc.CloseSession("s-bytes")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Entry cap is huge (64), byte cap only holds ~1 batch of 256 bytes.
	slow, err := svc.SubscribeLossAwareBytes(ctx, "s-bytes", 64, 300)
	if err != nil {
		t.Fatal(err)
	}
	healthy, err := svc.SubscribeLossAwareBytes(ctx, "s-bytes", 64, 300)
	if err != nil {
		t.Fatal(err)
	}

	makePkt := func(seq uint64) domain.PacketBatch {
		return domain.PacketBatch{
			SessionID:     "s-bytes",
			NodeName:      "n1",
			InterfaceName: "eth0",
			Packets: []domain.Packet{{
				Timestamp:      time.Now().Add(-time.Second),
				CapturedLength: 256,
				OriginalLength: 256,
				SequenceNumber: seq,
				Data:           make([]byte, 256),
			}},
		}
	}

	// Publish 1st batch and drain it on healthy only.
	svc.Publish(makePkt(1))
	select {
	case b := <-healthy.Batches:
		_, ret := domain.RetainedBackingBytes(b)
		healthy.ReleaseBytes(int64(ret))
	case <-time.After(time.Second):
		t.Fatal("healthy subscriber did not receive batch 1")
	}
	if healthy.QueuedBytes() != 0 {
		t.Fatalf("healthy queuedBytes = %d, want 0 after release", healthy.QueuedBytes())
	}

	// Publish 2nd batch: slow still retains 256B -> 512B > 300B -> dropped!
	svc.Publish(makePkt(2))
	select {
	case <-slow.Dropped:
	case <-time.After(time.Second):
		t.Fatal("expected slow subscriber to be dropped on byte cap")
	}
	select {
	case b := <-healthy.Batches:
		_, ret := domain.RetainedBackingBytes(b)
		healthy.ReleaseBytes(int64(ret))
	case <-time.After(time.Second):
		t.Fatal("healthy subscriber did not receive batch 2")
	}
}
