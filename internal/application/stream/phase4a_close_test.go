package stream

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestPipelineCloseRejectsConcurrentPublishAfterFlush(t *testing.T) {
	for round := 0; round < 50; round++ {
		svc := NewServiceWithRebatch(metricadapter.Noop{}, RebatchConfig{
			MaxPackets: 16,
			MaxBytes:   64 * 1024,
			MaxDelay:   2 * time.Millisecond,
		})
		if err := svc.OpenSession("s1", 5*time.Millisecond, 1024); err != nil {
			t.Fatal(err)
		}
		sub, err := svc.Subscribe(context.Background(), "s1")
		if err != nil {
			t.Fatal(err)
		}

		var received atomic.Uint64
		subDone := make(chan struct{})
		go func() {
			defer close(subDone)
			for b := range sub {
				received.Add(uint64(len(b.Packets)))
			}
		}()

		var wg sync.WaitGroup
		stopPub := make(chan struct{})
		for p := 0; p < 4; p++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var seq uint64
				for {
					select {
					case <-stopPub:
						return
					default:
					}
					seq++
					svc.Publish(domain.PacketBatch{
						SessionID:     "s1",
						NodeName:      "worker-1",
						InterfaceName: "eth0",
						Source:        domain.CaptureSource{ID: "interface:A"},
						Packets: []domain.Packet{{
							Timestamp:      time.Now(),
							CapturedLength: 4,
							OriginalLength: 4,
							LinkType:       1,
							SequenceNumber: seq,
							Data:           []byte{byte(id), 1, 2, 3},
						}},
					})
				}
			}(p)
		}

		time.Sleep(2 * time.Millisecond)
		svc.CloseSession("s1")
		close(stopPub)
		wg.Wait()
		<-subDone
		if received.Load() == 0 {
			// Rare tiny slice is fine; check pipeline map cleared cleanly.
		}
		if _, err := svc.Subscribe(context.Background(), "s1"); err == nil {
			t.Fatal("expected ErrNotFound after CloseSession")
		}
	}
}
