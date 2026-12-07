package agent

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type blockingCaptureEngine struct {
	mu       sync.Mutex
	canceled []chan struct{}
}

func (e *blockingCaptureEngine) Capture(ctx context.Context, _ ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	batches := make(chan domain.CapturedBatch)
	errs := make(chan error)
	done := make(chan struct{})
	e.mu.Lock()
	e.canceled = append(e.canceled, done)
	e.mu.Unlock()
	go func() {
		<-ctx.Done()
		close(batches)
		close(errs)
		close(done)
	}()
	return batches, errs, nil
}

type noopReporter struct{}

func (noopReporter) SendBatch(context.Context, domain.PacketBatch) error            { return nil }
func (noopReporter) SendStatus(context.Context, string, string, string, string) error { return nil }

func TestReserveStartHigherGenerationCancelsSupersededCapture(t *testing.T) {
	eng := &blockingCaptureEngine{}
	svc := NewService("node-1", map[string]string{"A": "eth0"}, eng, noopReporter{}, nil, 16, 10*time.Millisecond, 0)
	defer svc.StopAll()

	req1 := StartRequest{SessionID: "sess-1", LogicalInterface: "A", Snaplen: 256, CaptureGeneration: 1}
	if err := svc.Start(context.Background(), req1); err != nil {
		t.Fatalf("start gen 1: %v", err)
	}
	req2 := StartRequest{SessionID: "sess-1", LogicalInterface: "A", Snaplen: 256, CaptureGeneration: 2}
	if err := svc.Start(context.Background(), req2); err != nil {
		t.Fatalf("start gen 2: %v", err)
	}

	eng.mu.Lock()
	firstDone := eng.canceled[0]
	secondDone := eng.canceled[1]
	eng.mu.Unlock()

	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("superseded capture generation 1 was not canceled")
	}
	select {
	case <-secondDone:
		t.Fatal("active capture generation 2 was unexpectedly canceled")
	default:
	}
}
