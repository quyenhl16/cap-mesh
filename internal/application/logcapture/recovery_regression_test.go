package logcapture

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

type flakyLogSource struct {
	mu           sync.Mutex
	resolveCalls int
	failUntil    int
	returnEmpty  bool
	streamCalls  atomic.Int32
	eofFirst     atomic.Bool
}

func (s *flakyLogSource) ResolvePods(_ context.Context, target domain.WorkloadLogTarget) ([]domain.WorkloadPod, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolveCalls++
	if s.resolveCalls <= s.failUntil {
		return nil, errors.New("apiserver temporarily unavailable")
	}
	if s.returnEmpty {
		return nil, nil
	}
	return []domain.WorkloadPod{{
		Target:       target,
		Name:         "app-0",
		UID:          "uid-1",
		Containers:   []string{"main"},
		RestartCount: map[string]int32{"main": 0},
	}}, nil
}

func (s *flakyLogSource) StreamLogs(ctx context.Context, _ domain.PodLogRequest) (io.ReadCloser, error) {
	call := s.streamCalls.Add(1)
	if call == 1 && s.eofFirst.Load() {
		// Temporarily hide pod so waitForCurrentStream returns false and exits goroutine.
		s.mu.Lock()
		s.returnEmpty = true
		s.mu.Unlock()
		return io.NopCloser(strings.NewReader("first\n")), nil
	}
	return &contextReader{ctx: ctx}, nil
}

func TestRestoreRetriesInBackgroundOnTransientResolveError(t *testing.T) {
	src := &flakyLogSource{failUntil: 2}
	factory := &fakeFactory{}
	svc := NewService(src, factory, Config{ReconcileInterval: 20 * time.Millisecond, QueueSize: 4, SegmentSize: 100, MaxRetainedSize: 1000}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	target := domain.WorkloadLogTarget{Namespace: "ns", Kind: "deployment", Name: "app", MaxPods: 10}

	// Fresh Start must still fail fast.
	if _, err := svc.Start(context.Background(), StartInput{Targets: []domain.WorkloadLogTarget{target}}); err == nil {
		t.Fatal("expected fresh Start to fail on initial ResolvePods error")
	}

	// Restore must stay RUNNING and recover on subsequent reconcile ticks.
	run := domain.LogCaptureRun{RunID: "run-restore", StartedAt: time.Now().UTC(), Targets: []domain.WorkloadLogTarget{target}}
	capState, err := svc.Restore(context.Background(), run)
	if err != nil {
		t.Fatalf("Restore failed on transient error: %v", err)
	}
	if capState.Status != StateRunning || capState.ActiveStreams != 0 || capState.Message == "" {
		t.Fatalf("unexpected initial restored state: %#v", capState)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = svc.Stop(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st := svc.Get()
		if st.ActiveStreams == 1 && st.Message == "" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("logcapture did not recover stream after transient error: %#v", svc.Get())
}

func TestExitedStreamIsRemovedAndReopenedByReconcile(t *testing.T) {
	// ReconcileInterval (1.3s) is longer than waitForCurrentStream's 1s backoff,
	// so j.stream()'s own defer removes the dead key from j.streams BEFORE the
	// next reconcile tick fires (when the pod is visible again).
	src := &flakyLogSource{}
	src.eofFirst.Store(true)
	factory := &fakeFactory{}
	svc := NewService(src, factory, Config{ReconcileInterval: 1300 * time.Millisecond, QueueSize: 8, SegmentSize: 100, MaxRetainedSize: 1000}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	target := domain.WorkloadLogTarget{Namespace: "ns", Kind: "deployment", Name: "app", MaxPods: 10}

	if _, err := svc.Start(context.Background(), StartInput{Targets: []domain.WorkloadLogTarget{target}}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = svc.Stop(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if svc.Get().ActiveStreams == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := svc.Get().ActiveStreams; got != 0 {
		t.Fatalf("ActiveStreams = %d after stream goroutine exit, want 0", got)
	}

	src.mu.Lock()
	src.returnEmpty = false
	src.mu.Unlock()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if svc.Get().ActiveStreams == 1 && src.streamCalls.Load() >= 2 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("stream was not reopened on reconcile: state=%#v streamCalls=%d", svc.Get(), src.streamCalls.Load())
}
