package recording

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

func TestPhase5A_MemoryAdmissionAndMaxActiveCaps(t *testing.T) {
	root := t.TempDir()
	// Startup validation must reject MaxMemoryBytes smaller than one session reserve.
	if _, err := NewManager(Config{
		Directory:       root,
		QueueSize:       8,
		WriteBufferSize: 256 * 1024,
		QueueMaxBytes:   1024 * 1024,
		MaxMemoryBytes:  512 * 1024,
		FlushInterval:   time.Second,
		SyncInterval:    time.Second,
	}, nil, nil, nil); err == nil {
		t.Fatal("expected NewManager to reject MaxMemoryBytes < single session reserve")
	}

	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	packets := appstream.NewService(metricadapter.Noop{})
	_ = packets.OpenSession("s1", 0, 16)
	_ = packets.OpenSession("s2", 0, 16)
	defer packets.CloseSession("s1")
	defer packets.CloseSession("s2")

	// Reserve per session = 64KiB + 64KiB = 128KiB; budget 192KiB allows 1 active at a time.
	mgr, err := NewManager(Config{
		Directory:       root,
		SegmentSize:     4096,
		QueueSize:       16,
		WriteBufferSize: 64 * 1024,
		QueueMaxBytes:   64 * 1024,
		MaxMemoryBytes:  192 * 1024,
		FlushInterval:   time.Millisecond,
		SyncInterval:    time.Hour,
	}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatal(err)
	}
	s1Done := make(chan struct{})
	mgr.OnComplete(func(id, _, _ string) {
		if id == "s1" {
			close(s1Done)
		}
	})
	now := time.Now().UTC()
	if err := mgr.Start(domain.Session{ID: "s1", Snaplen: 256, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	var admErr *ports.RecordingAdmissionError
	if err := mgr.Start(domain.Session{ID: "s2", Snaplen: 256, CreatedAt: now}); !errors.As(err, &admErr) || admErr.Reason != "memory_budget" {
		t.Fatalf("s2 err = %v, want RecordingAdmissionError(memory_budget)", err)
	}
	if got := gatherCounter(t, reg, "capmesh_recording_admission_rejected_total", "reason", "memory_budget"); got != 1 {
		t.Fatalf("admission_rejected{memory_budget} = %v, want 1", got)
	}

	// Closing s1 releases admitted bytes so s2 can now start.
	packets.CloseSession("s1")
	<-s1Done
	if err := mgr.Start(domain.Session{ID: "s2", Snaplen: 256, CreatedAt: now}); err != nil {
		t.Fatalf("s2 after s1 completion failed: %v", err)
	}
	_ = mgr.Shutdown(context.Background())

	// MaxActiveSessions = 1 rejection.
	p2 := appstream.NewService(metricadapter.Noop{})
	_ = p2.OpenSession("a1", 0, 8)
	_ = p2.OpenSession("a2", 0, 8)
	m2, err := NewManager(Config{
		Directory:         t.TempDir(),
		QueueSize:         8,
		MaxActiveSessions: 1,
		FlushInterval:     time.Second,
		SyncInterval:      time.Hour,
	}, p2, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Shutdown(context.Background())
	if err := m2.Start(domain.Session{ID: "a1", Snaplen: 256, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := m2.Start(domain.Session{ID: "a2", Snaplen: 256, CreatedAt: now}); !errors.As(err, &admErr) || admErr.Reason != "max_active" {
		t.Fatalf("a2 err = %v, want max_active", err)
	}
}

func TestPhase5A_SpoolGuardFreeBytesInodesSpoolSizeAndStaleness(t *testing.T) {
	root := t.TempDir()
	// Populate files across categories for background accounting.
	for rel, sz := range map[string]int{
		"2026-12-07/s1/capture-000001.pcapng":           200,
		"2026-12-07/s1/quarantine/bad.pcapng.part":      150,
		"continuous/trace-000001.pcapng":                300,
		"logs/continuous/r1/log-000001.log":             100,
		"2026-12-07/s1/metadata.json":                   50,
		"2026-12-07/s2/capture-000001.pcapng.part":      80,
	} {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, sz), 0o640); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	curTime := time.Date(2026, 12, 7, 8, 0, 0, 0, time.UTC)
	fsStats := storageio.FSStats{FreeBytes: 10000, FreeInodes: 500, InodesSupported: true}
	var fsErr error

	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	g := newSpoolGuard(root, Config{
		MinFreeBytes:       2000,
		MinFreeInodes:      100,
		MaxSpoolSize:       1000,
		GuardInterval:      2 * time.Second,
		AccountingInterval: 10 * time.Second,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return curTime
		},
	}, &storageio.FileOps{
		StatFS: func(string) (storageio.FSStats, error) {
			mu.Lock()
			defer mu.Unlock()
			return fsStats, fsErr
		},
	}, metrics, nil)

	// Missing sample fails closed (guard_stale).
	if reason, _, ok := g.check(); ok || reason != "guard_stale" {
		t.Fatalf("missing sample: ok=%v reason=%q", ok, reason)
	}
	g.refreshFS()
	g.refreshAccounting(context.Background())
	if reason, detail, ok := g.check(); !ok {
		t.Fatalf("expected healthy guard, got %s (%s)", reason, detail)
	}

	// Free bytes breach.
	mu.Lock()
	fsStats.FreeBytes = 1024
	mu.Unlock()
	g.refreshFS()
	if reason, _, ok := g.check(); ok || reason != "free_bytes" {
		t.Fatalf("free_bytes: ok=%v reason=%q", ok, reason)
	}

	// Free inodes breach.
	mu.Lock()
	fsStats.FreeBytes = 10000
	fsStats.FreeInodes = 10
	mu.Unlock()
	g.refreshFS()
	if reason, _, ok := g.check(); ok || reason != "free_inodes" {
		t.Fatalf("free_inodes: ok=%v reason=%q", ok, reason)
	}

	// StatFS error fails closed as guard_stale.
	mu.Lock()
	fsStats.FreeInodes = 500
	fsErr = errors.New("io error")
	mu.Unlock()
	g.refreshFS()
	if reason, _, ok := g.check(); ok || reason != "guard_stale" {
		t.Fatalf("statfs error: ok=%v reason=%q", ok, reason)
	}

	// Healthy again, then advance clock past 3x GuardInterval (6s) -> guard_stale.
	mu.Lock()
	fsErr = nil
	mu.Unlock()
	g.refreshFS()
	mu.Lock()
	curTime = curTime.Add(7 * time.Second)
	mu.Unlock()
	if reason, _, ok := g.check(); ok || reason != "guard_stale" {
		t.Fatalf("stale sample: ok=%v reason=%q", ok, reason)
	}

	// Refresh FS and push total spool size past 1000 bytes -> spool_size.
	g.refreshFS()
	if err := os.WriteFile(filepath.Join(root, "continuous", "trace-000002.pcapng"), make([]byte, 300), 0o640); err != nil {
		t.Fatal(err)
	}
	g.refreshAccounting(context.Background())
	if reason, _, ok := g.check(); ok || reason != "spool_size" {
		t.Fatalf("spool_size: ok=%v reason=%q", ok, reason)
	}
}

func TestPhase5A_RuntimeGuardBreachStopsRecordingPreservingLiveStream(t *testing.T) {
	root := t.TempDir()
	var freeBytes atomic.Uint64
	freeBytes.Store(10 * 1024 * 1024)

	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	packets := appstream.NewService(metricadapter.Noop{})
	_ = packets.OpenSession("s-guard", 0, 32)
	defer packets.CloseSession("s-guard")

	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	liveCh, err := packets.Subscribe(liveCtx, "s-guard")
	if err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(Config{
		Directory:     root,
		SegmentSize:   1024 * 1024,
		QueueSize:     32,
		FlushInterval: 10 * time.Millisecond,
		SyncInterval:  time.Hour,
		MinFreeBytes:  1024 * 1024,
		GuardInterval: 15 * time.Millisecond,
		FileOps: &storageio.FileOps{
			StatFS: func(string) (storageio.FSStats, error) {
				return storageio.FSStats{FreeBytes: freeBytes.Load(), FreeInodes: 10000, InodesSupported: true}, nil
			},
		},
	}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Shutdown(context.Background())

	done := make(chan string, 1)
	mgr.OnComplete(func(_ string, status, _ string) { done <- status })
	sess := domain.Session{ID: "s-guard", Snaplen: 256, CreatedAt: time.Now().UTC()}
	if err := mgr.Start(sess); err != nil {
		t.Fatal(err)
	}

	packets.Publish(testBatch("s-guard", 1, 128))
	<-liveCh

	// Trigger free-space drop; guard stops recorder but live stream stays open!
	freeBytes.Store(1024)
	select {
	case st := <-done:
		if st != "PARTIAL" {
			t.Fatalf("status = %q, want PARTIAL on guard breach", st)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for guard breach to stop recording")
	}
	if got := gatherCounter(t, reg, "capmesh_recording_stopped_total", "reason", "free_bytes"); got != 1 {
		t.Fatalf("stopped_total{free_bytes} = %v, want 1", got)
	}

	// Verify live subscriber still receives new packets cleanly.
	packets.Publish(testBatch("s-guard", 2, 128))
	select {
	case b := <-liveCh:
		if len(b.Packets) != 1 || b.Packets[0].SequenceNumber != 2 {
			t.Fatalf("unexpected live batch: %#v", b.Packets)
		}
	case <-time.After(time.Second):
		t.Fatal("live stream stopped when recording hit free-space guard")
	}
}

func TestPhase5A_MaxSegmentsAndDropPageCacheBestEffort(t *testing.T) {
	root := t.TempDir()
	var syncCalled atomic.Int32
	var fadviseCalledAfterSync atomic.Int32
	ops := &storageio.FileOps{
		SyncFile: func(f *os.File) error {
			syncCalled.Add(1)
			return f.Sync()
		},
		DropPageCache: func(*os.File) error {
			if syncCalled.Load() > 0 {
				fadviseCalledAfterSync.Add(1)
			}
			// Inject error to prove best-effort hint never fails finalization.
			return errors.New("fadvise-unsupported-hint")
		},
	}
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	packets := appstream.NewService(metricadapter.Noop{})
	_ = packets.OpenSession("s-segcap", 0, 64)
	defer packets.CloseSession("s-segcap")

	mgr, err := NewManager(Config{
		Directory:       root,
		SegmentSize:     400,
		QueueSize:       64,
		WriteBufferSize: 1024 * 1024,
		FlushMaxPackets: 2,
		FlushInterval:   time.Millisecond,
		SyncInterval:    time.Hour,
		DropPageCache:   true,
		MaxSegments:     2,
		FileOps:         ops,
	}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Shutdown(context.Background())

	sess := domain.Session{ID: "s-segcap", Snaplen: 256, CreatedAt: time.Now().UTC()}
	if err := mgr.Start(sess); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		packets.Publish(testBatch("s-segcap", uint64(i+1), 256))
	}
	meta := waitForMetadata(t, root, sess)
	if meta.Status != "TRUNCATED" || !meta.Truncated || meta.Error != "max_segments_reached" {
		t.Fatalf("unexpected meta: status=%q truncated=%v error=%q", meta.Status, meta.Truncated, meta.Error)
	}
	if len(meta.Segments) != 2 {
		t.Fatalf("segments = %d, want 2 (MaxSegments cap)", len(meta.Segments))
	}
	if fadviseCalledAfterSync.Load() < 2 {
		t.Fatalf("expected DropPageCache after sync on >=2 segments, got %d", fadviseCalledAfterSync.Load())
	}
	if got := gatherCounter(t, reg, "capmesh_recording_stage_errors_total", "stage", "fadvise"); got < 2 {
		t.Fatalf("stage_errors{fadvise} = %v, want >= 2", got)
	}
	if got := gatherCounter(t, reg, "capmesh_recording_stopped_total", "reason", "max_segments"); got != 1 {
		t.Fatalf("stopped_total{max_segments} = %v, want 1", got)
	}
}
