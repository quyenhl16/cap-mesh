package recording

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestRecoveryUsageIncludesActiveSegmentAndMetadataPreservesTotals(t *testing.T) {
	root := t.TempDir()
	cfg := Config{
		Directory:      root,
		SegmentSize:    10 * 1024 * 1024, // far above test payload so no rotation happens
		MaxSessionSize: 100 * 1024 * 1024,
		QueueSize:      64,
		FlushInterval:  10 * time.Millisecond,
		SyncInterval:   time.Hour,
	}
	session := domain.Session{
		ID:            "cont-usage",
		Mode:          domain.SessionModeContinuous,
		Snaplen:       256,
		CreatedAt:     time.Now().UTC(),
		ReorderWindow: 5 * time.Millisecond,
	}

	p1 := appstream.NewService(metricadapter.Noop{})
	if err := p1.OpenSession(session.ID, session.ReorderWindow, 64); err != nil {
		t.Fatal(err)
	}
	m1, err := NewManager(cfg, p1, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m1.Start(session); err != nil {
		t.Fatal(err)
	}
	p1.Publish(testBatch(session.ID, 1, 256))
	p1.Publish(testBatch(session.ID, 2, 256))

	deadline := time.Now().Add(time.Second)
	var liveUsage domain.RecordingUsage
	for time.Now().Before(deadline) {
		if u, ok := m1.Usage(session.ID); ok && u.RetainedSize > 0 {
			liveUsage = u
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if liveUsage.RetainedSize <= 0 || liveUsage.SegmentCount != 1 {
		t.Fatalf("expected active .part reflected in Usage before rotation, got %#v", liveUsage)
	}

	ctx1, cancel1 := context.WithTimeout(context.Background(), time.Second)
	defer cancel1()
	if err := m1.Shutdown(ctx1); err != nil {
		t.Fatal(err)
	}

	// Restart manager and confirm prior finalized counts + new active segment are reflected.
	p2 := appstream.NewService(metricadapter.Noop{})
	if err := p2.OpenSession(session.ID, session.ReorderWindow, 64); err != nil {
		t.Fatal(err)
	}
	m2, err := NewManager(cfg, p2, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m2.Start(session); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = m2.Shutdown(ctx)
	}()
	metaBefore, ok := readSessionMetadata(filepath.Join(root, "continuous"))
	if !ok || metaBefore.Status != "RECORDING" || metaBefore.PacketCount != 2 || metaBefore.CapturedBytes != 512 {
		t.Fatalf("restored metadata totals lost: ok=%v status=%q pkts=%d bytes=%d, want true RECORDING 2 / 512", ok, metaBefore.Status, metaBefore.PacketCount, metaBefore.CapturedBytes)
	}
	uPrior, _ := m2.Usage(session.ID)
	p2.Publish(testBatch(session.ID, 3, 256))

	deadline = time.Now().Add(time.Second)
	var uAfter domain.RecordingUsage
	for time.Now().Before(deadline) {
		if u, ok := m2.Usage(session.ID); ok && u.RetainedSize > uPrior.RetainedSize {
			uAfter = u
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if uAfter.SegmentCount != 2 || uAfter.RetainedSize <= uPrior.RetainedSize {
		t.Fatalf("expected restored Usage to include active segment (prior=%#v after=%#v)", uPrior, uAfter)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := m2.Shutdown(ctx2); err != nil {
		t.Fatal(err)
	}
	metaFinal := waitForContinuousMetadata(t, root)
	if metaFinal.PacketCount != 3 || metaFinal.CapturedBytes != 768 {
		t.Fatalf("final metadata totals = %d pkts / %d bytes, want 3 / 768", metaFinal.PacketCount, metaFinal.CapturedBytes)
	}
}
