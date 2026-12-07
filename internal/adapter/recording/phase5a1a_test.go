package recording

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func gatherCounter(t *testing.T, reg *prometheus.Registry, metricName, labelName, labelVal string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			if labelName != "" {
				matched := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == labelName && lp.GetValue() == labelVal {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func TestPhase5A_FinishSegmentFaultBoundariesAndNoDoubleClose(t *testing.T) {
	stages := []string{"sync", "close", "rename", "dir_sync"}
	for _, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			root := t.TempDir()
			sentinel := errors.New("injected-" + stage + "-fault")
			var failOnce atomic.Bool
			failOnce.Store(true)

			ops := &storageio.FileOps{}
			switch stage {
			case "sync":
				ops.SyncFile = func(f *os.File) error {
					if strings.HasSuffix(f.Name(), ".pcapng.part") && failOnce.CompareAndSwap(true, false) {
						return sentinel
					}
					return f.Sync()
				}
			case "close":
				ops.CloseFile = func(f *os.File) error {
					err := f.Close()
					if strings.HasSuffix(f.Name(), ".pcapng.part") && failOnce.CompareAndSwap(true, false) {
						return sentinel
					}
					return err
				}
			case "rename":
				ops.Rename = func(oldpath, newpath string) error {
					if strings.HasSuffix(oldpath, ".pcapng.part") && failOnce.CompareAndSwap(true, false) {
						return sentinel
					}
					return os.Rename(oldpath, newpath)
				}
			case "dir_sync":
				ops.SyncDir = func(dir string) error {
					// Fail only after segment capture-000001.pcapng was renamed.
					if _, err := os.Stat(filepath.Join(dir, "capture-000001.pcapng")); err == nil && failOnce.CompareAndSwap(true, false) {
						return sentinel
					}
					return nil
				}
			}

			reg := prometheus.NewRegistry()
			metrics := NewMetrics(reg)
			packets := appstream.NewService(metricadapter.Noop{})
			if err := packets.OpenSession("sess-"+stage, 0, 128); err != nil {
				t.Fatal(err)
			}
			mgr, err := NewManager(Config{
				Directory:     root,
				SegmentSize:   500,
				QueueSize:     128,
				FlushInterval: time.Millisecond,
				SyncInterval:  time.Hour,
				FileOps:       ops,
			}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct {
				status string
				errMsg string
			}, 1)
			mgr.OnComplete(func(_ string, status, errMsg string) {
				done <- struct {
					status string
					errMsg string
				}{status, errMsg}
			})
			sess := domain.Session{ID: "sess-" + stage, Nodes: []string{"n1"}, Snaplen: 256, CreatedAt: time.Now().UTC()}
			if err := mgr.Start(sess); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 6; i++ {
				packets.Publish(testBatch(sess.ID, uint64(i+1), 256))
			}
			select {
			case res := <-done:
				if res.status != "FAILED" {
					t.Fatalf("status = %q, want FAILED (err=%q)", res.status, res.errMsg)
				}
				if !strings.Contains(res.errMsg, sentinel.Error()) {
					t.Fatalf("error = %q, missing root sentinel %q", res.errMsg, sentinel.Error())
				}
				if strings.Contains(strings.ToLower(res.errMsg), "file already closed") {
					t.Fatalf("error masked by double-close bug: %q", res.errMsg)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for recorder failure")
			}
			packets.CloseSession(sess.ID)

			if got := gatherCounter(t, reg, "capmesh_recording_stage_errors_total", "stage", stage); got < 1 {
				t.Fatalf("stage_errors{stage=%q} = %v, want >= 1", stage, got)
			}
			if got := gatherCounter(t, reg, "capmesh_recording_completed_total", "status", "FAILED"); got != 1 {
				t.Fatalf("completed{status=FAILED} = %v, want 1", got)
			}
			if stage == "dir_sync" {
				// Finalized segment must remain on disk for startup reconciliation.
				segPath := filepath.Join(root, sess.CreatedAt.Format("2006-01-02"), sess.ID, "capture-000001.pcapng")
				if _, err := os.Stat(segPath); err != nil {
					t.Fatalf("dir_sync failure removed finalized segment: %v", err)
				}
			}
		})
	}
}

func TestPhase5A_FinalMetadataFailureNeverReportsCompletedAndPreservesDrainVerified(t *testing.T) {
	root := t.TempDir()
	sentinel := errors.New("enospc-manifest")
	ops := &storageio.FileOps{
		WriteFileAtomic: func(path string, data []byte, perm os.FileMode) error {
			if filepath.Base(path) == "metadata.json" {
				return sentinel
			}
			return storageio.WriteFileAtomic(path, data, perm)
		},
	}
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	packets := appstream.NewService(metricadapter.Noop{})
	if err := packets.OpenSession("sess-meta-fail", 0, 128); err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Config{
		Directory:     root,
		SegmentSize:   4096,
		QueueSize:     128,
		FlushInterval: time.Millisecond,
		SyncInterval:  time.Hour,
		FileOps:       ops,
	}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct {
		status string
		errMsg string
	}, 1)
	mgr.OnComplete(func(_ string, status, errMsg string) {
		done <- struct {
			status string
			errMsg string
		}{status, errMsg}
	})
	sess := domain.Session{ID: "sess-meta-fail", Nodes: []string{"n1"}, Snaplen: 256, CreatedAt: time.Now().UTC()}
	if err := mgr.Start(sess); err != nil {
		t.Fatal(err)
	}
	mgr.mu.Lock()
	rec := mgr.active[sess.ID]
	mgr.mu.Unlock()

	packets.Publish(testBatch(sess.ID, 1, 128))
	mgr.SetDrainVerified(sess.ID, true, "barrier_verified")
	packets.CloseSession(sess.ID)

	select {
	case res := <-done:
		if res.status != "FAILED" {
			t.Fatalf("status = %q, want FAILED (never false COMPLETED)", res.status)
		}
		if !strings.Contains(res.errMsg, sentinel.Error()) {
			t.Fatalf("errMsg = %q, want %q", res.errMsg, sentinel.Error())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for completion callback")
	}

	if got := gatherCounter(t, reg, "capmesh_recording_completed_total", "status", "COMPLETED"); got != 0 {
		t.Fatalf("false COMPLETED metric increment: got %v, want 0", got)
	}
	if got := gatherCounter(t, reg, "capmesh_recording_completed_total", "status", "FAILED"); got != 1 {
		t.Fatalf("FAILED metric = %v, want 1", got)
	}
	if got := gatherCounter(t, reg, "capmesh_recording_stage_errors_total", "stage", "manifest"); got < 1 {
		t.Fatalf("stage_errors{stage=manifest} = %v, want >= 1", got)
	}
	if !rec.metadata.DrainVerified || rec.metadata.DrainNote != "barrier_verified" {
		t.Fatalf("lost Phase 4 drain verification flags: verified=%v note=%q", rec.metadata.DrainVerified, rec.metadata.DrainNote)
	}
}

func TestPhase5A_CompactJSONAndNoRemoveBeforeRename(t *testing.T) {
	root := t.TempDir()
	var removedMeta atomic.Bool
	ops := &storageio.FileOps{
		Remove: func(path string) error {
			if filepath.Base(path) == "metadata.json" || filepath.Base(path) == recoveryFile {
				removedMeta.Store(true)
			}
			return os.Remove(path)
		},
	}
	packets := appstream.NewService(metricadapter.Noop{})
	if err := packets.OpenSession("cont-atomic", 0, 128); err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Config{
		Directory:      root,
		SegmentSize:    500,
		MaxSessionSize: 2000,
		QueueSize:      128,
		FlushInterval:  time.Millisecond,
		SyncInterval:   time.Hour,
		FileOps:        ops,
	}, packets, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	mgr.OnComplete(func(string, string, string) { close(done) })
	sess := domain.Session{ID: "cont-atomic", Mode: domain.SessionModeContinuous, Snaplen: 256, CreatedAt: time.Now().UTC()}
	if err := mgr.Start(sess); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		packets.Publish(testBatch(sess.ID, uint64(i+1), 256))
	}
	packets.CloseSession(sess.ID)
	<-done

	if removedMeta.Load() {
		t.Fatal("must not call os.Remove on metadata.json or capture-recovery.json before rename")
	}
	raw, err := os.ReadFile(filepath.Join(root, "continuous", "metadata.json"))
	if err != nil {
		t.Fatal(err)
	}
	trimmed := bytes.TrimSuffix(raw, []byte("\n"))
	if bytes.Contains(trimmed, []byte("\n")) {
		t.Fatalf("expected compact single-line JSON metadata, got:\n%s", raw)
	}
}

func TestPhase5A_ReadSessionMetadataPrefersCommittedOverPart(t *testing.T) {
	root := t.TempDir()
	mgr := catalogTestManager(t, root, 4096)
	created := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	createCatalogRecording(t, root, "2026-12-07", "sess-pref", created, "COMPLETED", "STOPPED", 128)
	// Inject a stale valid JSON .part with RECORDING status that previously shadowed metadata.json.
	stale := metadata{SchemaVersion: 1, SessionID: "sess-pref", Status: "RECORDING", StartedAt: created}
	staleBytes, _ := json.Marshal(stale)
	sessDir := filepath.Join(root, "2026-12-07", "sess-pref")
	if err := os.WriteFile(filepath.Join(sessDir, "metadata.json.part"), staleBytes, 0o640); err != nil {
		t.Fatal(err)
	}

	catalog, err := mgr.ListSessionRecordings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Recordings) != 1 || catalog.Recordings[0].Status != "COMPLETED" || !catalog.Recordings[0].Deletable {
		t.Fatalf("expected committed COMPLETED metadata to win over stale .part: %#v", catalog.Recordings)
	}

	// Fallback to .part when metadata.json does not exist yet (in-progress session).
	inProgDir := filepath.Join(root, "2026-12-07", "sess-inprog")
	if err := os.MkdirAll(inProgDir, 0o750); err != nil {
		t.Fatal(err)
	}
	inProg := metadata{SchemaVersion: 1, SessionID: "sess-inprog", Status: "RECORDING", StartedAt: created}
	inProgBytes, _ := json.Marshal(inProg)
	if err := os.WriteFile(filepath.Join(inProgDir, "metadata.json.part"), inProgBytes, 0o640); err != nil {
		t.Fatal(err)
	}
	got, ok := readSessionMetadata(inProgDir)
	if !ok || got.Status != "RECORDING" || got.SessionID != "sess-inprog" {
		t.Fatalf("fallback to .part failed: ok=%v got=%#v", ok, got)
	}
}

func TestPhase5A_LoadExistingSegmentsPreservesStatsAdoptsValidOrphanAndQuarantinesInvalid(t *testing.T) {
	root := t.TempDir()
	contDir := filepath.Join(root, "continuous")
	if err := os.MkdirAll(contDir, 0o750); err != nil {
		t.Fatal(err)
	}
	// Construct minimal valid 28-byte PCAPNG SHB (little-endian byte-order magic).
	validSHB := make([]byte, 28)
	copy(validSHB[0:4], []byte{0x0a, 0x0d, 0x0d, 0x0a})
	validSHB[4] = 28
	copy(validSHB[8:12], []byte{0x4d, 0x3c, 0x2b, 0x1a})
	validSHB[24] = 28

	segA := filepath.Join(contDir, "trace-prev-000010.pcapng")
	segB := filepath.Join(contDir, "trace-prev-000020.pcapng")
	orphanGood := filepath.Join(contDir, "trace-prev-000021.pcapng")
	orphanBad := filepath.Join(contDir, "trace-prev-000022.pcapng")
	stalePart := filepath.Join(contDir, "trace-prev-000023.pcapng.part")

	for _, p := range []string{segA, segB, orphanGood} {
		if err := os.WriteFile(p, validSHB, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(orphanBad, []byte("corrupt-not-pcapng"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stalePart, []byte("half-written-part"), 0o640); err != nil {
		t.Fatal(err)
	}
	// Reverse ModTimes to prove sequence numbers are NOT overwritten from ModTime.
	tOld := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tNew := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	_ = os.Chtimes(segA, tNew, tNew)
	_ = os.Chtimes(segB, tOld, tOld)

	priorMeta := metadata{
		SchemaVersion: 1,
		SessionID:     "prev",
		Status:        "COMPLETED",
		Rolling:       true,
		TotalFileSize: 56,
		Segments: []segmentMetadata{
			{Sequence: 10, File: "trace-prev-000010.pcapng", Size: 28, PacketCount: 111, CapturedBytes: 55500, StartedAt: tOld, FinishedAt: tOld},
			{Sequence: 20, File: "trace-prev-000020.pcapng", Size: 28, PacketCount: 222, CapturedBytes: 99900, StartedAt: tNew, FinishedAt: tNew},
		},
	}
	if err := storageio.WriteJSONAtomic(filepath.Join(contDir, "metadata.json"), priorMeta, 0o640); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	rec := &sessionRecorder{
		sessionDir: contDir,
		rolling:    true,
		runID:      "next-run",
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		metrics:    metrics,
		metadata:   metadata{SessionID: "next"},
	}
	if err := rec.loadExistingSegments(); err != nil {
		t.Fatal(err)
	}
	if len(rec.metadata.Segments) != 3 {
		t.Fatalf("segments = %#v, want 3 (2 committed + 1 valid orphan)", rec.metadata.Segments)
	}
	if rec.metadata.Segments[0].Sequence != 10 || rec.metadata.Segments[0].PacketCount != 111 || rec.metadata.Segments[0].CapturedBytes != 55500 || rec.metadata.Segments[0].State != segmentStateFinalizedLocal {
		t.Fatalf("committed seg 0 stats lost: %#v", rec.metadata.Segments[0])
	}
	if rec.metadata.Segments[1].Sequence != 20 || rec.metadata.Segments[1].PacketCount != 222 || rec.metadata.Segments[1].CapturedBytes != 99900 {
		t.Fatalf("committed seg 1 stats lost: %#v", rec.metadata.Segments[1])
	}
	if rec.metadata.Segments[2].File != "trace-prev-000021.pcapng" || rec.metadata.Segments[2].Sequence != 21 || !rec.metadata.Segments[2].Reconciled {
		t.Fatalf("valid orphan not adopted cleanly: %#v", rec.metadata.Segments[2])
	}
	if len(rec.metadata.Quarantined) != 2 {
		t.Fatalf("quarantined = %#v, want 2 (corrupt orphan + stale part)", rec.metadata.Quarantined)
	}
	for _, q := range rec.metadata.Quarantined {
		if _, err := os.Stat(filepath.Join(contDir, filepath.FromSlash(q.File))); err != nil {
			t.Fatalf("quarantined file missing at %s: %v", q.File, err)
		}
	}
	if got := gatherCounter(t, reg, "capmesh_recording_quarantined_files_total", "", ""); got != 2 {
		t.Fatalf("quarantinedFiles metric = %v, want 2", got)
	}
	if got := gatherCounter(t, reg, "capmesh_recording_quarantined_bytes", "", ""); got != float64(len("corrupt-not-pcapng")+len("half-written-part")) {
		t.Fatalf("quarantinedBytes metric = %v", got)
	}
}

func TestPhase5A_CatalogCountsAndProtectsQuarantinedFiles(t *testing.T) {
	root := t.TempDir()
	mgr := catalogTestManager(t, root, 1)
	created := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	createCatalogRecording(t, root, "2026-12-07", "sess-quar", created, "PARTIAL", "STOPPED", 100)
	qDir := filepath.Join(root, "2026-12-07", "sess-quar", quarantineDirName)
	if err := os.MkdirAll(qDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(qDir, "capture-000002.pcapng.part"), make([]byte, 250), 0o640); err != nil {
		t.Fatal(err)
	}
	cat, err := mgr.ListSessionRecordings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(cat.Recordings) != 1 {
		t.Fatalf("recordings = %d, want 1", len(cat.Recordings))
	}
	item := cat.Recordings[0]
	if item.Deletable {
		t.Fatal("session containing quarantined files must not be auto-deletable")
	}
	if item.SegmentCount != 1 {
		t.Fatalf("quarantined file miscounted in SegmentCount: got %d, want 1", item.SegmentCount)
	}
	if item.SizeBytes < 350 {
		t.Fatalf("quarantined bytes excluded from SizeBytes: got %d, want >= 350", item.SizeBytes)
	}
	res, err := mgr.CleanSessionRecordings(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Deleted) != 0 {
		t.Fatalf("quarantined session was deleted: %#v", res.Deleted)
	}
}

func TestPhase5A_DurableDeleteIntentRecovery(t *testing.T) {
	root := t.TempDir()
	created := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	createCatalogRecording(t, root, "2026-12-07", "sess-victim", created, "COMPLETED", "STOPPED", 200)
	// Simulate crash after writing normal cleanup intent and before RemoveAll.
	cleanupIntent := deleteIntent{SchemaVersion: 1, Target: "2026-12-07/sess-victim", SessionID: "sess-victim", CreatedAt: created}
	if err := storageio.WriteJSONAtomic(filepath.Join(root, cleanupIntentFile), cleanupIntent, 0o640); err != nil {
		t.Fatal(err)
	}
	// Simulate crash mid-prune in continuous/.
	contDir := filepath.Join(root, "continuous")
	if err := os.MkdirAll(contDir, 0o750); err != nil {
		t.Fatal(err)
	}
	victimSeg := filepath.Join(contDir, "trace-old-000001.pcapng")
	if err := os.WriteFile(victimSeg, []byte("old-seg"), 0o640); err != nil {
		t.Fatal(err)
	}
	segIntent := deleteIntent{SchemaVersion: 1, Target: "trace-old-000001.pcapng", CreatedAt: created}
	if err := storageio.WriteJSONAtomic(filepath.Join(contDir, deleteIntentFile), segIntent, 0o640); err != nil {
		t.Fatal(err)
	}

	mgr := catalogTestManager(t, root, 1024)
	if err := mgr.ReconcileStartup(context.Background()); err != nil {
		t.Fatalf("ReconcileStartup failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "2026-12-07", "sess-victim")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("normal cleanup intent was not completed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, cleanupIntentFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleanup intent file leaked: %v", err)
	}
	if _, err := os.Stat(victimSeg); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("continuous segment delete intent was not completed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(contDir, deleteIntentFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("segment delete intent file leaked: %v", err)
	}

	// Path escape intent must be ignored without touching files outside root.
	outside := filepath.Join(t.TempDir(), "keep.txt")
	if err := os.WriteFile(outside, []byte("safe"), 0o640); err != nil {
		t.Fatal(err)
	}
	badIntent := deleteIntent{SchemaVersion: 1, Target: "../escape", CreatedAt: created}
	if err := storageio.WriteJSONAtomic(filepath.Join(root, cleanupIntentFile), badIntent, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := mgr.ReconcileStartup(context.Background()); err != nil {
		t.Fatalf("ReconcileStartup rejected unsafe intent with error: %v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside file touched: %v", err)
	}
}

func TestPhase5A_ManagerLockRootFencesDuplicateWriter(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Directory: root, SegmentSize: 1024, MaxSessionSize: 4096, QueueSize: 8, FlushInterval: time.Second, SyncInterval: time.Second, LockRoot: true}
	first, err := NewManager(cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewManager(cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil); !errors.Is(err, storageio.ErrSpoolLocked) {
		_ = first.Shutdown(context.Background())
		t.Fatalf("duplicate NewManager err = %v, want ErrSpoolLocked", err)
	}
	if err := first.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	second, err := NewManager(cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("NewManager after Shutdown failed: %v", err)
	}
	if err := second.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
