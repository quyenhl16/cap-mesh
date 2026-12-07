package logrecording

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestPhase5A_LogRecordingAtomicMetadataAndNoDoubleClose(t *testing.T) {
	root := t.TempDir()
	var removedMeta atomic.Bool
	var syncedDirCount atomic.Int32
	ops := &storageio.FileOps{
		Remove: func(path string) error {
			base := filepath.Base(path)
			if base == "metadata.json" || base == logRecoveryFile {
				removedMeta.Store(true)
			}
			return os.Remove(path)
		},
		SyncDir: func(string) error {
			syncedDirCount.Add(1)
			return nil
		},
	}
	factory, err := NewFactory(Config{
		Directory:       root,
		SegmentSize:     64,
		MaxRetainedSize: 256,
		SyncInterval:    time.Hour,
		FileOps:         ops,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	run := domain.LogCaptureRun{RunID: "run-atomic", StartedAt: time.Now().UTC()}
	rec, err := factory.Start(run)
	if err != nil {
		t.Fatal(err)
	}
	record := domain.LogRecord{
		Target:    domain.WorkloadLogTarget{Namespace: "default", Kind: "deployment", Name: "app"},
		PodName:   "app-1",
		PodUID:    "12345678-abcd",
		Container: "main",
		Data:      []byte(strings.Repeat("x", 40) + "\n"),
	}
	if err := rec.Write(record); err != nil {
		t.Fatal(err)
	}
	if err := rec.Write(record); err != nil {
		t.Fatal(err)
	}
	if err := rec.Close("STOPPED", ""); err != nil {
		t.Fatal(err)
	}
	if removedMeta.Load() {
		t.Fatal("logrecording must not remove metadata.json or log-recovery.json before rename")
	}
	if syncedDirCount.Load() < 3 {
		t.Fatalf("expected SyncDir calls on metadata/recovery/segment finalize, got %d", syncedDirCount.Load())
	}
	raw, err := os.ReadFile(filepath.Join(root, "logs", "continuous", "run-atomic", "metadata.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n")) {
		t.Fatalf("expected compact JSON log metadata, got:\n%s", raw)
	}

	// Verify sync failure clears writer.file so Close does not fail with file already closed.
	sentinel := errors.New("injected-log-sync")
	var failSync atomic.Bool
	failSync.Store(true)
	faultFactory, err := NewFactory(Config{
		Directory:       t.TempDir(),
		SegmentSize:     32,
		MaxRetainedSize: 256,
		SyncInterval:    time.Hour,
		FileOps: &storageio.FileOps{
			SyncFile: func(f *os.File) error {
				if strings.HasSuffix(f.Name(), ".log.part") && failSync.CompareAndSwap(true, false) {
					return sentinel
				}
				return f.Sync()
			},
		},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	faultRec, err := faultFactory.Start(domain.LogCaptureRun{RunID: "run-fault", StartedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	writeErr := faultRec.Write(record)
	if !errors.Is(writeErr, sentinel) {
		t.Fatalf("writeErr = %v, want %v", writeErr, sentinel)
	}
	if closeErr := faultRec.Close("FAILED", writeErr.Error()); closeErr != nil {
		t.Fatalf("Close after failed finish returned secondary error (expected nil): %v", closeErr)
	}
}
