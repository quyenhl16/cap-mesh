package logrecording

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/core/domain"
)

func TestRecoveryPreservesNonEmptyInterruptedLogPartAndAdvancesSequence(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Directory: root, SegmentSize: 1024, MaxRetainedSize: 4096, SyncInterval: time.Hour}
	factory, err := NewFactory(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	run := domain.LogCaptureRun{
		RunID:     "crash-run",
		StartedAt: time.Now().UTC(),
		Targets:   []domain.WorkloadLogTarget{{Namespace: "ns", Kind: "deployment", Name: "api"}},
	}
	streamDir := filepath.Join(root, "logs", "continuous", run.RunID, "ns", "deployment-api", "api-0_uid-1", "main", "restart-0")
	if err := os.MkdirAll(streamDir, 0o750); err != nil {
		t.Fatal(err)
	}
	nonEmptyPart := filepath.Join(streamDir, "log-000001.log.part")
	emptyPart := filepath.Join(streamDir, "log-000002.log.part")
	if err := os.WriteFile(nonEmptyPart, []byte("before sigkill\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(emptyPart, nil, 0o640); err != nil {
		t.Fatal(err)
	}

	rec, err := factory.Start(run)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	preserved := filepath.Join(streamDir, "log-000001.partial.log")
	got, err := os.ReadFile(preserved)
	if err != nil {
		t.Fatalf("expected preserved partial log %s: %v", preserved, err)
	}
	if string(got) != "before sigkill\n" {
		t.Fatalf("preserved content = %q, want %q", got, "before sigkill\n")
	}
	if _, err := os.Stat(emptyPart); !os.IsNotExist(err) {
		t.Fatalf("expected empty .log.part removed, stat err = %v", err)
	}
	if usage := rec.Usage(); usage.RetainedSize != int64(len("before sigkill\n")) || usage.SegmentCount != 1 {
		t.Fatalf("unexpected usage after recovery: %#v", usage)
	}

	if err := rec.Write(domain.LogRecord{
		Target:    run.Targets[0],
		PodName:   "api-0",
		PodUID:    "uid-1",
		Container: "main",
		Data:      []byte("after sigkill\n"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := rec.Close("STOPPED", ""); err != nil {
		t.Fatal(err)
	}
	nextSeg := filepath.Join(streamDir, "log-000002.log")
	nextData, err := os.ReadFile(nextSeg)
	if err != nil {
		t.Fatalf("expected next segment %s after partial log: %v", nextSeg, err)
	}
	if string(nextData) != "after sigkill\n" {
		t.Fatalf("next segment content = %q", nextData)
	}
}
