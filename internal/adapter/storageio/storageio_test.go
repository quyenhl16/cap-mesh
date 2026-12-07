package storageio

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestWriteAtomicReplacesWithoutPriorRemoveAndSyncsDir(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "metadata.json")
	if err := os.WriteFile(target, []byte(`{"v":1}`+"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	removed := false
	syncedDir := ""
	ops := &FileOps{
		Remove: func(p string) error {
			if p == target {
				removed = true
			}
			return os.Remove(p)
		},
		SyncDir: func(d string) error {
			syncedDir = d
			return nil
		},
	}
	if err := ops.WriteJSONAtomic(target, map[string]int{"v": 2}, 0o640); err != nil {
		t.Fatal(err)
	}
	if removed {
		t.Fatal("WriteAtomic must never remove existing target before rename")
	}
	if syncedDir != dir {
		t.Fatalf("syncedDir = %q, want %q", syncedDir, dir)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte(`{"v":2}`+"\n")) {
		t.Fatalf("got %q, want compact JSON", got)
	}
}

func TestWriteAtomicPreservesExistingFileOnFaults(t *testing.T) {
	cases := []struct {
		name string
		ops  func(sentinel error) *FileOps
	}{
		{
			name: "sync_error",
			ops: func(sentinel error) *FileOps {
				return &FileOps{SyncFile: func(*os.File) error { return sentinel }}
			},
		},
		{
			name: "close_error",
			ops: func(sentinel error) *FileOps {
				return &FileOps{CloseFile: func(f *os.File) error { _ = f.Close(); return sentinel }}
			},
		},
		{
			name: "rename_error",
			ops: func(sentinel error) *FileOps {
				return &FileOps{Rename: func(string, string) error { return sentinel }}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "state.json")
			orig := []byte(`{"good":true}` + "\n")
			if err := os.WriteFile(target, orig, 0o640); err != nil {
				t.Fatal(err)
			}
			sentinel := errors.New("injected " + tc.name)
			err := tc.ops(sentinel).WriteAtomic(target, []byte(`{"bad":true}`), 0o640)
			if !errors.Is(err, sentinel) {
				t.Fatalf("err = %v, want %v", err, sentinel)
			}
			got, rErr := os.ReadFile(target)
			if rErr != nil {
				t.Fatal(rErr)
			}
			if !bytes.Equal(got, orig) {
				t.Fatalf("existing file corrupted: got %q, want %q", got, orig)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if strings.Contains(e.Name(), ".tmp-") {
					t.Fatalf("leaked temp file after fault: %s", e.Name())
				}
			}
		})
	}
}

func TestSpoolLockFencesInProcessAndReleasesCleanly(t *testing.T) {
	dir := t.TempDir()
	first, err := AcquireSpoolLock(dir)
	if err != nil {
		t.Fatalf("first AcquireSpoolLock failed: %v", err)
	}
	if _, err := AcquireSpoolLock(dir); !errors.Is(err, ErrSpoolLocked) {
		t.Fatalf("second AcquireSpoolLock err = %v, want ErrSpoolLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("idempotent Close failed: %v", err)
	}
	second, err := AcquireSpoolLock(dir)
	if err != nil {
		t.Fatalf("AcquireSpoolLock after Close failed: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestSpoolLockFencesSeparateOSProcess(t *testing.T) {
	if target := os.Getenv("CAPMESH_TEST_LOCK_HELPER_DIR"); target != "" {
		lock, err := AcquireSpoolLock(target)
		if errors.Is(err, ErrSpoolLocked) {
			os.Exit(42)
		}
		if err != nil {
			t.Fatalf("unexpected helper error: %v", err)
		}
		_ = lock.Close()
		os.Exit(0)
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "windows" {
		t.Skip("OS file lock test only runs on linux/windows")
	}

	dir := t.TempDir()
	lock, err := AcquireSpoolLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestSpoolLockFencesSeparateOSProcess$")
	cmd.Env = append(os.Environ(), "CAPMESH_TEST_LOCK_HELPER_DIR="+dir)
	err = cmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
		t.Fatalf("child process err = %v (want exit code 42 / ErrSpoolLocked)", err)
	}

	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	cmd2 := exec.Command(os.Args[0], "-test.run=^TestSpoolLockFencesSeparateOSProcess$")
	cmd2.Env = append(os.Environ(), "CAPMESH_TEST_LOCK_HELPER_DIR="+dir)
	if out, err := cmd2.CombinedOutput(); err != nil {
		t.Fatalf("child process after release failed: %v\n%s", err, out)
	}
}

func TestPlatformDurabilityExplicit(t *testing.T) {
	want := runtime.GOOS == "linux"
	if got := PlatformDurabilitySupported(); got != want {
		t.Fatalf("PlatformDurabilitySupported() = %v, want %v", got, want)
	}
	if PlatformDurabilityNote() == "" {
		t.Fatal("PlatformDurabilityNote() must not be empty")
	}
}
