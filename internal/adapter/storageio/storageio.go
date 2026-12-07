package storageio

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	// LockFileName is the exclusive process-lifetime spool lock placed at the
	// record root directory. It is intentionally never unlinked on release to
	// avoid inode-replacement races under POSIX flock.
	LockFileName = ".capmesh-spool.lock"
)

// ErrSpoolLocked reports that another live process or manager instance holds
// exclusive ownership of the recording root directory.
var ErrSpoolLocked = errors.New("spool root is already locked by another writer")

// ErrStatFSUnsupported indicates that filesystem free-space stats are not
// natively available on the current OS without a FileOps.StatFS hook.
var ErrStatFSUnsupported = errors.New("filesystem statfs is unsupported on this platform")

// FSStats captures available bytes and inodes for the spool filesystem.
type FSStats struct {
	FreeBytes       uint64
	FreeInodes      uint64
	InodesSupported bool
}

// FileOps provides injectable filesystem primitives used by recording and
// logrecording adapters so unit tests can inject faults at every durability
// boundary without mutating package globals. A nil receiver or nil field uses
// the real OS implementation.
type FileOps struct {
	SyncFile        func(*os.File) error
	CloseFile       func(*os.File) error
	Rename          func(oldpath, newpath string) error
	SyncDir         func(dir string) error
	Remove          func(path string) error
	RemoveAll       func(path string) error
	WriteFileAtomic func(path string, data []byte, perm os.FileMode) error
	DropPageCache   func(*os.File) error
	StatFS          func(dir string) (FSStats, error)
}

func (o *FileOps) syncFile(file *os.File) error {
	if o != nil && o.SyncFile != nil {
		return o.SyncFile(file)
	}
	return file.Sync()
}

func (o *FileOps) closeFile(file *os.File) error {
	if o != nil && o.CloseFile != nil {
		return o.CloseFile(file)
	}
	return file.Close()
}

// RenameFile invokes Rename with fallback to os.Rename.
func (o *FileOps) RenameFile(oldpath, newpath string) error {
	if o != nil && o.Rename != nil {
		return o.Rename(oldpath, newpath)
	}
	return os.Rename(oldpath, newpath)
}

// SyncFileHandle invokes SyncFile with fallback to file.Sync.
func (o *FileOps) SyncFileHandle(file *os.File) error {
	return o.syncFile(file)
}

// CloseFileHandle invokes CloseFile with fallback to file.Close.
func (o *FileOps) CloseFileHandle(file *os.File) error {
	return o.closeFile(file)
}

// SyncDirectory invokes SyncDir with fallback to the platform SyncDir.
func (o *FileOps) SyncDirectory(dir string) error {
	if o != nil && o.SyncDir != nil {
		return o.SyncDir(dir)
	}
	return SyncDir(dir)
}

// RemoveFile invokes Remove with fallback to os.Remove.
func (o *FileOps) RemoveFile(path string) error {
	if o != nil && o.Remove != nil {
		return o.Remove(path)
	}
	return os.Remove(path)
}

// RemoveTree invokes RemoveAll with fallback to os.RemoveAll.
func (o *FileOps) RemoveTree(path string) error {
	if o != nil && o.RemoveAll != nil {
		return o.RemoveAll(path)
	}
	return os.RemoveAll(path)
}

// DropFilePageCache invokes DropPageCache with fallback to platform fadvise.
func (o *FileOps) DropFilePageCache(file *os.File) error {
	if o != nil && o.DropPageCache != nil {
		return o.DropPageCache(file)
	}
	return DropPageCache(file)
}

// StatFilesystem invokes StatFS with fallback to the platform StatFS.
func (o *FileOps) StatFilesystem(dir string) (FSStats, error) {
	if o != nil && o.StatFS != nil {
		return o.StatFS(dir)
	}
	return StatFS(dir)
}

// WriteAtomic writes data to a sibling temp file, fsyncs it, closes it,
// atomically replaces path via rename (never removing the previous good file
// beforehand), and fsyncs the parent directory on Linux.
func (o *FileOps) WriteAtomic(path string, data []byte, perm os.FileMode) error {
	if o != nil && o.WriteFileAtomic != nil {
		return o.WriteFileAtomic(path, data, perm)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", filepath.Base(path), err)
	}
	tmpPath := tmp.Name()
	closed := false
	committed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		return fmt.Errorf("chmod temp file for %s: %w", filepath.Base(path), err)
	}
	n, err := tmp.Write(data)
	if err != nil {
		return fmt.Errorf("write temp file for %s: %w", filepath.Base(path), err)
	}
	if n != len(data) {
		return fmt.Errorf("short write temp file for %s: wrote %d of %d bytes", filepath.Base(path), n, len(data))
	}
	if err := o.syncFile(tmp); err != nil {
		return fmt.Errorf("sync temp file for %s: %w", filepath.Base(path), err)
	}
	closed = true
	if err := o.closeFile(tmp); err != nil {
		return fmt.Errorf("close temp file for %s: %w", filepath.Base(path), err)
	}
	if err := o.RenameFile(tmpPath, path); err != nil {
		return fmt.Errorf("replace %s: %w", filepath.Base(path), err)
	}
	committed = true
	if err := o.SyncDirectory(dir); err != nil {
		return fmt.Errorf("sync directory for %s: %w", filepath.Base(path), err)
	}
	return nil
}

// WriteJSONAtomic marshals value as compact JSON with a trailing newline and
// commits it via WriteAtomic.
func (o *FileOps) WriteJSONAtomic(path string, value any, perm os.FileMode) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encode %s: %w", filepath.Base(path), err)
	}
	return o.WriteAtomic(path, append(data, '\n'), perm)
}

// RemoveDurable removes path (ignoring os.ErrNotExist) and fsyncs its parent
// directory when a removal occurred.
func (o *FileOps) RemoveDurable(path string) error {
	err := o.RemoveFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return o.SyncDirectory(filepath.Dir(path))
}

// WriteFileAtomic commits data atomically using default OS primitives.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	return (*FileOps)(nil).WriteAtomic(path, data, perm)
}

// WriteJSONAtomic commits compact JSON atomically using default OS primitives.
func WriteJSONAtomic(path string, value any, perm os.FileMode) error {
	return (*FileOps)(nil).WriteJSONAtomic(path, value, perm)
}

// RemoveDurable removes path (if present) and fsyncs its parent directory.
func RemoveDurable(path string) error {
	return (*FileOps)(nil).RemoveDurable(path)
}

var (
	spoolLocksMu sync.Mutex
	spoolLocks   = make(map[string]struct{})
)

// SpoolLock represents exclusive ownership over a CapMesh record root.
type SpoolLock struct {
	mu       sync.Mutex
	key      string
	lockPath string
	file     *os.File
	closed   bool
}

type lockInfo struct {
	PID        int       `json:"pid"`
	AcquiredAt time.Time `json:"acquired_at"`
}

// AcquireSpoolLock obtains both an in-process guard and a non-blocking OS-level
// exclusive lock on <rootDir>/.capmesh-spool.lock.
func AcquireSpoolLock(rootDir string) (*SpoolLock, error) {
	if rootDir == "" {
		return nil, errors.New("spool root directory is required")
	}
	abs, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("resolve spool root: %w", err)
	}
	if err := os.MkdirAll(abs, 0o750); err != nil {
		return nil, fmt.Errorf("create spool root: %w", err)
	}
	key := filepath.Clean(abs)
	if resolved, evalErr := filepath.EvalSymlinks(key); evalErr == nil {
		key = filepath.Clean(resolved)
	}

	spoolLocksMu.Lock()
	if _, exists := spoolLocks[key]; exists {
		spoolLocksMu.Unlock()
		return nil, fmt.Errorf("%w: %s (already held in this process)", ErrSpoolLocked, abs)
	}
	spoolLocks[key] = struct{}{}
	spoolLocksMu.Unlock()

	releaseInProc := func() {
		spoolLocksMu.Lock()
		delete(spoolLocks, key)
		spoolLocksMu.Unlock()
	}

	lockPath := filepath.Join(abs, LockFileName)
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		releaseInProc()
		return nil, fmt.Errorf("open spool lock %s: %w", lockPath, err)
	}
	if err := lockFileExclusive(file); err != nil {
		_ = file.Close()
		releaseInProc()
		if errors.Is(err, ErrSpoolLocked) {
			return nil, fmt.Errorf("%w: %s", ErrSpoolLocked, lockPath)
		}
		return nil, fmt.Errorf("acquire spool lock %s: %w", lockPath, err)
	}
	if payload, mErr := json.Marshal(lockInfo{PID: os.Getpid(), AcquiredAt: time.Now().UTC()}); mErr == nil {
		_ = file.Truncate(0)
		_, _ = file.WriteAt(append(payload, '\n'), 0)
		_ = file.Sync()
	}
	_ = SyncDir(abs)
	return &SpoolLock{key: key, lockPath: lockPath, file: file}, nil
}

// Path returns the filesystem path of the lock file.
func (l *SpoolLock) Path() string {
	if l == nil {
		return ""
	}
	return l.lockPath
}

// Close releases the OS-level lock and in-process ownership. Calling Close more
// than once is a no-op.
func (l *SpoolLock) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	file := l.file
	key := l.key
	l.file = nil
	l.mu.Unlock()

	var err error
	if file != nil {
		unlockErr := unlockFile(file)
		closeErr := file.Close()
		err = errors.Join(unlockErr, closeErr)
	}
	spoolLocksMu.Lock()
	delete(spoolLocks, key)
	spoolLocksMu.Unlock()
	return err
}
