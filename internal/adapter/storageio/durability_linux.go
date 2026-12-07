//go:build linux

package storageio

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// PlatformDurabilitySupported reports true on Linux where directory fsync,
// flock, and fadvise are natively supported.
func PlatformDurabilitySupported() bool {
	return true
}

// PlatformDurabilityNote returns a human-readable durability capability note.
func PlatformDurabilityNote() string {
	return "linux: flock, file/dir fsync, and posix_fadvise enabled"
}

// SyncDir fsyncs a directory descriptor to persist rename/unlink entries.
func SyncDir(dir string) error {
	d, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func lockFileExclusive(file *os.File) error {
	err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return ErrSpoolLocked
	}
	return err
}

func unlockFile(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_UN)
}

// DropPageCache advises the kernel that pages for a freshly fsynced file are
// no longer needed in page cache (useful under cgroup v1 memory limits).
func DropPageCache(file *os.File) error {
	if file == nil {
		return nil
	}
	return unix.Fadvise(int(file.Fd()), 0, 0, unix.FADV_DONTNEED)
}

// StatFS returns available bytes and free inodes for dir's mounted filesystem.
func StatFS(dir string) (FSStats, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return FSStats{}, err
	}
	bsize := uint64(st.Bsize)
	if st.Bsize < 0 {
		bsize = 0
	}
	return FSStats{
		FreeBytes:       st.Bavail * bsize,
		FreeInodes:      st.Ffree,
		InodesSupported: st.Files > 0,
	}, nil
}
