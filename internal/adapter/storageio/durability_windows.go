//go:build windows

package storageio

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// PlatformDurabilitySupported reports false on Windows because POSIX directory
// fsync semantics are unavailable; production durability requires Linux.
func PlatformDurabilitySupported() bool {
	return false
}

// PlatformDurabilityNote explains Windows durability limitations explicitly.
func PlatformDurabilityNote() string {
	return "windows: file sync and LockFileEx active, but POSIX directory fsync and fadvise are unsupported (production requires Linux)"
}

// SyncDir is a no-op on Windows; PlatformDurabilitySupported() returns false so
// callers do not misreport directory-entry durability.
func SyncDir(string) error {
	return nil
}

func lockFileExclusive(file *os.File) error {
	var overlapped windows.Overlapped
	err := windows.LockFileEx(
		windows.Handle(file.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&overlapped,
	)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return ErrSpoolLocked
	}
	return err
}

func unlockFile(file *os.File) error {
	var overlapped windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, &overlapped)
}

// DropPageCache is unsupported on Windows and returns nil.
func DropPageCache(*os.File) error {
	return nil
}

// StatFS returns available free bytes for the caller on Windows. POSIX inode
// counts are not exposed (InodesSupported == false).
func StatFS(dir string) (FSStats, error) {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return FSStats{}, err
	}
	var freeAvail, totalBytes, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeAvail, &totalBytes, &totalFree); err != nil {
		return FSStats{}, err
	}
	return FSStats{
		FreeBytes:       freeAvail,
		InodesSupported: false,
	}, nil
}
