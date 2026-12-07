//go:build !linux && !windows

package storageio

import "os"

// PlatformDurabilitySupported reports false on non-Linux platforms where Linux
// flock/dir-fsync durability is not verified.
func PlatformDurabilitySupported() bool {
	return false
}

// PlatformDurabilityNote explains non-Linux durability limitations explicitly.
func PlatformDurabilityNote() string {
	return "non-linux: file sync active, but Linux flock/dir-fsync/fadvise durability is unsupported"
}

// SyncDir is a no-op on unsupported platforms; see PlatformDurabilitySupported.
func SyncDir(string) error {
	return nil
}

func lockFileExclusive(*os.File) error {
	return nil
}

func unlockFile(*os.File) error {
	return nil
}

// DropPageCache is unsupported on this platform and returns nil.
func DropPageCache(*os.File) error {
	return nil
}

// StatFS is unsupported on this platform.
func StatFS(string) (FSStats, error) {
	return FSStats{}, ErrStatFSUnsupported
}
