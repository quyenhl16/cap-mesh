//go:build !windows

package capture

import (
	"os"
	"syscall"
)

func signalDumpcapGraceful(process *os.Process) {
	if process == nil {
		return
	}
	_ = process.Signal(syscall.SIGINT)
}
