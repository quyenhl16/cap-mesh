//go:build windows

package capture

import "os"

func signalDumpcapGraceful(process *os.Process) {
	if process == nil {
		return
	}
	if err := process.Signal(os.Interrupt); err != nil {
		_ = process.Kill()
	}
}
