//go:build linux

package dolt

import (
	"os/exec"
	"syscall"
)

// The CLI pull mutates a shared working set while its parent holds the SQL
// publication lock. Kill it if the parent dies before the child exits.
func bindPullChild(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
