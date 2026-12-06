//go:build !linux

package dolt

import "os/exec"

// On platforms without Linux's parent-death signal the pull child relies on
// exec.CommandContext cancellation.
func bindPullChild(_ *exec.Cmd) {}
