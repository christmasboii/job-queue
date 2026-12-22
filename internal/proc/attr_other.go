//go:build unix && !linux

package proc

import "syscall"

// Only Linux has a parent-death signal. Elsewhere a parent killed with SIGKILL
// can leave children behind.
func sysProcAttr() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }
