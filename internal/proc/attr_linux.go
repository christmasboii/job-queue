package proc

import "syscall"

func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Pdeathsig: syscall.SIGKILL,
		// A terminal's Ctrl-C goes to the whole foreground group; the parent
		// alone decides when children stop.
		Setpgid: true,
	}
}
