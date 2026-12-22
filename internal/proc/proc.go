// Package proc runs copies of the current binary as child processes that cannot
// outlive it.
package proc

import (
	"os"
	"os/exec"
	"runtime"
	"syscall"
)

// The kernel sends a child its parent-death signal when the parent *thread*
// exits, and Go may end threads at any time. Pinning the main goroutine to the
// main thread, which lasts as long as the process, makes that signal mean what
// it should. Start must therefore be called from the main goroutine.
func init() { runtime.LockOSThread() }

type Child struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// Start re-executes this binary with args. Its stderr is shared.
func Start(args ...string) (*Child, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(exe, args...)
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = sysProcAttr()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	c := &Child{cmd: cmd, done: make(chan struct{})}
	go func() {
		cmd.Wait()
		close(c.done)
	}()
	return c, nil
}

func (c *Child) Signal(sig syscall.Signal) error { return c.cmd.Process.Signal(sig) }

// Done is closed once the process has exited and been reaped.
func (c *Child) Done() <-chan struct{} { return c.done }

// Kill sends SIGKILL, which also works on a stopped process, and waits.
func (c *Child) Kill() {
	c.cmd.Process.Kill()
	<-c.done
}

// ExitCode is valid after Done; -1 means a signal ended the process.
func (c *Child) ExitCode() int { return c.cmd.ProcessState.ExitCode() }
