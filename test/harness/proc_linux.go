package harness

import (
	"os/exec"
	"syscall"
)

// dieWithParent makes the kernel kill the node if the test process dies
// without running its cleanups, for example on a test timeout.
func dieWithParent(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
