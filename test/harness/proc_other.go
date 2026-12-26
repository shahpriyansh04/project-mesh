//go:build !linux

package harness

import "os/exec"

// dieWithParent has no portable equivalent. Cleanups still stop every node.
func dieWithParent(*exec.Cmd) {}
