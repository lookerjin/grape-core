//go:build unix

package trpcruntime

import (
	"errors"
	"syscall"
	"testing"
	"time"
)

func waitProcessExited(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if err != nil {
			t.Fatalf("check stdio MCP pid %d: %v", pid, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("stdio MCP process pid %d is still alive after startup failure cleanup", pid)
}
