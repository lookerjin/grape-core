package trpcruntime

import (
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func waitProcessExited(t *testing.T, pid int) {
	t.Helper()
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	// The fixture reported its own positive PID. If cleanup already released
	// the last process handle, this PID is no longer valid (as in gopsutil PidExists).
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return
	}
	if err != nil {
		t.Fatalf("open stdio MCP pid %d: %v", pid, err)
	}
	defer windows.CloseHandle(h)
	event, err := windows.WaitForSingleObject(h, uint32((2 * time.Second).Milliseconds()))
	if err != nil {
		t.Fatalf("wait for stdio MCP pid %d: %v", pid, err)
	}
	switch event {
	case windows.WAIT_OBJECT_0:
		return
	case uint32(windows.WAIT_TIMEOUT):
		t.Fatalf("stdio MCP process pid %d is still alive after startup failure cleanup", pid)
	default:
		t.Fatalf("unexpected wait result for stdio MCP pid %d: %d", pid, event)
	}
}
