package trpcruntime

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/mockmodel"
)

func TestRuntimeStartupFailureReleasesEvolutionAndDirectory(t *testing.T) {
	workerCount := func() int {
		var stack bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stack, 2); err != nil {
			t.Fatal(err)
		}
		return strings.Count(stack.String(), "/evolution.(*worker).")
	}
	before := workerCount()
	cfg := quietConfig(t)
	cfg.Session.Path = filepath.Join(t.TempDir(), "session.db")
	cfg.Evolution.Enabled = true
	cfg.Evolution.Root = t.TempDir()
	granted := t.TempDir()
	cfg.Workspace.ExtraRoots = []string{granted, filepath.Join(granted, "missing")}
	opts := Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("lifecycle", mockmodel.Echo)}
	if rt, err := New(opts); rt != nil || !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected failure after opening the first root, got %v", err)
	}
	if got := workerCount(); got != before {
		t.Fatalf("constructor left Evolution workers: before=%d after=%d", before, got)
	}
	if fds, err := os.ReadDir("/proc/self/fd"); err == nil {
		for _, fd := range fds {
			target, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
			if err == nil && (target == granted || target == cfg.Session.Path) {
				t.Errorf("constructor did not close %s", target)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	opts.StartupContext = ctx
	if rt, err := New(opts); rt != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled constructor returned %v", err)
	}
}
