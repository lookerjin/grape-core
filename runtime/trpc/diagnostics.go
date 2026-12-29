package trpcruntime

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/lookerjin/grape-core/agent"
	"go.uber.org/zap"
	a2alog "trpc.group/trpc-go/trpc-a2a-go/log"
	trpclog "trpc.group/trpc-go/trpc-agent-go/log"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

// DiagnosticsMode controls process-wide console diagnostics emitted by the
// underlying tRPC runtime packages.
type DiagnosticsMode string

const (
	// DiagnosticsDefault preserves the upstream tRPC default loggers unchanged.
	DiagnosticsDefault DiagnosticsMode = "default"
	// DiagnosticsQuiet silences console output from the upstream tRPC default
	// loggers while preserving Fatal/Fatalf exit semantics.
	DiagnosticsQuiet DiagnosticsMode = "quiet"
)

// ErrDiagnosticsConflict indicates an attempt to change the process-wide tRPC
// diagnostics mode after it has already been configured or locked by New.
var ErrDiagnosticsConflict = errors.New("diagnostics policy conflict")

var (
	diagnosticsMu     sync.Mutex
	diagnosticsLocked atomic.Bool
	diagnosticsMode   = DiagnosticsDefault
	diagnosticsByHost bool
)

// ConfigureDiagnostics sets the process-wide diagnostics mode for the
// underlying tRPC runtime packages (trpc-agent-go Default and ContextDefault,
// trpc-a2a-go Default, and trpc-mcp-go default logger).
//
// Callers must invoke ConfigureDiagnostics during process startup before the
// first call to New and before any concurrent tRPC or SDK logging begins,
// because upstream default logger globals are unsynchronized.
//
// Calling ConfigureDiagnostics again with the same mode is a no-op and does
// not mutate active loggers. Calling it with a different mode—or after the
// first New has locked the default mode—returns an error wrapping both
// agent.ErrInvalidConfig and ErrDiagnosticsConflict without modifying active
// loggers. Failed New calls and Runtime.Close never reset process-wide
// diagnostics state.
func ConfigureDiagnostics(mode DiagnosticsMode) error {
	switch mode {
	case DiagnosticsDefault, DiagnosticsQuiet:
	default:
		return agent.Invalid("diagnostics", fmt.Errorf("unknown mode %q", mode))
	}

	diagnosticsMu.Lock()
	defer diagnosticsMu.Unlock()

	if diagnosticsLocked.Load() {
		if diagnosticsMode == mode {
			return nil
		}
		if diagnosticsByHost {
			return agent.Invalid("diagnostics", fmt.Errorf("%w: already configured as %q, cannot change to %q", ErrDiagnosticsConflict, diagnosticsMode, mode))
		}
		return agent.Invalid("diagnostics", fmt.Errorf("%w: runtime already initialized with %q, cannot change to %q", ErrDiagnosticsConflict, diagnosticsMode, mode))
	}

	if mode == DiagnosticsQuiet {
		nop := zap.NewNop().Sugar()
		trpclog.Default = nop
		trpclog.ContextDefault = nop
		a2alog.Default = nop
		mcpclient.SetDefaultLogger(nop)
	}
	diagnosticsMode = mode
	diagnosticsByHost = true
	diagnosticsLocked.Store(true)
	return nil
}

// freezeDiagnosticsDefault locks the process-wide diagnostics mode to
// DiagnosticsDefault on the first New call if the host has not already
// configured a mode. It never mutates upstream loggers or resets an existing
// policy.
func freezeDiagnosticsDefault() {
	if diagnosticsLocked.Load() {
		return
	}
	diagnosticsMu.Lock()
	defer diagnosticsMu.Unlock()
	if diagnosticsLocked.Load() {
		return
	}
	diagnosticsMode = DiagnosticsDefault
	diagnosticsByHost = false
	diagnosticsLocked.Store(true)
}
