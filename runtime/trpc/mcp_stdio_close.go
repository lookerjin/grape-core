package trpcruntime

import (
	"context"
	"encoding/json"
	"strings"

	"trpc.group/trpc-go/trpc-agent-go/tool"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
)

// Temporary Windows stdio MCP compatibility layer pinned to
// trpc-agent-go@v1.13.0 + trpc-mcp-go@v0.0.21.
//
// Why this exists (verified in upstream module sources):
//  1. trpc-agent-go@v1.13.0/tool/mcp.ToolSet keeps sessionManager and client
//     unexported with no connector hook, no process getter, and no CleanEnv
//     option for stdio.
//  2. trpc-mcp-go@v0.0.21/transport_stdio.go:
//     - prepends os.Environ() unconditionally in startProcess() when Env != nil
//       (and leaves cmd.Env nil when Env is empty),
//     - cancels cmd's context before closing stdin/stdout/stderr (racing with
//       cmd.Wait()'s automatic pipe close -> "file already closed"), and
//     - calls cmd.Process.Kill() after <-t.done has already reaped the process
//       (returning "invalid argument" on Windows) and drops wrapping via "%v".
//
// Removal condition:
//   Once an upstream tagged release of trpc-mcp-go fixes post-Wait Kill /
//   pipe-close in transport_stdio.go and trpc-agent-go/tool/mcp exposes
//   CleanEnv for stdio, remove mcp_stdio_close.go, mcp_stdio_other.go, and
//   mcp_stdio_windows.go and route Windows stdio directly through
//   trpcmcp.NewMCPToolSet.

type mcpToolSet interface {
	tool.ToolSet
	Init(context.Context) error
}

const upstreamWindowsPostWaitKillCloseErr = "close errors: [failed to clean process group: invalid argument]"

// stdioProcessExitProof records OS-verified identity and exit evidence for a
// Windows stdio child handle acquired only after Initialize succeeded.
type stdioProcessExitProof struct {
	Tracked          bool
	IdentityVerified bool
	Exited           bool
	ExitCode         uint32
}

// classifyWindowsStdioCloseError treats known trpc-mcp-go@v0.0.21 post-Wait
// close artifacts on Windows as benign ONLY when production code holds a
// kernel handle whose identity (creation window + executable image) was
// verified after Initialize succeeded, the OS confirms that exact process
// exited, AND every token in "close errors: [...]" is strictly one of the
// known post-Wait artifacts. Any other error or unverified handle fails closed.
func classifyWindowsStdioCloseError(err error, proof stdioProcessExitProof) error {
	if err == nil {
		return nil
	}
	if !proof.Tracked || !proof.IdentityVerified || !proof.Exited {
		return err
	}
	msg := err.Error()
	const prefix = "close errors: ["
	if !strings.HasPrefix(msg, prefix) || !strings.HasSuffix(msg, "]") {
		return err
	}
	if !isStrictUpstreamPostWaitCloseTokens(msg[len(prefix) : len(msg)-1]) {
		return err
	}
	return nil
}

func isStrictUpstreamPostWaitCloseTokens(inner string) bool {
	if inner == "" {
		return false
	}
	const killToken = "failed to clean process group: invalid argument"
	rest := inner
	matched := 0
	for rest != "" {
		if matched > 0 {
			if rest[0] != ' ' {
				return false
			}
			rest = rest[1:]
		}
		if strings.HasPrefix(rest, killToken) {
			rest = rest[len(killToken):]
			matched++
			continue
		}
		if next, ok := consumeClosedStdioPipeToken(rest); ok {
			rest = next
			matched++
			continue
		}
		return false
	}
	return matched > 0
}

// consumeClosedStdioPipeToken matches Go's exact os.(*File).Close() message
// when cmd.Wait() already closed an os/exec pipe before transport_stdio.go
// closes it: "failed to close (stdin|stdout|stderr): close |<digits>: file already closed".
func consumeClosedStdioPipeToken(s string) (string, bool) {
	var rest string
	switch {
	case strings.HasPrefix(s, "failed to close stdin: close |"):
		rest = s[len("failed to close stdin: close |"):]
	case strings.HasPrefix(s, "failed to close stdout: close |"):
		rest = s[len("failed to close stdout: close |"):]
	case strings.HasPrefix(s, "failed to close stderr: close |"):
		rest = s[len("failed to close stderr: close |"):]
	default:
		return "", false
	}
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	if i == 0 {
		return "", false
	}
	const suffix = ": file already closed"
	if !strings.HasPrefix(rest[i:], suffix) {
		return "", false
	}
	return rest[i+len(suffix):], true
}

var windowsCoreStdioEnv = map[string]struct{}{
	"PATH":        {},
	"SYSTEMROOT":  {},
	"WINDIR":      {},
	"COMSPEC":     {},
	"PATHEXT":     {},
	"TEMP":        {},
	"TMP":         {},
	"USERPROFILE": {},
	"HOMEDRIVE":   {},
	"HOMEPATH":    {},
	"SYSTEMDRIVE": {},
}

// minimalStdioEnvWindows builds a ConnectionConfig.Env override map for Windows
// stdio MCP servers. Because upstream trpc-mcp-go prepends os.Environ() in
// startProcess() whenever Env is non-empty, mapping every non-allowlisted host
// key to "" relies on Go's os/exec dedupEnvCase(caseInsensitive=true) to drop
// those host values before CreateProcessW.
//
// Residual boundary: any env variable newly added concurrently via os.Setenv
// between this snapshot and upstream startProcess()'s os.Environ() read cannot
// be scrubbed by this temporary layer; true zero-inheritance requires upstream
// CleanEnv support.
func minimalStdioEnvWindows(hostEnv []string, allow map[string]string) map[string]string {
	out := make(map[string]string)
	seenKey := make(map[string]string)

	setCaseInsensitive := func(key, val string) {
		upper := strings.ToUpper(key)
		if prev, ok := seenKey[upper]; ok && prev != key {
			delete(out, prev)
		}
		out[key] = val
		seenKey[upper] = key
	}

	explicitUpper := make(map[string]struct{}, len(allow))
	for k := range allow {
		k = strings.TrimSpace(k)
		if k == "" || k[0] == '=' {
			continue
		}
		explicitUpper[strings.ToUpper(k)] = struct{}{}
	}

	for _, kv := range hostEnv {
		idx := strings.IndexByte(kv, '=')
		if idx <= 0 {
			continue
		}
		key := kv[:idx]
		val := kv[idx+1:]
		upper := strings.ToUpper(key)
		if _, isExplicit := explicitUpper[upper]; isExplicit {
			continue
		}
		if _, isCore := windowsCoreStdioEnv[upper]; isCore {
			setCaseInsensitive(key, val)
		} else {
			setCaseInsensitive(key, "")
		}
	}

	for k, v := range allow {
		k = strings.TrimSpace(k)
		if k == "" || k[0] == '=' {
			continue
		}
		setCaseInsensitive(k, v)
	}

	if len(out) == 0 {
		return nil
	}
	return out
}

func newMCPToolSetForConfig(cfg trpcmcp.ConnectionConfig, options ...trpcmcp.ToolSetOption) mcpToolSet {
	if cfg.Transport == "stdio" {
		return newStdioMCPToolSet(cfg, options...)
	}
	return trpcmcp.NewMCPToolSet(cfg, options...)
}

// convertMCPSchemaToToolSchema reuses tool.Schema's own JSON tags via stdlib
// json.Unmarshal, normalizing only JSON Schema array "type" fields into "anyOf"
// to match trpc-agent-go/tool/mcp/utils.go.
func convertMCPSchemaToToolSchema(mcpSchema any) *tool.Schema {
	if mcpSchema == nil {
		return nil
	}
	raw, err := json.Marshal(mcpSchema)
	if err != nil {
		return &tool.Schema{Type: "object"}
	}
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return &tool.Schema{Type: "object"}
	}
	normalizeSchemaTypeArrays(generic)
	normalized, err := json.Marshal(generic)
	if err != nil {
		return &tool.Schema{Type: "object"}
	}
	var out tool.Schema
	if err := json.Unmarshal(normalized, &out); err != nil {
		return &tool.Schema{Type: "object"}
	}
	return &out
}

func normalizeSchemaTypeArrays(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	if arr, ok := m["type"].([]any); ok {
		anyOf := make([]map[string]any, 0, len(arr))
		for _, elem := range arr {
			if s, ok := elem.(string); ok {
				anyOf = append(anyOf, map[string]any{"type": s})
			}
		}
		delete(m, "type")
		if len(anyOf) > 0 {
			m["anyOf"] = anyOf
		}
	}
	for _, key := range []string{"properties", "$defs"} {
		if sub, ok := m[key].(map[string]any); ok {
			for _, child := range sub {
				normalizeSchemaTypeArrays(child)
			}
		}
	}
	if items, ok := m["items"]; ok {
		normalizeSchemaTypeArrays(items)
	}
}
