package trpcruntime

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	"trpc.group/trpc-go/trpc-agent-go/tool"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
)

// mcpToolSet is the minimal interface satisfied by upstream *trpcmcp.ToolSet
// and the thin Windows stdio adapter around trpc-mcp-go's StdioClient.
type mcpToolSet interface {
	tool.ToolSet
	Init(context.Context) error
}

// upstreamWindowsPostWaitKillCloseErr is the exact error string returned by
// trpc-mcp-go@v0.0.21 transport_stdio.go when its close() waits on <-t.done
// (after cmd.Wait has already finished and released the Windows process handle)
// and then unconditionally invokes cmd.Process.Kill().
const upstreamWindowsPostWaitKillCloseErr = "close errors: [failed to clean process group: invalid argument]"

// stdioProcessExitProof records OS-verified lifecycle evidence for a tracked
// stdio child process handle acquired while the process was live.
type stdioProcessExitProof struct {
	Tracked  bool
	Exited   bool
	ExitCode uint32
}

// windowsPostWaitCloseTokenRe strictly matches the inner "[...]" slice printed
// by trpc-mcp-go@v0.0.21 transport_stdio.go ("close errors: %v") when EVERY
// collected error is solely a post-Wait artifact caused by upstream cancelling
// cmd's context before closing pipes and unconditionally calling Process.Kill()
// after <-t.done has already reaped the process:
//   - "failed to close (stdin|stdout|stderr): close <pipe>: file already closed"
//     (cmd.Wait() closes StdoutPipe/StderrPipe/StdinPipe before transport.close())
//   - "failed to clean process group: invalid argument"
//     (cmd.Process.Kill() after cmd.Wait() released the Windows process handle)
var windowsPostWaitCloseTokenRe = regexp.MustCompile(
	`^(?:failed to close (?:stdin|stdout|stderr): close [^:\[\]]+: file already closed|failed to clean process group: invalid argument)(?: (?:failed to close (?:stdin|stdout|stderr): close [^:\[\]]+: file already closed|failed to clean process group: invalid argument))*$`,
)

// classifyWindowsStdioCloseError treats upstream trpc-mcp-go post-Wait close
// artifacts on Windows as benign ONLY when production code holds real OS
// process-handle proof that the tracked child process has already exited AND
// every item in "close errors: [...]" is strictly a post-Wait artifact.
// In all other cases it returns err unchanged (fail closed).
func classifyWindowsStdioCloseError(err error, proof stdioProcessExitProof) error {
	if err == nil {
		return nil
	}
	if !proof.Tracked || !proof.Exited {
		return err
	}
	msg := err.Error()
	const prefix = "close errors: ["
	if !strings.HasPrefix(msg, prefix) || !strings.HasSuffix(msg, "]") {
		return err
	}
	inner := msg[len(prefix) : len(msg)-1]
	if !windowsPostWaitCloseTokenRe.MatchString(inner) {
		return err
	}
	return nil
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

// minimalStdioEnvWindows builds a ConnectionConfig.Env map for Windows stdio
// MCP servers. Upstream trpc-mcp-go prepends os.Environ() whenever Env is
// non-empty and leaves cmd.Env nil when Env is empty. Go's os/exec
// dedupEnvCase(caseInsensitive=true) keeps the last entry for each key before
// calling CreateProcessW, so explicitly mapping every non-allowlisted host env
// key to "" scrubs its secret value before the child process is created.
func minimalStdioEnvWindows(hostEnv []string, allow map[string]string) map[string]string {
	out := make(map[string]string)
	seenKey := make(map[string]string) // UPPER -> actual key stored in out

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
			// Skip malformed entries and Windows per-drive pseudo-vars (=C:=...).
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

func convertMCPSchemaToToolSchema(mcpSchema any) *tool.Schema {
	if mcpSchema == nil {
		return nil
	}
	schemaBytes, err := json.Marshal(mcpSchema)
	if err != nil {
		return &tool.Schema{Type: "object"}
	}
	var schemaMap map[string]any
	if err := json.Unmarshal(schemaBytes, &schemaMap); err != nil {
		return &tool.Schema{Type: "object"}
	}
	return decodeToolSchemaMap(schemaMap)
}

func decodeToolSchemaMap(schemaMap map[string]any) *tool.Schema {
	schema := &tool.Schema{}
	switch typed := schemaMap["type"].(type) {
	case string:
		schema.Type = typed
	case []any:
		for _, value := range typed {
			if name, ok := value.(string); ok {
				schema.AnyOf = append(schema.AnyOf, &tool.Schema{Type: name})
			}
		}
	}
	if desc, ok := schemaMap["description"].(string); ok {
		schema.Description = desc
	}
	if pattern, ok := schemaMap["pattern"].(string); ok {
		schema.Pattern = pattern
	}
	if def, exists := schemaMap["default"]; exists {
		schema.Default = def
	}
	if enumArr, ok := schemaMap["enum"].([]any); ok {
		schema.Enum = enumArr
	}
	if props, ok := schemaMap["properties"].(map[string]any); ok {
		schema.Properties = make(map[string]*tool.Schema, len(props))
		for name, raw := range props {
			if propMap, ok := raw.(map[string]any); ok {
				schema.Properties[name] = decodeToolSchemaMap(propMap)
			}
		}
	}
	if reqs, ok := schemaMap["required"].([]any); ok {
		required := make([]string, 0, len(reqs))
		for _, raw := range reqs {
			if s, ok := raw.(string); ok {
				required = append(required, s)
			}
		}
		schema.Required = required
	}
	if itemsMap, ok := schemaMap["items"].(map[string]any); ok {
		schema.Items = decodeToolSchemaMap(itemsMap)
	}
	if addProps, exists := schemaMap["additionalProperties"]; exists {
		schema.AdditionalProperties = addProps
	}
	if ref, ok := schemaMap["$ref"].(string); ok {
		schema.Ref = ref
	}
	if defs, ok := schemaMap["$defs"].(map[string]any); ok {
		schema.Defs = make(map[string]*tool.Schema, len(defs))
		for name, raw := range defs {
			if defMap, ok := raw.(map[string]any); ok {
				schema.Defs[name] = decodeToolSchemaMap(defMap)
			}
		}
	}
	return schema
}
