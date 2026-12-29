package trpcruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/lookerjin/grape-core/agent"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	agenttool "trpc.group/trpc-go/trpc-agent-go/tool/agent"
	skilltool "trpc.group/trpc-go/trpc-agent-go/tool/skill"
)

// toolPermission is the only tool authorization decision. tRPC calls it
// after BeforeTool callbacks and before the tool runs. Shell hooks and
// stdio process launch are not decided here.
func (rt *Runtime) toolPermission(ctx context.Context, req *tool.PermissionRequest) (tool.PermissionDecision, error) {
	if rt == nil || req == nil {
		return tool.DenyPermission("missing permission request"), nil
	}
	if st := stateFrom(ctx); st != nil {
		if st.nativeWriteFailed.Load() {
			return tool.DenyPermission("native session persistence failed"), nil
		}
		if _, direct := req.Tool.(*hostMCPTool); !direct && st.consumeMCPApproval(ctx, req) {
			return tool.AllowPermission(), nil
		}
	}
	item := req.Tool
	t, isAdapted := adapted(item)
	if isAdapted && t.trusted {
		return tool.AllowPermission(), nil
	}
	name := req.ToolName
	if name == "" && item != nil && item.Declaration() != nil {
		name = item.Declaration().Name
	}
	if _, ok := item.(tool.CallableTool); !ok {
		rt.recordDecision(ctx, approvalMeta{kind: "side_effect", detail: name, toolName: name, toolCallID: req.ToolCallID}, false, "tool is not callable", "")
		return tool.DenyPermission("tool is not callable"), nil
	}
	kind := rt.toolKind(ctx, item, name)
	detail, path := approvalTarget(name, req.Arguments)
	if isAdapted && t.managedFile != "" {
		if err := rt.authorizeManagedFile(ctx, req, t, kind, detail, path); err != nil {
			return tool.DenyPermission(err.Error()), nil
		}
		return tool.AllowPermission(), nil
	}
	if err := rt.authorize(ctx, approvalMeta{kind: kind, detail: detail, path: path, toolName: name, toolCallID: req.ToolCallID}); err != nil {
		return tool.DenyPermission(err.Error()), nil
	}
	return tool.AllowPermission(), nil
}

// approvalTarget recovers the argv or file path the decider used to see.
// The tool name remains the detail when the arguments do not carry either.
func approvalTarget(name string, args []byte) (detail, path string) {
	detail = name
	if len(args) == 0 {
		return detail, ""
	}
	var body struct {
		Argv     []string `json:"argv"`
		FileName string   `json:"file_name"`
		Root     string   `json:"root"`
		Skill    string   `json:"skill"`
		Command  string   `json:"command"`
	}
	if err := json.Unmarshal(args, &body); err != nil {
		return detail, ""
	}
	if len(body.Argv) > 0 {
		return strings.Join(body.Argv, " "), ""
	}
	if body.Command != "" {
		if body.Skill != "" {
			return body.Skill + ": " + body.Command, ""
		}
		return body.Command, ""
	}
	if body.FileName != "" {
		if body.Root != "" {
			return name, filepath.Join(body.Root, body.FileName)
		}
		return body.FileName, body.FileName
	}
	return detail, ""
}

// isGrapeRead reports grape's own read types. A same-sized foreign tool
// does not qualify, and neither does a caller Original wrapper.
func isGrapeRead(item tool.Tool) bool {
	if t, ok := adapted(item); ok {
		return t.kind == "read"
	}
	switch t := item.(type) {
	case *hostMCPTool:
		return t != nil && t.kind == "read"
	case *skilltool.LoadTool, *skilltool.ListDocsTool, *skilltool.SelectDocsTool:
		return true
	default:
		return false
	}
}

func (rt *Runtime) toolKind(ctx context.Context, item tool.Tool, name string) string {
	inv, _ := trpcagent.InvocationFromContext(ctx)
	agentName := ""
	if inv != nil {
		agentName = inv.AgentName
	}
	if rt.allowNestedRead(agentName, name) {
		return "read"
	}
	if t, ok := adapted(item); ok {
		return t.kind
	}
	if isGrapeRead(item) {
		return "read"
	}
	switch item.(type) {
	case *hostMCPTool:
		return "write"
	case *agenttool.Tool:
		return "side_effect"
	default:
		return "side_effect"
	}
}

func rejectRawAgentTool(item tool.Tool) error {
	if item == nil {
		return nil
	}
	if _, ok := item.(tool.CallableTool); !ok {
		return agent.Invalid("tool", fmt.Errorf("untrusted tools must implement Call"))
	}
	if _, ok := item.(*agenttool.Tool); ok {
		if err := rejectReservedTool(item); err != nil {
			return err
		}
		return agent.Invalid("tool", fmt.Errorf("a raw agent tool requires ToolSpec.Trusted; register child agents through Options.Subagents"))
	}
	return nil
}
