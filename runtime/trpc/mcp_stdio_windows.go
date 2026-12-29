//go:build windows

package trpcruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sync"

	"golang.org/x/sys/windows"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

// windowsStdioToolSet is a thin Windows-only adapter around upstream
// trpc-mcp-go's StdioClient. It pins a real Windows kernel process HANDLE while
// the child process is live so Close() can verify with OS-level exit evidence
// whether an upstream trpc-mcp-go post-Wait Kill error is strictly benign.
type windowsStdioToolSet struct {
	name string
	cfg  trpcmcp.ConnectionConfig

	mu         sync.RWMutex
	client     *mcpclient.StdioClient
	procHandle windows.Handle
	tools      []tool.Tool
}

func newStdioMCPToolSet(cfg trpcmcp.ConnectionConfig, options ...trpcmcp.ToolSetOption) mcpToolSet {
	// Extract the configured toolset name via upstream NewMCPToolSet so option
	// handling stays aligned with trpc-agent-go/tool/mcp.
	probe := trpcmcp.NewMCPToolSet(cfg, options...)
	cfg.Env = maps.Clone(cfg.Env)
	return &windowsStdioToolSet{
		name: probe.Name(),
		cfg:  cfg,
	}
}

func (s *windowsStdioToolSet) Name() string {
	return s.name
}

func (s *windowsStdioToolSet) Description() string {
	return s.cfg.Description
}

func (s *windowsStdioToolSet) Tools(context.Context) []tool.Tool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]tool.Tool, len(s.tools))
	copy(out, s.tools)
	return out
}

func (s *windowsStdioToolSet) Init(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	clientInfo := s.cfg.ClientInfo
	if clientInfo.Name == "" {
		clientInfo = mcpclient.Implementation{Name: "trpc-agent-go", Version: "1.0.0"}
	}
	client, err := mcpclient.NewStdioClient(mcpclient.StdioTransportConfig{
		ServerParams: mcpclient.StdioServerParameters{
			Command: s.cfg.Command,
			Args:    append([]string(nil), s.cfg.Args...),
			Env:     maps.Clone(s.cfg.Env),
		},
		Timeout: s.cfg.Timeout,
	}, clientInfo)
	if err != nil {
		return fmt.Errorf("failed to initialize MCP tool set %q: failed to connect to MCP server: %w", s.name, err)
	}
	s.client = client

	initCtx, cancelInit := s.withTimeout(ctx)
	_, initErr := client.Initialize(initCtx, &mcpclient.InitializeRequest{})
	cancelInit()
	// Pin the kernel process handle immediately while the child is live (or
	// immediately after startProcess if Initialize timed out) to prevent PID
	// reuse from confounding exit verification on Close().
	s.trackProcessLocked(client.GetProcessID())
	if initErr != nil {
		return fmt.Errorf("failed to initialize MCP tool set %q: failed to connect to MCP server: failed to initialize MCP session: %w", s.name, initErr)
	}

	listCtx, cancelList := s.withTimeout(ctx)
	listResp, listErr := client.ListTools(listCtx, &mcpclient.ListToolsRequest{})
	cancelList()
	if listErr != nil {
		return fmt.Errorf("failed to initialize MCP tool set %q: failed to list tools from MCP server: %w", s.name, listErr)
	}

	tools := make([]tool.Tool, 0, len(listResp.Tools))
	for _, mt := range listResp.Tools {
		tools = append(tools, newWindowsStdioTool(s, mt))
	}
	s.tools = tools
	return nil
}

func (s *windowsStdioToolSet) trackProcessLocked(pid int) {
	if pid <= 0 || (s.procHandle != 0 && s.procHandle != windows.InvalidHandle) {
		return
	}
	const access = windows.SYNCHRONIZE | windows.PROCESS_QUERY_LIMITED_INFORMATION
	if h, err := windows.OpenProcess(access, false, uint32(pid)); err == nil && h != 0 && h != windows.InvalidHandle {
		s.procHandle = h
	}
}

func (s *windowsStdioToolSet) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.cfg.Timeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			return context.WithTimeout(ctx, s.cfg.Timeout)
		}
	}
	return ctx, func() {}
}

func (s *windowsStdioToolSet) Close() error {
	s.mu.Lock()
	client := s.client
	h := s.procHandle
	s.client = nil
	s.procHandle = 0
	s.mu.Unlock()

	if h != 0 && h != windows.InvalidHandle {
		defer windows.CloseHandle(h)
	}
	if client == nil {
		return nil
	}
	err := client.Close()
	if err == nil {
		return nil
	}
	proof := inspectWindowsProcessExit(h)
	if cleaned := classifyWindowsStdioCloseError(err, proof); cleaned == nil {
		return nil
	}
	return fmt.Errorf("failed to close MCP session: failed to close MCP client: %w", err)
}

func inspectWindowsProcessExit(h windows.Handle) stdioProcessExitProof {
	if h == 0 || h == windows.InvalidHandle {
		return stdioProcessExitProof{}
	}
	const stillActive = 259 // Win32 STILL_ACTIVE
	waitRes, waitErr := windows.WaitForSingleObject(h, 0)
	var code uint32
	codeErr := windows.GetExitCodeProcess(h, &code)
	exited := waitErr == nil && waitRes == windows.WAIT_OBJECT_0 && codeErr == nil && code != stillActive
	return stdioProcessExitProof{
		Tracked:  true,
		Exited:   exited,
		ExitCode: code,
	}
}

func (s *windowsStdioToolSet) callTool(ctx context.Context, name string, arguments map[string]any) (*mcpclient.CallToolResult, error) {
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		return nil, fmt.Errorf("transport is closed")
	}
	callCtx, cancel := s.withTimeout(ctx)
	defer cancel()
	req := &mcpclient.CallToolRequest{}
	req.Params.Name = name
	req.Params.Arguments = arguments
	resp, err := client.CallTool(callCtx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to call tool %s: %w", name, err)
	}
	if len(resp.Content) == 0 && resp.StructuredContent != nil {
		structuredBytes, err := json.Marshal(resp.StructuredContent)
		if err != nil {
			return nil, fmt.Errorf("marshal structured content: %w", err)
		}
		return &mcpclient.CallToolResult{
			Result:            resp.Result,
			Content:           []mcpclient.Content{mcpclient.NewTextContent(string(structuredBytes))},
			StructuredContent: resp.StructuredContent,
			IsError:           resp.IsError,
		}, nil
	}
	return resp, nil
}

type windowsMCPToolResult struct {
	Content []mcpclient.Content
	Meta    map[string]any
	IsError bool
}

func (r *windowsMCPToolResult) MarshalJSON() ([]byte, error) {
	if r == nil || len(r.Content) == 0 {
		return []byte("[]"), nil
	}
	return json.Marshal(r.Content)
}

func (r *windowsMCPToolResult) GetMeta() map[string]any {
	return r.Meta
}

func (r *windowsMCPToolResult) GetCallbackResult() any {
	return r.Content
}

func (r *windowsMCPToolResult) RetryResultError() bool {
	return r.IsError
}

type windowsStdioTool struct {
	set          *windowsStdioToolSet
	mcpToolRef   mcpclient.Tool
	inputSchema  *tool.Schema
	outputSchema *tool.Schema
}

var (
	_ tool.CallableTool     = (*windowsStdioTool)(nil)
	_ tool.MetadataProvider = (*windowsStdioTool)(nil)
)

func newWindowsStdioTool(set *windowsStdioToolSet, mt mcpclient.Tool) *windowsStdioTool {
	return &windowsStdioTool{
		set:          set,
		mcpToolRef:   mt,
		inputSchema:  convertMCPSchemaToToolSchema(mt.InputSchema),
		outputSchema: convertMCPSchemaToToolSchema(mt.OutputSchema),
	}
}

func (t *windowsStdioTool) Declaration() *tool.Declaration {
	return &tool.Declaration{
		Name:         t.mcpToolRef.Name,
		Description:  t.mcpToolRef.Description,
		InputSchema:  t.inputSchema,
		OutputSchema: t.outputSchema,
	}
}

func (t *windowsStdioTool) ToolMetadata() tool.ToolMetadata {
	if t == nil || t.mcpToolRef.Annotations == nil {
		return tool.ToolMetadata{}
	}
	ann := t.mcpToolRef.Annotations
	var md tool.ToolMetadata
	if ann.ReadOnlyHint != nil {
		md.ReadOnly = *ann.ReadOnlyHint
	}
	if ann.DestructiveHint != nil {
		md.Destructive = *ann.DestructiveHint
	}
	if ann.OpenWorldHint != nil {
		md.OpenWorld = *ann.OpenWorldHint
	}
	return md
}

func (t *windowsStdioTool) Call(ctx context.Context, jsonArgs []byte) (any, error) {
	var rawArgs map[string]any
	if len(jsonArgs) > 0 {
		if err := json.Unmarshal(jsonArgs, &rawArgs); err != nil {
			return nil, fmt.Errorf("failed to parse tool arguments: %w", err)
		}
	} else {
		rawArgs = make(map[string]any)
	}
	res, err := t.set.callTool(ctx, t.mcpToolRef.Name, rawArgs)
	if err != nil {
		return nil, err
	}
	return &windowsMCPToolResult{
		Content: res.Content,
		Meta:    res.Meta,
		IsError: res.IsError,
	}, nil
}
