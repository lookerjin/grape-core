//go:build windows

package trpcruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/windows"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

// windowsStdioToolSet is a temporary Windows-only stdio adapter around upstream
// trpc-mcp-go's StdioClient (see mcp_stdio_close.go for rationale and removal
// condition). It pins and identity-verifies a kernel process HANDLE only after
// Initialize succeeds, and closes fail-closed whenever identity or exit cannot
// be proven.
type windowsStdioToolSet struct {
	name string
	cfg  trpcmcp.ConnectionConfig

	mu               sync.RWMutex
	client           *mcpclient.StdioClient
	procHandle       windows.Handle
	identityVerified bool
	tools            []tool.Tool
}

func newStdioMCPToolSet(cfg trpcmcp.ConnectionConfig, options ...trpcmcp.ToolSetOption) mcpToolSet {
	probe := trpcmcp.NewMCPToolSet(cfg, options...)
	cfg.Env = maps.Clone(cfg.Env)
	return &windowsStdioToolSet{name: probe.Name(), cfg: cfg}
}

func (s *windowsStdioToolSet) Name() string        { return s.name }
func (s *windowsStdioToolSet) Description() string { return s.cfg.Description }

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

	launchStart := time.Now()
	initCtx, cancelInit := s.withTimeout(ctx)
	_, initErr := client.Initialize(initCtx, &mcpclient.InitializeRequest{})
	cancelInit()
	launchEnd := time.Now()
	if initErr != nil {
		// Do not open or trust a PID handle when Initialize failed: the child
		// may have exited early and had its PID reused. Close fails closed.
		return fmt.Errorf("failed to initialize MCP tool set %q: failed to connect to MCP server: failed to initialize MCP session: %w", s.name, initErr)
	}
	s.trackVerifiedProcessLocked(client.GetProcessID(), launchStart, launchEnd)

	listCtx, cancelList := s.withTimeout(ctx)
	listResp, listErr := client.ListTools(listCtx, &mcpclient.ListToolsRequest{})
	cancelList()
	if listErr != nil {
		return fmt.Errorf("failed to initialize MCP tool set %q: failed to list tools from MCP server: %w", s.name, listErr)
	}

	tools := make([]tool.Tool, 0, len(listResp.Tools))
	for _, mt := range listResp.Tools {
		tools = append(tools, &windowsStdioTool{
			set:          s,
			mcpToolRef:   mt,
			inputSchema:  convertMCPSchemaToToolSchema(mt.InputSchema),
			outputSchema: convertMCPSchemaToToolSchema(mt.OutputSchema),
		})
	}
	s.tools = tools
	return nil
}

func (s *windowsStdioToolSet) trackVerifiedProcessLocked(pid int, launchStart, launchEnd time.Time) {
	if pid <= 0 || (s.procHandle != 0 && s.procHandle != windows.InvalidHandle) {
		return
	}
	wantExe, ok := resolveExpectedExecutable(s.cfg.Command)
	if !ok {
		return
	}
	const access = windows.SYNCHRONIZE | windows.PROCESS_QUERY_LIMITED_INFORMATION
	h, err := windows.OpenProcess(access, false, uint32(pid))
	if err != nil || h == 0 || h == windows.InvalidHandle {
		return
	}
	if !verifyWindowsProcessIdentity(h, wantExe, launchStart, launchEnd) {
		_ = windows.CloseHandle(h)
		return
	}
	s.procHandle = h
	s.identityVerified = true
}

func resolveExpectedExecutable(command string) (string, bool) {
	if strings.TrimSpace(command) == "" {
		return "", false
	}
	resolved, err := exec.LookPath(command)
	if err != nil {
		resolved = command
	}
	abs, err := filepath.Abs(resolved)
	if err != nil {
		return "", false
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		abs = eval
	}
	return filepath.Clean(abs), true
}

func verifyWindowsProcessIdentity(h windows.Handle, wantExe string, launchStart, launchEnd time.Time) bool {
	var creation, exitTime, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exitTime, &kernel, &user); err != nil {
		return false
	}
	createdAt := time.Unix(0, creation.Nanoseconds())
	const skew = 2 * time.Second
	if createdAt.Before(launchStart.Add(-skew)) || createdAt.After(launchEnd.Add(skew)) {
		return false
	}
	buf := make([]uint16, windows.MAX_LONG_PATH)
	size := uint32(len(buf))
	if err := windows.QueryFullProcessImageName(h, 0, &buf[0], &size); err != nil || size == 0 {
		return false
	}
	actual := windows.UTF16ToString(buf[:size])
	if eval, err := filepath.EvalSymlinks(actual); err == nil {
		actual = eval
	}
	return strings.EqualFold(filepath.Clean(actual), wantExe)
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
	verified := s.identityVerified
	s.client = nil
	s.procHandle = 0
	s.identityVerified = false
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
	proof := inspectWindowsProcessExit(h, verified)
	if classifyWindowsStdioCloseError(err, proof) == nil {
		return nil
	}
	return fmt.Errorf("failed to close MCP session: failed to close MCP client: %w", err)
}

func inspectWindowsProcessExit(h windows.Handle, identityVerified bool) stdioProcessExitProof {
	if h == 0 || h == windows.InvalidHandle || !identityVerified {
		return stdioProcessExitProof{}
	}
	const stillActive = 259 // Win32 STILL_ACTIVE
	waitRes, waitErr := windows.WaitForSingleObject(h, 0)
	var code uint32
	codeErr := windows.GetExitCodeProcess(h, &code)
	exited := waitErr == nil && waitRes == windows.WAIT_OBJECT_0 && codeErr == nil && code != stillActive
	return stdioProcessExitProof{
		Tracked:          true,
		IdentityVerified: true,
		Exited:           exited,
		ExitCode:         code,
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
func (r *windowsMCPToolResult) GetMeta() map[string]any  { return r.Meta }
func (r *windowsMCPToolResult) GetCallbackResult() any   { return r.Content }
func (r *windowsMCPToolResult) RetryResultError() bool   { return r.IsError }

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
