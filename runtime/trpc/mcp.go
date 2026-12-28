package trpcruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/redact"
	"github.com/lookerjin/grape-core/mcp"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

func bindingFromConfig(b *config.MCPCredentialBinding) *mcp.CredentialBinding {
	if b == nil {
		return nil
	}
	out := &mcp.CredentialBinding{
		Server:        b.Server,
		Transport:     b.Transport,
		Endpoint:      b.Endpoint,
		Scope:         b.Scope,
		CredentialRef: b.CredentialRef,
	}
	if b.HeaderRefs != nil {
		out.HeaderRefs = maps.Clone(b.HeaderRefs)
	}
	return out
}

func serversFromConfig(cfg config.Config) ([]mcp.Server, error) {
	var out []mcp.Server
	for _, item := range cfg.MCP.Servers {
		enabled := true
		if item.Enabled != nil {
			enabled = *item.Enabled
		}
		timeout, err := config.Duration(item.Timeout)
		if err != nil {
			return nil, err
		}
		out = append(out, mcp.Server{
			Name:              item.Name,
			Transport:         item.Transport,
			Command:           item.Command,
			Args:              append([]string(nil), item.Args...),
			URL:               item.URL,
			Headers:           item.Headers,
			CredentialRef:     item.CredentialRef,
			CredentialBinding: bindingFromConfig(item.CredentialBinding),
			Enabled:           enabled,
			Timeout:           timeout,
			Source:            "config",
			Trust:             item.Trust,
			Level:             item.Level,
		})
	}
	return out, nil
}

func (rt *Runtime) openMCP(ctx context.Context) (resultErr error) {
	var sets []tool.ToolSet
	defer func() {
		if resultErr != nil {
			for _, opened := range sets {
				resultErr = errors.Join(resultErr, opened.Close())
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, server := range rt.mcpServers {
		if !server.Enabled {
			rt.mcpStatus = append(rt.mcpStatus, mcp.Status{
				Name: server.Name, Transport: transportOf(server), State: "disabled",
			})
			continue
		}
		if isStdio(server) && server.Trust != "host" {
			rt.mcpStatus = append(rt.mcpStatus, mcp.Status{
				Name: server.Name, Transport: "stdio", State: "denied",
				Detail: "stdio MCP requires trust: host", Isolation: "none",
			})
			continue
		}
		set, err := rt.dialMCP(ctx, server)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			redacted := redactDetail(err.Error(), rt.secrets)
			rt.mcpStatus = append(rt.mcpStatus, mcp.Status{
				Name: server.Name, Transport: transportOf(server), State: "failed",
				Detail: redacted, Isolation: isolationOf(server),
			})
			if rt.cfg.MCP.Strict {
				return fmt.Errorf("%s", redacted)
			}
			continue
		}
		live, names := newLiveMCP(ctx, set, rt, mcpKind(server))
		sets = append(sets, live)
		rt.mcpStatus = append(rt.mcpStatus, mcp.Status{
			Name: server.Name, Transport: transportOf(server), State: "connected",
			Isolation: isolationOf(server), Tools: names, Version: 1,
		})
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rt.mcpVersion = 1
	rt.mcpSets = sets
	return nil
}

func redactDetail(detail string, secrets []string) string {
	return redact.Text(detail, secrets)
}

func isStdio(server mcp.Server) bool {
	switch strings.ToLower(strings.TrimSpace(server.Transport)) {
	case "sse", "streamable", "streamable_http", "http":
		return false
	case "stdio":
		return true
	case "":
		return strings.TrimSpace(server.URL) == ""
	default:
		return strings.TrimSpace(server.URL) == ""
	}
}

func transportOf(server mcp.Server) string {
	if t := strings.TrimSpace(server.Transport); t != "" {
		return t
	}
	if strings.TrimSpace(server.URL) != "" {
		return inferHTTPTransport(server.URL)
	}
	return "stdio"
}

func inferHTTPTransport(rawURL string) string {
	lower := strings.ToLower(rawURL)
	if strings.Contains(lower, "sse") {
		return "sse"
	}
	return "streamable"
}

func isolationOf(server mcp.Server) string {
	if isStdio(server) {
		return "none"
	}
	return ""
}

func (rt *Runtime) headerPolicy(server mcp.Server) mcp.HeaderPolicy {
	policy := mcp.HeaderPolicy{}
	if server.PluginKey == "" {
		return policy
	}
	policy.Plugin = true
	policy.AllowEnv = map[string]struct{}{}
	for _, name := range rt.cfg.MCP.PluginEnvAllow[server.PluginKey] {
		policy.AllowEnv[name] = struct{}{}
	}
	return policy
}

func (rt *Runtime) dialMCP(ctx context.Context, server mcp.Server) (tool.ToolSet, error) {
	// Validate server identity, transport, endpoint equivalence/scope, and
	// credential reference bindings before resolving any secret material.
	guardScope, err := mcp.AuthorizeEndpoint(server)
	if err != nil {
		return nil, agent.Wrap(agent.ErrPermissionDenied, "mcp "+server.Name, err)
	}
	policy := rt.headerPolicy(server)
	headers, secrets, err := mcp.ResolveHeaders(server.Headers, policy)
	if err != nil {
		return nil, fmt.Errorf("mcp %s: %w", server.Name, err)
	}
	if ref := strings.TrimSpace(server.CredentialRef); ref != "" {
		if _, exists := headers["Authorization"]; exists {
			return nil, fmt.Errorf("mcp %s: credential_ref is set but Authorization is already set", server.Name)
		}
		value, err := mcp.ResolveRef(ref, policy)
		if err != nil {
			return nil, fmt.Errorf("mcp %s: %w", server.Name, err)
		}
		if headers == nil {
			headers = map[string]string{}
		}
		if value != "" {
			headers["Authorization"] = value
			secrets = append(secrets, value)
		}
	}
	rt.secretMu.Lock()
	rt.secrets = append(slices.Clone(rt.secrets), secrets...)
	rt.secretMu.Unlock()
	cfg := trpcmcp.ConnectionConfig{
		Transport: transportOf(server),
		Command:   server.Command,
		Args:      server.Args,
		ServerURL: server.URL,
		Headers:   headers,
		Timeout:   server.Timeout,
	}
	if cfg.Transport == "stdio" {
		cfg.Command, cfg.Args = minimalStdioEnv(server.Command, server.Args)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 20 * time.Second
	}
	options := []trpcmcp.ToolSetOption{trpcmcp.WithName(server.Name)}
	if !isStdio(server) {
		var mcpOpts []mcpclient.ClientOption
		if guardScope != nil {
			// Wrap the default HTTPReqHandler so observability layers (e.g.
			// startup probes) compose onto this single handler chain.
			mcpOpts = append(mcpOpts, mcpclient.WithHTTPReqHandler(
				newEndpointGuardHandler(mcpclient.NewDefaultHTTPReqHandler(), *guardScope),
			))
		}
		if cfg.Transport == "streamable" {
			// Grape consumes tool responses on POST and has no notification listener,
			// so keep the optional background GET SSE listener disabled.
			mcpOpts = append(mcpOpts, mcpclient.WithClientGetSSEEnabled(false))
		}
		if len(mcpOpts) > 0 {
			options = append(options, trpcmcp.WithMCPOptions(mcpOpts...))
		}
	}
	set := trpcmcp.NewMCPToolSet(cfg, options...)
	if err := set.Init(ctx); err != nil {
		_ = set.Close()
		return nil, fmt.Errorf("mcp %s: %w", server.Name, err)
	}
	return set, nil
}

// endpointGuardHandler enforces the authorized endpoint scope on every outbound
// HTTP request (covering streamable requests, SSE GET, and SSE post-init POST
// endpoints) and on every HTTP redirect before credentials can be transmitted.
type endpointGuardHandler struct {
	base  mcpclient.HTTPReqHandler
	scope mcp.EndpointScope
}

func newEndpointGuardHandler(base mcpclient.HTTPReqHandler, scope mcp.EndpointScope) *endpointGuardHandler {
	if base == nil {
		base = mcpclient.NewDefaultHTTPReqHandler()
	}
	return &endpointGuardHandler{base: base, scope: scope}
}

func (h *endpointGuardHandler) Handle(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, mcp.ErrEndpointNotAllowed
	}
	if err := h.scope.AllowURL(req.URL); err != nil {
		return nil, err
	}
	guardedClient := &http.Client{}
	if client != nil {
		*guardedClient = *client
	}
	priorCheck := guardedClient.CheckRedirect
	guardedClient.CheckRedirect = func(nextReq *http.Request, via []*http.Request) error {
		if err := h.scope.AllowURL(nextReq.URL); err != nil {
			return err
		}
		if priorCheck != nil {
			return priorCheck(nextReq, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
	return h.base.Handle(ctx, guardedClient, req)
}

// minimalStdioEnv launches the server via env -i so the process does not
// inherit the host environment. The upstream stdio client prepends
// os.Environ whenever its own Env map is set, so the clear has to happen
// in the executed command.
func minimalStdioEnv(command string, args []string) (string, []string) {
	if runtime.GOOS == "windows" || strings.TrimSpace(command) == "" {
		return command, args
	}
	envBin, err := exec.LookPath("env")
	if err != nil {
		envBin = "/usr/bin/env"
	}
	argv := []string{"-i"}
	for _, key := range []string{"PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE", "TERM", "TZ", "USER", "LOGNAME", "TMPDIR"} {
		if value, ok := os.LookupEnv(key); ok && value != "" {
			argv = append(argv, key+"="+value)
		}
	}
	argv = append(argv, command)
	argv = append(argv, args...)
	return envBin, argv
}

// hostMCPSet marks every stdio tool result with isolation none so the
// event stream records that the call ran on the host.
func mcpKind(server mcp.Server) string {
	if strings.EqualFold(strings.TrimSpace(server.Level), "read") {
		return "read"
	}
	return "write"
}

type hostMCPSet struct {
	mu      sync.Mutex
	retired bool
	calls   int
	tools   []tool.Tool
	inner   tool.ToolSet
	rt      *Runtime
	kind    string
}

func newLiveMCP(ctx context.Context, set tool.ToolSet, rt *Runtime, kind string) (*hostMCPSet, []string) {
	s := &hostMCPSet{inner: set, rt: rt, kind: kind}
	var names []string
	inner := set.Tools(ctx)
	out := make([]tool.Tool, 0, len(inner))
	for _, item := range inner {
		if callable, ok := item.(tool.CallableTool); ok {
			names = append(names, callable.Declaration().Name)
			out = append(out, &hostMCPTool{inner: callable, rt: s.rt, kind: s.kind, set: s})
			continue
		}
	}
	s.tools = out
	return s, names
}

func (s *hostMCPSet) Tools(context.Context) []tool.Tool { return slices.Clone(s.tools) }
func (s *hostMCPSet) Close() error {
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return nil
	}
	s.retired = true
	idle := s.calls == 0
	s.mu.Unlock()
	if idle {
		return s.inner.Close()
	}
	return nil
}
func (s *hostMCPSet) leave() {
	s.mu.Lock()
	s.calls--
	closeNow := s.calls == 0 && s.retired
	s.mu.Unlock()
	if closeNow {
		_ = s.inner.Close()
	}
}

func (s *hostMCPSet) Name() string { return s.inner.Name() }

type hostMCPTool struct {
	set   *hostMCPSet
	inner tool.CallableTool
	rt    *Runtime
	kind  string
}

func (t hostMCPTool) Declaration() *tool.Declaration { return t.inner.Declaration() }

// CheckPermission keeps Core's policy attached to the trusted adapter when
// tRPC exposes it under a model-facing ToolSet name.
func (t *hostMCPTool) CheckPermission(ctx context.Context, req *tool.PermissionRequest) (tool.PermissionDecision, error) {
	st := stateFrom(ctx)
	if t.rt == nil || st == nil || req == nil || req.ToolCallID == "" {
		return tool.DenyPermission("missing MCP permission request"), nil
	}
	direct := *req
	direct.Tool = t
	decision, err := t.rt.toolPermission(ctx, &direct)
	if err == nil && decision.Action == tool.PermissionActionAllow {
		// Both tool and run checks apply. Recognize only a decision made by
		// this Core-owned adapter, for this invocation and call.
		invocation, _ := invocationMeta(ctx)
		call := mcpPermissionCall{invocation, req.ToolCallID, req.ToolName}
		st.mu.Lock()
		if st.approvedMCP == nil {
			st.approvedMCP = make(map[mcpPermissionCall]bool)
		}
		st.approvedMCP[call] = true
		st.mu.Unlock()
	}
	return decision, err
}

type mcpPermissionCall struct{ invocation, id, name string }

func (st *runState) consumeMCPApproval(ctx context.Context, req *tool.PermissionRequest) bool {
	invocation, _ := invocationMeta(ctx)
	call := mcpPermissionCall{invocation, req.ToolCallID, req.ToolName}
	st.mu.Lock()
	defer st.mu.Unlock()
	allowed := st.approvedMCP[call]
	delete(st.approvedMCP, call)
	return allowed
}

func (t hostMCPTool) Call(ctx context.Context, args []byte) (any, error) {
	t.set.mu.Lock()
	if t.set.retired {
		t.set.mu.Unlock()
		return nil, fmt.Errorf("MCP server retired")
	}
	t.set.calls++
	t.set.mu.Unlock()
	defer t.set.leave()
	if st := stateFrom(ctx); st != nil {
		if !st.enterTool() {
			return nil, context.Canceled
		}
		defer st.leaveTool()
	}
	res, err := t.inner.Call(ctx, args)
	body := map[string]any{"isolation": "none", "result": res}
	if err != nil {
		body["error"] = err.Error()
		return body, err
	}
	return body, nil
}
