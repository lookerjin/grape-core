package trpcruntime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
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
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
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
			secrets := rt.secretSnapshot()
			for _, opened := range sets {
				if closeErr := opened.Close(); closeErr != nil {
					resultErr = errors.Join(resultErr, fmt.Errorf("close mcp %s: %s", opened.Name(), redactDetail(closeErr.Error(), secrets)))
				}
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, server := range rt.mcpServers {
		rt.mcpGrants.RecordServer(server)
	}
	// Preserve explicit plugin endpoint grants even when a plugin or its MCP
	// component is disabled so disabling a component cannot drop prior bindings
	// or allow credential-ref reuse without explicit re-authorization.
	for _, grantCfg := range rt.cfg.MCP.AllowPluginServers {
		if b := bindingFromConfig(grantCfg.CredentialBinding); b != nil {
			if grant, err := mcp.GrantFromBinding(*b); err == nil {
				rt.mcpGrants.Record(grant)
			}
		}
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
		if err := ctx.Err(); err != nil {
			return err
		}
		set, err := rt.dialMCP(ctx, server)
		if err != nil {
			var se *mcp.StartupError
			if !errors.As(err, &se) {
				se = &mcp.StartupError{
					Server:    server.Name,
					Transport: transportOf(server),
					Stage:     mcp.StageInit,
					Reason:    mcp.ReasonUnknown,
					Detail:    auditedMCPDetail(mcp.StageInit, mcp.ReasonUnknown, 0),
				}
			}
			rt.mcpStatus = append(rt.mcpStatus, mcp.Status{
				Name:       se.Server,
				Transport:  se.Transport,
				State:      "failed",
				Stage:      se.Stage,
				Reason:     se.Reason,
				HTTPStatus: se.HTTPStatus,
				Detail:     se.Detail,
				Isolation:  isolationOf(server),
			})
			if ctx.Err() != nil || rt.cfg.MCP.Strict {
				if errors.Is(err, agent.ErrPermissionDenied) {
					return agent.Wrap(agent.ErrPermissionDenied, "mcp "+server.Name, se)
				}
				return se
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
	transport := transportOf(server)
	// Validate server identity, transport, endpoint equivalence/scope, and
	// credential reference bindings before resolving any secret material.
	guardScope, err := mcp.AuthorizeEndpoint(server)
	if err != nil {
		return nil, agent.Wrap(agent.ErrPermissionDenied, "mcp "+server.Name, credentialStartupError(server.Name, transport, err, rt.secretSnapshot()))
	}
	policy := rt.headerPolicy(server)
	headers, secrets, err := mcp.ResolveHeaders(server.Headers, policy)
	if err != nil {
		return nil, credentialStartupError(server.Name, transport, err, rt.secretSnapshot())
	}
	if ref := strings.TrimSpace(server.CredentialRef); ref != "" {
		if _, exists := headers["Authorization"]; exists {
			return nil, &mcp.StartupError{
				Server:    server.Name,
				Transport: transport,
				Stage:     mcp.StageCredentials,
				Reason:    mcp.ReasonCredentialConflict,
				Detail:    auditedMCPDetail(mcp.StageCredentials, mcp.ReasonCredentialConflict, 0),
			}
		}
		value, err := mcp.ResolveRef(ref, policy)
		if err != nil {
			allSecrets := append(slices.Clone(rt.secretSnapshot()), secrets...)
			return nil, credentialStartupError(server.Name, transport, err, allSecrets)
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
		Transport: transport,
		Command:   server.Command,
		Args:      server.Args,
		ServerURL: server.URL,
		Headers:   headers,
		Timeout:   server.Timeout,
	}
	if cfg.Transport == "stdio" {
		if runtime.GOOS == "windows" {
			cfg.Env = minimalStdioEnvWindows(os.Environ(), nil)
		} else {
			cfg.Command, cfg.Args = minimalStdioEnv(server.Command, server.Args)
		}
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 20 * time.Second
	}
	options := []trpcmcp.ToolSetOption{trpcmcp.WithName(server.Name)}
	var probe *mcpHTTPProbe
	if !isStdio(server) {
		var baseHandler mcpclient.HTTPReqHandler = mcpclient.NewDefaultHTTPReqHandler()
		if guardScope != nil {
			// Layer the endpoint/redirect guard underneath the startup probe on
			// one HTTPReqHandler chain so guard protection stays active after
			// startup finishes while probe observes every startup attempt.
			baseHandler = newEndpointGuardHandler(baseHandler, *guardScope)
		}
		probe = newMCPHTTPProbe(baseHandler)
		mcpOpts := []mcpclient.ClientOption{
			mcpclient.WithHTTPReqHandler(probe),
			mcpclient.WithClientLogger(discardMCPLogger{}),
		}
		if cfg.Transport == "streamable" {
			// Grape consumes tool responses on POST and has no notification listener,
			// so keep the optional background GET SSE listener disabled.
			mcpOpts = append(mcpOpts, mcpclient.WithClientGetSSEEnabled(false))
		}
		options = append(options, trpcmcp.WithMCPOptions(mcpOpts...))
	}
	initCtx, cancelInit := context.WithTimeout(ctx, cfg.Timeout)
	defer cancelInit()
	set := newMCPToolSetForConfig(cfg, options...)
	initErr := set.Init(initCtx)
	if probe != nil {
		probe.finish()
	}
	if initErr != nil {
		_ = set.Close()
		se := classifyMCPInitError(server.Name, transport, ctx, initCtx, initErr, probe)
		if se.Reason == mcp.ReasonCredentialDenied {
			return nil, agent.Wrap(agent.ErrPermissionDenied, "mcp "+server.Name, se)
		}
		return nil, se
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

func credentialStartupError(server, transport string, err error, secrets []string) *mcp.StartupError {
	reason := mcp.ReasonUnknown
	switch {
	case errors.Is(err, mcp.ErrCredentialMissing):
		reason = mcp.ReasonCredentialMissing
	case errors.Is(err, mcp.ErrCredentialDenied), errors.Is(err, mcp.ErrCredentialBinding), errors.Is(err, mcp.ErrEndpointNotAllowed):
		reason = mcp.ReasonCredentialDenied
	case errors.Is(err, mcp.ErrCredentialConflict):
		reason = mcp.ReasonCredentialConflict
	}
	detail := redactDetail(err.Error(), secrets)
	return &mcp.StartupError{
		Server:    server,
		Transport: transport,
		Stage:     mcp.StageCredentials,
		Reason:    reason,
		Detail:    detail,
	}
}

// mcpHTTPProbe reuses trpc-mcp-go's HTTPReqHandler and RPCMethodFromContext
// extension points to observe HTTP startup phases, status codes, and transport
// errors without matching raw upstream error strings.
type mcpHTTPProbe struct {
	base       mcpclient.HTTPReqHandler
	mu         sync.Mutex
	active     bool
	stage      mcp.Stage
	httpStatus int
	err        error
}

func newMCPHTTPProbe(base mcpclient.HTTPReqHandler) *mcpHTTPProbe {
	if base == nil {
		base = mcpclient.NewDefaultHTTPReqHandler()
	}
	return &mcpHTTPProbe{
		base:   base,
		active: true,
	}
}

func (p *mcpHTTPProbe) finish() {
	p.mu.Lock()
	p.active = false
	p.mu.Unlock()
}

func (p *mcpHTTPProbe) snapshot() (stage mcp.Stage, httpStatus int, err error) {
	if p == nil {
		return "", 0, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stage, p.httpStatus, p.err
}

func (p *mcpHTTPProbe) Handle(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
	p.mu.Lock()
	active := p.active
	if active {
		stage := mcp.StageInitialize
		if mcpclient.RPCMethodFromContext(ctx) == mcpclient.MethodToolsList {
			stage = mcp.StageListTools
		}
		p.stage = stage
		p.httpStatus = 0
		p.err = nil
	}
	p.mu.Unlock()

	resp, err := p.base.Handle(ctx, client, req)
	if !active {
		return resp, err
	}
	if err != nil {
		p.mu.Lock()
		p.err = err
		p.mu.Unlock()
		return resp, err
	}
	if resp != nil && (resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices) {
		p.mu.Lock()
		p.httpStatus = resp.StatusCode
		p.mu.Unlock()
		// Strip unaudited non-2xx HTTP response bodies during startup so
		// upstream transports (such as SSE) cannot embed them into errors or logs.
		if resp.Body != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			resp.Body = http.NoBody
		}
	}
	return resp, nil
}

// discardMCPLogger keeps trpc-mcp-go's HTTP client from writing unaudited
// response bodies or transport internals to stdout/stderr logs.
type discardMCPLogger struct{}

func (discardMCPLogger) Debug(...interface{})          {}
func (discardMCPLogger) Debugf(string, ...interface{}) {}
func (discardMCPLogger) Info(...interface{})           {}
func (discardMCPLogger) Infof(string, ...interface{})  {}
func (discardMCPLogger) Warn(...interface{})           {}
func (discardMCPLogger) Warnf(string, ...interface{})  {}
func (discardMCPLogger) Error(...interface{})          {}
func (discardMCPLogger) Errorf(string, ...interface{}) {}
func (discardMCPLogger) Fatal(...interface{})          {}
func (discardMCPLogger) Fatalf(string, ...interface{}) {}

func classifyMCPInitError(server, transport string, callerCtx, initCtx context.Context, initErr error, probe *mcpHTTPProbe) *mcp.StartupError {
	stage, httpStatus, probeErr := probe.snapshot()
	if stage == "" {
		stage = mcp.StageInit
	}
	reason, status := classifyMCPInitReason(callerCtx, initCtx, initErr, httpStatus, probeErr)
	return &mcp.StartupError{
		Server:     server,
		Transport:  transport,
		Stage:      stage,
		Reason:     reason,
		HTTPStatus: status,
		Detail:     auditedMCPDetail(stage, reason, status),
	}
}

func classifyMCPInitReason(callerCtx, initCtx context.Context, initErr error, httpStatus int, probeErr error) (mcp.Reason, int) {
	if errors.Is(callerCtx.Err(), context.Canceled) {
		return mcp.ReasonCancelled, 0
	}
	if errors.Is(callerCtx.Err(), context.DeadlineExceeded) {
		return mcp.ReasonTimeout, 0
	}
	if errors.Is(initErr, context.Canceled) || errors.Is(probeErr, context.Canceled) {
		return mcp.ReasonCancelled, 0
	}
	if errors.Is(initErr, context.DeadlineExceeded) || errors.Is(probeErr, context.DeadlineExceeded) || errors.Is(initCtx.Err(), context.DeadlineExceeded) {
		return mcp.ReasonTimeout, 0
	}
	var netErr net.Error
	if (errors.As(initErr, &netErr) && netErr.Timeout()) || (errors.As(probeErr, &netErr) && netErr.Timeout()) {
		return mcp.ReasonTimeout, 0
	}
	if errors.Is(initErr, mcp.ErrEndpointNotAllowed) || errors.Is(probeErr, mcp.ErrEndpointNotAllowed) {
		return mcp.ReasonCredentialDenied, 0
	}
	if httpStatus == http.StatusUnauthorized || httpStatus == http.StatusForbidden {
		return mcp.ReasonAuthFailed, httpStatus
	}
	if httpStatus != 0 {
		return mcp.ReasonHTTPStatus, httpStatus
	}
	if isMCPProtocolError(initErr) {
		return mcp.ReasonProtocol, 0
	}
	if isMCPTransportError(initErr, probeErr) {
		return mcp.ReasonTransport, 0
	}
	return mcp.ReasonUnknown, 0
}

func isMCPProtocolError(err error) bool {
	if err == nil {
		return false
	}
	for _, target := range []error{
		mcpclient.ErrInvalidContentType,
		mcpclient.ErrResponseParsing,
		mcpclient.ErrMissingResultField,
		mcpclient.ErrInvalidResponseType,
		mcpclient.ErrRequestSerialization,
		mcpclient.ErrSSENotSupported,
		mcpclient.ErrStreamingNotSupported,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func isMCPTransportError(initErr, probeErr error) bool {
	if probeErr != nil {
		return true
	}
	if initErr == nil {
		return false
	}
	if errors.Is(initErr, mcpclient.ErrHTTPRequestFailed) || errors.Is(initErr, mcpclient.ErrHTTPRequestCreation) {
		return true
	}
	var netErr net.Error
	var urlErr *url.Error
	var execErr *exec.Error
	var pathErr *os.PathError
	return errors.As(initErr, &netErr) || errors.As(initErr, &urlErr) || errors.As(initErr, &execErr) || errors.As(initErr, &pathErr)
}

func auditedMCPDetail(stage mcp.Stage, reason mcp.Reason, httpStatus int) string {
	switch reason {
	case mcp.ReasonAuthFailed, mcp.ReasonHTTPStatus:
		if httpStatus > 0 {
			return fmt.Sprintf("HTTP status %d", httpStatus)
		}
		return "HTTP error"
	case mcp.ReasonCancelled:
		return "request cancelled"
	case mcp.ReasonTimeout:
		return "request timed out"
	case mcp.ReasonTransport:
		return "transport failed"
	case mcp.ReasonProtocol:
		return "protocol error"
	case mcp.ReasonCredentialConflict:
		return "credential_ref is set but Authorization is already set"
	case mcp.ReasonCredentialMissing:
		return "credential reference missing"
	case mcp.ReasonCredentialDenied:
		if stage != mcp.StageCredentials {
			return "endpoint outside authorized scope"
		}
		return "credential reference denied"
	default:
		if stage == mcp.StageListTools {
			return "tool listing failed"
		}
		return "initialization failed"
	}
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

const (
	toolOutcomesExtensionKey = "grape_core.tool_outcomes"
	mcpResultErrorMessage    = "MCP tool returned an error result"
)

type toolOutcomeKey struct{ invocation, callID string }

type toolOutcome struct {
	Status  string `json:"status,omitempty"`
	IsError *bool  `json:"is_error,omitempty"`
	Error   string `json:"error,omitempty"`
}

func (o toolOutcome) clone() toolOutcome {
	o.IsError = cloneBoolPtr(o.IsError)
	return o
}

func cloneBoolPtr(v *bool) *bool {
	if v == nil {
		return nil
	}
	b := *v
	return &b
}

type resultErrorReporter interface {
	RetryResultError() bool
}

func mcpOutcome(res any, err error, secrets []string) (toolOutcome, bool) {
	if err != nil {
		return toolOutcome{
			Status: agent.ToolStatusTransportError,
			Error:  redact.Text(err.Error(), secrets),
		}, true
	}
	reporter, ok := res.(resultErrorReporter)
	if !ok {
		return toolOutcome{}, false
	}
	isErr := reporter.RetryResultError()
	if isErr {
		return toolOutcome{
			Status:  agent.ToolStatusResultError,
			IsError: &isErr,
			Error:   mcpResultErrorMessage,
		}, true
	}
	return toolOutcome{
		Status:  agent.ToolStatusOK,
		IsError: &isErr,
	}, true
}

func (st *runState) recordToolOutcome(ctx context.Context, outcome toolOutcome) {
	if st == nil || outcome.Status == "" {
		return
	}
	callID, ok := tool.ToolCallIDFromContext(ctx)
	if !ok || callID == "" {
		return
	}
	invocation, _ := invocationMeta(ctx)
	st.mu.Lock()
	if st.toolOutcomes == nil {
		st.toolOutcomes = make(map[toolOutcomeKey]toolOutcome)
	}
	st.toolOutcomes[toolOutcomeKey{invocation: invocation, callID: callID}] = outcome.clone()
	st.mu.Unlock()
}

func (st *runState) attachToolOutcomes(evt *event.Event) {
	if st == nil || evt == nil || evt.Response == nil || evt.IsPartial || evt.Object != model.ObjectTypeToolResponse {
		return
	}
	var ids []string
	for _, choice := range evt.Choices {
		id := choice.Message.ToolID
		if id == "" {
			id = choice.Delta.ToolID
		}
		if id != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return
	}
	var found map[string]toolOutcome
	st.mu.Lock()
	if len(st.toolOutcomes) > 0 {
		for _, id := range ids {
			key := toolOutcomeKey{invocation: evt.InvocationID, callID: id}
			if outcome, ok := st.toolOutcomes[key]; ok {
				if found == nil {
					found = make(map[string]toolOutcome, len(ids))
				}
				found[id] = outcome.clone()
				delete(st.toolOutcomes, key)
			}
		}
	}
	st.mu.Unlock()
	if len(found) == 0 {
		return
	}
	if existing := toolOutcomesFromEvent(evt); len(existing) > 0 {
		for id, outcome := range existing {
			if _, exists := found[id]; !exists {
				found[id] = outcome.clone()
			}
		}
	}
	_ = event.SetExtension(evt, toolOutcomesExtensionKey, found)
}

func toolOutcomesFromEvent(evt *event.Event) map[string]toolOutcome {
	if evt == nil {
		return nil
	}
	outcomes, ok, err := event.GetExtension[map[string]toolOutcome](evt, toolOutcomesExtensionKey)
	if err != nil || !ok || len(outcomes) == 0 {
		return nil
	}
	return outcomes
}

func (t hostMCPTool) callSecrets(st *runState) []string {
	var rtSecrets []string
	if t.rt != nil {
		rtSecrets = t.rt.secretSnapshot()
	}
	if st == nil || len(st.secrets) == 0 {
		return rtSecrets
	}
	if len(rtSecrets) == 0 {
		return st.secrets
	}
	combined := make([]string, 0, len(st.secrets)+len(rtSecrets))
	combined = append(combined, st.secrets...)
	combined = append(combined, rtSecrets...)
	return combined
}

func (t hostMCPTool) Call(ctx context.Context, args []byte) (any, error) {
	st := stateFrom(ctx)
	record := func(res any, err error) {
		if st == nil {
			return
		}
		if outcome, ok := mcpOutcome(res, err, t.callSecrets(st)); ok {
			st.recordToolOutcome(ctx, outcome)
		}
	}
	t.set.mu.Lock()
	if t.set.retired {
		t.set.mu.Unlock()
		err := fmt.Errorf("MCP server retired")
		record(nil, err)
		return nil, err
	}
	t.set.calls++
	t.set.mu.Unlock()
	defer t.set.leave()
	if st != nil {
		if !st.enterTool() {
			record(nil, context.Canceled)
			return nil, context.Canceled
		}
		defer st.leaveTool()
	}
	res, err := t.inner.Call(ctx, args)
	record(res, err)
	body := map[string]any{"isolation": "none", "result": res}
	if err != nil {
		body["error"] = err.Error()
		return body, err
	}
	return body, nil
}
