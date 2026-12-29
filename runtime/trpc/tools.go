package trpcruntime

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/sandbox"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

type runState struct {
	user                      string
	httpClass                 atomic.Pointer[string]
	modelHTTPStatus           atomic.Int64
	modelRequestID            atomic.Pointer[string]
	native                    bool
	nativeEventLimit          int
	nativeTurnStarted         atomic.Bool
	nativeWriteFailed         atomic.Bool
	taskID                    string
	taskCapture               *taskInputCapture
	inputCaptured             atomic.Bool
	approvedMCP               map[mcpPermissionCall]bool
	approvedFiles             map[fileApprovalKey]approvedFileWrite
	toolOutcomes              map[toolOutcomeKey]toolOutcome
	attachmentMismatch        atomic.Bool
	connectionID              string
	secrets                   []string
	maxField                  int
	children                  map[string]*childCall
	respMeta                  map[*model.Response][]*modelCallMeta
	projection                agent.ContextStatus
	hasProjection, compaction bool
	permission                string
	requireApproval           bool
	outputSchema              *jsonschema.Schema
	mu                        sync.Mutex
	cond                      *sync.Cond
	events                    []agent.Event
	runID                     string
	session                   string
	mode                      agent.Mode
	tools                     int
	stopping                  bool
	// rootInv is the invocation ID captured for the run's root agent.
	rootInv       string
	llmCalls      int
	rootLLM       int
	toolRounds    int
	rootTools     int
	toolCalls     int
	stopSet       bool
	stopReason    string
	stopScope     string
	stopAgent     string
	finishClaimed bool
}

func newRunState(runID, session string, mode agent.Mode) *runState {
	st := &runState{runID: runID, session: session, mode: mode}
	st.cond = sync.NewCond(&st.mu)
	return st
}

type stateKey struct{}
type workspaceKey struct{}

func withState(ctx context.Context, st *runState) context.Context {
	return context.WithValue(ctx, stateKey{}, st)
}

func stateFrom(ctx context.Context) *runState {
	st, _ := ctx.Value(stateKey{}).(*runState)
	return st
}

func (st *runState) add(evt agent.Event) {
	if st == nil {
		return
	}
	st.mu.Lock()
	st.events = append(st.events, evt)
	st.mu.Unlock()
}

func (st *runState) enterTool() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopping {
		return false
	}
	st.tools++
	return true
}

func (st *runState) toolBusy() bool {
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.tools > 0
}

func (st *runState) leaveTool() {
	if st == nil {
		return
	}
	st.mu.Lock()
	if st.tools > 0 {
		st.tools--
	}
	if st.tools == 0 {
		st.cond.Broadcast()
	}
	st.mu.Unlock()
}

// waitTools blocks until every tool that has entered has left.
// The count and the wait share one mutex, so a tool cannot publish
// itself after a waiter has already decided the run is idle.
func (st *runState) waitTools() {
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.stopping = true
	for st.tools > 0 {
		st.cond.Wait()
	}
}

func (st *runState) noteRoot(id string) {
	if st == nil || id == "" {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.rootInv == "" {
		st.rootInv = id
	}
}

func (st *runState) rootInvocation() string {
	if st == nil {
		return ""
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.rootInv
}

// claimFinish marks the run finished once. The first caller owns the
// session lock. busy reports whether a tool is still inside Call.
func (st *runState) claimFinish() (busy bool, owner bool) {
	if st == nil {
		return false, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.finishClaimed {
		return false, false
	}
	st.finishClaimed = true
	st.stopping = true
	return st.tools > 0, true
}

func (st *runState) drain() []agent.Event {
	if st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	out := st.events
	st.events = nil
	return out
}

type cmdIn struct {
	Argv       []string `json:"argv"`
	TimeoutSec int      `json:"timeout_sec,omitempty"`
}

type cmdOut struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exit_code"`
	Isolation string `json:"isolation"`
	TimedOut  bool   `json:"timed_out,omitempty"`
}

type pathIn struct {
	Root string `json:"root,omitempty"`
	Path string `json:"path,omitempty"`
}

type readIn struct {
	Root     string `json:"root,omitempty"`
	FileName string `json:"file_name"`
	Offset   int    `json:"offset,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

type saveIn struct {
	Root      string `json:"root,omitempty"`
	FileName  string `json:"file_name"`
	Contents  string `json:"contents"`
	Overwrite bool   `json:"overwrite"`
}

type replaceIn struct {
	Root            string `json:"root,omitempty"`
	FileName        string `json:"file_name"`
	OldString       string `json:"old_string"`
	NewString       string `json:"new_string"`
	NumReplacements int    `json:"num_replacements"`
}

type searchIn struct {
	Root           string `json:"root,omitempty"`
	Path           string `json:"path"`
	Pattern        string `json:"pattern"`
	FilePattern    string `json:"file_pattern"`
	ContentPattern string `json:"content_pattern"`
}

type multiIn struct {
	Root     string   `json:"root,omitempty"`
	Patterns []string `json:"patterns"`
}

func (rt *Runtime) workspaceFrom(ctx context.Context, fallback string) string {
	if v, ok := ctx.Value(workspaceKey{}).(string); ok && v != "" {
		return v
	}
	return fallback
}

func (rt *Runtime) fileTools(fallback string, allowWrite bool) []tool.Tool {

	tools := []tool.Tool{
		rt.asRead(function.NewFunctionTool(func(ctx context.Context, in readIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			text, err := dir.ReadLimited(in.FileName, coding.ReadLimit{
				MaxBytes:   rt.cfg.Workspace.MaxReadBytes,
				LineOffset: in.Offset,
				LineLimit:  in.Limit,
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{"file_name": in.FileName, "contents": text}, nil
		}, function.WithName("read_file"), function.WithDescription("Read a UTF-8 workspace file, with optional 1-based offset and line limit. Symlinks that leave the workspace are rejected."))),
		rt.asRead(function.NewFunctionTool(func(ctx context.Context, in pathIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			names, err := dir.List(in.Path)
			if err != nil {
				return nil, err
			}
			return map[string]any{"entries": names}, nil
		}, function.WithName("list_file"), function.WithDescription("List a workspace directory without following escaping symlinks."))),
		rt.asRead(function.NewFunctionTool(func(ctx context.Context, in searchIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			pattern := in.Pattern
			if pattern == "" {
				pattern = in.FilePattern
			}
			files, dirs, err := dir.Match(in.Path, pattern)
			if err != nil {
				return nil, err
			}
			return map[string]any{"files": files, "folders": dirs}, nil
		}, function.WithName("search_file"), function.WithDescription("Find workspace paths by name. Escaping symlinks are not followed."))),
		rt.asRead(function.NewFunctionTool(func(ctx context.Context, in searchIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			path := in.Path
			if path == "" {
				path = "."
			}
			hits, skipped, err := dir.SearchLimited(path, in.ContentPattern, coding.SearchLimit{
				MaxBytes: rt.cfg.Workspace.MaxReadBytes,
				MaxHits:  rt.cfg.Workspace.MaxSearchHits,
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{"matches": hits, "skipped": skipped}, nil
		}, function.WithName("search_content"), function.WithDescription("Search UTF-8 files under path. Escaping symlinks are not followed. Large files and excess matches are skipped."))),
		rt.asRead(function.NewFunctionTool(func(ctx context.Context, in multiIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			var files []map[string]string
			for _, pattern := range in.Patterns {
				matches, _, err := dir.Match(".", pattern)
				if err != nil {
					return nil, err
				}
				for _, name := range matches {
					text, err := dir.ReadLimited(name, coding.ReadLimit{MaxBytes: rt.cfg.Workspace.MaxReadBytes})
					if err != nil {
						files = append(files, map[string]string{"file_name": name, "error": err.Error()})
						continue
					}
					files = append(files, map[string]string{"file_name": name, "contents": text})
				}
			}
			return map[string]any{"files": files}, nil
		}, function.WithName("read_multiple_files"), function.WithDescription("Read workspace files matched by glob patterns."))),
	}
	if !allowWrite {
		return tools
	}
	tools = append(tools,
		managedFileTool(function.NewFunctionTool(func(ctx context.Context, in saveIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			if err := rt.saveTracked(ctx, dir, in); err != nil {
				return nil, err
			}
			return map[string]any{"file_name": in.FileName, "message": "saved"}, nil
		}, function.WithName("save_file"), function.WithDescription("Write a UTF-8 file inside the workspace. Symlinks that leave the workspace are rejected.")), "save_file", fallback),
		managedFileTool(function.NewFunctionTool(func(ctx context.Context, in replaceIn) (map[string]any, error) {
			dir, closeDir, err := rt.fileRoot(ctx, fallback, in.Root)
			if err != nil {
				return nil, err
			}
			defer closeDir()
			if err := rt.replaceTracked(ctx, dir, in); err != nil {
				return nil, err
			}
			return map[string]any{"file_name": in.FileName, "message": "replaced"}, nil
		}, function.WithName("replace_content"), function.WithDescription("Replace text in a UTF-8 workspace file without following escaping symlinks.")), "replace_content", fallback),
	)
	return tools
}

func (rt *Runtime) workspaceTools(workspace string, allowWrite bool) []tool.Tool {
	tools := rt.fileTools(workspace, allowWrite)
	tools = append(tools,
		kindTool(function.NewFunctionTool(
			rt.runCommand,
			function.WithName("run_command"),
			function.WithDescription("Run an argv command in the workspace. argv is not a shell string. The result includes the isolation level that was actually used."),
		), "command"),
		rt.asRead(function.NewFunctionTool(
			func(ctx context.Context, in struct {
				Path string `json:"path,omitempty"`
			}) (map[string]string, error) {
				text, err := coding.GitStatus(ctx, workspace)
				if err != nil {
					return nil, err
				}
				return map[string]string{"status": text}, nil
			},
			function.WithName("git_status"),
			function.WithDescription("Read-only git status. Does not add, commit, push, reset, or clean."),
		)),
		rt.asRead(function.NewFunctionTool(
			func(ctx context.Context, in struct {
				Path string `json:"path,omitempty"`
			}) (map[string]string, error) {
				text, err := coding.GitDiff(ctx, workspace)
				if err != nil {
					return nil, err
				}
				return map[string]string{"diff": text}, nil
			},
			function.WithName("git_diff"),
			function.WithDescription("Read-only git diff. Does not add, commit, push, reset, or clean."),
		)),
	)
	return tools
}

func (rt *Runtime) runCommand(ctx context.Context, in cmdIn) (cmdOut, error) {
	ws := rt.cfg.Workspace.Root
	if v, ok := ctx.Value(workspaceKey{}).(string); ok && v != "" {
		ws = v
	}
	res, err := rt.exec.Execute(ctx, sandbox.Request{
		Workspace: ws,
		Argv:      in.Argv,
		Timeout:   time.Duration(in.TimeoutSec) * time.Second,
	})
	out := cmdOut{
		Stdout:    res.Stdout,
		Stderr:    res.Stderr,
		ExitCode:  res.ExitCode,
		Isolation: res.Isolation,
		TimedOut:  res.TimedOut,
	}
	return out, err
}

// ToolSpec classifies a tool supplied by the caller.
type ToolSpec struct {
	Tool tool.Tool
	// Kind is read, write, command, or side_effect. Empty means side_effect.
	// The caller is classifying its own tool. A tool name or ToolMetadata
	// value is not a kind.
	Kind string
	// Trusted skips the run policy. The caller then owns that tool's
	// internals, including nested calls and whether they use the sandbox.
	Trusted bool
}

// Static tools carry their permission classification and drain accounting on
// the same adapter. Only the streaming variant implements StreamableTool.
type trackingTool struct {
	inner       tool.Tool
	kind        string
	trusted     bool
	managedFile string
	workspace   string
}

func adapted(item tool.Tool) (trackingTool, bool) {
	switch t := item.(type) {
	case trackingTool:
		return t, true
	case streamTracking:
		return t.trackingTool, true
	default:
		return trackingTool{}, false
	}
}

func bindTool(item tool.Tool, kind string, trusted bool) tool.Tool {
	if item == nil {
		return nil
	}
	base := trackingTool{inner: item, kind: kind, trusted: trusted}
	if stream, ok := item.(tool.StreamableTool); ok {
		return streamTracking{trackingTool: base, stream: stream}
	}
	return base
}

func kindTool(item tool.Tool, kind string) tool.Tool {
	if kind == "side_effect" && isGrapeRead(item) {
		kind = "read"
	}
	return bindTool(item, kind, false)
}

func managedFileTool(item tool.Tool, op, workspace string) tool.Tool {
	if item == nil {
		return nil
	}
	return trackingTool{inner: item, kind: "write", managedFile: op, workspace: workspace}
}

func wrapTrusted(item tool.Tool) tool.Tool { return bindTool(item, "", true) }

func (t trackingTool) Declaration() *tool.Declaration { return t.inner.Declaration() }

func (t trackingTool) Call(ctx context.Context, args []byte) (any, error) {
	st := stateFrom(ctx)
	if st != nil {
		if !st.enterTool() {
			return nil, context.Canceled
		}
		defer st.leaveTool()
	}
	callable, ok := t.inner.(tool.CallableTool)
	if !ok {
		return nil, fmt.Errorf("tool is not callable")
	}
	return callable.Call(ctx, args)
}

func (t trackingTool) LongRunning() bool { return longRunning(t.inner) }

type streamTracking struct {
	trackingTool
	stream tool.StreamableTool
}

// streamForwardBuffer is an internal queue between a streaming tool and the
// reader the framework consumes. It is not a caller-facing limit.
const streamForwardBuffer = 8

func (t streamTracking) StreamableCall(ctx context.Context, args []byte) (*tool.StreamReader, error) {
	st := stateFrom(ctx)
	if st != nil {
		if !st.enterTool() {
			return nil, context.Canceled
		}
	}
	inner, err := t.stream.StreamableCall(ctx, args)
	if err != nil || inner == nil {
		if st != nil {
			st.leaveTool()
		}
		return inner, err
	}
	// Leave when the producer finishes or the consumer closes the reader.
	// StreamableCall itself returns before either of those.
	out := tool.NewStream(streamForwardBuffer)
	go forwardStream(inner, out, st)
	return out.Reader, nil
}

func forwardStream(inner *tool.StreamReader, out *tool.Stream, st *runState) {
	defer func() {
		out.Writer.Close()
		if st != nil {
			st.leaveTool()
		}
	}()
	defer inner.Close()
	for {
		chunk, err := inner.Recv()
		if err != nil {
			if err != io.EOF {
				_ = out.Writer.Send(tool.StreamChunk{}, err)
			}
			return
		}
		if out.Writer.Send(chunk, nil) {
			return
		}
	}
}

func (t streamTracking) StreamInner() bool { return streamInner(t.stream) }

func longRunning(item tool.Tool) bool {
	type longRunner interface{ LongRunning() bool }
	if item == nil {
		return false
	}
	runner, ok := item.(longRunner)
	return ok && runner.LongRunning()
}

func streamInner(item tool.Tool) bool {
	type preference interface{ StreamInner() bool }
	if item == nil {
		return false
	}
	pref, ok := item.(preference)
	if !ok {
		return true
	}
	return pref.StreamInner()
}

func mutatingKind(kind string) bool { return kind != "read" }

type approvalMeta struct {
	kind       string
	detail     string
	path       string
	toolName   string
	toolCallID string
	fileChange *agent.FileChangePreview
}

func (rt *Runtime) authorize(ctx context.Context, meta approvalMeta) error {
	if effectivePermission(ctx, rt.cfg.Workspace.Permission) == agent.PermissionReadOnly && mutatingKind(meta.kind) {
		rt.recordDecision(ctx, meta, false, "read_only", "")
		return agent.Wrap(agent.ErrPermissionDenied, meta.kind, fmt.Errorf("read_only workspace"))
	}
	if mutatingKind(meta.kind) && rt.needsApproval(ctx) {
		if err := rt.decide(ctx, meta); err != nil {
			return err
		}
	}
	return nil
}

func (rt *Runtime) decide(ctx context.Context, meta approvalMeta) error {
	if rt.decider == nil {
		rt.recordDecision(ctx, meta, false, "no decider", "")
		return agent.Wrap(agent.ErrPermissionDenied, meta.kind, fmt.Errorf("approval required"))
	}
	st := stateFrom(ctx)
	req := agent.ApprovalRequest{
		ID:         uuid.NewString(),
		Kind:       meta.kind,
		Detail:     meta.detail,
		Path:       meta.path,
		ToolName:   meta.toolName,
		ToolCallID: meta.toolCallID,
		FileChange: meta.fileChange,
	}
	if st != nil {
		req.RunID = st.runID
		req.SessionID = st.session
	}
	req.InvocationID, req.AgentID = invocationMeta(ctx)
	if st != nil && req.InvocationID != "" {
		st.noteChildApprovalRequested(req.InvocationID, req.ID, meta.kind, meta.detail, meta.path)
	}
	decision, err := rt.decider.Decide(ctx, req)
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if st != nil && req.InvocationID != "" {
		st.noteChildApprovalResolved(req.InvocationID, req.ID, meta.kind, meta.detail, meta.path, err == nil && decision.Allow)
	}
	if err != nil {
		rt.recordDecision(ctx, meta, false, err.Error(), req.ID)
		return agent.Wrap(agent.ErrPermissionDenied, meta.kind, err)
	}
	if !decision.Allow {
		reason := decision.Reason
		if reason == "" {
			reason = "denied"
		}
		rt.recordDecision(ctx, meta, false, reason, req.ID)
		return agent.Wrap(agent.ErrPermissionDenied, meta.kind, fmt.Errorf("%s", reason))
	}
	rt.recordDecision(ctx, meta, true, decision.Reason, req.ID)
	return nil
}

func (rt *Runtime) needsApproval(ctx context.Context) bool {
	if rt.cfg.Approvals.Required {
		return true
	}
	st := stateFrom(ctx)
	return st != nil && (st.requireApproval || (st.mode == agent.ModePlan && rt.cfg.PlanRequiresApproval()))
}

func (rt *Runtime) recordDecision(ctx context.Context, meta approvalMeta, allow bool, reason, id string) {
	st := stateFrom(ctx)
	if st == nil {
		return
	}
	if id == "" {
		id = uuid.NewString()
	}
	inv, name := invocationMeta(ctx)
	st.add(agent.Event{
		AgentID: name, ToolCallID: meta.toolCallID, TraceID: inv,
		RunID:     st.runID,
		SessionID: st.session,
		Kind:      agent.EventPermissionRequest,
		Time:      time.Now().UTC(),
		Payload: agent.MustPayload(agent.PermissionPayload{
			AgentID: name, InvocationID: inv,
			ToolName:   meta.toolName,
			ToolCallID: meta.toolCallID,
			ID:         id,
			Kind:       meta.kind,
			Detail:     meta.detail,
			Path:       meta.path,
			Allowed:    allow,
			Reason:     reason,
		}),
	})
}
