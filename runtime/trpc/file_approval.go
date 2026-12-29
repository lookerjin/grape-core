package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/internal/redact"
	"trpc.group/trpc-go/trpc-agent-go/tool"
)

type fileApprovalKey struct {
	invocation string
	toolCallID string
	tool       string
}

type approvedFileWrite struct {
	tool         string
	root         string
	path         string
	beforeDigest string
	afterDigest  string
	save         *saveIn
	replace      *replaceIn
	previewable  bool
	err          error
}

func (g approvedFileWrite) matches(root string, saveArg *saveIn, replaceArg *replaceIn) bool {
	if g.root == "" || g.root != root {
		return false
	}
	switch g.tool {
	case "save_file":
		return g.save != nil && saveArg != nil && *g.save == *saveArg
	case "replace_content":
		return g.replace != nil && replaceArg != nil && *g.replace == *replaceArg
	default:
		return false
	}
}

func (st *runState) recordFileApproval(ctx context.Context, toolCallID string, grant approvedFileWrite) {
	if st == nil || toolCallID == "" {
		return
	}
	invocation, _ := invocationMeta(ctx)
	key := fileApprovalKey{invocation: invocation, toolCallID: toolCallID, tool: grant.tool}
	st.mu.Lock()
	if st.approvedFiles == nil {
		st.approvedFiles = make(map[fileApprovalKey]approvedFileWrite)
	}
	st.approvedFiles[key] = grant
	st.mu.Unlock()
}

func (st *runState) consumeFileApproval(ctx context.Context, toolName string) (approvedFileWrite, bool) {
	if st == nil {
		return approvedFileWrite{}, false
	}
	callID, ok := tool.ToolCallIDFromContext(ctx)
	if !ok || callID == "" {
		return approvedFileWrite{}, false
	}
	invocation, _ := invocationMeta(ctx)
	key := fileApprovalKey{invocation: invocation, toolCallID: callID, tool: toolName}
	st.mu.Lock()
	grant, exists := st.approvedFiles[key]
	delete(st.approvedFiles, key)
	st.mu.Unlock()
	return grant, exists
}

func (rt *Runtime) authorizeManagedFile(
	ctx context.Context,
	req *tool.PermissionRequest,
	t trackingTool,
	kind, fallbackDetail, fallbackPath string,
) error {
	if effectivePermission(ctx, rt.cfg.Workspace.Permission) == agent.PermissionReadOnly {
		rt.recordDecision(ctx, approvalMeta{
			kind: kind, detail: fallbackDetail, path: fallbackPath,
			toolName: t.managedFile, toolCallID: req.ToolCallID,
		}, false, "read_only", "")
		return agent.Wrap(agent.ErrPermissionDenied, kind, fmt.Errorf("read_only workspace"))
	}
	if !rt.needsApproval(ctx) {
		return nil
	}
	st := stateFrom(ctx)
	if st == nil || req.ToolCallID == "" {
		rt.recordDecision(ctx, approvalMeta{
			kind: kind, detail: fallbackDetail, path: fallbackPath,
			toolName: t.managedFile, toolCallID: req.ToolCallID,
		}, false, "missing tool call attribution", "")
		return agent.Wrap(agent.ErrPermissionDenied, kind, fmt.Errorf("missing tool call attribution"))
	}
	if rt.decider == nil {
		rt.recordDecision(ctx, approvalMeta{
			kind: kind, detail: fallbackDetail, path: fallbackPath,
			toolName: t.managedFile, toolCallID: req.ToolCallID,
		}, false, "no decider", "")
		return agent.Wrap(agent.ErrPermissionDenied, kind, fmt.Errorf("approval required"))
	}
	preview, grant, detail, path := rt.previewManagedFile(ctx, t.managedFile, t.workspace, req.Arguments, fallbackDetail, fallbackPath)
	meta := approvalMeta{
		kind:       kind,
		detail:     detail,
		path:       path,
		toolName:   t.managedFile,
		toolCallID: req.ToolCallID,
		fileChange: &preview,
	}
	if err := rt.decide(ctx, meta); err != nil {
		return err
	}
	st.recordFileApproval(ctx, req.ToolCallID, grant)
	return nil
}

func (rt *Runtime) previewManagedFile(
	ctx context.Context,
	op, workspace string,
	args []byte,
	fallbackDetail, fallbackPath string,
) (agent.FileChangePreview, approvedFileWrite, string, string) {
	preview := agent.FileChangePreview{
		Tool:   op,
		Action: agent.FileChangeUnavailable,
	}
	grant := approvedFileWrite{tool: op}
	detail, path := fallbackDetail, fallbackPath

	var rootArg, fileName string
	var saveArg *saveIn
	var replaceArg *replaceIn

	switch op {
	case "save_file":
		var in saveIn
		if err := json.Unmarshal(args, &in); err != nil {
			preview.Reason = fmt.Sprintf("invalid arguments: %v", err)
			grant.err = fmt.Errorf("invalid arguments: %w", err)
			return preview, grant, detail, path
		}
		rootArg, fileName = in.Root, in.FileName
		saveArg = &in
	case "replace_content":
		var in replaceIn
		if err := json.Unmarshal(args, &in); err != nil {
			preview.Reason = fmt.Sprintf("invalid arguments: %v", err)
			grant.err = fmt.Errorf("invalid arguments: %w", err)
			return preview, grant, detail, path
		}
		rootArg, fileName = in.Root, in.FileName
		replaceArg = &in
	default:
		preview.Reason = fmt.Sprintf("unsupported managed file tool %q", op)
		grant.err = errors.New(preview.Reason)
		return preview, grant, detail, path
	}
	grant.save = saveArg
	grant.replace = replaceArg

	dir, closeDir, err := rt.fileRoot(ctx, workspace, rootArg)
	if err != nil {
		preview.Reason = err.Error()
		grant.err = err
		return preview, grant, detail, path
	}
	defer closeDir()

	var change coding.FileChange
	if saveArg != nil {
		change, err = dir.PlanSave(saveArg.FileName, saveArg.Contents, saveArg.Overwrite)
	} else {
		change, err = dir.PlanReplace(replaceArg.FileName, replaceArg.OldString, replaceArg.NewString, replaceArg.NumReplacements)
	}

	preview.Root = change.Root
	preview.Path = change.Path
	if change.Root != "" && change.Path != "" {
		nativePath := filepath.FromSlash(change.Path)
		preview.TargetPath = filepath.Join(change.Root, nativePath)
		if rootArg != "" {
			detail = op
			path = filepath.Join(rootArg, nativePath)
		} else {
			detail = change.Path
			path = change.Path
		}
	} else if fileName != "" && rootArg != "" {
		detail = op
		path = filepath.Join(rootArg, filepath.FromSlash(fileName))
	}

	if err != nil {
		preview.Action = agent.FileChangeUnavailable
		preview.Previewable = false
		preview.Reason = err.Error()
		preview.Truncated = errors.Is(err, coding.ErrImageTooLarge)
		if change.Before.Exists {
			preview.BeforeExists = true
			preview.BeforeDigest = change.Before.Digest()
			preview.BeforeBytes = len(change.Before.Data)
		} else if change.AfterBytes > 0 {
			preview.BeforeDigest = change.Before.Digest()
		}
		if change.AfterBytes > 0 {
			preview.AfterBytes = change.AfterBytes
		}
		grant.root = change.Root
		grant.path = change.Path
		grant.err = err
		return preview, grant, detail, path
	}

	beforeText, beforeTrunc := redact.Truncate(string(change.Before.Data), agent.MaxApprovalPreviewBytes)
	afterText, afterTrunc := redact.Truncate(string(change.After.Data), agent.MaxApprovalPreviewBytes)
	diffText, diffTrunc := coding.UnifiedDiff(change.Path, change.Before, change.After, agent.MaxApprovalPreviewBytes)

	preview.Action = change.Action
	preview.Previewable = true
	preview.BeforeExists = change.Before.Exists
	preview.BeforeDigest = change.Before.Digest()
	preview.AfterDigest = change.After.Digest()
	preview.BeforeBytes = len(change.Before.Data)
	preview.AfterBytes = len(change.After.Data)
	preview.Before = beforeText
	preview.After = afterText
	preview.Diff = diffText
	preview.Truncated = beforeTrunc || afterTrunc || diffTrunc

	grant.root = change.Root
	grant.path = change.Path
	grant.beforeDigest = change.Before.Digest()
	grant.afterDigest = change.After.Digest()
	grant.previewable = true

	return preview, grant, detail, path
}

func (rt *Runtime) applyManagedWrite(
	ctx context.Context,
	d *coding.Directory,
	op string,
	saveArg *saveIn,
	replaceArg *replaceIn,
	plan func() (coding.FileChange, error),
) error {
	var expectedBefore string
	var expectedAfter string
	if rt.needsApproval(ctx) {
		st := stateFrom(ctx)
		if st == nil {
			return agent.Wrap(agent.ErrPermissionDenied, "write", errors.New("missing run scope"))
		}
		grant, ok := st.consumeFileApproval(ctx, op)
		if !ok {
			return agent.Wrap(agent.ErrPermissionDenied, "write", errors.New("missing bound file approval"))
		}
		if !grant.previewable {
			return rt.wrapManagedWriteErr(grant.err)
		}
		if !grant.matches(d.Path(), saveArg, replaceArg) {
			return agent.Wrap(agent.ErrPermissionDenied, "write", errors.New("approval does not match execution target"))
		}
		current, err := d.Image(grant.path)
		if err != nil {
			if errors.Is(err, coding.ErrImageTooLarge) {
				return fmt.Errorf("%w: %v", coding.ErrFileChanged, err)
			}
			return err
		}
		if current.Digest() != grant.beforeDigest {
			return coding.ErrFileChanged
		}
		expectedBefore = grant.beforeDigest
		expectedAfter = grant.afterDigest
	}

	change, err := plan()
	if err != nil {
		return rt.wrapManagedWriteErr(err)
	}
	if expectedBefore != "" {
		if change.Before.Digest() != expectedBefore || change.After.Digest() != expectedAfter {
			return coding.ErrFileChanged
		}
	} else {
		expectedBefore = change.Before.Digest()
	}
	if change.Before.Digest() == change.After.Digest() {
		return nil
	}
	if rt.turnDB == nil {
		return d.ReplaceImage(change.Path, expectedBefore, change.After)
	}
	return rt.commitTrackedWrite(ctx, d, op, change, expectedBefore)
}

func (rt *Runtime) wrapManagedWriteErr(err error) error {
	if err == nil {
		return nil
	}
	if rt.turnDB != nil && errors.Is(err, coding.ErrImageTooLarge) {
		return agent.Wrap(agent.ErrCheckpointLimit, "file", err)
	}
	return err
}
