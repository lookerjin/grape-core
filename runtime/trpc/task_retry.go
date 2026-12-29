package trpcruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	infra "github.com/lookerjin/grape-core/model"
)

// RetryForUser submits one explicit, idempotent retry for an authenticated user.
func (h *TaskHost) RetryForUser(req agent.TaskRetryRequest) (agent.TaskRetryResult, error) {
	return h.RetryForUserContext(context.Background(), req)
}

// RetryForUserContext submits one explicit, idempotent retry for a non-active
// task in this app and user scope. Deduplication and publication share the
// TaskHost index transaction; execution runs through Runtime.Start with fresh
// permission, model, attachment, budget, and approval enforcement.
func (h *TaskHost) RetryForUserContext(ctx context.Context, req agent.TaskRetryRequest) (agent.TaskRetryResult, error) {
	if err := validateTaskRetryRequest(&req); err != nil {
		return agent.TaskRetryResult{}, err
	}
	fingerprint := retryRequestFingerprint(req)

	var (
		result      agent.TaskRetryResult
		launch      bool
		launchCtx   context.Context
		launchTask  agent.Task
		launchReq   agent.RunRequest
		launchOwner *flock.Flock
	)

	err := h.indexTransaction(ctx, func() error {
		records, err := h.readRecordsLocked(ctx)
		if err != nil {
			return err
		}
		for _, existing := range records {
			if !h.inScope(existing, req.UserID) || existing.RetryKey != req.RequestID {
				continue
			}
			if existing.RetryOf == req.TaskID && existing.RetryFingerprint == fingerprint {
				result = agent.TaskRetryResult{Task: existing.Task, Deduplicated: true}
				return nil
			}
			return agent.Wrap(agent.ErrTaskRetryConflict, "task retry", errors.New("retry request_id already used with different task or parameters"))
		}

		orig, ok := records[req.TaskID]
		if !ok || !h.inScope(orig, req.UserID) {
			return agent.Wrap(agent.ErrTaskNotFound, "task retry", errors.New("task not found"))
		}
		if !taskTerminal(orig.Status) || h.isActive(orig.ID) {
			return agent.Wrap(agent.ErrTaskActive, "task retry", errors.New("cannot retry an active task"))
		}

		retryReq, err := h.prepareRetryRunRequest(ctx, orig, req)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		now := time.Now().UTC()
		taskCtx, cancel := context.WithCancel(context.Background())
		newTask := agent.Task{
			AppName:   h.rt.appName,
			ID:        uuid.NewString(),
			SessionID: orig.SessionID,
			UserID:    orig.UserID,
			Status:    "running",
			RetryOf:   orig.ID,
			RetryKey:  req.RequestID,
			CreatedAt: now,
			UpdatedAt: now,
		}

		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			cancel()
			return errors.New("task host closed")
		}
		if _, active := h.cancel[orig.ID]; active {
			h.mu.Unlock()
			cancel()
			return agent.Wrap(agent.ErrTaskActive, "task retry", errors.New("cannot retry an active task"))
		}
		h.cancel[newTask.ID] = activeTask{user: orig.UserID, cancel: cancel}
		h.wg.Add(1)
		h.mu.Unlock()

		owner := flock.New(h.ownerPath(newTask.ID))
		if err := owner.Lock(); err != nil {
			h.clearCancel(newTask.ID)
			h.wg.Done()
			return errors.Join(err, owner.Close())
		}
		if err := h.saveInitialTaskInput(ctx, newTask, retryReq); err != nil {
			h.clearCancel(newTask.ID)
			h.wg.Done()
			return errors.Join(err, retireTaskOwner(owner))
		}
		records[newTask.ID] = taskRecord{
			Task:             newTask,
			Owner:            newTask.ID,
			RetryFingerprint: fingerprint,
		}
		if err := h.write(records); err != nil {
			h.clearCancel(newTask.ID)
			h.wg.Done()
			return errors.Join(err, h.deleteTaskInput(ctx, newTask.UserID, newTask.ID), retireTaskOwner(owner))
		}

		result = agent.TaskRetryResult{Task: newTask, Deduplicated: false}
		launch = true
		launchCtx = taskCtx
		launchTask = newTask
		launchReq = retryReq
		launchOwner = owner
		return nil
	})
	if err != nil {
		return agent.TaskRetryResult{}, err
	}
	if launch {
		go func() {
			defer h.wg.Done()
			h.run(context.WithValue(launchCtx, hostedTaskKey{}, launchTask.ID), launchTask, launchReq, launchOwner)
		}()
	}
	return result, nil
}

func (h *TaskHost) isActive(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.cancel[id]
	return ok
}

func validateTaskRetryRequest(req *agent.TaskRetryRequest) error {
	if req.UserID == "" {
		return agent.Invalid("task retry", errors.New("user is required"))
	}
	if req.TaskID == "" {
		return agent.Invalid("task retry", errors.New("task_id is required"))
	}
	if req.RequestID == "" || strings.TrimSpace(req.RequestID) != req.RequestID {
		return agent.Invalid("task retry", errors.New("request_id is required without surrounding whitespace"))
	}
	if req.ModelRef != nil && req.ModelName != "" {
		return agent.Invalid("task retry", errors.New("model_ref and model_name are mutually exclusive"))
	}
	if req.ModelRef != nil {
		if req.ModelRef.ConnectionID == "" || req.ModelRef.ModelID == "" {
			return agent.Invalid("task retry", errors.New("model_ref requires connection_id and model_id"))
		}
		ref := *req.ModelRef
		req.ModelRef = &ref
	}
	if req.Reasoning != nil {
		if *req.Reasoning == (agent.ReasoningOptions{}) {
			req.Reasoning = nil
		} else {
			opt := *req.Reasoning
			req.Reasoning = &opt
		}
	}
	return nil
}

func retryRequestFingerprint(req agent.TaskRetryRequest) string {
	payload := struct {
		TaskID          string                  `json:"task_id"`
		Permission      string                  `json:"permission,omitempty"`
		RequireApproval bool                    `json:"require_approval,omitempty"`
		ModelRef        *agent.ModelRef         `json:"model_ref,omitempty"`
		ModelName       string                  `json:"model_name,omitempty"`
		Reasoning       *agent.ReasoningOptions `json:"reasoning,omitempty"`
	}{
		TaskID:          req.TaskID,
		Permission:      req.Permission,
		RequireApproval: req.RequireApproval,
		ModelRef:        req.ModelRef,
		ModelName:       req.ModelName,
		Reasoning:       req.Reasoning,
	}
	raw, _ := json.Marshal(payload)
	return sha256Hex(raw)
}

func (h *TaskHost) prepareRetryRunRequest(ctx context.Context, orig taskRecord, req agent.TaskRetryRequest) (agent.RunRequest, error) {
	var empty agent.RunRequest
	opCtx, done, err := h.rt.beginSessionOperation(ctx)
	if err != nil {
		return empty, err
	}
	defer done()

	verified, err := h.verifyTaskInputEvent(opCtx, orig)
	if err != nil {
		return empty, err
	}
	rec := verified.record

	hasConnAttachment := false
	for _, att := range verified.infos {
		if att.ConnectionID != "" {
			hasConnAttachment = true
			break
		}
	}

	retryReq := agent.RunRequest{
		UserID:          orig.UserID,
		SessionID:       orig.SessionID,
		Workspace:       rec.Workspace,
		Message:         verified.rawText,
		Attachments:     cloneTaskAttachments(verified.attachments),
		Mode:            rec.Mode,
		AgentID:         rec.AgentID,
		Permission:      rec.Permission,
		RequireApproval: rec.RequireApproval || req.RequireApproval,
	}
	if req.Permission != "" {
		retryReq.Permission = req.Permission
	}
	if retryReq.Mode == "" {
		retryReq.Mode = agent.ModeDefault
	}
	switch retryReq.Mode {
	case agent.ModeDefault, agent.ModePlan, agent.ModeGoal:
	default:
		return empty, agent.Invalid("mode", fmt.Errorf("unsupported mode %q", retryReq.Mode))
	}

	// Reconstruct model selection: explicit override takes precedence over
	// recorded selection; otherwise keep the verified recorded selection.
	switch {
	case req.ModelRef != nil:
		ref := *req.ModelRef
		retryReq.ModelRef = &ref
	case req.ModelName != "":
		retryReq.ModelName = req.ModelName
	case rec.ModelConnectionID != "" || rec.ModelID != "":
		retryReq.ModelRef = &agent.ModelRef{ConnectionID: rec.ModelConnectionID, ModelID: rec.ModelID}
	default:
		retryReq.ModelName = rec.ModelName
	}

	if req.Reasoning != nil {
		opt := *req.Reasoning
		retryReq.Reasoning = &opt
	} else if rec.ReasoningEffort != "" || rec.ReasoningBudgetTokens != 0 {
		retryReq.Reasoning = &agent.ReasoningOptions{Effort: rec.ReasoningEffort, BudgetTokens: rec.ReasoningBudgetTokens}
	}
	if rec.OutputName != "" || rec.OutputDescription != "" || rec.OutputStrict || len(rec.OutputSchema) > 0 {
		retryReq.Output = &agent.OutputSchema{
			Name:        rec.OutputName,
			Description: rec.OutputDescription,
			Schema:      bytes.Clone(rec.OutputSchema),
			Strict:      rec.OutputStrict,
		}
	}

	workspace := retryReq.Workspace
	if workspace == "" {
		workspace = h.rt.cfg.Workspace.Root
	}
	if _, err := filepath.Abs(workspace); err != nil {
		return empty, agent.Invalid("workspace", err)
	}
	if err := h.rt.checkProfile(retryReq); err != nil {
		return empty, err
	}

	caps, owner, err := h.verifyRetryModelAndScope(opCtx, orig.UserID, rec, verified.infos, hasConnAttachment, req, retryReq)
	if err != nil {
		return empty, err
	}
	if retryReq.Reasoning != nil && *retryReq.Reasoning != (agent.ReasoningOptions{}) {
		if h.rt.registry == nil && (h.rt.injectedModel || h.rt.fixed != nil) {
			return empty, agent.Invalid("reasoning", errors.New("requires a Core-managed model"))
		}
		if _, err := reasoningPatch(caps, *retryReq.Reasoning, h.rt.cfg.Model.Generation.MaxTokens); err != nil {
			return empty, err
		}
	}
	if _, err := inputMessage(retryReq, caps, owner); err != nil {
		return empty, agent.Invalid("attachments", err)
	}
	if _, _, err := outputOption(retryReq.Output, caps); err != nil {
		return empty, agent.Invalid("output", err)
	}
	return retryReq, nil
}

func (h *TaskHost) verifyRetryModelAndScope(
	ctx context.Context,
	user string,
	rec taskInputRecord,
	infos []agent.AttachmentInfo,
	hasConnAttachment bool,
	req agent.TaskRetryRequest,
	retryReq agent.RunRequest,
) (agent.ModelInfo, string, error) {
	if retryReq.ModelRef == nil {
		if h.rt.registry != nil {
			if _, err := h.verifyInputConnectionScope(ctx, user, rec, infos, true); err != nil {
				return agent.ModelInfo{}, "", err
			}
			return agent.ModelInfo{}, "", agent.Invalid("model_ref", infra.ErrNotConfigured)
		}
		if hasConnAttachment {
			return agent.ModelInfo{}, "", agent.Wrap(agent.ErrTaskInputUnavailable, "task retry", infra.ErrAttachmentScope)
		}
		if retryReq.ModelName != "" && retryReq.ModelName != h.rt.model.Info().Name && !h.rt.namedModels[retryReq.ModelName] {
			return agent.ModelInfo{}, "", agent.Invalid("model_name", infra.ErrNotConfigured)
		}
		info := h.rt.model.Info()
		if retryReq.ModelName != "" && retryReq.ModelName != info.Name {
			info = unboundModel{name: retryReq.ModelName}.Info()
		}
		return h.rt.modelInfo(info), "", nil
	}

	// Using a registry connection (either recorded or explicitly overridden).
	if h.rt.registry == nil || h.rt.fixed != nil || h.rt.injectedModel {
		if req.ModelRef == nil {
			return agent.ModelInfo{}, "", agent.Wrap(agent.ErrTaskInputUnavailable, "task retry", fmt.Errorf("model connection scope unavailable without model registry: %w", infra.ErrNotConfigured))
		}
		return agent.ModelInfo{}, "", agent.Invalid("model_ref", infra.ErrNotConfigured)
	}

	// Whenever relying on the original connection or connection-bound attachments,
	// enforce strict source connection scope including non-empty provider fingerprint.
	sameConn := retryReq.ModelRef.ConnectionID == rec.ModelConnectionID
	if req.ModelRef == nil || sameConn || hasConnAttachment {
		matched, err := h.verifyInputConnectionScope(ctx, user, rec, infos, true)
		if err != nil {
			return agent.ModelInfo{}, "", err
		}
		if sameConn && matched != nil {
			return ConnectionModelInfo(*matched, retryReq.ModelRef.ModelID), matched.ID, nil
		}
	}

	// Explicitly overridden connection: validate current scope, enablement, and background policy.
	if h.rt.registry.Scope() != (infra.Scope{App: h.rt.appName, User: user}) {
		return agent.ModelInfo{}, "", agent.Wrap(agent.ErrPermissionDenied, "task retry", errors.New("model connection belongs to another scope"))
	}
	conns, err := h.rt.registry.List(ctx)
	if err != nil {
		return agent.ModelInfo{}, "", agent.Wrap(agent.ErrSession, "task retry connection scope", err)
	}
	var matched *infra.Connection
	for i := range conns {
		if conns[i].ID == retryReq.ModelRef.ConnectionID {
			matched = &conns[i]
			break
		}
	}
	if matched == nil || matched.Disabled {
		return agent.ModelInfo{}, "", agent.Wrap(agent.ErrTaskInputUnavailable, "task retry", infra.ErrNotConfigured)
	}
	if matched.UsesChatGPTPlan() || (matched.Method == "oauth" && !matched.AllowBackground) {
		return agent.ModelInfo{}, "", agent.Wrap(agent.ErrPermissionDenied, "task retry", errors.New("model connection is not authorized for background tasks"))
	}
	return ConnectionModelInfo(*matched, retryReq.ModelRef.ModelID), matched.ID, nil
}

func cloneTaskAttachments(in []agent.Attachment) []agent.Attachment {
	if len(in) == 0 {
		return nil
	}
	out := make([]agent.Attachment, len(in))
	for i, a := range in {
		a.Data = bytes.Clone(a.Data)
		out[i] = a
	}
	return out
}
