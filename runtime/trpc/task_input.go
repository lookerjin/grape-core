package trpcruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lookerjin/grape-core/agent"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

// grape_task_inputs lives inside the protected SQLite session database rather
// than the plain tasks.json index. Raw user text and attachment bytes stay in
// tRPC's native session_events table; this table stores only the non-session
// request constraints, verification digests, and anchored event/attachment
// references. No credentials or past tool approvals are stored.
const initTaskInputs = `CREATE TABLE IF NOT EXISTS grape_task_inputs (
	app_name TEXT NOT NULL,
	user_id TEXT NOT NULL,
	task_id TEXT NOT NULL,
	session_id TEXT NOT NULL,
	run_id TEXT NOT NULL DEFAULT '',
	input_event_id TEXT NOT NULL DEFAULT '',
	persisted INTEGER NOT NULL DEFAULT 0,
	message_sha256 TEXT NOT NULL DEFAULT '',
	workspace TEXT NOT NULL DEFAULT '',
	mode TEXT NOT NULL DEFAULT '',
	agent_id TEXT NOT NULL DEFAULT '',
	model_connection_id TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	model_name TEXT NOT NULL DEFAULT '',
	provider_id TEXT NOT NULL DEFAULT '',
	provider_endpoint TEXT NOT NULL DEFAULT '',
	provider_protocol TEXT NOT NULL DEFAULT '',
	reasoning_effort TEXT NOT NULL DEFAULT '',
	reasoning_budget_tokens INTEGER NOT NULL DEFAULT 0,
	output_name TEXT NOT NULL DEFAULT '',
	output_description TEXT NOT NULL DEFAULT '',
	output_strict INTEGER NOT NULL DEFAULT 0,
	output_schema BLOB DEFAULT NULL,
	permission TEXT NOT NULL DEFAULT '',
	require_approval INTEGER NOT NULL DEFAULT 0,
	attachments_json TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	PRIMARY KEY(app_name, user_id, task_id)
)`

type hostedTaskCaptureKey struct{}

type taskInputCapture struct {
	mu      sync.Mutex
	runID   string
	eventID string
}

func (c *taskInputCapture) record(runID, eventID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.runID = runID
	c.eventID = eventID
	c.mu.Unlock()
}

func (c *taskInputCapture) snapshot() (runID, eventID string) {
	if c == nil {
		return "", ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runID, c.eventID
}

type taskAttachmentRecord struct {
	agent.AttachmentInfo
	DataSHA256 string `json:"data_sha256,omitempty"`
}

type taskInputRecord struct {
	SessionID             string
	RunID                 string
	InputEventID          string
	Persisted             bool
	MessageSHA256         string
	Workspace             string
	Mode                  agent.Mode
	AgentID               string
	ModelConnectionID     string
	ModelID               string
	ModelName             string
	ProviderID            string
	ProviderEndpoint      string
	ProviderProtocol      string
	ReasoningEffort       string
	ReasoningBudgetTokens int
	OutputName            string
	OutputDescription     string
	OutputStrict          bool
	OutputSchema          []byte
	Permission            string
	RequireApproval       bool
	AttachmentsJSON       string
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (h *TaskHost) saveInitialTaskInput(ctx context.Context, task agent.Task, req agent.RunRequest) error {
	ctx, done, err := h.rt.beginSessionOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	mode := req.Mode
	if mode == "" {
		mode = agent.ModeDefault
	}
	var modelConnID, modelID, providerID, providerEndpoint, providerProtocol string
	if req.ModelRef != nil {
		modelConnID = req.ModelRef.ConnectionID
		modelID = req.ModelRef.ModelID
		if h.rt.registry != nil && modelConnID != "" && h.rt.registry.Scope() == (infra.Scope{App: h.rt.appName, User: req.UserID}) {
			if conns, err := h.rt.registry.List(ctx); err == nil {
				for _, conn := range conns {
					if conn.ID == modelConnID {
						providerID = conn.Provider.ID
						providerEndpoint = conn.Provider.Endpoint
						providerProtocol = string(conn.Provider.Protocol)
						break
					}
				}
			}
		}
	}
	var reasoningEffort string
	var reasoningBudget int
	if req.Reasoning != nil {
		reasoningEffort = req.Reasoning.Effort
		reasoningBudget = req.Reasoning.BudgetTokens
	}
	var outName, outDesc string
	var outStrict int
	var outSchema []byte
	if req.Output != nil {
		outName = req.Output.Name
		outDesc = req.Output.Description
		if req.Output.Strict {
			outStrict = 1
		}
		outSchema = bytes.Clone(req.Output.Schema)
	}
	reqApproval := 0
	if req.RequireApproval {
		reqApproval = 1
	}
	_, err = h.rt.nativeDB.ExecContext(ctx, `INSERT INTO grape_task_inputs (
		app_name, user_id, task_id, session_id, run_id, input_event_id, persisted,
		message_sha256, workspace, mode, agent_id,
		model_connection_id, model_id, model_name,
		provider_id, provider_endpoint, provider_protocol,
		reasoning_effort, reasoning_budget_tokens,
		output_name, output_description, output_strict, output_schema,
		permission, require_approval, attachments_json, created_at
	) VALUES (?,?,?,?,?,?,0, ?,?,?,?, ?,?,?, ?,?,?, ?,?, ?,?,?,?, ?,?,'',?)`,
		h.rt.appName, task.UserID, task.ID, task.SessionID, "", "",
		sha256Hex([]byte(req.Message)), req.Workspace, string(mode), req.AgentID,
		modelConnID, modelID, req.ModelName,
		providerID, providerEndpoint, providerProtocol,
		reasoningEffort, reasoningBudget,
		outName, outDesc, outStrict, outSchema,
		req.Permission, reqApproval, task.CreatedAt.UTC().UnixNano(),
	)
	if err != nil {
		return agent.Wrap(agent.ErrSession, "save task input", err)
	}
	return nil
}

func (h *TaskHost) deleteTaskInput(ctx context.Context, user, taskID string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := h.rt.nativeDB.ExecContext(ctx, `DELETE FROM grape_task_inputs WHERE app_name=? AND user_id=? AND task_id=?`, h.rt.appName, user, taskID)
	return err
}

func (rt *Runtime) observeTaskInputWrite(c *session.AppendEventContext, next func() error) error {
	err := next()
	if err != nil || c == nil || c.Event == nil {
		return err
	}
	st := stateFrom(c.Context)
	if st == nil || st.taskID == "" {
		return nil
	}
	if c.Key.AppName != rt.appName || c.Key.UserID != st.user || c.Key.SessionID != st.session {
		return nil
	}
	evt := c.Event
	if evt.ID == "" || evt.RequestID != st.runID || evt.Author != "user" || evt.Response == nil || evt.IsPartial || len(evt.Choices) == 0 {
		return nil
	}
	if evt.Choices[0].Message.Role != model.RoleUser || !evt.IsValidContent() {
		return nil
	}
	if !st.inputCaptured.CompareAndSwap(false, true) {
		return nil
	}
	if err := rt.markTaskInputPersisted(c.Context, c.Key, st.taskID, st.runID, evt); err != nil {
		st.inputCaptured.Store(false)
		return err
	}
	if st.taskCapture != nil {
		st.taskCapture.record(st.runID, evt.ID)
	}
	return nil
}

func (rt *Runtime) markTaskInputPersisted(ctx context.Context, key session.Key, taskID, runID string, evt *event.Event) error {
	msg := evt.Choices[0].Message
	manifest := make([]taskAttachmentRecord, 0)
	for i, part := range msg.ContentParts {
		a, ok := attachmentPart(part)
		if !ok {
			continue
		}
		rec := taskAttachmentRecord{
			AttachmentInfo: agent.AttachmentInfo{
				Ref:          agent.AttachmentRef{EventID: evt.ID, Choice: 0, Part: i},
				Kind:         a.Kind,
				Name:         a.Name,
				MIME:         a.MIME,
				Size:         len(a.Data),
				ConnectionID: a.ConnectionID,
				FileID:       a.FileID,
			},
		}
		if len(a.Data) > 0 {
			rec.DataSHA256 = sha256Hex(a.Data)
		}
		manifest = append(manifest, rec)
	}
	attachmentsJSON, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("marshal task attachment manifest: %w", err)
	}
	msgDigest := sha256Hex([]byte(rawMessageText(msg)))
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	res, err := rt.nativeDB.ExecContext(dbCtx, `UPDATE grape_task_inputs
		SET run_id=?, input_event_id=?, attachments_json=?, persisted=1
		WHERE app_name=? AND user_id=? AND task_id=? AND session_id=? AND persisted=0 AND message_sha256=?`,
		runID, evt.ID, string(attachmentsJSON),
		key.AppName, key.UserID, taskID, key.SessionID, msgDigest,
	)
	if err != nil {
		return agent.Wrap(agent.ErrSession, "persist task input link", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return agent.Wrap(agent.ErrSession, "persist task input link", err)
	}
	if n != 1 {
		return agent.Wrap(agent.ErrSession, "persist task input link", errors.New("matching task input record not found"))
	}
	return nil
}

// LookupInput returns the verified original request for a task in this app.
// It is an app-wide interface for embedders authorized to operate across users.
func (h *TaskHost) LookupInput(id string) (agent.TaskInput, bool, error) {
	return h.LookupInputContext(context.Background(), id)
}

// LookupInputContext bounds the index wait, event lookup, and verification by ctx.
func (h *TaskHost) LookupInputContext(ctx context.Context, id string) (agent.TaskInput, bool, error) {
	return h.lookupInput(ctx, "", id)
}

// LookupInputForUser returns the verified original request for a task in this
// app owned by the authenticated user.
func (h *TaskHost) LookupInputForUser(user, id string) (agent.TaskInput, bool, error) {
	return h.LookupInputForUserContext(context.Background(), user, id)
}

// LookupInputForUserContext bounds the index wait, event lookup, and verification by ctx.
func (h *TaskHost) LookupInputForUserContext(ctx context.Context, user, id string) (agent.TaskInput, bool, error) {
	if user == "" {
		return agent.TaskInput{}, false, agent.Invalid("task scope", errors.New("user is required"))
	}
	return h.lookupInput(ctx, user, id)
}

type verifiedTaskInput struct {
	record      taskInputRecord
	rawText     string
	infos       []agent.AttachmentInfo
	attachments []agent.Attachment
}

func (h *TaskHost) verifyTaskInputEvent(ctx context.Context, record taskRecord) (verifiedTaskInput, error) {
	var empty verifiedTaskInput
	rec, foundRecord, err := h.loadTaskInputRecord(ctx, record.UserID, record.ID)
	if err != nil {
		return empty, err
	}
	if !foundRecord {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("original input was not recorded for this task"))
	}
	if rec.SessionID != record.SessionID {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("task session mismatch"))
	}
	if !rec.Persisted || rec.InputEventID == "" || rec.RunID == "" {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("task input was not persisted before failure"))
	}
	if (record.RunID != "" && record.RunID != rec.RunID) || (record.InputEventID != "" && record.InputEventID != rec.InputEventID) {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("task input anchor does not match task record"))
	}
	evt, foundEvent, err := h.rt.readUserEvent(ctx, record.UserID, record.SessionID, rec.InputEventID)
	if err != nil {
		return empty, agent.Wrap(agent.ErrSession, "task input", err)
	}
	if !foundEvent {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("persisted input event is missing, deleted, or rewound"))
	}
	if evt.ID != rec.InputEventID || evt.RequestID != rec.RunID || evt.Author != "user" || evt.Response == nil || evt.IsPartial || len(evt.Choices) == 0 {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("anchored session event does not match task run"))
	}
	msg := evt.Choices[0].Message
	if msg.Role != model.RoleUser {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("anchored session event is not a user message"))
	}
	rawText := rawMessageText(msg)
	if sha256Hex([]byte(rawText)) != rec.MessageSHA256 {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("persisted input text no longer matches recorded digest"))
	}
	infos, attachments, err := verifyTaskAttachmentsWithData(rec.InputEventID, msg, rec.AttachmentsJSON)
	if err != nil {
		return empty, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", err)
	}
	return verifiedTaskInput{
		record:      rec,
		rawText:     rawText,
		infos:       infos,
		attachments: attachments,
	}, nil
}

func (h *TaskHost) lookupInput(ctx context.Context, user, id string) (agent.TaskInput, bool, error) {
	var empty agent.TaskInput
	tasks, err := h.readRecords(ctx)
	if err != nil {
		return empty, false, err
	}
	record, ok := tasks[id]
	if !ok || !h.inScope(record, user) {
		return empty, false, nil
	}
	ctx, done, err := h.rt.beginSessionOperation(ctx)
	if err != nil {
		return empty, true, err
	}
	defer done()
	verified, err := h.verifyTaskInputEvent(ctx, record)
	if err != nil {
		return empty, true, err
	}
	rec := verified.record
	if _, err := h.verifyInputConnectionScope(ctx, record.UserID, rec, verified.infos, false); err != nil {
		return empty, true, err
	}
	out := agent.TaskInput{
		AppName:         h.rt.appName,
		TaskID:          record.ID,
		RunID:           rec.RunID,
		InputEventID:    rec.InputEventID,
		UserID:          record.UserID,
		SessionID:       record.SessionID,
		Workspace:       rec.Workspace,
		Message:         verified.rawText,
		Attachments:     verified.infos,
		Mode:            rec.Mode,
		AgentID:         rec.AgentID,
		ModelName:       rec.ModelName,
		Permission:      rec.Permission,
		RequireApproval: rec.RequireApproval,
	}
	if rec.ModelConnectionID != "" || rec.ModelID != "" {
		out.ModelRef = &agent.ModelRef{ConnectionID: rec.ModelConnectionID, ModelID: rec.ModelID}
	}
	if rec.ReasoningEffort != "" || rec.ReasoningBudgetTokens != 0 {
		out.Reasoning = &agent.ReasoningOptions{Effort: rec.ReasoningEffort, BudgetTokens: rec.ReasoningBudgetTokens}
	}
	if rec.OutputName != "" || rec.OutputDescription != "" || rec.OutputStrict || len(rec.OutputSchema) > 0 {
		out.Output = &agent.OutputSchema{
			Name:        rec.OutputName,
			Description: rec.OutputDescription,
			Schema:      bytes.Clone(rec.OutputSchema),
			Strict:      rec.OutputStrict,
		}
	}
	return out, true, nil
}

func (h *TaskHost) loadTaskInputRecord(ctx context.Context, user, taskID string) (taskInputRecord, bool, error) {
	var rec taskInputRecord
	var mode string
	var persisted, outStrict, reqApproval int
	err := h.rt.nativeDB.QueryRowContext(ctx, `SELECT
		session_id, run_id, input_event_id, persisted, message_sha256,
		workspace, mode, agent_id,
		model_connection_id, model_id, model_name,
		provider_id, provider_endpoint, provider_protocol,
		reasoning_effort, reasoning_budget_tokens,
		output_name, output_description, output_strict, output_schema,
		permission, require_approval, attachments_json
		FROM grape_task_inputs
		WHERE app_name=? AND user_id=? AND task_id=?`,
		h.rt.appName, user, taskID,
	).Scan(
		&rec.SessionID, &rec.RunID, &rec.InputEventID, &persisted, &rec.MessageSHA256,
		&rec.Workspace, &mode, &rec.AgentID,
		&rec.ModelConnectionID, &rec.ModelID, &rec.ModelName,
		&rec.ProviderID, &rec.ProviderEndpoint, &rec.ProviderProtocol,
		&rec.ReasoningEffort, &rec.ReasoningBudgetTokens,
		&rec.OutputName, &rec.OutputDescription, &outStrict, &rec.OutputSchema,
		&rec.Permission, &reqApproval, &rec.AttachmentsJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return rec, false, nil
	}
	if err != nil {
		return rec, false, agent.Wrap(agent.ErrSession, "load task input", err)
	}
	rec.Mode = agent.Mode(mode)
	rec.Persisted = persisted != 0
	rec.OutputStrict = outStrict != 0
	rec.RequireApproval = reqApproval != 0
	return rec, true, nil
}

func verifyTaskAttachmentsWithData(eventID string, msg model.Message, manifestJSON string) ([]agent.AttachmentInfo, []agent.Attachment, error) {
	var manifest []taskAttachmentRecord
	if manifestJSON != "" {
		if err := json.Unmarshal([]byte(manifestJSON), &manifest); err != nil {
			return nil, nil, fmt.Errorf("invalid attachment manifest: %w", err)
		}
	}
	actualCount := 0
	for _, part := range msg.ContentParts {
		if _, ok := attachmentPart(part); ok {
			actualCount++
		}
	}
	if actualCount != len(manifest) {
		return nil, nil, fmt.Errorf("attachment count mismatch: expected %d, found %d", len(manifest), actualCount)
	}
	if len(manifest) == 0 {
		return nil, nil, nil
	}
	infos := make([]agent.AttachmentInfo, 0, len(manifest))
	attachments := make([]agent.Attachment, 0, len(manifest))
	for _, expected := range manifest {
		if expected.Ref.EventID != eventID || expected.Ref.Choice != 0 || expected.Ref.Part < 0 || expected.Ref.Part >= len(msg.ContentParts) {
			return nil, nil, errors.New("attachment reference out of range")
		}
		actual, ok := attachmentPart(msg.ContentParts[expected.Ref.Part])
		if !ok {
			return nil, nil, errors.New("attachment part missing from persisted event")
		}
		if actual.Kind != expected.Kind || actual.Name != expected.Name || actual.MIME != expected.MIME ||
			len(actual.Data) != expected.Size || actual.ConnectionID != expected.ConnectionID || actual.FileID != expected.FileID {
			return nil, nil, errors.New("persisted attachment metadata does not match recorded input")
		}
		if expected.FileID != "" {
			if len(actual.Data) != 0 || !fileIDPattern.MatchString(actual.FileID) {
				return nil, nil, errors.New("invalid provider file reference")
			}
		} else {
			if len(actual.Data) == 0 || sha256Hex(actual.Data) != expected.DataSHA256 {
				return nil, nil, errors.New("persisted inline attachment bytes failed digest verification")
			}
		}
		actual.Data = bytes.Clone(actual.Data)
		infos = append(infos, expected.AttachmentInfo)
		attachments = append(attachments, actual)
	}
	return infos, attachments, nil
}

func (h *TaskHost) verifyInputConnectionScope(ctx context.Context, user string, rec taskInputRecord, attachments []agent.AttachmentInfo, requireProviderFingerprint bool) (*infra.Connection, error) {
	hasConnAttachment := false
	hasFileIDAttachment := false
	for _, att := range attachments {
		if att.ConnectionID != "" {
			hasConnAttachment = true
		}
		if att.FileID != "" {
			hasFileIDAttachment = true
		}
	}
	if rec.ModelConnectionID != "" || hasConnAttachment {
		if h.rt.registry == nil {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection scope unavailable without model registry: %w", infra.ErrNotConfigured))
		}
		if h.rt.registry.Scope() != (infra.Scope{App: h.rt.appName, User: user}) {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection belongs to another scope: %w", agent.ErrPermissionDenied))
		}
		if rec.ModelConnectionID == "" {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", infra.ErrAttachmentScope)
		}
		conns, err := h.rt.registry.List(ctx)
		if err != nil {
			return nil, agent.Wrap(agent.ErrSession, "task input connection scope", err)
		}
		var matched *infra.Connection
		for i := range conns {
			if conns[i].ID == rec.ModelConnectionID {
				matched = &conns[i]
				break
			}
		}
		if matched == nil {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection no longer exists in scope: %w", infra.ErrNotConfigured))
		}
		if matched.Disabled {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection is disabled: %w", infra.ErrNotConfigured))
		}
		if matched.UsesChatGPTPlan() || (matched.Method == "oauth" && !matched.AllowBackground) {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection is not authorized for background tasks: %w", agent.ErrPermissionDenied))
		}
		if requireProviderFingerprint && (rec.ProviderID == "" || rec.ProviderEndpoint == "" || rec.ProviderProtocol == "") {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", errors.New("recorded model connection provider fingerprint is missing"))
		}
		if rec.ProviderID != "" && (matched.Provider.ID != rec.ProviderID || matched.Provider.Endpoint != rec.ProviderEndpoint || string(matched.Provider.Protocol) != rec.ProviderProtocol) {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("model connection provider changed: %w", infra.ErrNotConfigured))
		}
		for _, att := range attachments {
			if att.FileID != "" && att.ConnectionID != rec.ModelConnectionID {
				return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", infra.ErrAttachmentScope)
			}
		}
		return matched, nil
	}
	if h.rt.registry != nil {
		if hasFileIDAttachment {
			return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", infra.ErrAttachmentScope)
		}
		return nil, agent.Wrap(agent.ErrTaskInputUnavailable, "task input", fmt.Errorf("task input has no registry connection for active runtime: %w", infra.ErrNotConfigured))
	}
	return nil, nil
}
