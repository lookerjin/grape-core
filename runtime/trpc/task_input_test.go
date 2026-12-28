package trpcruntime

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/hooks"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{R: 12, G: 34, B: 56, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func waitTaskTerminal(t *testing.T, host *TaskHost, user, id string) agent.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, found, err := host.LookupForUser(user, id)
		if err != nil {
			t.Fatal(err)
		}
		if found && taskTerminal(got.Status) {
			return got
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("task %q did not reach terminal state", id)
	return agent.Task{}
}

func TestTaskInputExistingSessionBufferMutationAndRestart(t *testing.T) {
	ctx := context.Background()
	const secretKeyA = "sk-test-secret-aaa-99999"
	const secretKeyB = "sk-test-secret-bbb-88888"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"{\"summary\":\"verified\"}"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	dir := t.TempDir()
	customWS := t.TempDir()
	scope := infra.Scope{App: "app-one", User: "alice"}
	store := &infra.MemoryStore{}
	reg, err := infra.Open(infra.Options{
		Scope:             scope,
		Database:          filepath.Join(dir, "models.db"),
		AllowLoopbackHTTP: true,
		Store:             store,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()

	connA, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "conn-a", secretKeyA)
	if err != nil {
		t.Fatal(err)
	}
	connB, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "conn-b", secretKeyB)
	if err != nil {
		t.Fatal(err)
	}
	refA := agent.ModelRef{ConnectionID: connA.ID, ModelID: "model-a"}
	refB := agent.ModelRef{ConnectionID: connB.ID, ModelID: "model-b"}
	if err := reg.SetDefault(ctx, refA); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	stream := false
	cfg.Model.Generation.Stream = &stream
	cfg.Workspace.Root = t.TempDir()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.DisableCodingTools = true
	cfg.Journal.Enabled = true
	cfg.Journal.Path = filepath.Join(dir, "journal.ndjson")

	openRuntime := func(registry *infra.Registry) (*Runtime, *TaskHost) {
		t.Helper()
		rt, err := New(Options{
			AppName:         "app-one",
			Config:          &cfg,
			DataDir:         dir,
			ModelRegistry:   registry,
			TurnCheckpoints: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		host, err := NewTaskHost(rt)
		if err != nil {
			_ = rt.Close()
			t.Fatal(err)
		}
		return rt, host
	}

	rt, host := openRuntime(reg)

	// Turn 1 in existing session so Turn 2 is not the first message.
	h1, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "alice",
		SessionID: "existing-sess",
		Message:   "turn-1-earlier-message",
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "turn1.txt", MIME: "text/plain", Data: []byte("turn-1-bytes")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h1)

	origPNG := testPNGBytes(t)
	pngBuf := bytes.Clone(origPNG)
	origFile := []byte("ORIGINAL-TASK-ATTACHMENT-PAYLOAD-12345")
	fileBuf := bytes.Clone(origFile)
	origSchema := []byte(`{"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"],"additionalProperties":false}`)
	schemaBuf := bytes.Clone(origSchema)
	reasoning := &agent.ReasoningOptions{Effort: "high"}
	output := &agent.OutputSchema{
		Name:        "task_summary",
		Description: "structured task output",
		Schema:      schemaBuf,
		Strict:      true,
	}

	// Submit task using snapshotted default (refA), attachments, reasoning, output, mode, workspace, and permission constraints.
	req := agent.RunRequest{
		UserID:          "alice",
		SessionID:       "existing-sess",
		Workspace:       customWS,
		Message:         "turn-2-sensitive-submitted-request-body",
		Mode:            agent.ModePlan,
		Reasoning:       reasoning,
		Output:          output,
		Permission:      agent.PermissionReadOnly,
		RequireApproval: true,
		Attachments: []agent.Attachment{
			{Kind: "image", MIME: "image/png", Data: pngBuf},
			{Kind: "file", Name: "report.txt", MIME: "text/plain", Data: fileBuf},
			{Kind: "file", Name: "uploaded.pdf", MIME: "application/pdf", ConnectionID: connA.ID, FileID: "file-abc123"},
		},
	}
	task, err := host.Start(req)
	if err != nil {
		t.Fatal(err)
	}

	// Mutate every caller-owned buffer immediately after Start returns.
	pngBuf[0] ^= 0xff
	fileBuf[0] = 'X'
	schemaBuf[0] = '!'
	reasoning.Effort = "low"
	output.Name = "mutated_name"
	req.Attachments[1].Name = "mutated.txt"

	done := waitTaskTerminal(t, host, "alice", task.ID)
	if done.Status != "completed" || done.RunID == "" || done.InputEventID == "" {
		t.Fatalf("unexpected task state: %+v", done)
	}

	// Add Turn 3 after the task to prove reading never confuses subsequent turns.
	h3, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "alice",
		SessionID: "existing-sess",
		Message:   "turn-3-later-message",
	})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h3)

	verifyInput := func(r *Runtime, h *TaskHost) {
		t.Helper()
		got, found, err := h.LookupInputForUserContext(ctx, "alice", task.ID)
		if err != nil || !found {
			t.Fatalf("LookupInputForUserContext: found=%t err=%v", found, err)
		}
		if got.AppName != "app-one" || got.TaskID != task.ID || got.RunID != done.RunID || got.InputEventID != done.InputEventID {
			t.Fatalf("identity mismatch: %+v", got)
		}
		if got.UserID != "alice" || got.SessionID != "existing-sess" || got.Workspace != customWS {
			t.Fatalf("scope/workspace mismatch: %+v", got)
		}
		if got.Message != "turn-2-sensitive-submitted-request-body" {
			t.Fatalf("message mismatch: got %q", got.Message)
		}
		if got.Mode != agent.ModePlan || got.Permission != agent.PermissionReadOnly || !got.RequireApproval {
			t.Fatalf("mode/permission mismatch: %+v", got)
		}
		if got.ModelRef == nil || *got.ModelRef != refA || got.ModelName != "" {
			t.Fatalf("model mismatch: ref=%+v name=%q", got.ModelRef, got.ModelName)
		}
		if got.Reasoning == nil || got.Reasoning.Effort != "high" || got.Reasoning.BudgetTokens != 0 {
			t.Fatalf("reasoning mismatch: %+v", got.Reasoning)
		}
		if got.Output == nil || got.Output.Name != "task_summary" || got.Output.Description != "structured task output" || !got.Output.Strict || !bytes.Equal(got.Output.Schema, origSchema) {
			t.Fatalf("output mismatch: %+v", got.Output)
		}
		if len(got.Attachments) != 3 {
			t.Fatalf("attachments count=%d, want 3", len(got.Attachments))
		}
		att0, err := r.ReadAttachment(ctx, got.UserID, got.SessionID, got.Attachments[0].Ref)
		if err != nil || att0.Kind != "image" || att0.MIME != "image/png" || !bytes.Equal(att0.Data, origPNG) {
			t.Fatalf("image attachment mismatch: att=%+v err=%v", att0, err)
		}
		att1, err := r.ReadAttachment(ctx, got.UserID, got.SessionID, got.Attachments[1].Ref)
		if err != nil || att1.Kind != "file" || att1.Name != "report.txt" || att1.MIME != "text/plain" || !bytes.Equal(att1.Data, origFile) {
			t.Fatalf("inline file attachment mismatch: att=%+v err=%v", att1, err)
		}
		att2, err := r.ReadAttachment(ctx, got.UserID, got.SessionID, got.Attachments[2].Ref)
		if err != nil || att2.Kind != "file" || att2.Name != "uploaded.pdf" || att2.ConnectionID != connA.ID || att2.FileID != "file-abc123" || len(att2.Data) != 0 {
			t.Fatalf("provider file attachment mismatch: att=%+v err=%v", att2, err)
		}
	}

	verifyInput(rt, host)

	// Verify session.db is protected 0600 and tasks.json / journal / list do not leak input, attachments, or credentials.
	info, err := os.Stat(rt.cfg.Session.Path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("session.db perm=%o, want 0600", perm)
	}
	indexRaw, err := os.ReadFile(host.index)
	if err != nil {
		t.Fatal(err)
	}
	journalRaw, err := os.ReadFile(cfg.Journal.Path)
	if err != nil {
		t.Fatal(err)
	}
	listItems, err := host.ListForUser("alice")
	if err != nil {
		t.Fatal(err)
	}
	listRaw, _ := json.Marshal(listItems)
	b64File := base64.StdEncoding.EncodeToString(origFile)
	for _, needle := range []string{
		"turn-2-sensitive-submitted-request-body",
		"ORIGINAL-TASK-ATTACHMENT-PAYLOAD-12345",
		b64File,
		"file-abc123",
		"task_summary",
		secretKeyA,
		secretKeyB,
	} {
		if strings.Contains(string(indexRaw), needle) {
			t.Fatalf("tasks.json leaked %q", needle)
		}
		if strings.Contains(string(listRaw), needle) {
			t.Fatalf("ListForUser leaked %q", needle)
		}
		if strings.Contains(string(journalRaw), needle) {
			t.Fatalf("journal.ndjson leaked %q", needle)
		}
	}
	// Verify grape_task_inputs itself does not duplicate raw message text or inline attachment bytes.
	var storedRow string
	if err := rt.nativeDB.QueryRowContext(ctx, `SELECT message_sha256 || '|' || attachments_json FROM grape_task_inputs WHERE app_name=? AND user_id=? AND task_id=?`,
		"app-one", "alice", task.ID).Scan(&storedRow); err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{"turn-2-sensitive-submitted-request-body", "ORIGINAL-TASK-ATTACHMENT-PAYLOAD-12345", b64File, secretKeyA} {
		if strings.Contains(storedRow, needle) {
			t.Fatalf("grape_task_inputs duplicated %q", needle)
		}
	}

	// Close and restart; change default connection to connB while connA stays enabled.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reg.SetDefault(ctx, refB); err != nil {
		t.Fatal(err)
	}
	rt2, host2 := openRuntime(reg)
	defer rt2.Close()
	verifyInput(rt2, host2)
}

func TestTaskInputFailureBeforeFirstModelCall(t *testing.T) {
	ctx := context.Background()

	t.Run("failure_before_event_persistence_reports_unavailable_and_never_uses_prior_turn", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.DisableCodingTools = true
		rt := newTestRuntime(t, mockmodel.New("m", mockmodel.Echo), cfg)
		defer rt.Close()

		// Seed Turn 1 in existing session.
		h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "turn-1-good"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h1)

		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}
		// Submit Turn 2 with an unknown AgentID -> runner.Run fails in selectAgentForRun BEFORE persistCurrentTurnMessages.
		task, err := host.Start(agent.RunRequest{
			UserID:    "alice",
			SessionID: "s1",
			AgentID:   "nonexistent-agent",
			Message:   "turn-2-never-persisted",
		})
		if err != nil {
			t.Fatal(err)
		}
		done := waitTaskTerminal(t, host, "alice", task.ID)
		if done.Status != "failed" || done.InputEventID != "" {
			t.Fatalf("expected pre-persistence failure, got %+v", done)
		}
		got, found, err := host.LookupInputForUserContext(ctx, "alice", task.ID)
		if !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || got.Message != "" {
			t.Fatalf("expected ErrTaskInputUnavailable without prior turn leakage, got=%+v found=%t err=%v", got, found, err)
		}

		// Submit Turn 3 that fails in inputMessage validation BEFORE runner.Run is reached.
		taskBadAtt, err := host.Start(agent.RunRequest{
			UserID:    "alice",
			SessionID: "s1",
			Message:   "turn-3-invalid-attachment",
			Attachments: []agent.Attachment{
				{Kind: "image", MIME: "image/png", Data: []byte("not-a-png")},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		doneBadAtt := waitTaskTerminal(t, host, "alice", taskBadAtt.ID)
		if doneBadAtt.Status != "failed" || doneBadAtt.InputEventID != "" {
			t.Fatalf("expected pre-runner failure, got %+v", doneBadAtt)
		}
		gotBadAtt, foundBadAtt, errBadAtt := host.LookupInputForUserContext(ctx, "alice", taskBadAtt.ID)
		if !foundBadAtt || !errors.Is(errBadAtt, agent.ErrTaskInputUnavailable) || gotBadAtt.Message != "" {
			t.Fatalf("expected ErrTaskInputUnavailable on invalid attachment, got=%+v found=%t err=%v", gotBadAtt, foundBadAtt, errBadAtt)
		}
	})

	t.Run("failure_in_BeforeAgent_hook_after_event_persistence_preserves_exact_turn", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.DisableCodingTools = true
		cfg.Sandbox.Mode = "danger_full_access"
		dir := t.TempDir()
		var modelCalls atomic.Int32
		mdl := mockmodel.New("m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			modelCalls.Add(1)
			return mockmodel.Echo(ctx, req)
		})
		rt1, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl})
		if err != nil {
			t.Fatal(err)
		}
		h1, err := rt1.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "turn-1-good"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h1)
		if err := rt1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with a blocking BeforeRun (BeforeAgent) hook so runner.Run persists the user event then fails synchronously before any model call.
		modelCalls.Store(0)
		rt2, err := New(Options{
			Config:  &cfg,
			DataDir: dir,
			Model:   mdl,
			Hooks: []hooks.Spec{{
				Event:    hooks.BeforeRun,
				Command:  "/bin/sh",
				Args:     []string{"-c", "exit 1"},
				Blocking: true,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt2.Close()
		host, err := NewTaskHost(rt2)
		if err != nil {
			t.Fatal(err)
		}
		task, err := host.Start(agent.RunRequest{
			UserID:    "alice",
			SessionID: "s1",
			Message:   "turn-2-blocked-in-before-agent",
			Attachments: []agent.Attachment{
				{Kind: "file", Name: "doc.txt", MIME: "text/plain", Data: []byte("before-agent-data")},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		done := waitTaskTerminal(t, host, "alice", task.ID)
		if done.Status != "failed" || done.RunID == "" || done.InputEventID == "" {
			t.Fatalf("expected persisted failed task, got %+v", done)
		}
		if modelCalls.Load() != 0 {
			t.Fatalf("model should not have been called, got %d calls", modelCalls.Load())
		}
		got, found, err := host.LookupInputForUserContext(ctx, "alice", task.ID)
		if err != nil || !found || got.Message != "turn-2-blocked-in-before-agent" || len(got.Attachments) != 1 {
			t.Fatalf("unexpected lookup result: got=%+v found=%t err=%v", got, found, err)
		}
		att, err := rt2.ReadAttachment(ctx, "alice", "s1", got.Attachments[0].Ref)
		if err != nil || string(att.Data) != "before-agent-data" {
			t.Fatalf("attachment mismatch: att=%+v err=%v", att, err)
		}
	})

	t.Run("failure_on_first_model_call_preserves_exact_turn", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.DisableCodingTools = true
		dir := t.TempDir()
		var failNext atomic.Bool
		mdl := mockmodel.New("m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if failNext.Load() {
				return nil, errors.New("upstream unavailable")
			}
			return mockmodel.Echo(ctx, req)
		})
		rt, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl})
		if err != nil {
			t.Fatal(err)
		}
		h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "turn-1-good"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h1)
		failNext.Store(true)
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}
		task, err := host.Start(agent.RunRequest{
			UserID:    "alice",
			SessionID: "s1",
			Message:   "turn-2-model-failed",
		})
		if err != nil {
			t.Fatal(err)
		}
		done := waitTaskTerminal(t, host, "alice", task.ID)
		if done.Status != "failed" || done.InputEventID == "" {
			t.Fatalf("unexpected task: %+v", done)
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		rt2, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl})
		if err != nil {
			t.Fatal(err)
		}
		defer rt2.Close()
		host2, err := NewTaskHost(rt2)
		if err != nil {
			t.Fatal(err)
		}
		got, found, err := host2.LookupInputForUserContext(ctx, "alice", task.ID)
		if err != nil || !found || got.Message != "turn-2-model-failed" {
			t.Fatalf("after restart: got=%+v found=%t err=%v", got, found, err)
		}
	})
}

func TestTaskInputRewindDeleteAndAttachmentInvalidation(t *testing.T) {
	ctx := context.Background()
	cfg := quietConfig(t)
	cfg.Workspace.DisableCodingTools = true
	dir := t.TempDir()
	rt, err := New(Options{
		Config:          &cfg,
		DataDir:         dir,
		Model:           mockmodel.New("m", mockmodel.Echo),
		TurnCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}

	// Turn 1 establishes checkpoint C1.
	h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-rewind", Message: "turn-1"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h1)
	marks, err := rt.Checkpoints(ctx, "alice", "s-rewind")
	if err != nil || len(marks) < 2 {
		t.Fatalf("checkpoints: %+v err=%v", marks, err)
	}
	c1 := marks[1].RunID

	// Turn 2 via TaskHost.
	t2, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-rewind",
		Message:   "turn-2-to-be-rewound",
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "keep.txt", MIME: "text/plain", Data: []byte("keep-bytes")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, host, "alice", t2.ID)
	in2, found, err := host.LookupInputForUserContext(ctx, "alice", t2.ID)
	if err != nil || !found || len(in2.Attachments) != 1 {
		t.Fatalf("before rewind: in=%+v found=%t err=%v", in2, found, err)
	}

	// Rewind to C1: Turn 2's event disappears while Turn 1 remains.
	if err := rt.RewindSession(ctx, "alice", "s-rewind", c1); err != nil {
		t.Fatal(err)
	}
	got, found, err := host.LookupInputForUserContext(ctx, "alice", t2.ID)
	if !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || got.Message != "" {
		t.Fatalf("after rewind: expected ErrTaskInputUnavailable, got=%+v found=%t err=%v", got, found, err)
	}
	if _, err := rt.ReadAttachment(ctx, "alice", "s-rewind", in2.Attachments[0].Ref); err == nil {
		t.Fatal("ReadAttachment succeeded after rewind")
	}

	// DeleteSession + recreate with same SessionID.
	t3, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-delete", Message: "before-delete"})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, host, "alice", t3.ID)
	if _, found, err := host.LookupInputForUserContext(ctx, "alice", t3.ID); err != nil || !found {
		t.Fatalf("before delete: found=%t err=%v", found, err)
	}
	if err := rt.DeleteSession(ctx, "alice", "s-delete"); err != nil {
		t.Fatal(err)
	}
	if got, found, err := host.LookupInputForUserContext(ctx, "alice", t3.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || got.Message != "" {
		t.Fatalf("after delete: got=%+v found=%t err=%v", got, found, err)
	}
	// Recreate same session ID with a new message; t3 must remain unavailable.
	hNew, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-delete", Message: "recreated-session-msg"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hNew)
	if got, found, err := host.LookupInputForUserContext(ctx, "alice", t3.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || got.Message != "" {
		t.Fatalf("after recreate: got=%+v found=%t err=%v", got, found, err)
	}

	// Corrupted/invalidated inline attachment payload in session_events.
	t4, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-corrupt",
		Message:   "with-attachment",
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "a.txt", MIME: "text/plain", Data: []byte("good-payload")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done4 := waitTaskTerminal(t, host, "alice", t4.ID)
	oldB64 := base64.StdEncoding.EncodeToString([]byte("good-payload"))
	badB64 := base64.StdEncoding.EncodeToString([]byte("evil-payload"))
	res, err := rt.nativeDB.ExecContext(ctx, `UPDATE session_events SET event = CAST(replace(CAST(event AS TEXT), ?, ?) AS BLOB)
		WHERE app_name=? AND user_id=? AND session_id=? AND instr(CAST(event AS TEXT), ?) > 0`,
		oldB64, badB64, rt.appName, "alice", "s-corrupt", done4.InputEventID)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("expected 1 corrupted row, got %d", n)
	}
	if got, found, err := host.LookupInputForUserContext(ctx, "alice", t4.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || got.Message != "" {
		t.Fatalf("after attachment corruption: got=%+v found=%t err=%v", got, found, err)
	}
}

func TestTaskInputConnectionScopeChanges(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	dir := t.TempDir()
	scope := infra.Scope{App: "app-conn", User: "alice"}
	reg, err := infra.Open(infra.Options{
		Scope:             scope,
		Database:          filepath.Join(dir, "models.db"),
		AllowLoopbackHTTP: true,
		Store:             &infra.MemoryStore{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()

	connA, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "conn-a", "key-a")
	if err != nil {
		t.Fatal(err)
	}
	connB, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "conn-b", "key-b")
	if err != nil {
		t.Fatal(err)
	}
	refA := agent.ModelRef{ConnectionID: connA.ID, ModelID: "m-a"}
	refB := agent.ModelRef{ConnectionID: connB.ID, ModelID: "m-b"}

	cfg := config.Default()
	stream := false
	cfg.Model.Generation.Stream = &stream
	cfg.Workspace.Root = t.TempDir()
	cfg.Workspace.DisableCodingTools = true
	cfg.Journal.Enabled = false

	rt, err := New(Options{AppName: "app-conn", Config: &cfg, DataDir: dir, ModelRegistry: reg})
	if err != nil {
		t.Fatal(err)
	}
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}

	taskA, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-conn",
		Message:   "with-provider-file",
		ModelRef:  &refA,
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "ref.txt", MIME: "text/plain", ConnectionID: connA.ID, FileID: "file-scope1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, host, "alice", taskA.ID)

	taskB, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-conn-b",
		Message:   "on-conn-b",
		ModelRef:  &refB,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, host, "alice", taskB.ID)

	// Disabling connA invalidates taskA's input; re-enabling restores it.
	if err := reg.SetEnabled(ctx, connA.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, found, err := host.LookupInputForUserContext(ctx, "alice", taskA.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("disabled connection should be unavailable: found=%t err=%v", found, err)
	}
	if err := reg.SetEnabled(ctx, connA.ID, true); err != nil {
		t.Fatal(err)
	}
	if got, found, err := host.LookupInputForUserContext(ctx, "alice", taskA.ID); err != nil || !found || got.ModelRef.ConnectionID != connA.ID {
		t.Fatalf("re-enabled connection should be available: got=%+v found=%t err=%v", got, found, err)
	}

	// Removing connA permanently invalidates taskA.
	if err := reg.Remove(ctx, connA.ID); err != nil {
		t.Fatal(err)
	}
	if _, found, err := host.LookupInputForUserContext(ctx, "alice", taskA.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("removed connection should be unavailable: found=%t err=%v", found, err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen without ModelRegistry: taskB (registry-bound) must be unavailable.
	rtNoReg, err := New(Options{AppName: "app-conn", Config: &cfg, DataDir: dir, Model: mockmodel.New("m", mockmodel.Echo)})
	if err != nil {
		t.Fatal(err)
	}
	hostNoReg, err := NewTaskHost(rtNoReg)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := hostNoReg.LookupInputForUserContext(ctx, "alice", taskB.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("missing registry should make connection-bound task unavailable: found=%t err=%v", found, err)
	}

	// Submit a non-registry task C (with ModelName and attachment-only empty Message), then reopen WITH a registry: taskC must be unavailable in registry mode.
	taskC, err := hostNoReg.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-noreg",
		ModelName: "m",
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "only.txt", MIME: "text/plain", Data: []byte("attachment-only-body")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, hostNoReg, "alice", taskC.ID)
	inC, foundC, errC := hostNoReg.LookupInputForUserContext(ctx, "alice", taskC.ID)
	if errC != nil || !foundC || inC.Message != "" || inC.ModelName != "m" || len(inC.Attachments) != 1 {
		t.Fatalf("non-registry attachment-only task mismatch: in=%+v found=%t err=%v", inC, foundC, errC)
	}
	attC, err := rtNoReg.ReadAttachment(ctx, "alice", "s-noreg", inC.Attachments[0].Ref)
	if err != nil || attC.Name != "only.txt" || string(attC.Data) != "attachment-only-body" {
		t.Fatalf("ReadAttachment on attachment-only task failed: att=%+v err=%v", attC, err)
	}
	if err := rtNoReg.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with a registry bound to a different user ("bob"): app-wide LookupInput on alice's taskB must report unavailable.
	regBob, err := infra.Open(infra.Options{
		Scope:             infra.Scope{App: "app-conn", User: "bob"},
		Database:          filepath.Join(dir, "models.db"),
		AllowLoopbackHTTP: true,
		Store:             &infra.MemoryStore{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer regBob.Close()
	rtBobReg, err := New(Options{AppName: "app-conn", Config: &cfg, DataDir: dir, ModelRegistry: regBob})
	if err != nil {
		t.Fatal(err)
	}
	hostBobReg, err := NewTaskHost(rtBobReg)
	if err != nil {
		_ = rtBobReg.Close()
		t.Fatal(err)
	}
	if _, found, err := hostBobReg.LookupInputContext(ctx, taskB.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("mismatched registry principal should make taskB unavailable: found=%t err=%v", found, err)
	}
	if err := rtBobReg.Close(); err != nil {
		t.Fatal(err)
	}

	rtRegAgain, err := New(Options{AppName: "app-conn", Config: &cfg, DataDir: dir, ModelRegistry: reg})
	if err != nil {
		t.Fatal(err)
	}
	defer rtRegAgain.Close()
	hostRegAgain, err := NewTaskHost(rtRegAgain)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := hostRegAgain.LookupInputForUserContext(ctx, "alice", taskC.ID); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("non-registry task should be unavailable under active registry: found=%t err=%v", found, err)
	}
}

func TestTaskInputIsolationDisplayRedactionLegacyAndNoApprovalCarryover(t *testing.T) {
	ctx := context.Background()
	const envSecret = "GRAPE_DISPLAY_REDACTION_SECRET_777"
	t.Setenv("GRAPE_TEST_REDACT_KEY", envSecret)

	dir := t.TempDir()
	ws := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Model.APIKeyEnv = "GRAPE_TEST_REDACT_KEY"
	cfg.Journal.Enabled = true
	cfg.Journal.Path = filepath.Join(dir, "journal.ndjson")

	var approvals atomic.Int32
	decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
		approvals.Add(1)
		return agent.Decision{ID: req.ID, Allow: true}, nil
	})

	// Model requests one save_file tool call, then finishes.
	var step atomic.Int32
	mdl := mockmodel.New("m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if step.Add(1) == 1 {
			return &model.Response{
				Done: true,
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{{
							ID:   "call-1",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      "save_file",
								Arguments: []byte(`{"file_name":"out.txt","content":"approved-write"}`),
							},
						}},
					},
				}},
			}, nil
		}
		return mockmodel.Echo(ctx, req)
	})

	rtA, err := New(Options{AppName: "app-a", Config: &cfg, DataDir: dir, Model: mdl, Decider: decider})
	if err != nil {
		t.Fatal(err)
	}
	defer rtA.Close()
	hostA, err := NewTaskHost(rtA)
	if err != nil {
		t.Fatal(err)
	}

	rtB, err := New(Options{AppName: "app-b", Config: &cfg, DataDir: dir, Model: mockmodel.New("m", mockmodel.Echo)})
	if err != nil {
		t.Fatal(err)
	}
	defer rtB.Close()
	hostB, err := NewTaskHost(rtB)
	if err != nil {
		t.Fatal(err)
	}

	rawPrompt := "raw-input-containing-" + envSecret
	task, err := hostA.Start(agent.RunRequest{
		UserID:          "alice",
		SessionID:       "s-iso",
		Message:         rawPrompt,
		Permission:      agent.PermissionWorkspaceWrite,
		RequireApproval: true,
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "secret.txt", MIME: "text/plain", Data: []byte("private-attachment-bytes")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := waitTaskTerminal(t, hostA, "alice", task.ID)
	if done.Status != "completed" || approvals.Load() == 0 {
		t.Fatalf("expected completed approved task, status=%+v approvals=%d", done, approvals.Load())
	}

	// Display history is redacted, while protected task input preserves exact raw input and RequireApproval=true.
	hist, err := rtA.SessionHistory(ctx, "alice", "s-iso", 0)
	if err != nil || len(hist) == 0 {
		t.Fatalf("SessionHistory: %+v err=%v", hist, err)
	}
	if strings.Contains(hist[0].Text, envSecret) {
		t.Fatalf("SessionHistory failed to redact display text: %q", hist[0].Text)
	}
	got, found, err := hostA.LookupInputForUserContext(ctx, "alice", task.ID)
	if err != nil || !found {
		t.Fatalf("LookupInputForUserContext: found=%t err=%v", found, err)
	}
	if got.Message != rawPrompt {
		t.Fatalf("raw input mismatch: got %q, want %q", got.Message, rawPrompt)
	}
	if got.Permission != agent.PermissionWorkspaceWrite || !got.RequireApproval {
		t.Fatalf("permission constraints lost or past approval altered them: %+v", got)
	}

	// Verify other user and other app cannot retrieve input or attachment.
	if _, found, err := hostA.LookupInputForUserContext(ctx, "bob", task.ID); err != nil || found {
		t.Fatalf("other user retrieved input: found=%t err=%v", found, err)
	}
	if _, found, err := hostA.LookupInputForUserContext(ctx, "", task.ID); !errors.Is(err, agent.ErrInvalidConfig) || found {
		t.Fatalf("empty user should be rejected: found=%t err=%v", found, err)
	}
	if _, found, err := hostB.LookupInputContext(ctx, task.ID); err != nil || found {
		t.Fatalf("other app retrieved input via app-wide lookup: found=%t err=%v", found, err)
	}
	if _, found, err := hostB.LookupInputForUserContext(ctx, "alice", task.ID); err != nil || found {
		t.Fatalf("other app retrieved input via user lookup: found=%t err=%v", found, err)
	}
	if _, err := rtA.ReadAttachment(ctx, "bob", "s-iso", got.Attachments[0].Ref); err == nil {
		t.Fatal("other user read attachment")
	}
	if _, err := rtB.ReadAttachment(ctx, "alice", "s-iso", got.Attachments[0].Ref); err == nil {
		t.Fatal("other app read attachment")
	}

	// Verify tasks.json and journal do not leak raw input, attachments, or credentials.
	indexRaw, err := os.ReadFile(hostA.index)
	if err != nil {
		t.Fatal(err)
	}
	journalRaw, err := os.ReadFile(cfg.Journal.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{envSecret, rawPrompt, "private-attachment-bytes"} {
		if strings.Contains(string(indexRaw), needle) {
			t.Fatalf("tasks.json leaked %q", needle)
		}
		if strings.Contains(string(journalRaw), needle) {
			t.Fatalf("journal.ndjson leaked %q", needle)
		}
	}

	// Legacy task without grape_task_inputs row must report ErrTaskInputUnavailable, never guess from session_events.
	err = hostA.indexTransaction(ctx, func() error {
		records, err := hostA.load()
		if err != nil {
			return err
		}
		records["legacy-no-input"] = taskRecord{
			Task: agent.Task{
				AppName:   "app-a",
				ID:        "legacy-no-input",
				SessionID: "s-iso",
				UserID:    "alice",
				Status:    "completed",
				RunID:     done.RunID,
				CreatedAt: time.Now().UTC(),
				UpdatedAt: time.Now().UTC(),
			},
		}
		return hostA.write(records)
	})
	if err != nil {
		t.Fatal(err)
	}
	if legacyIn, found, err := hostA.LookupInputForUserContext(ctx, "alice", "legacy-no-input"); !found || !errors.Is(err, agent.ErrTaskInputUnavailable) || legacyIn.Message != "" {
		t.Fatalf("legacy task should report unavailable, got=%+v found=%t err=%v", legacyIn, found, err)
	}

	// Verify no approval decision rows or columns exist in grape_task_inputs.
	var cols []string
	rows, err := rtA.nativeDB.QueryContext(ctx, `PRAGMA table_info(grape_task_inputs)`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, name)
	}
	for _, col := range cols {
		if strings.Contains(col, "decision") || strings.Contains(col, "approved") || strings.Contains(col, "grant") {
			t.Fatalf("unexpected approval column in grape_task_inputs: %q", col)
		}
	}
}
