package trpcruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func TestTaskRetryIdempotencyConcurrencyTimeoutRestartAndNewKey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.DisableCodingTools = true

	var (
		failOrig    atomic.Bool
		retryCalls  atomic.Int32
		sawPolicy   atomic.Bool
		sawState    atomic.Bool
		sawFileBody atomic.Bool
	)
	failOrig.Store(true)

	mdl := mockmodel.New("retry-model", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if failOrig.Load() {
			return nil, errors.New("transient first attempt error")
		}
		retryCalls.Add(1)
		inv, ok := trpcagent.InvocationFromContext(ctx)
		if ok && inv.RunOptions.ToolPermissionPolicy != nil {
			sawPolicy.Store(true)
		}
		if stateFrom(ctx) != nil {
			sawState.Store(true)
		}
		for _, m := range req.Messages {
			for _, p := range m.ContentParts {
				if p.File != nil && string(p.File.Data) == "retry-attachment-bytes" {
					sawFileBody.Store(true)
				}
			}
		}
		return mockmodel.Echo(ctx, req)
	})

	open := func(m model.Model) (*Runtime, *TaskHost) {
		t.Helper()
		rt, err := New(Options{AppName: "app-retry", Config: &cfg, DataDir: dir, Model: m})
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

	rt, host := open(mdl)

	// Seed Turn 1 in existing session, then submit failing original task (Turn 2) with inline attachment.
	h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-retry", Message: "turn-1"})
	if err != nil {
		t.Fatal(err)
	}
	failOrig.Store(false)
	collect(t, h1)
	retryCalls.Store(0)

	failOrig.Store(true)
	origTask, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-retry",
		Message:   "turn-2-retryable-payload",
		Mode:      agent.ModePlan,
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "doc.txt", MIME: "text/plain", Data: []byte("retry-attachment-bytes")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	origDone := waitTaskTerminal(t, host, "alice", origTask.ID)
	if origDone.Status != "failed" || origDone.InputEventID == "" {
		t.Fatalf("expected failed persisted original task, got %+v", origDone)
	}

	// Second distinct terminal task for same-RequestID conflict check.
	origTask2, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-retry-2",
		Message:   "other-task-payload",
	})
	if err != nil {
		t.Fatal(err)
	}
	origDone2 := waitTaskTerminal(t, host, "alice", origTask2.ID)
	if origDone2.Status != "failed" {
		t.Fatalf("expected failed second task, got %+v", origDone2)
	}

	failOrig.Store(false)

	// 1) Concurrent identical retry submissions: exactly one new task, model runs once.
	const workers = 8
	results := make([]agent.TaskRetryResult, workers)
	errs := make([]error, workers)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			results[idx], errs[idx] = host.RetryForUserContext(ctx, agent.TaskRetryRequest{
				UserID:    "alice",
				TaskID:    origTask.ID,
				RequestID: "req-concurrent-1",
			})
		}(i)
	}
	close(startGate)
	wg.Wait()

	var createdID string
	createdCount := 0
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v", i, errs[i])
		}
		res := results[i]
		if res.Task.ID == "" || res.Task.ID == origTask.ID {
			t.Fatalf("worker %d invalid task ID: %+v", i, res)
		}
		if res.Task.RetryOf != origTask.ID || res.Task.RetryKey != "req-concurrent-1" {
			t.Fatalf("worker %d missing traceability: %+v", i, res.Task)
		}
		if createdID == "" {
			createdID = res.Task.ID
		} else if res.Task.ID != createdID {
			t.Fatalf("concurrent duplicate created second task: %q vs %q", res.Task.ID, createdID)
		}
		if !res.Deduplicated {
			createdCount++
		}
	}
	if createdCount != 1 {
		t.Fatalf("expected exactly 1 creator, got %d", createdCount)
	}
	retriedDone := waitTaskTerminal(t, host, "alice", createdID)
	if retriedDone.Status != "completed" || retriedDone.RetryOf != origTask.ID || retriedDone.RetryKey != "req-concurrent-1" {
		t.Fatalf("unexpected retry task completion: %+v", retriedDone)
	}
	if calls := retryCalls.Load(); calls != 1 {
		t.Fatalf("expected model called once for retry, got %d", calls)
	}
	if !sawPolicy.Load() || !sawState.Load() || !sawFileBody.Load() {
		t.Fatalf("retry bypassed controlled Runtime.Start or lost attachment: policy=%t state=%t file=%t", sawPolicy.Load(), sawState.Load(), sawFileBody.Load())
	}

	// Verify original task record is completely unchanged.
	origAfter, found, err := host.LookupForUser("alice", origTask.ID)
	if err != nil || !found || origAfter != origDone {
		t.Fatalf("original task record was modified: before=%+v after=%+v found=%t err=%v", origDone, origAfter, found, err)
	}

	// Verify retry task also has verifiable #15 input capture.
	retriedInput, found, err := host.LookupInputForUserContext(ctx, "alice", createdID)
	if err != nil || !found || retriedInput.Message != "turn-2-retryable-payload" || len(retriedInput.Attachments) != 1 {
		t.Fatalf("retried task input capture mismatch: in=%+v found=%t err=%v", retriedInput, found, err)
	}

	// 2) Same RequestID with different TaskID or different parameters -> ErrTaskRetryConflict.
	if _, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask2.ID,
		RequestID: "req-concurrent-1",
	}); !errors.Is(err, agent.ErrTaskRetryConflict) {
		t.Fatalf("expected ErrTaskRetryConflict for different TaskID, got %v", err)
	}
	if _, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:     "alice",
		TaskID:     origTask.ID,
		RequestID:  "req-concurrent-1",
		Permission: agent.PermissionReadOnly,
	}); !errors.Is(err, agent.ErrTaskRetryConflict) {
		t.Fatalf("expected ErrTaskRetryConflict for different parameters, got %v", err)
	}
	if retryCalls.Load() != 1 {
		t.Fatalf("conflicting retries should not invoke model: calls=%d", retryCalls.Load())
	}

	// 3) Caller timeout while waiting on index lock -> no burn, resubmitting same RequestID succeeds once.
	idxLock := flock.New(host.index + ".lock")
	if err := idxLock.Lock(); err != nil {
		t.Fatal(err)
	}
	shortCtx, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	_, err = host.RetryForUserContext(shortCtx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask.ID,
		RequestID: "req-timeout-1",
	})
	cancelShort()
	if !errors.Is(err, context.DeadlineExceeded) {
		_ = idxLock.Close()
		t.Fatalf("expected DeadlineExceeded while lock held, got %v", err)
	}
	if err := idxLock.Close(); err != nil {
		t.Fatal(err)
	}
	resTimeout1, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask.ID,
		RequestID: "req-timeout-1",
	})
	if err != nil || resTimeout1.Deduplicated || resTimeout1.Task.ID == createdID {
		t.Fatalf("retry after timeout failed: res=%+v err=%v", resTimeout1, err)
	}
	waitTaskTerminal(t, host, "alice", resTimeout1.Task.ID)
	resTimeout2, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask.ID,
		RequestID: "req-timeout-1",
	})
	if err != nil || !resTimeout2.Deduplicated || resTimeout2.Task.ID != resTimeout1.Task.ID {
		t.Fatalf("dedup after timeout retry failed: res=%+v err=%v", resTimeout2, err)
	}
	if retryCalls.Load() != 2 {
		t.Fatalf("expected 2 total retry model calls, got %d", retryCalls.Load())
	}

	// 4) Close/restart and re-submit existing RequestID -> returns recorded task without re-running; new RequestID starts a new attempt.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt2, host2 := open(mdl)
	defer rt2.Close()

	afterRestart, err := host2.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask.ID,
		RequestID: "req-concurrent-1",
	})
	if err != nil || !afterRestart.Deduplicated || afterRestart.Task.ID != createdID || afterRestart.Task.Status != "completed" {
		t.Fatalf("post-restart dedup mismatch: res=%+v err=%v", afterRestart, err)
	}
	if retryCalls.Load() != 2 {
		t.Fatalf("post-restart dedup must not invoke model: calls=%d", retryCalls.Load())
	}

	// Simulate crash-interrupted retry task (orphaned running record with dead owner) and verify re-submission reports TaskInterrupted without auto-replay.
	crashTaskID := "00000000-0000-0000-0000-00000000c4a5"
	crashReq := agent.TaskRetryRequest{UserID: "alice", TaskID: origTask.ID, RequestID: "req-crashed-1"}
	if err := host2.indexTransaction(ctx, func() error {
		records, err := host2.load()
		if err != nil {
			return err
		}
		records[crashTaskID] = taskRecord{
			Task: agent.Task{
				AppName:   "app-retry",
				ID:        crashTaskID,
				SessionID: origTask.SessionID,
				UserID:    "alice",
				Status:    "running",
				RetryOf:   origTask.ID,
				RetryKey:  crashReq.RequestID,
				CreatedAt: time.Now().UTC(),
				UpdatedAt: time.Now().UTC(),
			},
			Owner:            crashTaskID,
			RetryFingerprint: retryRequestFingerprint(crashReq),
		}
		return host2.write(records)
	}); err != nil {
		t.Fatal(err)
	}
	crashedRes, err := host2.RetryForUserContext(ctx, crashReq)
	if err != nil || !crashedRes.Deduplicated || crashedRes.Task.ID != crashTaskID || crashedRes.Task.Status != "failed" || crashedRes.Task.Error != agent.TaskInterrupted {
		t.Fatalf("expected recovered TaskInterrupted record without auto-replay, got res=%+v err=%v", crashedRes, err)
	}
	if retryCalls.Load() != 2 {
		t.Fatalf("interrupted retry dedup must not auto-replay: calls=%d", retryCalls.Load())
	}

	// New explicit RequestID starts a fresh attempt.
	freshRes, err := host2.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    origTask.ID,
		RequestID: "req-new-attempt-after-restart",
	})
	if err != nil || freshRes.Deduplicated || freshRes.Task.ID == createdID || freshRes.Task.ID == crashTaskID {
		t.Fatalf("new RequestID should create new attempt: res=%+v err=%v", freshRes, err)
	}
	waitTaskTerminal(t, host2, "alice", freshRes.Task.ID)
	if retryCalls.Load() != 3 {
		t.Fatalf("expected 3 total retry model calls, got %d", retryCalls.Load())
	}
}

func TestTaskRetryPreconditionsScopeMissingFingerprintAndPermissionTightening(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ws := t.TempDir()

	// 1) Active task, identity mismatch, input unavailable, permission tightening.
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	mdl := mockmodel.New("precond", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return mockmodel.Echo(ctx, req)
	})

	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.DisableCodingTools = true

	rtA, err := New(Options{AppName: "app-a", Config: &cfg, DataDir: dir, Model: mdl, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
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

	activeTask, err := hostA.Start(agent.RunRequest{
		UserID:     "alice",
		SessionID:  "s-active",
		Message:    "hold-active",
		Permission: agent.PermissionWorkspaceWrite,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("active task never reached model")
	}

	// Active task must be rejected.
	if _, err := hostA.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    activeTask.ID,
		RequestID: "req-active",
	}); !errors.Is(err, agent.ErrTaskActive) {
		t.Fatalf("expected ErrTaskActive, got %v", err)
	}
	close(release)
	activeDone := waitTaskTerminal(t, hostA, "alice", activeTask.ID)

	// Identity mismatch: wrong user and wrong app -> ErrTaskNotFound.
	if _, err := hostA.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "bob",
		TaskID:    activeTask.ID,
		RequestID: "req-bob",
	}); !errors.Is(err, agent.ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound for wrong user, got %v", err)
	}
	if _, err := hostB.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    activeTask.ID,
		RequestID: "req-other-app",
	}); !errors.Is(err, agent.ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound for wrong app, got %v", err)
	}
	// Invalid request fields.
	if _, err := hostA.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    activeTask.ID,
		RequestID: " padded ",
	}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for padded request_id, got %v", err)
	}

	// Pre-persistence failed task -> ErrTaskInputUnavailable.
	unpersisted, err := hostA.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-unpersisted",
		AgentID:   "missing-agent",
		Message:   "never-persisted",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, hostA, "alice", unpersisted.ID)
	if _, err := hostA.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    unpersisted.ID,
		RequestID: "req-unpersisted",
	}); !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("expected ErrTaskInputUnavailable, got %v", err)
	}

	// Permission tightening after restart: original PermissionWorkspaceWrite rejected under PermissionReadOnly ceiling.
	if err := rtA.Close(); err != nil {
		t.Fatal(err)
	}
	tightCfg := cfg
	tightCfg.Workspace.Permission = agent.PermissionReadOnly
	rtTight, err := New(Options{AppName: "app-a", Config: &tightCfg, DataDir: dir, Model: mdl, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rtTight.Close()
	hostTight, err := NewTaskHost(rtTight)
	if err != nil {
		t.Fatal(err)
	}
	callsBefore := calls.Load()
	if _, err := hostTight.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    activeTask.ID,
		RequestID: "req-tight-reject",
	}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig under tightened read_only ceiling, got %v", err)
	}
	if calls.Load() != callsBefore {
		t.Fatalf("permission-rejected retry invoked model")
	}
	// Original record unchanged.
	if got, found, err := hostTight.LookupForUser("alice", activeTask.ID); err != nil || !found || got != activeDone {
		t.Fatalf("original record changed: %+v %t %v", got, found, err)
	}
	// Explicit narrowed override to read_only succeeds.
	narrowRes, err := hostTight.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:     "alice",
		TaskID:     activeTask.ID,
		RequestID:  "req-tight-narrow",
		Permission: agent.PermissionReadOnly,
	})
	if err != nil || narrowRes.Deduplicated {
		t.Fatalf("narrowed read_only retry should succeed: res=%+v err=%v", narrowRes, err)
	}
	waitTaskTerminal(t, hostTight, "alice", narrowRes.Task.ID)

	// 2) Registry connection scope + missing old provider fingerprint must fail closed.
	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"ok","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	regDir := t.TempDir()
	reg, err := infra.Open(infra.Options{
		Scope:             infra.Scope{App: "app-reg", User: "alice"},
		Database:          filepath.Join(regDir, "models.db"),
		AllowLoopbackHTTP: true,
		Store:             &infra.MemoryStore{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	connA, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "a", "key-a")
	if err != nil {
		t.Fatal(err)
	}
	connB, err := reg.AddKey(ctx, infra.Provider{ID: "custom", Endpoint: srv.URL, Protocol: infra.Chat}, "b", "key-b")
	if err != nil {
		t.Fatal(err)
	}
	refA := agent.ModelRef{ConnectionID: connA.ID, ModelID: "m-a"}
	refB := agent.ModelRef{ConnectionID: connB.ID, ModelID: "m-b"}

	regCfg := config.Default()
	stream := false
	regCfg.Model.Generation.Stream = &stream
	regCfg.Workspace.Root = t.TempDir()
	regCfg.Workspace.DisableCodingTools = true
	regCfg.Journal.Enabled = false

	rtReg, err := New(Options{AppName: "app-reg", Config: &regCfg, DataDir: regDir, ModelRegistry: reg})
	if err != nil {
		t.Fatal(err)
	}
	defer rtReg.Close()
	hostReg, err := NewTaskHost(rtReg)
	if err != nil {
		t.Fatal(err)
	}
	tReg, err := hostReg.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "s-reg",
		Message:   "with-file",
		ModelRef:  &refA,
		Attachments: []agent.Attachment{
			{Kind: "file", Name: "f.txt", MIME: "text/plain", ConnectionID: connA.ID, FileID: "file-retry1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, hostReg, "alice", tReg.ID)

	// Cross-connection override with provider file bound to connA -> ErrAttachmentScope.
	if _, err := hostReg.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    tReg.ID,
		RequestID: "req-cross-conn",
		ModelRef:  &refB,
	}); !errors.Is(err, infra.ErrAttachmentScope) {
		t.Fatalf("expected ErrAttachmentScope on cross-connection file retry, got %v", err)
	}

	// Simulate missing old provider fingerprint in grape_task_inputs: retry must fail closed, never trust old grant.
	if _, err := rtReg.nativeDB.ExecContext(ctx, `UPDATE grape_task_inputs SET provider_id='', provider_endpoint='', provider_protocol='' WHERE app_name=? AND user_id=? AND task_id=?`,
		"app-reg", "alice", tReg.ID); err != nil {
		t.Fatal(err)
	}
	beforeHTTP := httpCalls.Load()
	if _, err := hostReg.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    tReg.ID,
		RequestID: "req-missing-fp",
	}); !errors.Is(err, agent.ErrTaskInputUnavailable) {
		t.Fatalf("expected ErrTaskInputUnavailable when provider fingerprint is missing, got %v", err)
	}
	if httpCalls.Load() != beforeHTTP {
		t.Fatalf("retry with missing provider fingerprint made %d HTTP calls", httpCalls.Load()-beforeHTTP)
	}
}

func TestTaskRetryIndexCommitFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.DisableCodingTools = true

	var modelCalls atomic.Int32
	mdl := mockmodel.New("commit-fail", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		modelCalls.Add(1)
		return mockmodel.Echo(ctx, req)
	})
	rt, err := New(Options{AppName: "app-commit", Config: &cfg, DataDir: dir, Model: mdl})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}

	orig, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-commit", Message: "original"})
	if err != nil {
		t.Fatal(err)
	}
	waitTaskTerminal(t, host, "alice", orig.ID)
	callsBefore := modelCalls.Load()

	// Replace tasks.json with a directory under indexTransaction to force index read/commit failure.
	backup := host.index + ".bak"
	if err := host.indexTransaction(ctx, func() error {
		if err := os.Rename(host.index, backup); err != nil {
			return err
		}
		return os.Mkdir(host.index, 0o700)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    orig.ID,
		RequestID: "req-after-index-repair",
	}); err == nil {
		t.Fatal("expected retry failure when tasks.json is unreadable/unwritable")
	}
	if modelCalls.Load() != callsBefore || host.HasActive() {
		t.Fatalf("failed index commit must not launch model or leave active task: calls=%d active=%t", modelCalls.Load(), host.HasActive())
	}

	// Repair index and re-submit the exact same RequestID -> must succeed once.
	if err := host.indexTransaction(ctx, func() error {
		if err := os.Remove(host.index); err != nil {
			return err
		}
		return os.Rename(backup, host.index)
	}); err != nil {
		t.Fatal(err)
	}
	res, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
		UserID:    "alice",
		TaskID:    orig.ID,
		RequestID: "req-after-index-repair",
	})
	if err != nil || res.Deduplicated {
		t.Fatalf("retry after index repair failed: res=%+v err=%v", res, err)
	}
	waitTaskTerminal(t, host, "alice", res.Task.ID)
	if modelCalls.Load() != callsBefore+1 {
		t.Fatalf("expected exactly one retry call after repair, got %d", modelCalls.Load()-callsBefore)
	}
}

func TestTaskRetryFreshApprovalDenialBudgetAndCancellation(t *testing.T) {
	ctx := context.Background()

	t.Run("approval_denied_fresh_never_inherits_prior_grant", func(t *testing.T) {
		dir := t.TempDir()
		ws := t.TempDir()
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

		var allowNext atomic.Bool
		var approvalCalls atomic.Int32
		allowNext.Store(true)

		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			approvalCalls.Add(1)
			if allowNext.Load() {
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}
			return agent.Decision{ID: req.ID, Allow: false, Reason: "denied on retry"}, nil
		})

		var step atomic.Int32
		mdl := mockmodel.New("approve-retry", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			n := step.Add(1)
			if n == 1 || n == 3 {
				body := `{"file_name":"out.txt","contents":"first-run"}`
				if n == 3 {
					body = `{"file_name":"out.txt","contents":"should-not-overwrite","overwrite":true}`
				}
				return &model.Response{
					Done: true,
					Choices: []model.Choice{{
						Message: model.Message{
							Role: model.RoleAssistant,
							ToolCalls: []model.ToolCall{{
								ID:   fmt.Sprintf("call-%d", n),
								Type: "function",
								Function: model.FunctionDefinitionParam{
									Name:      "save_file",
									Arguments: []byte(body),
								},
							}},
						},
					}},
				}, nil
			}
			return mockmodel.Echo(ctx, req)
		})

		rt, err := New(Options{AppName: "app-approve", Config: &cfg, DataDir: dir, Model: mdl, Decider: decider})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}

		orig, err := host.Start(agent.RunRequest{
			UserID:          "alice",
			SessionID:       "s-approve",
			Message:         "write file",
			Permission:      agent.PermissionWorkspaceWrite,
			RequireApproval: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		origDone := waitTaskTerminal(t, host, "alice", orig.ID)
		if origDone.Status != "completed" || approvalCalls.Load() != 1 {
			t.Fatalf("original run did not complete with 1 approval: task=%+v approvals=%d", origDone, approvalCalls.Load())
		}
		raw1, err := os.ReadFile(filepath.Join(ws, "out.txt"))
		if err != nil || string(raw1) != "first-run" {
			t.Fatalf("unexpected initial file: %q err=%v", raw1, err)
		}

		// Deny on retry: decider must be asked again and write must NOT execute.
		allowNext.Store(false)
		res, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
			UserID:    "alice",
			TaskID:    orig.ID,
			RequestID: "req-deny-write",
		})
		if err != nil || res.Deduplicated {
			t.Fatalf("retry submission failed: res=%+v err=%v", res, err)
		}
		waitTaskTerminal(t, host, "alice", res.Task.ID)
		if approvalCalls.Load() != 2 {
			t.Fatalf("retry did not re-ask decider: approvalCalls=%d", approvalCalls.Load())
		}
		raw2, err := os.ReadFile(filepath.Join(ws, "out.txt"))
		if err != nil || !bytes.Equal(raw2, []byte("first-run")) {
			t.Fatalf("denied retry modified workspace file: %q err=%v", raw2, err)
		}
	})

	t.Run("budget_and_cancellation_still_enforced_on_retry", func(t *testing.T) {
		dir := t.TempDir()
		cfg := quietConfig(t)
		cfg.Workspace.DisableCodingTools = true
		cfg.Journal.Enabled = true
		cfg.Journal.Path = filepath.Join(dir, "journal.ndjson")
		one := 1
		cfg.Context.TotalMaxLLMCalls = &one

		var failFirst atomic.Bool
		failFirst.Store(true)
		mdl := mockmodel.New("budget-retry", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if failFirst.Load() {
				return nil, errors.New("fail first")
			}
			// Request a read tool on call 1 so a 2nd LLM call is needed, hitting TotalMaxLLMCalls=1.
			return &model.Response{
				Done: true,
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{{
							ID:   "call-budget",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      "echo_read",
								Arguments: []byte(`{}`),
							},
						}},
					},
				}},
			}, nil
		})

		rt, err := New(Options{
			AppName: "app-budget",
			Config:  &cfg,
			DataDir: dir,
			Model:   mdl,
			ToolSpecs: []ToolSpec{{
				Kind: "read",
				Tool: function.NewFunctionTool(
					func(ctx context.Context, _ struct{}) (map[string]string, error) {
						return map[string]string{"ok": "true"}, nil
					},
					function.WithName("echo_read"),
					function.WithDescription("read fixture"),
				),
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}
		orig, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-budget", Message: "hit budget"})
		if err != nil {
			t.Fatal(err)
		}
		waitTaskTerminal(t, host, "alice", orig.ID)
		callsBeforeRetry := rt.ModelCalls()

		failFirst.Store(false)
		res, err := host.RetryForUserContext(ctx, agent.TaskRetryRequest{
			UserID:    "alice",
			TaskID:    orig.ID,
			RequestID: "req-budget",
		})
		if err != nil {
			t.Fatal(err)
		}
		done := waitTaskTerminal(t, host, "alice", res.Task.ID)
		journalRaw, err := os.ReadFile(cfg.Journal.Path)
		if err != nil {
			t.Fatal(err)
		}
		if done.Status != "failed" || rt.ModelCalls() != callsBeforeRetry+1 || !strings.Contains(string(journalRaw), string(agent.ReasonBudgetExceeded)) {
			t.Fatalf("expected budget_exceeded stop after 1 retry model call: task=%+v calls=%d/%d journal=%s", done, rt.ModelCalls(), callsBeforeRetry+1, string(journalRaw))
		}

		// Cancellation & ownership enforcement on a retried task.
		cancelStarted := make(chan struct{})
		var blockNext atomic.Bool
		cancelMdl := mockmodel.New("cancel-retry", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if blockNext.Load() {
				close(cancelStarted)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return nil, errors.New("initial failure")
		})
		cfgCancel := quietConfig(t)
		cfgCancel.Workspace.DisableCodingTools = true
		rtCancel, err := New(Options{AppName: "app-cancel", Config: &cfgCancel, DataDir: t.TempDir(), Model: cancelMdl})
		if err != nil {
			t.Fatal(err)
		}
		defer rtCancel.Close()
		hostCancel, err := NewTaskHost(rtCancel)
		if err != nil {
			t.Fatal(err)
		}
		origCancel, err := hostCancel.Start(agent.RunRequest{UserID: "alice", SessionID: "s-cancel", Message: "cancel retry"})
		if err != nil {
			t.Fatal(err)
		}
		waitTaskTerminal(t, hostCancel, "alice", origCancel.ID)

		blockNext.Store(true)
		retryCancel, err := hostCancel.RetryForUserContext(ctx, agent.TaskRetryRequest{
			UserID:    "alice",
			TaskID:    origCancel.ID,
			RequestID: "req-cancel",
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-cancelStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("retried task never reached model")
		}
		if err := hostCancel.CancelForUser("bob", retryCancel.Task.ID); !errors.Is(err, agent.ErrTaskNotOwned) {
			t.Fatalf("other user cancelled retried task: %v", err)
		}
		if err := hostCancel.CancelForUser("alice", retryCancel.Task.ID); err != nil {
			t.Fatal(err)
		}
		cancelledDone := waitTaskTerminal(t, hostCancel, "alice", retryCancel.Task.ID)
		if cancelledDone.Status != "cancelled" || cancelledDone.RetryOf != origCancel.ID {
			t.Fatalf("expected cancelled retry task, got %+v", cancelledDone)
		}
	})
}
