package trpcruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	"github.com/mattn/go-sqlite3"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func waitForRunDone(t *testing.T, h agent.RunHandle) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if h.Status().Status != agent.StatusPending {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run did not finish: %+v", h.Status())
}

func waitForTaskStatus(t *testing.T, host *TaskHost, user, taskID string) agent.Task {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		cur, ok, err := host.LookupForUser(user, taskID)
		if err != nil {
			t.Fatal(err)
		}
		if ok && taskTerminal(cur.Status) {
			return cur
		}
		time.Sleep(15 * time.Millisecond)
	}
	cur, _, _ := host.LookupForUser(user, taskID)
	t.Fatalf("task %s did not settle: %+v", taskID, cur)
	return agent.Task{}
}

func drainAllUsagePages(t *testing.T, rt *Runtime, opts agent.UsageQueryOptions) ([]agent.UsageRecord, string) {
	t.Helper()
	var all []agent.UsageRecord
	cur := opts.Cursor
	for i := 0; i < 100; i++ {
		q := opts
		q.Cursor = cur
		page, err := rt.ListUsagePage(context.Background(), q)
		if err != nil {
			t.Fatalf("ListUsagePage(%+v): %v", q, err)
		}
		all = append(all, page.Records...)
		cur = page.NextCursor
		if !page.HasMore {
			return all, cur
		}
	}
	t.Fatal("pagination did not terminate")
	return nil, ""
}

func TestUsageLedgerForegroundBackgroundNoConsumerAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ws := t.TempDir()

	newRT := func(mdl model.Model) *Runtime {
		t.Helper()
		cfg := config.Default()
		cfg.Workspace.Root = ws
		cfg.Model.Generation.Stream = boolPtr(false)
		cfg.Journal.Enabled = false
		rt, err := New(Options{
			AppName:         "ledger-restart",
			Config:          &cfg,
			Model:           mdl,
			DataDir:         dir,
			TurnCheckpoints: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}

	var callSeq atomic.Int32
	mdl := mockmodel.New("route-alias", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		n := callSeq.Add(1)
		return &model.Response{
			ID:      fmt.Sprintf("resp-%d", n),
			Model:   fmt.Sprintf("actual-model-%d", n),
			Object:  model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{Message: model.NewAssistantMessage(fmt.Sprintf("reply-%d", n))}},
			Usage: &model.Usage{
				PromptTokens:          50,
				CompletionTokens:      27,
				TotalTokens:           77,
				PromptTokensDetails:   model.PromptTokensDetails{CachedTokens: 10},
				PromptCacheAccounting: model.PromptCacheAccountingInclusive,
			},
		}, nil
	})

	rt := newRT(mdl)
	var fgRunID, closedRunID, bgTaskID string

	// 1) Foreground run where NOBODY ever reads handle.Events().
	h1, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "alice",
		SessionID: "fg-unread",
		Workspace: ws,
		Message:   "hello foreground unread",
	})
	if err != nil {
		t.Fatal(err)
	}
	fgRunID = h1.ID()
	waitForRunDone(t, h1)
	if err := h1.Close(); err != nil {
		t.Fatal(err)
	}

	// 2) Foreground run where subscription is closed after completion without draining Events().
	h2, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "alice",
		SessionID: "fg-closed",
		Workspace: ws,
		Message:   "hello foreground closed",
	})
	if err != nil {
		t.Fatal(err)
	}
	closedRunID = h2.ID()
	waitForRunDone(t, h2)
	if err := h2.Close(); err != nil {
		t.Fatal(err)
	}

	// 3) Background task via TaskHost.
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}
	task, err := host.Start(agent.RunRequest{
		UserID:    "alice",
		SessionID: "bg-sess",
		Workspace: ws,
		Message:   "hello background",
	})
	if err != nil {
		t.Fatal(err)
	}
	bgTaskID = task.ID
	settledTask := waitForTaskStatus(t, host, "alice", bgTaskID)
	if settledTask.Status != "completed" {
		t.Fatalf("background task failed: %+v", settledTask)
	}

	// 4) Independent side question against fg-unread session.
	sideAns, err := rt.AskSide(ctx, "alice", "fg-unread", "quick side check", nil)
	if err != nil {
		t.Fatal(err)
	}
	if sideAns.Usage == nil || sideAns.Usage.CallID == "" {
		t.Fatalf("missing side usage: %+v", sideAns)
	}

	callsBeforeQuery := mdl.Calls()
	if callsBeforeQuery != 4 {
		t.Fatalf("expected 4 model calls, got %d", callsBeforeQuery)
	}

	// Query before restart via agent.UsageLedger interface.
	var ledger agent.UsageLedger = rt
	page, err := ledger.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Records) != 4 || page.HasMore {
		t.Fatalf("before restart: len=%d hasMore=%v", len(page.Records), page.HasMore)
	}
	if mdl.Calls() != callsBeforeQuery {
		t.Fatalf("ListUsagePage triggered model calls: before=%d after=%d", callsBeforeQuery, mdl.Calls())
	}

	// Delete one conversation session and verify usage ledger records remain intact.
	if err := rt.DeleteSession(ctx, "alice", "fg-unread"); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SessionHistory(ctx, "alice", "fg-unread", 0); !errors.Is(err, agent.ErrSessionNotFound) {
		t.Fatalf("expected deleted session, got err=%v", err)
	}

	// Simulate process restart: close and reopen fresh runtime on same DataDir with an unused model.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	restartModel := mockmodel.New("never-called", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		return nil, errors.New("query must not call model")
	})
	rt2 := newRT(restartModel)
	defer rt2.Close()

	afterRestart, _ := drainAllUsagePages(t, rt2, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if len(afterRestart) != 4 {
		t.Fatalf("after restart: got %d records, want 4", len(afterRestart))
	}
	if restartModel.Calls() != 0 {
		t.Fatalf("query on restarted runtime called model %d times", restartModel.Calls())
	}

	byOrigin := map[agent.UsageOrigin][]agent.UsageRecord{}
	seenCallIDs := map[string]struct{}{}
	for i, rec := range afterRestart {
		if i > 0 && rec.Seq <= afterRestart[i-1].Seq {
			t.Fatalf("seq not strictly increasing: %d <= %d", rec.Seq, afterRestart[i-1].Seq)
		}
		if rec.AppName != "ledger-restart" || rec.UserID != "alice" || rec.Usage.CallID == "" {
			t.Fatalf("bad record metadata: %+v", rec)
		}
		if _, dup := seenCallIDs[rec.Usage.CallID]; dup {
			t.Fatalf("duplicate CallID %q", rec.Usage.CallID)
		}
		seenCallIDs[rec.Usage.CallID] = struct{}{}
		if rec.Usage.TotalTokens != 77 || rec.Usage.PromptCacheAccounting != agent.PromptCacheAccountingInclusive ||
			rec.Usage.CacheReadTokens == nil || *rec.Usage.CacheReadTokens != 10 || rec.Usage.CacheWriteTokens != nil {
			t.Fatalf("usage fields not preserved: %+v", rec.Usage)
		}
		byOrigin[rec.Origin] = append(byOrigin[rec.Origin], rec)
	}
	if len(byOrigin[agent.UsageOriginForeground]) != 2 || len(byOrigin[agent.UsageOriginBackground]) != 1 || len(byOrigin[agent.UsageOriginSideQuestion]) != 1 {
		t.Fatalf("unexpected origin breakdown: %+v", byOrigin)
	}
	if byOrigin[agent.UsageOriginForeground][0].RunID != fgRunID || byOrigin[agent.UsageOriginForeground][1].RunID != closedRunID {
		t.Fatalf("foreground run IDs mismatch: %+v", byOrigin[agent.UsageOriginForeground])
	}
	bgRec := byOrigin[agent.UsageOriginBackground][0]
	if bgRec.TaskID != bgTaskID || bgRec.RunID == "" || bgRec.SessionID != "bg-sess" {
		t.Fatalf("background correlation mismatch: %+v", bgRec)
	}
	sideRec := byOrigin[agent.UsageOriginSideQuestion][0]
	if sideRec.Usage.CallID != sideAns.Usage.CallID || sideRec.SessionID != "fg-unread" || sideRec.RunID != "" || sideRec.TaskID != "" {
		t.Fatalf("side question correlation mismatch: %+v", sideRec)
	}
}

func TestUsageLedgerDedupMultiToolIdenticalAndIncrementalPagination(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = false
	cfg.Model.Generation.Stream = boolPtr(false)

	var callNum atomic.Int32
	mdl := mockmodel.New("dedup-model", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		n := callNum.Add(1)
		if n == 1 {
			// 3 tool calls in ONE model response: must record ONCE (77 tokens), not 3x.
			return &model.Response{
				ID:     "reused-id",
				Model:  "actual-v1",
				Object: model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{
					Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(3)},
				}},
				Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
			}, nil
		}
		// Identical token count (77) and identical reused provider ID: must record as distinct call!
		return &model.Response{
			ID:      "reused-id",
			Model:   "actual-v1",
			Object:  model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{Message: model.NewAssistantMessage(fmt.Sprintf("ok-%d", n))}},
			Usage:   &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
		}, nil
	})
	rt := newTestRuntime(t, mdl, cfg)
	defer rt.Close()

	// Run 1: multi-tool (call 1) + final reply (call 2) => 2 usage records.
	h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Workspace: ws, Message: "list"})
	if err != nil {
		t.Fatal(err)
	}
	ev1 := collect(t, h1)
	assertEventStreamInvariants(t, ev1, 3, agent.EventCompleted)
	streamUsages := collectUsageEvents(ev1)
	if len(streamUsages) != 2 {
		t.Fatalf("stream usages = %d, want 2", len(streamUsages))
	}

	page1, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page1.Records) != 2 {
		t.Fatalf("ledger records = %d, want 2", len(page1.Records))
	}
	// Stream CallIDs match ledger CallIDs 1-to-1.
	if page1.Records[0].Usage.CallID != streamUsages[0].Usage.CallID || page1.Records[1].Usage.CallID != streamUsages[1].Usage.CallID {
		t.Fatalf("call ID mismatch between stream and ledger")
	}

	// Duplicate write of the exact same record must be deduplicated cleanly.
	if err := rt.recordUsage(ctx, page1.Records[0]); err != nil {
		t.Fatal(err)
	}
	if err := rt.recordUsage(ctx, page1.Records[1]); err != nil {
		t.Fatal(err)
	}
	again, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Records) != 2 || again.Records[0].Seq != page1.Records[0].Seq || again.Records[1].Seq != page1.Records[1].Seq {
		t.Fatalf("duplicate write mutated ledger: %+v", again.Records)
	}

	// Add 3 more calls across sessions so we have 5 records total to paginate.
	for i := 2; i <= 4; i++ {
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: fmt.Sprintf("s%d", i), Workspace: ws, Message: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		_ = collect(t, h)
	}

	// Paginate with Limit=2, re-reading page 1 and page 2 twice to verify idempotency.
	p1a, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	p1b, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(p1a.Records) != 2 || !p1a.HasMore || p1a.NextCursor == "" || p1a.NextCursor != p1b.NextCursor || p1a.Records[0].Seq != p1b.Records[0].Seq {
		t.Fatalf("page 1 non-idempotent: a=%+v b=%+v", p1a, p1b)
	}

	p2a, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2, Cursor: p1a.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	p2b, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2, Cursor: p1a.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p2a.Records) != 2 || !p2a.HasMore || p2a.NextCursor != p2b.NextCursor || p2a.Records[0].Seq != p2b.Records[0].Seq {
		t.Fatalf("page 2 non-idempotent: a=%+v b=%+v", p2a, p2b)
	}

	p3, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2, Cursor: p2a.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p3.Records) != 1 || p3.HasMore || p3.NextCursor == "" {
		t.Fatalf("page 3 unexpected: %+v", p3)
	}

	// Poll at tail before new writes: empty slice, cursor echoed.
	tailEmpty, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 2, Cursor: p3.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(tailEmpty.Records) != 0 || tailEmpty.HasMore || tailEmpty.NextCursor != p3.NextCursor {
		t.Fatalf("tail poll unexpected: %+v", tailEmpty)
	}

	// New call via background TaskHost; incremental poll from saved tail cursor gets ONLY that new call.
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}
	bgTask, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-bg", Workspace: ws, Message: "bg"})
	if err != nil {
		t.Fatal(err)
	}
	if st := waitForTaskStatus(t, host, "alice", bgTask.ID); st.Status != "completed" {
		t.Fatalf("bg task failed: %+v", st)
	}
	incPage, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5, Cursor: tailEmpty.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(incPage.Records) != 1 || incPage.HasMore || incPage.Records[0].TaskID != bgTask.ID || incPage.Records[0].Origin != agent.UsageOriginBackground {
		t.Fatalf("incremental poll missed or duplicated: %+v", incPage)
	}

	// Filtered queries by SessionID, RunID, TaskID and scope-bound cursor validation.
	byRun, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", RunID: h1.ID(), Limit: 10})
	if err != nil || len(byRun.Records) != 2 {
		t.Fatalf("filter by run: err=%v len=%d", err, len(byRun.Records))
	}
	byTask, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", TaskID: bgTask.ID, Limit: 10})
	if err != nil || len(byTask.Records) != 1 {
		t.Fatalf("filter by task: err=%v len=%d", err, len(byTask.Records))
	}
	if _, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", SessionID: "s1", Limit: 10, Cursor: p1a.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for filter scope mismatch cursor, got %v", err)
	}
}

func TestUsageLedgerConcurrencyParallelSubagentsAndObservation(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = false
	cfg.Model.Generation.Stream = boolPtr(false)

	readOnlyTool := function.NewFunctionTool(func(ctx context.Context, in struct{}) (string, error) {
		return "ok", nil
	}, function.WithName("inspect_ro"), function.WithDescription("read-only probe"))

	var childCount atomic.Int32
	parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{
				ID:      "parent-final",
				Model:   "parent-actual",
				Choices: []model.Choice{{Message: model.NewAssistantMessage("merged")}},
				Usage:   &model.Usage{PromptTokens: 40, CompletionTokens: 10, TotalTokens: 50},
			}, nil
		}
		return &model.Response{
			ID:    "parent-call",
			Model: "parent-actual",
			Choices: []model.Choice{{
				Message: model.Message{
					Role: model.RoleAssistant,
					ToolCalls: []model.ToolCall{
						{ID: "sub-a", Type: "function", Function: model.FunctionDefinitionParam{Name: "reader_a", Arguments: []byte(`{"request":"a"}`)}},
						{ID: "sub-b", Type: "function", Function: model.FunctionDefinitionParam{Name: "reader_b", Arguments: []byte(`{"request":"b"}`)}},
					},
				},
			}},
			Usage: &model.Usage{PromptTokens: 30, CompletionTokens: 10, TotalTokens: 40},
		}, nil
	})
	childModel := mockmodel.New("child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		n := childCount.Add(1)
		time.Sleep(15 * time.Millisecond)
		return &model.Response{
			ID:      fmt.Sprintf("child-%d", n),
			Model:   "child-actual",
			Choices: []model.Choice{{Message: model.NewAssistantMessage("child-done")}},
			Usage: &model.Usage{
				PromptTokens:          15,
				CompletionTokens:      5,
				TotalTokens:           20,
				PromptTokensDetails:   model.PromptTokensDetails{CacheReadTokens: 4},
				PromptCacheAccounting: model.PromptCacheAccountingExclusive,
			},
		}, nil
	})

	rt, err := New(Options{
		Config:  &cfg,
		Model:   parentModel,
		DataDir: t.TempDir(),
		Subagents: []SubagentSpec{
			{Name: "reader_a", Instruction: "read a", Model: childModel, ToolSpecs: []ToolSpec{{Tool: readOnlyTool, Kind: "read"}}},
			{Name: "reader_b", Instruction: "read b", Model: childModel, ToolSpecs: []ToolSpec{{Tool: readOnlyTool, Kind: "read"}}},
		},
		SubagentConcurrency: tool.ConcurrencyConfig{
			Groups: []tool.ConcurrencyGroup{
				{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Run 3 concurrent foreground runs (each spawning 2 parallel subagents = 4 model calls per run = 12 total)
	// alongside concurrent ListUsagePage readers.
	const runs = 3
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				_, _ = rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5})
			}
		}
	}()

	var wg sync.WaitGroup
	errs := make(chan error, runs)
	for i := 0; i < runs; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := rt.Start(ctx, agent.RunRequest{
				UserID:    "alice",
				SessionID: fmt.Sprintf("par-%d", i),
				Workspace: ws,
				Message:   "fan out",
			})
			if err != nil {
				errs <- err
				return
			}
			// Verify #31 ObserveSubagent remains intact alongside usage recording.
			events := collect(t, h)
			if events[len(events)-1].Kind != agent.EventCompleted {
				errs <- fmt.Errorf("run %d did not complete: %s", i, eventBlob(events))
				return
			}
			ins, ok := h.(agent.RunInspector)
			if !ok {
				errs <- errors.New("handle does not implement RunInspector")
				return
			}
			subs := ins.Subagents()
			if len(subs) != 2 {
				errs <- fmt.Errorf("run %d expected 2 subagents, got %d", i, len(subs))
				return
			}
			sub, err := ins.ObserveSubagent(subs[0].InvocationID)
			if err != nil {
				errs <- err
				return
			}
			defer sub.Close()
			var sawTerminal bool
			for upd := range sub.Updates() {
				if upd.Terminal() {
					sawTerminal = true
				}
			}
			if !sawTerminal {
				errs <- fmt.Errorf("run %d missing terminal subagent observation", i)
			}
		}()
	}
	wg.Wait()
	close(stopReaders)
	readerWG.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	all, _ := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "alice", Limit: 4})
	if len(all) != runs*4 {
		t.Fatalf("expected %d records (2 parent + 2 parallel child per run), got %d", runs*4, len(all))
	}
	var fgCount, nestedCount int
	callIDs := map[string]struct{}{}
	for _, rec := range all {
		if _, dup := callIDs[rec.Usage.CallID]; dup {
			t.Fatalf("duplicate CallID under concurrency: %q", rec.Usage.CallID)
		}
		callIDs[rec.Usage.CallID] = struct{}{}
		switch rec.Origin {
		case agent.UsageOriginForeground:
			fgCount++
		case agent.UsageOriginNested:
			nestedCount++
			if rec.ParentInvocationID == "" || rec.InvocationID == "" || (rec.AgentID != "reader_a" && rec.AgentID != "reader_b") {
				t.Fatalf("nested record missing child correlation: %+v", rec)
			}
			if rec.Usage.PromptCacheAccounting != agent.PromptCacheAccountingExclusive {
				t.Fatalf("nested record cache accounting = %q", rec.Usage.PromptCacheAccounting)
			}
		default:
			t.Fatalf("unexpected origin %q", rec.Origin)
		}
	}
	if fgCount != runs*2 || nestedCount != runs*2 {
		t.Fatalf("fg=%d nested=%d want %d/%d", fgCount, nestedCount, runs*2, runs*2)
	}
}

func TestUsageLedgerRetentionDeletionAndCursorExpiration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := quietConfig(t)

	// Negative retention must fail validation.
	if _, err := New(Options{Config: &cfg, Model: mockmodel.New("m", mockmodel.Echo), DataDir: dir, UsageRetention: -time.Second}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative UsageRetention, got %v", err)
	}

	rt, err := New(Options{AppName: "ret-app", Config: &cfg, Model: mockmodel.New("m", mockmodel.Echo), DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	baseTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	write := func(callID, user, sess string, at time.Time, tokens int) {
		t.Helper()
		if err := rt.recordUsage(ctx, agent.UsageRecord{
			UserID:     user,
			SessionID:  sess,
			Origin:     agent.UsageOriginForeground,
			RecordedAt: at,
			Usage:      agent.Usage{CallID: callID, PromptTokens: tokens, TotalTokens: tokens},
		}); err != nil {
			t.Fatal(err)
		}
	}

	write("a1", "alice", "s1", baseTime.Add(-48*time.Hour), 10)
	write("a2", "alice", "s1", baseTime.Add(-24*time.Hour), 20)
	write("b1", "bob", "s1", baseTime.Add(-24*time.Hour), 30)
	write("a3", "alice", "s2", baseTime, 40)

	// Capture cursors before deletion/pruning.
	alicePage1, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 1})
	if err != nil || len(alicePage1.Records) != 1 {
		t.Fatalf("alice page 1: err=%v page=%+v", err, alicePage1)
	}
	aliceEarlyCursor := alicePage1.NextCursor

	_, aliceTailCursor := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	_, bobTailCursor := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "bob", Limit: 10})

	// Delete alice's s1 records (a1, a2).
	deleted, err := rt.DeleteUsage(ctx, agent.UsageDeleteOptions{UserID: "alice", SessionID: "s1"})
	if err != nil || deleted != 2 {
		t.Fatalf("DeleteUsage alice s1: deleted=%d err=%v", deleted, err)
	}

	// aliceEarlyCursor (anchored at a1) predates deleted a2 => ErrUsageCursorExpired!
	if _, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5, Cursor: aliceEarlyCursor}); !errors.Is(err, agent.ErrUsageCursorExpired) {
		t.Fatalf("expected ErrUsageCursorExpired for lagging cursor, got %v", err)
	}
	// aliceTailCursor (at a3 >= a2) remains valid and picks up new writes.
	write("a4", "alice", "s2", baseTime.Add(time.Hour), 50)
	nextAlice, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5, Cursor: aliceTailCursor})
	if err != nil || len(nextAlice.Records) != 1 || nextAlice.Records[0].Usage.CallID != "a4" {
		t.Fatalf("alice tail cursor after delete: err=%v page=%+v", err, nextAlice)
	}
	// bob's cursor is unaffected by alice's deletion.
	nextBob, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "bob", Limit: 5, Cursor: bobTailCursor})
	if err != nil || len(nextBob.Records) != 0 || nextBob.NextCursor != bobTailCursor {
		t.Fatalf("bob cursor affected by alice delete: err=%v page=%+v", err, nextBob)
	}

	// PruneUsage removes bob's old b1 record, expiring a pre-b1 cursor while keeping newer records.
	if _, err := rt.PruneUsage(ctx, time.Time{}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("zero before should fail with ErrInvalidConfig, got %v", err)
	}
	pruned, err := rt.PruneUsage(ctx, baseTime.Add(-1*time.Hour))
	if err != nil || pruned != 1 {
		t.Fatalf("PruneUsage: pruned=%d err=%v", pruned, err)
	}
	// Resetting cursor to "" reads only retained records cleanly.
	retainedAlice, _ := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if len(retainedAlice) != 2 || retainedAlice[0].Usage.CallID != "a3" || retainedAlice[1].Usage.CallID != "a4" {
		t.Fatalf("retained alice records = %+v", retainedAlice)
	}
	// Bob's tail cursor (at b1 == prunedThrough) stays valid!
	bobAfterPrune, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "bob", Limit: 5, Cursor: bobTailCursor})
	if err != nil || len(bobAfterPrune.Records) != 0 {
		t.Fatalf("bob tail cursor at prune boundary failed: err=%v page=%+v", err, bobAfterPrune)
	}

	// Startup UsageRetention prunes records older than retention window.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt2, err := New(Options{AppName: "ret-app", Config: &cfg, Model: mockmodel.New("m", mockmodel.Echo), DataDir: dir, UsageRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()
	afterRetention, _ := drainAllUsagePages(t, rt2, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if len(afterRetention) != 0 {
		t.Fatalf("expected old 2026-12-01 records pruned on startup retention, got %d", len(afterRetention))
	}

	// Cursor from old DB used against a freshly created empty DB expires with ErrUsageCursorExpired.
	freshRT, err := New(Options{AppName: "ret-app", Config: &cfg, Model: mockmodel.New("m", mockmodel.Echo), DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer freshRT.Close()
	if _, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5, Cursor: aliceTailCursor}); !errors.Is(err, agent.ErrUsageCursorExpired) {
		t.Fatalf("expected ErrUsageCursorExpired on wiped DB, got %v", err)
	}

	// Input validation checks.
	if _, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "", Limit: 5}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("empty user_id: got %v", err)
	}
	if _, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 0}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("zero limit: got %v", err)
	}
	if _, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: agent.MaxUsagePageLimit + 1}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("oversized limit: got %v", err)
	}
	if _, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 5, Cursor: "not-base64!!!"}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("bad cursor: got %v", err)
	}
	if _, err := freshRT.DeleteUsage(ctx, agent.UsageDeleteOptions{UserID: ""}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("empty delete user_id: got %v", err)
	}
}

func errorTreeNodes(err error) int {
	if err == nil {
		return 0
	}
	count := 1
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		for _, child := range u.Unwrap() {
			count += errorTreeNodes(child)
		}
	case interface{ Unwrap() error }:
		count += errorTreeNodes(u.Unwrap())
	}
	return count
}

func TestUsageLedgerStorageFailureHandling(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := quietConfig(t)
	cfg.Model.Generation.Stream = boolPtr(false)
	var emitZeroUsage atomic.Bool
	mdl := mockmodel.New("fault-model", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		var u *model.Usage
		if !emitZeroUsage.Load() {
			u = &model.Usage{PromptTokens: 15, CompletionTokens: 5, TotalTokens: 20}
		} else {
			u = &model.Usage{}
		}
		return &model.Response{
			ID:      "resp-fault",
			Model:   "actual-fault",
			Object:  model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{Message: model.NewAssistantMessage("answer-still-delivered")}},
			Usage:   u,
		}, nil
	})
	rt, err := New(Options{AppName: "fault-app", Config: &cfg, Model: mdl, DataDir: dataDir, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Fresh runtime starts healthy with zero gaps.
	initial := rt.UsageWriteStatus()
	if initial.State != agent.UsageWriteHealthy || !initial.Healthy() || initial.HasGaps() || initial.FailedWrites != 0 || initial.ConsecutiveFailures != 0 || initial.Err() != nil || initial.LastFailureErr() != nil {
		t.Fatalf("unexpected initial UsageWriteStatus: %+v", initial)
	}

	// Seed one valid turn so AskSide has a checkpoint.
	h0, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "seed"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, h0)
	seeded := rt.UsageWriteStatus()
	if seeded.State != agent.UsageWriteHealthy || !seeded.Healthy() || seeded.HasGaps() || seeded.LastSuccessAt.IsZero() || seeded.Err() != nil {
		t.Fatalf("unexpected write status after seed: %+v", seeded)
	}

	// Inject SQLite write fault containing sensitive text and path in the raw DB message.
	const rawTriggerSecret = "sk-trigger-secret-9999"
	const rawTriggerPath = "/private/db/path/sessions.db"
	if _, err := rt.nativeDB.ExecContext(ctx, fmt.Sprintf(
		`CREATE TRIGGER fail_usage_insert BEFORE INSERT ON grape_usage_ledger BEGIN SELECT RAISE(ABORT, 'usage disk full %s %s'); END`,
		rawTriggerSecret, rawTriggerPath,
	)); err != nil {
		t.Fatal(err)
	}

	h1, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "trigger fault"})
	if err != nil {
		t.Fatal(err)
	}
	events := collect(t, h1)
	if events[len(events)-1].Kind != agent.EventCompleted {
		t.Fatalf("run should still settle response on usage write error: %s", eventBlob(events))
	}
	var storageErrPayload string
	for _, ev := range events {
		if ev.Kind == agent.EventError && strings.Contains(string(ev.Payload), "usage_storage") {
			storageErrPayload = string(ev.Payload)
		}
	}
	if storageErrPayload == "" {
		t.Fatalf("expected usage_storage EventError in run stream: %s", eventBlob(events))
	}
	for _, forbidden := range []string{rawTriggerSecret, rawTriggerPath, "usage disk full"} {
		if strings.Contains(storageErrPayload, forbidden) {
			t.Fatalf("usage_storage event leaked raw SQLite detail %q: %s", forbidden, storageErrPayload)
		}
	}
	if !strings.Contains(storageErrPayload, string(agent.UsageWriteFailureConstraint)) {
		t.Fatalf("usage_storage event missing sanitized category %q: %s", agent.UsageWriteFailureConstraint, storageErrPayload)
	}

	// Reproduce 128 consecutive public AskSide failures under real SQLite fault:
	// retained state and synthesized ErrUsageStorage must remain strictly bounded.
	const askSideFailures = 128
	for i := 0; i < askSideFailures; i++ {
		if _, err := rt.AskSide(ctx, "alice", "s1", fmt.Sprintf("side under fault %d", i), nil); err != nil {
			t.Fatalf("AskSide %d failed under usage write fault: %v", i, err)
		}
	}
	const wantFailures = uint64(1 + askSideFailures)
	failing := rt.UsageWriteStatus()
	if failing.State != agent.UsageWriteFailing || failing.Healthy() || !failing.HasGaps() {
		t.Fatalf("expected failing status after %d failures, got %+v", wantFailures, failing)
	}
	if failing.FailedWrites != wantFailures || failing.ConsecutiveFailures != wantFailures {
		t.Fatalf("failure counters = (%d, %d), want (%d, %d)", failing.FailedWrites, failing.ConsecutiveFailures, wantFailures, wantFailures)
	}
	if failing.LastFailureCategory != agent.UsageWriteFailureConstraint || failing.LastFailureAt.IsZero() {
		t.Fatalf("unexpected failure metadata: %+v", failing)
	}
	activeErr := failing.Err()
	if !errors.Is(activeErr, agent.ErrUsageStorage) || !agent.AsKind(activeErr, agent.ErrUsageStorage) {
		t.Fatalf("failing.Err() = %v, want ErrUsageStorage", activeErr)
	}
	if nodes := errorTreeNodes(activeErr); nodes > 3 {
		t.Fatalf("error chain grew unbounded across %d failures: nodes=%d err=%v", wantFailures, nodes, activeErr)
	}
	for _, forbidden := range []string{rawTriggerSecret, rawTriggerPath, "usage disk full"} {
		if strings.Contains(activeErr.Error(), forbidden) {
			t.Fatalf("UsageWriteStatus.Err() leaked raw detail %q: %s", forbidden, activeErr.Error())
		}
	}

	// Ledger still has only the 1 valid pre-fault record (atomic rollback, zero corruption).
	duringFault, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(duringFault.Records) != 1 {
		t.Fatalf("during fault ledger corrupted: err=%v len=%d", err, len(duringFault.Records))
	}

	// Remove SQLite write fault, then verify no-op/duplicate/unmeasured writes
	// CANNOT masquerade as a healthy recovery.
	if _, err := rt.nativeDB.ExecContext(ctx, `DROP TRIGGER fail_usage_insert`); err != nil {
		t.Fatal(err)
	}
	lastSuccessBeforeNoOps := failing.LastSuccessAt

	// (a) Unmeasured foreground run (all-zero usage) must NOT flip state to healthy.
	emitZeroUsage.Store(true)
	hZero, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "unmeasured"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, hZero)
	emitZeroUsage.Store(false)
	if st := rt.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.ConsecutiveFailures != wantFailures || !st.LastSuccessAt.Equal(lastSuccessBeforeNoOps) {
		t.Fatalf("unmeasured run falsely cleared failing state: %+v", st)
	}

	// (b) Duplicate (app_name, call_id) INSERT OR IGNORE (RowsAffected == 0) must NOT flip state to healthy.
	if err := rt.recordUsage(ctx, duringFault.Records[0]); err != nil {
		t.Fatalf("duplicate recordUsage returned error: %v", err)
	}
	if st := rt.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.ConsecutiveFailures != wantFailures || !st.LastSuccessAt.Equal(lastSuccessBeforeNoOps) {
		t.Fatalf("duplicate no-op write falsely cleared failing state: %+v", st)
	}

	// (c) Direct zero-usage recordUsage with new CallID must NOT insert or flip state to healthy.
	if err := rt.recordUsage(ctx, agent.UsageRecord{
		UserID:    "alice",
		SessionID: "s1",
		Origin:    agent.UsageOriginForeground,
		Usage:     agent.Usage{CallID: "zero-usage-call"},
	}); err != nil {
		t.Fatalf("zero-usage recordUsage returned error: %v", err)
	}
	if st := rt.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.ConsecutiveFailures != wantFailures || !st.LastSuccessAt.Equal(lastSuccessBeforeNoOps) {
		t.Fatalf("direct zero-usage call falsely cleared failing state: %+v", st)
	}
	stillOne, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(stillOne.Records) != 1 || stillOne.Records[0].Seq != duringFault.Records[0].Seq {
		t.Fatalf("no-op/duplicate calls mutated ledger: err=%v records=%+v", err, stillOne.Records)
	}

	// Genuine new write after recovery flips state to healthy while preserving historical gaps.
	h2, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s1", Message: "recovered"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, h2)
	afterRecover, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(afterRecover.Records) != 2 {
		t.Fatalf("after recover: err=%v len=%d", err, len(afterRecover.Records))
	}
	recovered := rt.UsageWriteStatus()
	if recovered.State != agent.UsageWriteHealthy || !recovered.Healthy() || !recovered.HasGaps() {
		t.Fatalf("expected healthy-with-gaps after recovery, got %+v", recovered)
	}
	if recovered.FailedWrites != wantFailures || recovered.ConsecutiveFailures != 0 {
		t.Fatalf("after recover counters = (%d, %d), want (%d, 0)", recovered.FailedWrites, recovered.ConsecutiveFailures, wantFailures)
	}
	if recovered.LastFailureCategory != agent.UsageWriteFailureConstraint || recovered.LastFailureAt.IsZero() || recovered.LastSuccessAt.Before(recovered.LastFailureAt) {
		t.Fatalf("unexpected recovery timestamps/category: %+v", recovered)
	}
	if recovered.Err() != nil {
		t.Fatalf("recovered.Err() = %v, want nil", recovered.Err())
	}
	if !errors.Is(recovered.LastFailureErr(), agent.ErrUsageStorage) {
		t.Fatalf("recovered.LastFailureErr() = %v, want ErrUsageStorage", recovered.LastFailureErr())
	}

	// Verify in-memory lifecycle boundary: a fresh Runtime on the same DB reads
	// persisted records but starts with clean in-memory write health.
	freshRT, err := New(Options{AppName: "fault-app", Config: &cfg, Model: mdl, DataDir: dataDir, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	freshPage, err := freshRT.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(freshPage.Records) != 2 {
		_ = freshRT.Close()
		t.Fatalf("fresh runtime ListUsagePage: err=%v len=%d", err, len(freshPage.Records))
	}
	if st := freshRT.UsageWriteStatus(); st.State != agent.UsageWriteHealthy || !st.Healthy() || st.HasGaps() || st.FailedWrites != 0 || st.Err() != nil || st.LastFailureErr() != nil {
		_ = freshRT.Close()
		t.Fatalf("fresh runtime should not invent post-restart gap state: %+v", st)
	}
	if err := freshRT.Close(); err != nil {
		t.Fatal(err)
	}

	// Missing call_id and missing table classify cleanly without losing prior gap counts.
	if err := rt.recordUsage(ctx, agent.UsageRecord{
		UserID: "alice",
		Usage:  agent.Usage{PromptTokens: 1, TotalTokens: 1},
	}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("missing call_id: got %v, want ErrUsageStorage", err)
	}
	if st := rt.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.FailedWrites != wantFailures+1 || st.ConsecutiveFailures != 1 || st.LastFailureCategory != agent.UsageWriteFailureInvalid {
		t.Fatalf("after missing call_id: %+v", st)
	}

	// Read/delete/prune storage fault returns ErrUsageStorage directly; write classifies as storage.
	if _, err := rt.nativeDB.ExecContext(ctx, `DROP TABLE grape_usage_ledger`); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("ListUsagePage on missing table: got %v, want ErrUsageStorage", err)
	}
	if _, err := rt.DeleteUsage(ctx, agent.UsageDeleteOptions{UserID: "alice"}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("DeleteUsage on missing table: got %v, want ErrUsageStorage", err)
	}
	if _, err := rt.PruneUsage(ctx, time.Now().UTC()); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("PruneUsage on missing table: got %v, want ErrUsageStorage", err)
	}
	if err := rt.recordUsage(ctx, agent.UsageRecord{
		UserID: "alice",
		Usage:  agent.Usage{CallID: "after-drop", PromptTokens: 3, TotalTokens: 3},
	}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("recordUsage on missing table: got %v, want ErrUsageStorage", err)
	}
	if st := rt.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.FailedWrites != wantFailures+2 || st.ConsecutiveFailures != 2 || st.LastFailureCategory != agent.UsageWriteFailureStorage {
		t.Fatalf("after missing table write: %+v", st)
	}
}

func TestUsageLedgerCrossAppUserIsolationAndNoContentOrSecretLeak(t *testing.T) {
	ctx := context.Background()
	const (
		apiKey       = "sk-ledger-secret-9999"
		promptText   = "PROMPT_SECRET_DO_NOT_STORE"
		toolSecret   = "TOOL_SECRET_DO_NOT_STORE"
		replyContent = "REPLY_SECRET_DO_NOT_STORE"
	)

	var reqCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n%2 == 1 {
			fmt.Fprintf(w, `{"id":"resp-%d-%s","object":"chat.completion","created":1700000000,"model":"actual-iso-model","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"tc-%d","type":"function","function":{"name":"echo","arguments":"{\"text\":\"%s\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":30,"completion_tokens":10,"total_tokens":40,"prompt_tokens_details":{"cached_tokens":5}}}`, n, apiKey, n, toolSecret)
			return
		}
		fmt.Fprintf(w, `{"id":"resp-%d","object":"chat.completion","created":1700000000,"model":"actual-iso-model","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],"usage":{"prompt_tokens":30,"completion_tokens":10,"total_tokens":40,"prompt_tokens_details":{"cached_tokens":5}}}`, n, replyContent)
	}))
	defer server.Close()

	sharedDir := t.TempDir()
	openApp := func(appName, user string) (*Runtime, *infra.Registry, agent.ModelRef) {
		t.Helper()
		reg, err := infra.Open(infra.Options{
			Scope:             infra.Scope{App: appName, User: user},
			Database:          filepath.Join(sharedDir, appName+"-"+user+"-models.db"),
			Store:             &infra.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		conn, err := reg.AddKey(ctx, infra.Provider{ID: "fixture", Protocol: infra.Chat, Endpoint: server.URL}, "chat", apiKey)
		if err != nil {
			t.Fatal(err)
		}
		cfg := config.Default()
		cfg.Model.Generation.Stream = boolPtr(false)
		cfg.Session.Path = filepath.Join(sharedDir, "shared-session.db")
		rt, err := New(Options{
			AppName:       appName,
			Config:        &cfg,
			DataDir:       sharedDir,
			ModelRegistry: reg,
			Tools:         []tool.Tool{echoTool()},
		})
		if err != nil {
			t.Fatal(err)
		}
		return rt, reg, agent.ModelRef{ConnectionID: conn.ID, ModelID: "selected-alias"}
	}

	rtA, regA, refA := openApp("app-a", "alice")
	defer regA.Close()
	defer rtA.Close()

	// Add bob's connection under app-a registry.
	regABob, err := infra.Open(infra.Options{
		Scope:             infra.Scope{App: "app-a", User: "bob"},
		Database:          filepath.Join(sharedDir, "app-a-alice-models.db"),
		Store:             &infra.MemoryStore{},
		AllowLoopbackHTTP: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer regABob.Close()
	// Run app-a/bob with a second runtime sharing app-a + shared-session.db so user isolation is tested.
	rtABob, regABobOwn, refABob := openApp("app-a", "bob")
	defer regABobOwn.Close()
	defer rtABob.Close()

	rtB, regB, refB := openApp("app-b", "alice")
	defer regB.Close()
	defer rtB.Close()

	for _, run := range []struct {
		rt   *Runtime
		user string
		ref  agent.ModelRef
	}{
		{rtA, "alice", refA},
		{rtABob, "bob", refABob},
		{rtB, "alice", refB},
	} {
		h, err := run.rt.Start(ctx, agent.RunRequest{
			UserID:    run.user,
			SessionID: "same-session-id",
			Message:   promptText,
			ModelRef:  &run.ref,
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if events[len(events)-1].Kind != agent.EventCompleted {
			t.Fatalf("run failed: %s", eventBlob(events))
		}
	}

	// Verify strict cross-app and cross-user isolation.
	aAlice, err := rtA.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(aAlice.Records) != 2 {
		t.Fatalf("app-a/alice: err=%v len=%d", err, len(aAlice.Records))
	}
	aBob, err := rtA.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "bob", Limit: 10})
	if err != nil || len(aBob.Records) != 2 {
		t.Fatalf("app-a/bob: err=%v len=%d", err, len(aBob.Records))
	}
	bAlice, err := rtB.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(bAlice.Records) != 2 {
		t.Fatalf("app-b/alice: err=%v len=%d", err, len(bAlice.Records))
	}
	bBob, err := rtB.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "bob", Limit: 10})
	if err != nil || len(bBob.Records) != 0 {
		t.Fatalf("app-b/bob should be empty: err=%v len=%d", err, len(bBob.Records))
	}

	// Cross-user and cross-app cursors must be rejected.
	if _, err := rtA.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "bob", Limit: 10, Cursor: aAlice.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-user cursor accepted: %v", err)
	}
	if _, err := rtB.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10, Cursor: aAlice.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-app cursor accepted: %v", err)
	}

	// Prune/Delete in app-a must NOT delete app-b records.
	if _, err := rtA.DeleteUsage(ctx, agent.UsageDeleteOptions{UserID: "alice"}); err != nil {
		t.Fatal(err)
	}
	bAliceStill, err := rtB.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
	if err != nil || len(bAliceStill.Records) != 2 {
		t.Fatalf("app-a delete affected app-b: err=%v len=%d", err, len(bAliceStill.Records))
	}

	// Verify replay JSON contains NO credentials, prompt, tool content, or model reply.
	for _, rec := range append(aBob.Records, bAliceStill.Records...) {
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		blob := string(raw)
		for _, forbidden := range []string{apiKey, promptText, toolSecret, replyContent} {
			if strings.Contains(blob, forbidden) {
				t.Fatalf("usage record leaked %q: %s", forbidden, blob)
			}
		}
		if rec.Usage.Model != "actual-iso-model" || rec.Usage.ModelStatus != agent.UsageModelReported {
			t.Fatalf("unexpected model in record: %+v", rec.Usage)
		}
	}
}

func TestUsageLedgerWriteHealthMultiOriginConcurrencyAndOrdering(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	ws := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = false
	cfg.Model.Generation.Stream = boolPtr(false)

	var rootCalls atomic.Int32
	rootModel := mockmodel.New("root-health", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		// Delegate to subagent once when user message asks for delegation.
		last := req.Messages[len(req.Messages)-1]
		if last.Role == model.RoleUser && strings.Contains(last.Content, "delegate") {
			n := rootCalls.Add(1)
			return &model.Response{
				ID:     fmt.Sprintf("root-call-%d", n),
				Model:  "root-actual",
				Object: model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{{
							Type: "function",
							ID:   fmt.Sprintf("tc-%d", n),
							Function: model.FunctionDefinitionParam{
								Name:      "worker",
								Arguments: []byte(`{"request":"do nested work"}`),
							},
						}},
					},
				}},
				Usage: &model.Usage{PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30},
			}, nil
		}
		n := rootCalls.Add(1)
		return &model.Response{
			ID:      fmt.Sprintf("root-done-%d", n),
			Model:   "root-actual",
			Object:  model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{Message: model.NewAssistantMessage("root-ok")}},
			Usage:   &model.Usage{PromptTokens: 12, CompletionTokens: 8, TotalTokens: 20},
		}, nil
	})
	var workerCalls atomic.Int32
	workerModel := mockmodel.New("worker-health", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		n := workerCalls.Add(1)
		return &model.Response{
			ID:      fmt.Sprintf("worker-%d", n),
			Model:   "worker-actual",
			Object:  model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{Message: model.NewAssistantMessage("worker-ok")}},
			Usage:   &model.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10},
		}, nil
	})

	rt, err := New(Options{
		AppName:         "multi-origin-health",
		Config:          &cfg,
		Model:           rootModel,
		DataDir:         dataDir,
		TurnCheckpoints: true,
		Subagents: []SubagentSpec{{
			Name:        "worker",
			Instruction: "Reply briefly.",
			Model:       workerModel,
		}},
		NestedReads: []NestedRead{{Agent: "worker", Tool: "*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Separate app on the same SQLite DB keeps isolated status and ledger scope.
	otherRT, err := New(Options{
		AppName: "other-app-health",
		Config:  &cfg,
		Model:   workerModel,
		DataDir: dataDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer otherRT.Close()

	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}

	// Seed checkpoint for AskSide.
	seedHandle, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-side", Workspace: ws, Message: "seed"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, seedHandle)
	if st := rt.UsageWriteStatus(); !st.Healthy() || st.HasGaps() {
		t.Fatalf("unexpected status after seed: %+v", st)
	}

	// Inject SQLite fault scoped ONLY to multi-origin-health app so otherRT stays unaffected.
	if _, err := rt.nativeDB.ExecContext(ctx, `CREATE TRIGGER fail_multi_origin BEFORE INSERT ON grape_usage_ledger WHEN NEW.app_name = 'multi-origin-health' BEGIN SELECT RAISE(ABORT, 'multi-origin fault sk-secret-xyz'); END`); err != nil {
		t.Fatal(err)
	}

	// 1) Foreground + nested subagent under fault (2 root calls + 1 worker call = 3 failed writes).
	hNested, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-nested", Workspace: ws, Message: "please delegate"})
	if err != nil {
		t.Fatal(err)
	}
	nestedEvents := collect(t, hNested)
	if nestedEvents[len(nestedEvents)-1].Kind != agent.EventCompleted {
		t.Fatalf("nested run failed: %s", eventBlob(nestedEvents))
	}
	var storageErrEvents int
	for _, ev := range nestedEvents {
		if ev.Kind == agent.EventError && strings.Contains(string(ev.Payload), "usage_storage") {
			storageErrEvents++
			if strings.Contains(string(ev.Payload), "sk-secret-xyz") {
				t.Fatalf("nested usage_storage event leaked secret: %s", ev.Payload)
			}
		}
	}
	if storageErrEvents != 3 {
		t.Fatalf("expected 3 usage_storage events (2 foreground + 1 nested), got %d", storageErrEvents)
	}
	if workerCalls.Load() != 1 {
		t.Fatalf("expected nested worker model to execute once under fault, got %d", workerCalls.Load())
	}

	// 2) Background TaskHost task under fault (1 failed write).
	bgTask, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-bg", Workspace: ws, Message: "bg under fault"})
	if err != nil {
		t.Fatal(err)
	}
	settledBG := waitForTaskStatus(t, host, "alice", bgTask.ID)
	if settledBG.Status != "completed" {
		t.Fatalf("background task failed under usage fault: %+v", settledBG)
	}

	// 3) AskSide under fault (1 failed write).
	if _, err := rt.AskSide(ctx, "alice", "s-side", "side under fault", nil); err != nil {
		t.Fatalf("AskSide failed under usage fault: %v", err)
	}

	stUnderFault := rt.UsageWriteStatus()
	if stUnderFault.State != agent.UsageWriteFailing || stUnderFault.FailedWrites != 5 || stUnderFault.ConsecutiveFailures != 5 || stUnderFault.LastFailureCategory != agent.UsageWriteFailureConstraint {
		t.Fatalf("expected 5 shared failures across foreground/nested/background/side, got %+v", stUnderFault)
	}

	// Other app runtime on the same DB remains completely healthy and isolated.
	hOther, err := otherRT.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "other-s1", Workspace: ws, Message: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, hOther)
	if otherSt := otherRT.UsageWriteStatus(); !otherSt.Healthy() || otherSt.HasGaps() || otherSt.FailedWrites != 0 {
		t.Fatalf("other app status polluted by fault-app: %+v", otherSt)
	}

	// Clear fault and run concurrent writers (foreground, background, nested, AskSide)
	// alongside concurrent ListUsagePage + UsageWriteStatus readers under -race.
	if _, err := rt.nativeDB.ExecContext(ctx, `DROP TRIGGER fail_multi_origin`); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					_, _ = rt.ListUsagePage(ctx, agent.UsageQueryOptions{UserID: "alice", Limit: 10})
					st := rt.UsageWriteStatus()
					if st.State != agent.UsageWriteHealthy && st.State != agent.UsageWriteFailing {
						t.Errorf("invalid concurrent write state: %+v", st)
					}
					if err := st.LastFailureErr(); !errors.Is(err, agent.ErrUsageStorage) {
						t.Errorf("concurrent LastFailureErr lost ErrUsageStorage: %v", err)
					}
				}
			}
		}()
	}

	// Concurrent wave across all 4 origins (post-recovery).
	var writerWG sync.WaitGroup
	// Foreground
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-conc-fg", Workspace: ws, Message: "fg recover"})
		if err != nil {
			t.Errorf("concurrent fg start: %v", err)
			return
		}
		_ = collect(t, h)
	}()
	// Foreground + nested subagent
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s-conc-nested", Workspace: ws, Message: "please delegate"})
		if err != nil {
			t.Errorf("concurrent nested start: %v", err)
			return
		}
		_ = collect(t, h)
	}()
	// Background TaskHost
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		tk, err := host.Start(agent.RunRequest{UserID: "alice", SessionID: "s-conc-bg", Workspace: ws, Message: "bg recover"})
		if err != nil {
			t.Errorf("concurrent bg start: %v", err)
			return
		}
		if res := waitForTaskStatus(t, host, "alice", tk.ID); res.Status != "completed" {
			t.Errorf("concurrent bg failed: %+v", res)
		}
	}()
	// AskSide (4 concurrent side questions)
	for i := 0; i < 4; i++ {
		writerWG.Add(1)
		go func(idx int) {
			defer writerWG.Done()
			if _, err := rt.AskSide(ctx, "alice", "s-side", fmt.Sprintf("conc side %d", idx), nil); err != nil {
				t.Errorf("concurrent AskSide %d: %v", idx, err)
			}
		}(i)
	}
	writerWG.Wait()

	// Also stress concurrent direct recordUsage calls across a brief fault window
	// followed by a deterministic post-recovery write to verify completion ordering
	// and exact conservation (persisted + failed == attempted).
	const burstWriters = 24
	if _, err := rt.nativeDB.ExecContext(ctx, `CREATE TRIGGER fail_burst BEFORE INSERT ON grape_usage_ledger WHEN NEW.app_name = 'multi-origin-health' BEGIN SELECT RAISE(ABORT, 'burst fault'); END`); err != nil {
		t.Fatal(err)
	}
	beforeBurst, _ := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "alice", Limit: 50})
	beforeBurstFailures := rt.UsageWriteStatus().FailedWrites

	var burstWG sync.WaitGroup
	for i := 0; i < burstWriters; i++ {
		burstWG.Add(1)
		go func(idx int) {
			defer burstWG.Done()
			if idx == burstWriters/2 {
				_, _ = rt.nativeDB.ExecContext(ctx, `DROP TRIGGER IF EXISTS fail_burst`)
			}
			_ = rt.recordUsage(ctx, agent.UsageRecord{
				UserID:    "alice",
				SessionID: "s-burst",
				Origin:    agent.UsageOriginForeground,
				Usage:     agent.Usage{CallID: fmt.Sprintf("burst-%d", idx), PromptTokens: 1, TotalTokens: 1},
			})
		}(i)
	}
	burstWG.Wait()
	// Ensure trigger is definitely dropped before final recovery write.
	if _, err := rt.nativeDB.ExecContext(ctx, `DROP TRIGGER IF EXISTS fail_burst`); err != nil {
		t.Fatal(err)
	}
	if err := rt.recordUsage(ctx, agent.UsageRecord{
		UserID:    "alice",
		SessionID: "s-burst",
		Origin:    agent.UsageOriginForeground,
		Usage:     agent.Usage{CallID: "burst-final-healthy", PromptTokens: 2, TotalTokens: 2},
	}); err != nil {
		t.Fatalf("final post-recovery write failed: %v", err)
	}

	close(stopReaders)
	wg.Wait()

	finalStatus := rt.UsageWriteStatus()
	if finalStatus.State != agent.UsageWriteHealthy || !finalStatus.Healthy() || !finalStatus.HasGaps() || finalStatus.ConsecutiveFailures != 0 || finalStatus.Err() != nil {
		t.Fatalf("expected healthy-with-gaps after final recovery write, got %+v", finalStatus)
	}
	if !errors.Is(finalStatus.LastFailureErr(), agent.ErrUsageStorage) {
		t.Fatalf("expected LastFailureErr to wrap ErrUsageStorage, got %v", finalStatus.LastFailureErr())
	}

	allRecords, _ := drainAllUsagePages(t, rt, agent.UsageQueryOptions{UserID: "alice", Limit: 50})
	// Verify all 4 origins are present in persisted post-recovery records.
	origins := map[agent.UsageOrigin]int{}
	seenCallIDs := map[string]struct{}{}
	for _, rec := range allRecords {
		if _, dup := seenCallIDs[rec.Usage.CallID]; dup {
			t.Fatalf("duplicate CallID persisted: %s", rec.Usage.CallID)
		}
		seenCallIDs[rec.Usage.CallID] = struct{}{}
		origins[rec.Origin]++
	}
	for _, wantOrigin := range []agent.UsageOrigin{
		agent.UsageOriginForeground,
		agent.UsageOriginBackground,
		agent.UsageOriginNested,
		agent.UsageOriginSideQuestion,
	} {
		if origins[wantOrigin] == 0 {
			t.Fatalf("missing persisted origin %q after recovery; got %+v", wantOrigin, origins)
		}
	}

	// Conservation invariant for the burst + final write:
	// every unique call was either persisted or counted in FailedWrites.
	persistedDelta := uint64(len(allRecords) - len(beforeBurst))
	failedDelta := finalStatus.FailedWrites - beforeBurstFailures
	if persistedDelta+failedDelta != burstWriters+1 {
		t.Fatalf("burst accounting mismatch: persistedDelta=%d + failedDelta=%d != %d", persistedDelta, failedDelta, burstWriters+1)
	}
}

func TestClassifyUsageWriteErrSanitizedCategories(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want agent.UsageWriteFailureCategory
	}{
		{"nil", nil, agent.UsageWriteFailureNone},
		{"deadline", context.DeadlineExceeded, agent.UsageWriteFailureTimeout},
		{"canceled", context.Canceled, agent.UsageWriteFailureTimeout},
		{"conn_done", sql.ErrConnDone, agent.UsageWriteFailureUnavailable},
		{"sqlite_busy", sqlite3.Error{Code: sqlite3.ErrBusy}, agent.UsageWriteFailureBusy},
		{"sqlite_locked", sqlite3.Error{Code: sqlite3.ErrLocked}, agent.UsageWriteFailureBusy},
		{"sqlite_readonly", sqlite3.Error{Code: sqlite3.ErrReadonly}, agent.UsageWriteFailureReadOnly},
		{"sqlite_perm", sqlite3.Error{Code: sqlite3.ErrPerm}, agent.UsageWriteFailureReadOnly},
		{"sqlite_full", sqlite3.Error{Code: sqlite3.ErrFull}, agent.UsageWriteFailureFull},
		{"sqlite_io", sqlite3.Error{Code: sqlite3.ErrIoErr}, agent.UsageWriteFailureIO},
		{"sqlite_corrupt", sqlite3.Error{Code: sqlite3.ErrCorrupt}, agent.UsageWriteFailureCorrupt},
		{"sqlite_notadb", sqlite3.Error{Code: sqlite3.ErrNotADB}, agent.UsageWriteFailureCorrupt},
		{"sqlite_constraint", sqlite3.Error{Code: sqlite3.ErrConstraint}, agent.UsageWriteFailureConstraint},
		{"sqlite_abort", sqlite3.Error{Code: sqlite3.ErrAbort}, agent.UsageWriteFailureAborted},
		{"sqlite_cantopen", sqlite3.Error{Code: sqlite3.ErrCantOpen}, agent.UsageWriteFailureUnavailable},
		{"sqlite_generic", sqlite3.Error{Code: sqlite3.ErrError}, agent.UsageWriteFailureStorage},
		{"wrapped_errno", fmt.Errorf("wrap: %w", sqlite3.ErrFull), agent.UsageWriteFailureFull},
		{"other", errors.New("raw secret /tmp/db"), agent.UsageWriteFailureStorage},
	}
	for _, tc := range cases {
		if got := classifyUsageWriteErr(tc.err); got != tc.want {
			t.Errorf("%s: classifyUsageWriteErr(%v) = %q, want %q", tc.name, tc.err, got, tc.want)
		}
	}

	// Nil runtime and nil DB fail cleanly without panicking.
	var nilRT *Runtime
	if err := nilRT.recordUsage(context.Background(), agent.UsageRecord{Usage: agent.Usage{CallID: "c1", TotalTokens: 1}}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("nil runtime recordUsage = %v, want ErrUsageStorage", err)
	}
	if st := nilRT.UsageWriteStatus(); !st.Healthy() || st.HasGaps() {
		t.Fatalf("nil runtime UsageWriteStatus = %+v", st)
	}
	bareRT := &Runtime{}
	if err := bareRT.recordUsage(context.Background(), agent.UsageRecord{Usage: agent.Usage{CallID: "c1", TotalTokens: 1}}); !errors.Is(err, agent.ErrUsageStorage) {
		t.Fatalf("bare runtime recordUsage = %v, want ErrUsageStorage", err)
	}
	if st := bareRT.UsageWriteStatus(); st.State != agent.UsageWriteFailing || st.LastFailureCategory != agent.UsageWriteFailureUnavailable || st.FailedWrites != 1 {
		t.Fatalf("bare runtime UsageWriteStatus = %+v", st)
	}

	// UsageWriteStatus must never block on an in-flight serialized write slot.
	sem := bareRT.usageWriteSlot()
	sem <- struct{}{}
	done := make(chan agent.UsageWriteStatus, 1)
	go func() { done <- bareRT.UsageWriteStatus() }()
	select {
	case st := <-done:
		if st.State != agent.UsageWriteFailing || st.FailedWrites != 1 {
			<-sem
			t.Fatalf("unexpected non-blocking UsageWriteStatus: %+v", st)
		}
	case <-time.After(time.Second):
		<-sem
		t.Fatal("UsageWriteStatus blocked while write slot was held")
	}
	<-sem
}
