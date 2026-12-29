package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func drainSubagentUpdates(t *testing.T, sub agent.SubagentSubscription) []agent.SubagentUpdate {
	t.Helper()
	var out []agent.SubagentUpdate
	for u := range sub.Updates() {
		out = append(out, u)
	}
	return out
}

func assertUniqueTerminal(t *testing.T, updates []agent.SubagentUpdate, wantKind agent.SubagentUpdateKind, wantInvID string) agent.SubagentUpdate {
	t.Helper()
	if len(updates) == 0 {
		t.Fatalf("received no updates for %s", wantInvID)
	}
	var prevSeq uint64
	terminals := 0
	for i, u := range updates {
		if u.InvocationID != wantInvID {
			t.Fatalf("update[%d] belonged to %q, want %q: %+v", i, u.InvocationID, wantInvID, u)
		}
		if i > 0 && u.Sequence <= prevSeq {
			t.Fatalf("non-monotonic sequence at %d: prev=%d cur=%d", i, prevSeq, u.Sequence)
		}
		prevSeq = u.Sequence
		if u.Terminal() {
			terminals++
			if i != len(updates)-1 {
				t.Fatalf("terminal update at index %d before end %d: %+v", i, len(updates)-1, u)
			}
		}
	}
	if terminals != 1 {
		t.Fatalf("expected exactly 1 terminal update, got %d: %+v", terminals, updates)
	}
	last := updates[len(updates)-1]
	if last.Kind != wantKind {
		t.Fatalf("terminal kind=%q want %q: %+v", last.Kind, wantKind, last)
	}
	return last
}

func TestObserveSubagentUnknownIDReturnsErrSubagentNotFound(t *testing.T) {
	cfg := quietConfig(t)
	rt, err := New(Options{Config: &cfg, Model: mockmodel.New("echo", mockmodel.Echo), DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "unknown-sub", Message: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)
	ins := h.(agent.RunInspector)
	for _, id := range []string{"", "no-such-invocation"} {
		sub, err := ins.ObserveSubagent(id)
		if sub != nil {
			sub.Close()
		}
		if !errors.Is(err, agent.ErrSubagentNotFound) {
			t.Fatalf("id=%q: expected ErrSubagentNotFound, got %v", id, err)
		}
	}
}

func TestObserveSubagentSameNameAndNestedIsolation(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

	grand1Entered := make(chan struct{})
	grand1Release := make(chan struct{})
	grand2Entered := make(chan struct{})
	grand2Release := make(chan struct{})
	var grandRun atomic.Int32

	leafTool := function.NewFunctionTool(func(ctx context.Context, in struct {
		Tag string `json:"tag"`
	}) (string, error) {
		n := grandRun.Add(1)
		if n == 1 {
			close(grand1Entered)
			select {
			case <-grand1Release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		} else {
			close(grand2Entered)
			select {
			case <-grand2Release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "tool-payload-" + in.Tag, nil
	}, function.WithName("leaf_read"), function.WithDescription("read leaf"))

	grandModel := mockmodel.New("grand-m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		tag := "second"
		if strings.Contains(messagesText(req), "first") {
			tag = "first"
		}
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("grand-result-" + tag)}}}, nil
		}
		return toolCall("leaf_read", fmt.Sprintf(`{"tag":%q}`, tag)), nil
	})
	helperModel := mockmodel.New("helper-m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		tag := "second"
		if strings.Contains(messagesText(req), "first") {
			tag = "first"
		}
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("helper-result-" + tag)}}}, nil
		}
		return toolCall("grand", fmt.Sprintf(`{"request":"%s"}`, tag)), nil
	})
	var parentStep atomic.Int32
	parentModel := mockmodel.New("parent-m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		switch parentStep.Add(1) {
		case 1:
			return toolCallID("helper", `{"request":"first"}`, "call-helper-1"), nil
		case 2:
			return toolCallID("helper", `{"request":"second"}`, "call-helper-2"), nil
		default:
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}}}, nil
		}
	})

	rt, err := New(Options{
		Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
		Subagents: []SubagentSpec{{
			Name: "helper", Model: helperModel,
			Subagents: []SubagentSpec{{
				Name: "grand", Model: grandModel,
				ToolSpecs: []ToolSpec{{Tool: leafTool, Kind: "read"}},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "same-nested", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	ins := h.(agent.RunInspector)

	select {
	case <-grand1Entered:
	case <-ctx.Done():
		t.Fatal("first nested child never started")
	}

	calls := ins.Subagents()
	if len(calls) != 2 {
		t.Fatalf("expected 2 active calls (helper#1 and grand#1), got %+v", calls)
	}
	var helper1, grand1 agent.SubagentCall
	for _, c := range calls {
		if c.AgentID == "helper" {
			helper1 = c
		} else if c.AgentID == "grand" {
			grand1 = c
		}
	}
	if helper1.InvocationID == "" || grand1.InvocationID == "" || grand1.ParentInvocationID != helper1.InvocationID {
		t.Fatalf("parent/child relationship mismatch: helper=%+v grand=%+v", helper1, grand1)
	}

	subHelper1, err := ins.ObserveSubagent(helper1.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	defer subHelper1.Close()
	subGrand1, err := ins.ObserveSubagent(grand1.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	defer subGrand1.Close()

	close(grand1Release)

	// Drain first pair while second invocation starts.
	updatesHelper1 := drainSubagentUpdates(t, subHelper1)
	updatesGrand1 := drainSubagentUpdates(t, subGrand1)

	select {
	case <-grand2Entered:
	case <-ctx.Done():
		t.Fatal("second nested child never started")
	}

	// Late-subscribe to already completed helper#1 while helper#2 is running.
	lateHelper1, err := ins.ObserveSubagent(helper1.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	lateUpdates1 := drainSubagentUpdates(t, lateHelper1)
	if len(lateUpdates1) != 1 || lateUpdates1[0].Kind != agent.SubagentUpdateCompleted || lateUpdates1[0].Result != "helper-result-first" {
		t.Fatalf("late subscription mismatch: %+v", lateUpdates1)
	}

	calls = ins.Subagents()
	var helper2, grand2 agent.SubagentCall
	for _, c := range calls {
		if c.InvocationID == helper1.InvocationID || c.InvocationID == grand1.InvocationID {
			continue
		}
		if c.AgentID == "helper" {
			helper2 = c
		} else if c.AgentID == "grand" {
			grand2 = c
		}
	}
	if helper2.InvocationID == "" || grand2.InvocationID == "" ||
		helper2.InvocationID == helper1.InvocationID ||
		grand2.InvocationID == grand1.InvocationID ||
		grand2.ParentInvocationID != helper2.InvocationID {
		t.Fatalf("second invocation identity mismatch: h1=%+v g1=%+v h2=%+v g2=%+v", helper1, grand1, helper2, grand2)
	}

	subHelper2, err := ins.ObserveSubagent(helper2.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	defer subHelper2.Close()
	subGrand2, err := ins.ObserveSubagent(grand2.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	defer subGrand2.Close()

	close(grand2Release)

	updatesHelper2 := drainSubagentUpdates(t, subHelper2)
	updatesGrand2 := drainSubagentUpdates(t, subGrand2)

	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("parent status=%+v %s", h.Status(), eventBlob(events))
	}

	tH1 := assertUniqueTerminal(t, updatesHelper1, agent.SubagentUpdateCompleted, helper1.InvocationID)
	tG1 := assertUniqueTerminal(t, updatesGrand1, agent.SubagentUpdateCompleted, grand1.InvocationID)
	tH2 := assertUniqueTerminal(t, updatesHelper2, agent.SubagentUpdateCompleted, helper2.InvocationID)
	tG2 := assertUniqueTerminal(t, updatesGrand2, agent.SubagentUpdateCompleted, grand2.InvocationID)

	if tH1.Result != "helper-result-first" || tG1.Result != "grand-result-first" ||
		tH2.Result != "helper-result-second" || tG2.Result != "grand-result-second" {
		t.Fatalf("result attribution mismatch: h1=%q g1=%q h2=%q g2=%q", tH1.Result, tG1.Result, tH2.Result, tG2.Result)
	}
	if rawToolCallID(tH1.ToolCallID) != "call-helper-1" || rawToolCallID(tH2.ToolCallID) != "call-helper-2" {
		t.Fatalf("tool call ID attribution mismatch: h1=%q h2=%q", tH1.ToolCallID, tH2.ToolCallID)
	}
}

func TestObserveSubagentOutcomesSuccessErrorCancelApproval(t *testing.T) {
	t.Run("success_redacted_bounded_no_body_leak", func(t *testing.T) {
		const secret = "sk-observe-secret-9999"
		t.Setenv("GRAPE_OBSERVE_TEST_KEY", secret)
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Model.APIKeyEnv = "GRAPE_OBSERVE_TEST_KEY"
		cfg.Journal.MaxFieldBytes = 48

		entered := make(chan struct{})
		release := make(chan struct{})
		readTool := function.NewFunctionTool(func(ctx context.Context, in struct {
			Note string `json:"note"`
		}) (string, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "RAW_TOOL_OUTPUT_BODY_NEVER_LEAK_" + secret, nil
		}, function.WithName("inspect_doc"), function.WithDescription("read doc"))

		childModel := mockmodel.New("child-stream", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{
					Message: model.NewAssistantMessage("final-summary-" + secret + "-" + strings.Repeat("Z", 80)),
				}}}, nil
			}
			return toolCall("inspect_doc", `{"note":"RAW_ARG_BODY_NEVER_LEAK"}`), nil
		}).WithStream()

		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: readTool, Kind: "read"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "redact", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("child tool never started")
		}
		ins := h.(agent.RunInspector)
		calls := ins.Subagents()
		if len(calls) != 1 {
			t.Fatalf("calls=%+v", calls)
		}
		sub, err := ins.ObserveSubagent(calls[0].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		close(release)

		updates := drainSubagentUpdates(t, sub)
		collect(t, h)

		term := assertUniqueTerminal(t, updates, agent.SubagentUpdateCompleted, calls[0].InvocationID)
		if !term.Truncated || len(term.Result) > 48 {
			t.Fatalf("expected truncated result <= 48 bytes, got len=%d truncated=%v result=%q", len(term.Result), term.Truncated, term.Result)
		}
		if strings.Contains(term.Result, secret) || !strings.Contains(term.Result, "***") {
			t.Fatalf("secret not redacted in terminal result: %q", term.Result)
		}
		var sawToolName bool
		for _, u := range updates {
			raw, _ := json.Marshal(u)
			s := string(raw)
			if strings.Contains(s, secret) || strings.Contains(s, "RAW_TOOL_OUTPUT_BODY_NEVER_LEAK") || strings.Contains(s, "RAW_ARG_BODY_NEVER_LEAK") {
				t.Fatalf("leaked body or secret in update: %s", s)
			}
			if !u.Terminal() && (u.Result != "" || strings.Contains(s, "final-summary-")) {
				t.Fatalf("non-terminal progress leaked assistant body: %s", s)
			}
			if u.ToolName == "inspect_doc" {
				sawToolName = true
			}
		}
		if !sawToolName {
			t.Fatalf("expected progress update with ToolName=inspect_doc, got %+v", updates)
		}
	})

	t.Run("model_error_redacted", func(t *testing.T) {
		const secret = "sk-err-secret-8888"
		t.Setenv("GRAPE_OBSERVE_ERR_KEY", secret)
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Model.APIKeyEnv = "GRAPE_OBSERVE_ERR_KEY"

		entered := make(chan struct{})
		release := make(chan struct{})
		childModel := mockmodel.New("err-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, errors.New("upstream 503 with key " + secret)
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("handled-err")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{Name: "helper", Model: childModel}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "err-case", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("child model never called")
		}
		ins := h.(agent.RunInspector)
		calls := ins.Subagents()
		if len(calls) != 1 {
			t.Fatalf("calls=%+v", calls)
		}
		sub, err := ins.ObserveSubagent(calls[0].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		close(release)

		updates := drainSubagentUpdates(t, sub)
		collect(t, h)

		term := assertUniqueTerminal(t, updates, agent.SubagentUpdateFailed, calls[0].InvocationID)
		if term.Status != "failed" || term.Result != "" {
			t.Fatalf("unexpected failed terminal: %+v", term)
		}
		if strings.Contains(term.Error, secret) || !strings.Contains(term.Error, "***") || !strings.Contains(term.Error, "503") {
			t.Fatalf("unexpected error redaction: %q", term.Error)
		}

		// Late subscription after failure also returns the unique failed terminal.
		late, err := ins.ObserveSubagent(calls[0].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		lateUpdates := drainSubagentUpdates(t, late)
		if len(lateUpdates) != 1 || lateUpdates[0].Kind != agent.SubagentUpdateFailed || lateUpdates[0].Error != term.Error {
			t.Fatalf("late failed subscription mismatch: %+v", lateUpdates)
		}
	})

	t.Run("cancellation_keeps_parent_alive", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		entered := make(chan struct{})
		blockTool := function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			close(entered)
			<-ctx.Done()
			return "", ctx.Err()
		}, function.WithName("wait_forever"), function.WithDescription("block"))
		childModel := mockmodel.New("cancel-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			return toolCall("wait_forever", `{}`), nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-ok")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: blockTool, Kind: "read"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "cancel-obs", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("child never blocked")
		}
		ins := h.(agent.RunInspector)
		calls := ins.Subagents()
		sub, err := ins.ObserveSubagent(calls[0].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()

		if err := ins.CancelSubagent(calls[0].InvocationID); err != nil {
			t.Fatal(err)
		}
		updates := drainSubagentUpdates(t, sub)
		collect(t, h)

		term := assertUniqueTerminal(t, updates, agent.SubagentUpdateCancelled, calls[0].InvocationID)
		if term.Status != "cancelled" || term.Result != "" || term.Error == "" {
			t.Fatalf("unexpected cancelled terminal: %+v", term)
		}
		var sawCancelling bool
		for _, u := range updates {
			if u.Kind == agent.SubagentUpdateCancelling {
				sawCancelling = true
			}
		}
		if !sawCancelling {
			t.Fatalf("expected cancelling update before cancelled terminal: %+v", updates)
		}
		if h.Status().Status != "completed" {
			t.Fatalf("parent status=%+v", h.Status())
		}
	})

	t.Run("approval_wait_early_and_late_observer", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		childModelEntered := make(chan struct{})
		childModelRelease := make(chan struct{})
		approvalWaiting := make(chan agent.ApprovalRequest, 1)
		approvalRelease := make(chan agent.Decision, 1)

		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			if req.AgentID == "grape" {
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}
			approvalWaiting <- req
			select {
			case d := <-approvalRelease:
				return d, nil
			case <-ctx.Done():
				return agent.Decision{}, ctx.Err()
			}
		})
		writeTool := function.NewFunctionTool(func(ctx context.Context, in struct {
			FileName string `json:"file_name"`
		}) (string, error) {
			return "saved", nil
		}, function.WithName("write_note"), function.WithDescription("write"))

		var childCalls atomic.Int32
		childModel := mockmodel.New("approve-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if childCalls.Add(1) == 1 {
				close(childModelEntered)
				<-childModelRelease
				return toolCall("write_note", `{"file_name":"notes.txt"}`), nil
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("wrote-after-approval")}}}, nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(), Decider: decider,
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: writeTool, Kind: "write"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "approval-obs", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-childModelEntered:
		case <-ctx.Done():
			t.Fatal("child never started")
		}
		ins := h.(agent.RunInspector)
		calls := ins.Subagents()
		earlySub, err := ins.ObserveSubagent(calls[0].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer earlySub.Close()
		close(childModelRelease)

		var req agent.ApprovalRequest
		select {
		case req = <-approvalWaiting:
		case <-ctx.Done():
			t.Fatal("child never entered Decider")
		}
		// Existing Subagents() snapshot contract remains "running" while waiting.
		if snap := ins.Subagents(); len(snap) != 1 || snap[0].Status != "running" {
			t.Fatalf("unexpected snapshot during approval wait: %+v", snap)
		}

		// Late subscriber attaching while blocked in Decider sees pending approval immediately.
		lateWhileWaiting, err := ins.ObserveSubagent(req.InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer lateWhileWaiting.Close()

		approvalRelease <- agent.Decision{ID: req.ID, Allow: true}

		earlyUpdates := drainSubagentUpdates(t, earlySub)
		lateUpdates := drainSubagentUpdates(t, lateWhileWaiting)
		collect(t, h)

		for name, list := range map[string][]agent.SubagentUpdate{"early": earlyUpdates, "late": lateUpdates} {
			term := assertUniqueTerminal(t, list, agent.SubagentUpdateCompleted, req.InvocationID)
			if term.Result != "wrote-after-approval" {
				t.Fatalf("%s terminal result=%q", name, term.Result)
			}
			var sawReq, sawRes bool
			for _, u := range list {
				if u.Kind == agent.SubagentUpdateApprovalRequested && u.ApprovalID == req.ID && u.ApprovalPath == "notes.txt" {
					sawReq = true
				}
				if u.Kind == agent.SubagentUpdateApprovalResolved && u.ApprovalID == req.ID && u.ApprovalAllowed != nil && *u.ApprovalAllowed {
					sawRes = true
				}
			}
			if !sawReq || !sawRes {
				t.Fatalf("%s missing approval progress (req=%v res=%v): %+v", name, sawReq, sawRes, list)
			}
		}
	})

	t.Run("approval_denied_redacts_detail", func(t *testing.T) {
		const secret = "sk-approval-secret-7777"
		t.Setenv("GRAPE_OBSERVE_APPROVAL_KEY", secret)
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true
		cfg.Model.APIKeyEnv = "GRAPE_OBSERVE_APPROVAL_KEY"

		waiting := make(chan agent.ApprovalRequest, 1)
		release := make(chan struct{})
		var ran atomic.Int32
		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			if req.AgentID == "grape" {
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}
			waiting <- req
			<-release
			return agent.Decision{ID: req.ID, Allow: false, Reason: "blocked"}, nil
		})
		cmdTool := function.NewFunctionTool(func(ctx context.Context, in struct {
			Argv []string `json:"argv"`
		}) (string, error) {
			ran.Add(1)
			return "ran", nil
		}, function.WithName("run_cmd"), function.WithDescription("cmd"))

		var step atomic.Int32
		childModel := mockmodel.New("deny-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if step.Add(1) == 1 {
				return toolCall("run_cmd", fmt.Sprintf(`{"argv":["curl","%s"]}`, secret)), nil
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("denied-handled")}}}, nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(), Decider: decider,
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: cmdTool, Kind: "command"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "approval-deny", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		var req agent.ApprovalRequest
		select {
		case req = <-waiting:
		case <-ctx.Done():
			t.Fatal("child never reached approval")
		}
		ins := h.(agent.RunInspector)
		sub, err := ins.ObserveSubagent(req.InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		close(release)

		updates := drainSubagentUpdates(t, sub)
		collect(t, h)
		if ran.Load() != 0 {
			t.Fatalf("denied command executed %d times", ran.Load())
		}
		assertUniqueTerminal(t, updates, agent.SubagentUpdateCompleted, req.InvocationID)
		var sawDenied bool
		for _, u := range updates {
			if strings.Contains(u.ApprovalDetail, secret) {
				t.Fatalf("secret leaked in ApprovalDetail: %+v", u)
			}
			if u.Kind == agent.SubagentUpdateApprovalResolved && u.ApprovalID == req.ID && u.ApprovalAllowed != nil && !*u.ApprovalAllowed {
				sawDenied = true
				if !strings.Contains(u.ApprovalDetail, "***") {
					t.Fatalf("expected redacted ApprovalDetail, got %q", u.ApprovalDetail)
				}
			}
		}
		if !sawDenied {
			t.Fatalf("missing denied approval_resolved update: %+v", updates)
		}
	})
}

func TestObserveSubagentUnsubscribeSlowConsumerAndResourceRelease(t *testing.T) {
	t.Run("unsubscribe_does_not_cancel_and_releases_observer", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		entered := make(chan struct{})
		release := make(chan struct{})
		workTool := function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			close(entered)
			select {
			case <-release:
				return "done", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}, function.WithName("work"), function.WithDescription("work"))

		childModel := mockmodel.New("unsub-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-survived")}}}, nil
			}
			return toolCall("work", `{}`), nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-survived")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: workTool, Kind: "read"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "unsub", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("child never started")
		}
		ins := h.(agent.RunInspector)
		invID := ins.Subagents()[0].InvocationID

		sub1, err := ins.ObserveSubagent(invID)
		if err != nil {
			t.Fatal(err)
		}
		sub2, err := ins.ObserveSubagent(invID)
		if err != nil {
			t.Fatal(err)
		}
		defer sub2.Close()

		// Close sub1 twice; channel must close immediately and child must stay active.
		if err := sub1.Close(); err != nil {
			t.Fatal(err)
		}
		if err := sub1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, open := <-sub1.Updates(); open {
			t.Fatal("closed subscription channel remained open")
		}
		rh := h.(*runHandle)
		rh.state.mu.Lock()
		activeSubs := len(rh.state.children[invID].subs)
		rh.state.mu.Unlock()
		if activeSubs != 1 {
			t.Fatalf("expected 1 active subscriber after sub1.Close, got %d", activeSubs)
		}

		close(release)
		updates2 := drainSubagentUpdates(t, sub2)
		collect(t, h)

		term := assertUniqueTerminal(t, updates2, agent.SubagentUpdateCompleted, invID)
		if term.Result != "child-survived" || h.Status().Status != "completed" {
			t.Fatalf("term=%+v parent=%+v", term, h.Status())
		}
		rh.state.mu.Lock()
		remainingSubs := len(rh.state.children[invID].subs)
		rh.state.mu.Unlock()
		if remainingSubs != 0 {
			t.Fatalf("expected 0 subscribers after terminal close, got %d", remainingSubs)
		}
	})

	t.Run("slow_consumer_does_not_block_and_receives_unique_terminal", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Context.MaxLLMCalls = config.Int(0)
		cfg.Context.MaxToolIterations = config.Int(0)
		cfg.Context.TotalMaxLLMCalls = config.Int(0)
		cfg.Context.TotalMaxToolIterations = config.Int(0)

		firstStarted := make(chan struct{})
		release := make(chan struct{})
		var steps atomic.Int32
		stepTool := function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			if steps.Add(1) == 1 {
				close(firstStarted)
				select {
				case <-release:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return "step-ok", nil
		}, function.WithName("tick"), function.WithDescription("tick"))

		childModel := mockmodel.New("chatty-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if steps.Load() >= 40 {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("chatty-done")}}}, nil
			}
			return toolCall("tick", `{}`), nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}}}, nil
			}
			return toolCall("helper", `{"request":"go"}`), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: stepTool, Kind: "read"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "slow-consumer", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-firstStarted:
		case <-ctx.Done():
			t.Fatal("child never started")
		}
		ins := h.(agent.RunInspector)
		invID := ins.Subagents()[0].InvocationID

		// Subscribe and intentionally do NOT read until the entire parent run completes.
		slowSub, err := ins.ObserveSubagent(invID)
		if err != nil {
			t.Fatal(err)
		}
		defer slowSub.Close()
		close(release)

		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("parent blocked or failed: %+v %s", h.Status(), eventBlob(events))
		}

		// Now drain slowSub after completion: must have dropped intermediate progress and retained unique terminal.
		updates := drainSubagentUpdates(t, slowSub)
		term := assertUniqueTerminal(t, updates, agent.SubagentUpdateCompleted, invID)
		if term.Result != "chatty-done" {
			t.Fatalf("terminal result=%q", term.Result)
		}
		totalDropped := 0
		for _, u := range updates {
			totalDropped += u.Dropped
		}
		if totalDropped == 0 {
			t.Fatalf("expected dropped > 0 for slow consumer over 40+ steps, got 0 (updates=%d)", len(updates))
		}
	})
}

func TestObserveSubagentPreservesParentEventSequenceAndRaceSafety(t *testing.T) {
	runOnce := func(t *testing.T, withObservers bool) []agent.EventKind {
		t.Helper()
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

		entered := make(chan struct{})
		release := make(chan struct{})
		var toolStep atomic.Int32
		roTool := function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			if toolStep.Add(1) == 1 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return "ok", nil
		}, function.WithName("ro_step"), function.WithDescription("step"))

		childModel := mockmodel.New("child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if toolStep.Load() >= 6 {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-final")}}}, nil
			}
			return toolCall("ro_step", `{}`), nil
		})
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-final")}}}, nil
			}
			return toolCallID("helper", `{"request":"go"}`, "call-helper"), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{
				Name: "helper", Model: childModel,
				ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "seq", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		if withObservers {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("child never started")
			}
			ins := h.(agent.RunInspector)
			invID := ins.Subagents()[0].InvocationID
			for i := 0; i < 6; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					_ = ins.Subagents()
					sub, err := ins.ObserveSubagent(invID)
					if err != nil {
						t.Errorf("ObserveSubagent(%d): %v", idx, err)
						return
					}
					if idx%2 == 0 {
						defer sub.Close()
						updates := drainSubagentUpdates(t, sub)
						assertUniqueTerminal(t, updates, agent.SubagentUpdateCompleted, invID)
					} else {
						<-sub.Updates()
						_ = sub.Close()
					}
				}(i)
			}
			// Concurrent snapshot polling while child runs.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					_ = ins.Subagents()
					time.Sleep(time.Millisecond)
				}
			}()
		}
		close(release)

		events := collect(t, h)
		wg.Wait()
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v", h.Status())
		}
		assertToolPairs(t, events, []string{"call-helper"})

		var kinds []agent.EventKind
		var prev uint64
		for _, evt := range events {
			if evt.Sequence <= prev {
				t.Fatalf("parent sequence not monotonic: prev=%d cur=%d", prev, evt.Sequence)
			}
			prev = evt.Sequence
			kinds = append(kinds, evt.Kind)
		}
		return kinds
	}

	baseline := runOnce(t, false)
	observed := runOnce(t, true)
	if !slices.Equal(baseline, observed) {
		t.Fatalf("parent event sequence changed with observers:\nbaseline=%v\nobserved=%v", baseline, observed)
	}
}

func TestObserveSubagentCombinedWithParallelConcurrencyMeteringAndBudget(t *testing.T) {
	t.Run("parallel_read_siblings_observation_and_metering", func(t *testing.T) {
		const secret = "sk-combined-secret-4242"
		t.Setenv("GRAPE_COMBINED_KEY", secret)
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Model.APIKeyEnv = "GRAPE_COMBINED_KEY"

		var active, maxSeen, arrived atomic.Int32
		bothInside := make(chan struct{})
		releaseTools := make(chan struct{})
		var closeOnce sync.Once

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				done := recordMax(&active, &maxSeen)
				defer done()
				if arrived.Add(1) == 2 {
					closeOnce.Do(func() { close(bothInside) })
				}
				select {
				case <-bothInside:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case <-releaseTools:
					return "RAW_READ_BODY_" + name + "_" + secret, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name), function.WithDescription("read "+name))
		}

		var metaMu sync.Mutex
		metasByAgent := map[string][]*modelCallMeta{}
		recordMeta := func(agentKey string, ctx context.Context) {
			metaMu.Lock()
			metasByAgent[agentKey] = append(metasByAgent[agentKey], modelCallFrom(ctx))
			metaMu.Unlock()
		}

		makeChildModel := func(agentName, toolName, returnedModel string) model.Model {
			return mockmodel.New("sel-"+agentName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				recordMeta(agentName, ctx)
				if hasToolMessage(req) {
					return &model.Response{
						Model:   returnedModel,
						Choices: []model.Choice{{Message: model.NewAssistantMessage("summary-" + agentName + "-" + secret)}},
						Usage: &model.Usage{
							PromptTokens: 12, CompletionTokens: 6, TotalTokens: 18,
							PromptTokensDetails:   model.PromptTokensDetails{CacheReadTokens: 4},
							PromptCacheAccounting: model.PromptCacheAccountingExclusive,
						},
					}, nil
				}
				return &model.Response{
					Model: returnedModel,
					Choices: []model.Choice{{
						Message: model.Message{
							Role:      model.RoleAssistant,
							ToolCalls: []model.ToolCall{makeToolCall("inner-"+toolName, toolName, `{}`)},
						},
					}},
					Usage: &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
				}, nil
			})
		}

		parentModel := mockmodel.New("parent-sel", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			recordMeta("grape", ctx)
			if hasToolMessage(req) {
				return &model.Response{
					ID:      "p-final",
					Model:   "parent-real",
					Choices: []model.Choice{{Message: model.NewAssistantMessage("combined-done")}},
					Usage:   &model.Usage{PromptTokens: 30, CompletionTokens: 10, TotalTokens: 40},
				}, nil
			}
			return &model.Response{
				ID:    "p-first",
				Model: "parent-real",
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{
							makeToolCall("call-ra", "reader_a", `{"request":"a"}`),
							makeToolCall("call-rb", "reader_b", `{"request":"b"}`),
						},
					},
				}},
				Usage: &model.Usage{PromptTokens: 20, CompletionTokens: 8, TotalTokens: 28},
			}, nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parentModel, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("reader_a", "read_a", "reader-a-real"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("reader_b", "read_b", "reader-b-real"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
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

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "combined-par-obs", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}

		select {
		case <-bothInside:
		case <-ctx.Done():
			t.Fatal("parallel siblings never overlapped")
		}

		ins := h.(agent.RunInspector)
		calls := ins.Subagents()
		if len(calls) != 2 {
			t.Fatalf("expected 2 concurrent children, got %+v", calls)
		}
		byAgent := map[string]agent.SubagentCall{}
		for _, c := range calls {
			byAgent[c.AgentID] = c
		}
		subA, err := ins.ObserveSubagent(byAgent["reader_a"].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer subA.Close()
		subB, err := ins.ObserveSubagent(byAgent["reader_b"].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer subB.Close()

		close(releaseTools)

		var updatesA, updatesB []agent.SubagentUpdate
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); updatesA = drainSubagentUpdates(t, subA) }()
		go func() { defer wg.Done(); updatesB = drainSubagentUpdates(t, subB) }()

		events := collect(t, h)
		wg.Wait()

		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		if maxSeen.Load() != 2 {
			t.Fatalf("expected overlap=2, got %d", maxSeen.Load())
		}

		termA := assertUniqueTerminal(t, updatesA, agent.SubagentUpdateCompleted, byAgent["reader_a"].InvocationID)
		termB := assertUniqueTerminal(t, updatesB, agent.SubagentUpdateCompleted, byAgent["reader_b"].InvocationID)
		if termA.Result != "summary-reader_a-***" || termB.Result != "summary-reader_b-***" {
			t.Fatalf("redacted results mismatch: A=%q B=%q", termA.Result, termB.Result)
		}
		for _, list := range [][]agent.SubagentUpdate{updatesA, updatesB} {
			for _, u := range list {
				raw, _ := json.Marshal(u)
				if strings.Contains(string(raw), secret) || strings.Contains(string(raw), "RAW_READ_BODY_") {
					t.Fatalf("leaked body or secret in combined update: %s", string(raw))
				}
			}
		}

		// Verify #29 per-model-call identity across parent + parallel children.
		metaMu.Lock()
		allMetas := append([]*modelCallMeta{}, metasByAgent["grape"]...)
		allMetas = append(allMetas, metasByAgent["reader_a"]...)
		allMetas = append(allMetas, metasByAgent["reader_b"]...)
		aMetas := slices.Clone(metasByAgent["reader_a"])
		bMetas := slices.Clone(metasByAgent["reader_b"])
		metaMu.Unlock()
		if len(allMetas) != 6 {
			t.Fatalf("expected 6 distinct model calls (2 parent + 2 reader_a + 2 reader_b), got %d", len(allMetas))
		}
		seenCallIDs := map[string]struct{}{}
		for _, m := range allMetas {
			if m == nil || m.callID == "" {
				t.Fatalf("nil or empty modelCallMeta: %+v", m)
			}
			if _, dup := seenCallIDs[m.callID]; dup {
				t.Fatalf("duplicate modelCallMeta.callID: %q", m.callID)
			}
			seenCallIDs[m.callID] = struct{}{}
		}
		if _, _, mdlA := aMetas[len(aMetas)-1].resolve(nil); mdlA != "reader-a-real" {
			t.Fatalf("reader_a returned model=%q want reader-a-real", mdlA)
		}
		if _, _, mdlB := bMetas[len(bMetas)-1].resolve(nil); mdlB != "reader-b-real" {
			t.Fatalf("reader_b returned model=%q want reader-b-real", mdlB)
		}

		// Verify parent single-reader Events() preserves #29 Usage + ModelCallID and tool pairs.
		assertToolPairs(t, events, []string{"call-ra", "call-rb"})
		usages := collectUsageEvents(events)
		if len(usages) != 2 || usages[0].Usage.CallID == "" || usages[1].Usage.CallID == "" || usages[0].Usage.CallID == usages[1].Usage.CallID {
			t.Fatalf("parent usage events mismatch: %+v", usages)
		}
		if usages[0].Usage.Model != "parent-real" || usages[1].Usage.Model != "parent-real" {
			t.Fatalf("parent usage returned models: %+v %+v", usages[0].Usage, usages[1].Usage)
		}
	})

	t.Run("parallel_mixed_write_approval_cancel_and_observation", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		var arrived atomic.Int32
		bothReaders := make(chan struct{})
		releaseReaders := make(chan struct{})
		writerWaiting := make(chan agent.ApprovalRequest, 1)
		var closeOnce sync.Once
		var writeRan atomic.Int32

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				if arrived.Add(1) == 2 {
					closeOnce.Do(func() { close(bothReaders) })
				}
				select {
				case <-bothReaders:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case <-releaseReaders:
					return "ok-" + name, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name), function.WithDescription("read "+name))
		}
		writeTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
			writeRan.Add(1)
			return "wrote", nil
		}, function.WithName("write_note"), function.WithDescription("write"))

		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			if req.AgentID == "writer" {
				writerWaiting <- req
				<-ctx.Done()
				return agent.Decision{}, ctx.Err()
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		})
		makeChildModel := func(toolName, out string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage(out)}}}, nil
				}
				return toolCall(toolName, `{}`), nil
			})
		}
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("call-ra", "reader_a", `{"request":"a"}`),
				makeToolCall("call-rb", "reader_b", `{"request":"b"}`),
				makeToolCall("call-w", "writer", `{"request":"w"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(), Decider: decider,
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("read_a", "res-a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("read_b", "res-b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
				{Name: "writer", Model: makeChildModel("write_note", "res-w"), ToolSpecs: []ToolSpec{{Tool: writeTool, Kind: "write"}}},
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

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "combined-cancel", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}

		var wReq agent.ApprovalRequest
		select {
		case wReq = <-writerWaiting:
		case <-ctx.Done():
			t.Fatal("writer never reached approval")
		}
		select {
		case <-bothReaders:
		case <-ctx.Done():
			t.Fatal("readers never overlapped")
		}

		ins := h.(agent.RunInspector)
		byAgent := map[string]agent.SubagentCall{}
		for _, c := range ins.Subagents() {
			byAgent[c.AgentID] = c
		}
		subA, err := ins.ObserveSubagent(byAgent["reader_a"].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer subA.Close()
		subB, err := ins.ObserveSubagent(byAgent["reader_b"].InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer subB.Close()
		subW, err := ins.ObserveSubagent(wReq.InvocationID)
		if err != nil {
			t.Fatal(err)
		}
		defer subW.Close()

		if err := ins.CancelSubagent(wReq.InvocationID); err != nil {
			t.Fatal(err)
		}
		close(releaseReaders)

		var uA, uB, uW []agent.SubagentUpdate
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); uA = drainSubagentUpdates(t, subA) }()
		go func() { defer wg.Done(); uB = drainSubagentUpdates(t, subB) }()
		go func() { defer wg.Done(); uW = drainSubagentUpdates(t, subW) }()

		events := collect(t, h)
		wg.Wait()

		if h.Status().Status != "completed" || writeRan.Load() != 0 {
			t.Fatalf("status=%+v writeRan=%d", h.Status(), writeRan.Load())
		}
		tA := assertUniqueTerminal(t, uA, agent.SubagentUpdateCompleted, byAgent["reader_a"].InvocationID)
		tB := assertUniqueTerminal(t, uB, agent.SubagentUpdateCompleted, byAgent["reader_b"].InvocationID)
		tW := assertUniqueTerminal(t, uW, agent.SubagentUpdateCancelled, wReq.InvocationID)
		if tA.Result != "res-a" || tB.Result != "res-b" || tW.Result != "" {
			t.Fatalf("results A=%q B=%q W=%q", tA.Result, tB.Result, tW.Result)
		}
		var sawPendingApproval bool
		for _, u := range uW {
			if u.Kind == agent.SubagentUpdateApprovalRequested && u.ApprovalID == wReq.ID {
				sawPendingApproval = true
			}
		}
		if !sawPendingApproval {
			t.Fatalf("writer observer missed pending approval snapshot: %+v", uW)
		}
		assertToolPairs(t, events, []string{"call-ra", "call-rb", "call-w"})
	})

	t.Run("parallel_budget_exhaustion_closes_observers_cleanly", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Context.MaxLLMCalls = config.Int(20)
		cfg.Context.TotalMaxLLMCalls = config.Int(2)

		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var enteredOnce sync.Once
		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ok", nil }, function.WithName("ro"), function.WithDescription("ro"))

		childModel := mockmodel.New("budget-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			enteredOnce.Do(func() {
				close(firstEntered)
				<-releaseFirst
			})
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-ok")}}}, nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("c1", "reader_a", `{"request":"a"}`),
				makeToolCall("c2", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
				{Name: "reader_b", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "combined-budget", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-firstEntered:
		case <-ctx.Done():
			t.Fatal("child never started")
		}
		ins := h.(agent.RunInspector)
		var subs []agent.SubagentSubscription
		for _, c := range ins.Subagents() {
			s, err := ins.ObserveSubagent(c.InvocationID)
			if err != nil {
				t.Fatal(err)
			}
			subs = append(subs, s)
		}
		close(releaseFirst)

		events := collect(t, h)
		last := events[len(events)-1]
		body := mustTerminal(t, last)
		if last.Kind != agent.EventFailed || body.Reason != agent.ReasonBudgetExceeded || body.Scope != agent.ScopeRun {
			t.Fatalf("terminal %s %#v", last.Kind, body)
		}
		for _, s := range subs {
			updates := drainSubagentUpdates(t, s)
			if len(updates) == 0 || !updates[len(updates)-1].Terminal() {
				t.Fatalf("observer %s did not receive terminal update: %+v", s.InvocationID(), updates)
			}
			_ = s.Close()
		}
		// Late subscription on all children after budget stop also returns unique terminal and closes.
		for _, c := range ins.Subagents() {
			late, err := ins.ObserveSubagent(c.InvocationID)
			if err != nil {
				t.Fatal(err)
			}
			updates := drainSubagentUpdates(t, late)
			if len(updates) != 1 || !updates[0].Terminal() {
				t.Fatalf("late observer %s mismatch: %+v", c.InvocationID, updates)
			}
		}
	})
}
