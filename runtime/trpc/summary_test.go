package trpcruntime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func isSummaryRequest(req *model.Request) bool {
	if req == nil || len(req.Messages) == 0 {
		return false
	}
	last := req.Messages[len(req.Messages)-1]
	return last.Role == model.RoleUser && strings.Contains(last.Content, "<conversation>")
}

func requestHasText(req *model.Request, needle string) bool {
	if req == nil {
		return false
	}
	for _, msg := range req.Messages {
		if strings.Contains(msg.Content, needle) {
			return true
		}
		for _, p := range msg.ContentParts {
			if p.Text != nil && strings.Contains(*p.Text, needle) {
				return true
			}
		}
	}
	return false
}

func requestSystemText(req *model.Request) string {
	var b strings.Builder
	for _, msg := range req.Messages {
		if msg.Role == model.RoleSystem {
			b.WriteString(msg.Content)
		}
	}
	return b.String()
}

func runCompletedTurn(t *testing.T, rt *Runtime, req agent.RunRequest) agent.RunHandle {
	t.Helper()
	h, err := rt.Start(context.Background(), req)
	if err != nil {
		t.Fatalf("Start(%q): %v", req.Message, err)
	}
	collect(t, h)
	if st := h.Status(); st.Status != "completed" {
		t.Fatalf("turn %q status=%+v", req.Message, st)
	}
	return h
}

func TestExplicitSummaryRequestDiffAndNoAutoSummary(t *testing.T) {
	ctx := context.Background()
	var summaryCalls atomic.Int32
	mdl := mockmodel.New("summary-diff", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if isSummaryRequest(req) {
			n := summaryCalls.Add(1)
			text := "SUMMARY_V1: covered alpha and beta"
			if n == 2 {
				text = "SUMMARY_V2: covered alpha beta and gamma"
			}
			return &model.Response{
				Choices: []model.Choice{{Message: model.NewAssistantMessage(text)}},
				Usage: &model.Usage{
					PromptTokens:     40,
					CompletionTokens: 15,
					TotalTokens:      55,
					PromptTokensDetails: model.PromptTokensDetails{
						CacheReadTokens:     10,
						CacheCreationTokens: 5,
					},
					CompletionTokensDetails: model.CompletionTokensDetails{
						ReasoningTokens: 3,
					},
				},
			}, nil
		}
		return &model.Response{
			Choices: []model.Choice{{Message: model.NewAssistantMessage("reply:" + lastUserText(req))}},
		}, nil
	})

	cfg := quietConfig(t)
	cfg.Context.Summary.Enabled = true
	// Verify Compaction + AddSessionSummary never triggers automatic summary.
	cfg.Context.Compaction = true
	rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mdl})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	for _, msg := range []string{"alpha-marker", "beta-marker", "gamma-marker"} {
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: msg})
	}
	if summaryCalls.Load() != 0 {
		t.Fatalf("automatic summary ran %d times", summaryCalls.Load())
	}
	reqs := mdl.Requests()
	preReq := reqs[len(reqs)-1]
	if !requestHasText(preReq, "alpha-marker") || !requestHasText(preReq, "beta-marker") || !requestHasText(preReq, "gamma-marker") {
		t.Fatalf("expected all 3 turns before manual summary, got %+v", preReq.Messages)
	}
	if strings.Contains(requestSystemText(preReq), "<summary_of_previous_interactions>") {
		t.Fatal("unexpected summary before manual trigger")
	}

	callsBefore := rt.ModelCalls()
	res, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
	if err != nil {
		t.Fatalf("SummarizeSession: %v", err)
	}
	if res.Status != agent.SessionSummaryCreated {
		t.Fatalf("status=%q want created", res.Status)
	}
	if res.Summary != "SUMMARY_V1: covered alpha and beta" {
		t.Fatalf("summary=%q", res.Summary)
	}
	if res.BoundaryEventID == "" || res.BoundaryTime.IsZero() {
		t.Fatalf("missing boundary: %+v", res)
	}
	if res.Model != "summary-diff" {
		t.Fatalf("model=%q", res.Model)
	}
	if rt.ModelCalls() != callsBefore+1 {
		t.Fatalf("ModelCalls before=%d after=%d", callsBefore, rt.ModelCalls())
	}
	if res.Usage == nil || res.Usage.Source != "provider" ||
		res.Usage.PromptTokens != 40 || res.Usage.CompletionTokens != 15 || res.Usage.TotalTokens != 55 ||
		res.Usage.CacheReadTokens == nil || *res.Usage.CacheReadTokens != 10 ||
		res.Usage.CacheWriteTokens == nil || *res.Usage.CacheWriteTokens != 5 ||
		res.Usage.ReasoningTokens == nil || *res.Usage.ReasoningTokens != 3 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
	}
	// Verify summary model only saw alpha + beta, NOT recent turn gamma.
	reqs = mdl.Requests()
	sumReq := reqs[len(reqs)-1]
	if !requestHasText(sumReq, "alpha-marker") || !requestHasText(sumReq, "beta-marker") {
		t.Fatalf("summary prompt missed older turns: %+v", sumReq.Messages)
	}
	if requestHasText(sumReq, "gamma-marker") {
		t.Fatalf("summary prompt should have skipped recent turn gamma: %+v", sumReq.Messages)
	}

	// Next turn must receive summary + recent gamma + new delta, WITHOUT alpha/beta.
	h4 := runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "delta-marker"})
	if insp, ok := h4.(agent.RunInspector); ok {
		cs, has := insp.ContextStatus()
		// Expected projected messages: system (with summary), gamma user, gamma assistant, delta user = 4.
		if !has || cs.Messages != 4 {
			t.Fatalf("unexpected post-summary ContextStatus: has=%t %+v", has, cs)
		}
	}
	if summaryCalls.Load() != 1 {
		t.Fatalf("turn 4 triggered auto summary: calls=%d", summaryCalls.Load())
	}
	reqs = mdl.Requests()
	postReq := reqs[len(reqs)-1]
	if !strings.Contains(requestSystemText(postReq), "SUMMARY_V1: covered alpha and beta") {
		t.Fatalf("turn 4 missing summary in system prompt: %q", requestSystemText(postReq))
	}
	for _, msg := range postReq.Messages {
		if msg.Role == model.RoleSystem {
			continue
		}
		if strings.Contains(msg.Content, "alpha-marker") || strings.Contains(msg.Content, "beta-marker") {
			t.Fatalf("old summarized messages re-injected into turn 4: %+v", postReq.Messages)
		}
	}
	if !requestHasText(postReq, "gamma-marker") || !requestHasText(postReq, "reply:gamma-marker") || !requestHasText(postReq, "delta-marker") {
		t.Fatalf("recent context gamma or new turn delta missing: %+v", postReq.Messages)
	}

	// Second explicit summary rolls forward over gamma while keeping delta recent.
	res2, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
	if err != nil || res2.Status != agent.SessionSummaryCreated || res2.Summary != "SUMMARY_V2: covered alpha beta and gamma" {
		t.Fatalf("second summary: %+v err=%v", res2, err)
	}
	if res2.BoundaryEventID == res.BoundaryEventID {
		t.Fatal("rolling summary boundary did not advance")
	}
	reqs = mdl.Requests()
	sumReq2 := reqs[len(reqs)-1]
	if !requestHasText(sumReq2, "SUMMARY_V1: covered alpha and beta") || !requestHasText(sumReq2, "gamma-marker") || requestHasText(sumReq2, "delta-marker") {
		t.Fatalf("rolling summary input mismatch: %+v", sumReq2.Messages)
	}

	// Repeating SummarizeSession with no new turns returns no_content with 0 model calls.
	callsBefore = rt.ModelCalls()
	resNoop, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
	if err != nil || resNoop.Status != agent.SessionSummaryNoContent {
		t.Fatalf("expected no_content, got %+v err=%v", resNoop, err)
	}
	if rt.ModelCalls() != callsBefore {
		t.Fatalf("no_content called model: before=%d after=%d", callsBefore, rt.ModelCalls())
	}

	// Turn 5 sees SUMMARY_V2 + delta + epsilon, without gamma.
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "epsilon-marker"})
	reqs = mdl.Requests()
	turn5 := reqs[len(reqs)-1]
	if !strings.Contains(requestSystemText(turn5), "SUMMARY_V2: covered alpha beta and gamma") {
		t.Fatalf("turn 5 missing rolling summary: %q", requestSystemText(turn5))
	}
	for _, msg := range turn5.Messages {
		if msg.Role == model.RoleSystem {
			continue
		}
		if strings.Contains(msg.Content, "gamma-marker") {
			t.Fatalf("gamma was re-injected after rolling summary: %+v", turn5.Messages)
		}
	}
	if !requestHasText(turn5, "delta-marker") || !requestHasText(turn5, "epsilon-marker") {
		t.Fatalf("turn 5 missing delta or epsilon: %+v", turn5.Messages)
	}

	// Explicit KeepRecentTurns=0 summarizes all remaining completed turns and stays idempotent.
	resAll, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{
		UserID:          "u",
		SessionID:       "s",
		KeepRecentTurns: config.Int(0),
	})
	if err != nil || resAll.Status != agent.SessionSummaryCreated {
		t.Fatalf("keep_recent_turns=0: %+v err=%v", resAll, err)
	}
	callsBefore = rt.ModelCalls()
	resAllAgain, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{
		UserID:          "u",
		SessionID:       "s",
		KeepRecentTurns: config.Int(0),
	})
	if err != nil || resAllAgain.Status != agent.SessionSummaryNoContent || rt.ModelCalls() != callsBefore {
		t.Fatalf("keep_recent_turns=0 repeat: %+v err=%v calls=%d/%d", resAllAgain, err, rt.ModelCalls(), callsBefore)
	}
}

func TestExplicitSummaryDistinguishableOutcomesAndRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("not_configured_disabled", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = false
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("m", mockmodel.Echo)})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t1"})
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t2"})
		_, err = rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
		if !errors.Is(err, agent.ErrSummaryNotConfigured) || !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("expected ErrSummaryNotConfigured+ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("not_configured_no_model", func(t *testing.T) {
		cfg := config.Default()
		cfg.Context.Summary.Enabled = true
		cfg.Model.Name = ""
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		_, err = rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
		if !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, infra.ErrNotConfigured) {
			t.Fatalf("expected ErrInvalidConfig+ErrNotConfigured, got %v", err)
		}
	})

	t.Run("missing_session_and_cross_user", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = true
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("m", mockmodel.Echo)})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u1", SessionID: "s", Message: "hello"})
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u1", SessionID: "missing"}); !errors.Is(err, agent.ErrSessionNotFound) || !errors.Is(err, agent.ErrSession) {
			t.Fatalf("missing session: %v", err)
		}
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u2", SessionID: "s"}); !errors.Is(err, agent.ErrSessionNotFound) || !errors.Is(err, agent.ErrSession) {
			t.Fatalf("cross-user session: %v", err)
		}
	})

	t.Run("no_content_cancel_model_failure_and_secret_redaction", func(t *testing.T) {
		const secret = "sk-summary-secret-value-999"
		t.Setenv("GRAPE_SUMMARY_SECRET", secret)

		var mode atomic.Int32 // 0=ok, 1=block-for-cancel, 2=fail-err, 3=empty-summary, 4=leak-secret
		entered := make(chan struct{}, 1)
		mdl := mockmodel.New("outcomes", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if isSummaryRequest(req) {
				switch mode.Load() {
				case 1:
					select {
					case entered <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return nil, ctx.Err()
				case 2:
					return nil, errors.New("upstream 503 overloaded")
				case 3:
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("   ")}}}, nil
				case 4:
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("Summary mentions " + secret + " safely")}}}, nil
				default:
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("CLEAN_SUMMARY")}}}, nil
				}
			}
			return mockmodel.Echo(ctx, req)
		})

		cfg := quietConfig(t)
		cfg.Model.APIKeyEnv = "GRAPE_SUMMARY_SECRET"
		cfg.Context.Summary.Enabled = true
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mdl, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		// Only 1 turn with default keep_recent_turns=1 -> no_content.
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-one"})
		res, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
		if err != nil || res.Status != agent.SessionSummaryNoContent {
			t.Fatalf("single turn no_content: %+v err=%v", res, err)
		}

		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-two"})

		// Pre-cancelled context -> ErrRunCancelled.
		canceledCtx, cancelNow := context.WithCancel(ctx)
		cancelNow()
		if _, err := rt.SummarizeSession(canceledCtx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrRunCancelled) || !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-cancelled: %v", err)
		}

		// Mid-call cancellation -> ErrRunCancelled; session keeps running.
		mode.Store(1)
		midCtx, cancelMid := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			_, e := rt.SummarizeSession(midCtx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
			errCh <- e
		}()
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("summary model not entered")
		}
		cancelMid()
		if err := <-errCh; !errors.Is(err, agent.ErrRunCancelled) || !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-call cancel: %v", err)
		}

		// Model failure -> ErrModel; session keeps running.
		mode.Store(2)
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrModel) {
			t.Fatalf("model failure: %v", err)
		}

		// Empty summary response -> ErrModel (never falsely reports success).
		mode.Store(3)
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrModel) {
			t.Fatalf("empty summary: %v", err)
		}

		// Session still continues cleanly after cancel and model failures.
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-three-after-failures"})

		// Secret redaction before persistence.
		mode.Store(4)
		res, err = rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
		if err != nil || res.Status != agent.SessionSummaryCreated {
			t.Fatalf("redacted summary failed: %+v err=%v", res, err)
		}
		if strings.Contains(res.Summary, secret) || !strings.Contains(res.Summary, "***") {
			t.Fatalf("secret not redacted in summary: %q", res.Summary)
		}

		// A later failed rolling summary must NOT erase the earlier persisted summary.
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-four"})
		mode.Store(2)
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrModel) {
			t.Fatalf("expected rolling model failure: %v", err)
		}
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-five"})
		reqs := mdl.Requests()
		lastReq := reqs[len(reqs)-1]
		if !strings.Contains(requestSystemText(lastReq), res.Summary) {
			t.Fatalf("prior summary lost after failed rolling attempt: %q", requestSystemText(lastReq))
		}
	})
}

func TestExplicitSummaryPreservesHistoryAttachmentsAndTools(t *testing.T) {
	ctx := context.Background()
	pngBytes, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aoykAAAAASUVORK5CYII=")
	if err != nil {
		t.Fatal(err)
	}
	fileBytes := []byte("recent-attachment-evidence-body")
	lookup := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
		return "TOOL_EVIDENCE_RESULT", nil
	}, function.WithName("lookup"))

	mdl := mockmodel.New("attachments", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if isSummaryRequest(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("SUMMARY_WITH_TOOL_RESULT")}}}, nil
		}
		if requestHasText(req, "inspect-image-and-tool") && !requestHasText(req, "keep-recent-file") && !requestHasText(req, "after-summary") {
			for _, msg := range req.Messages {
				if msg.Role == model.RoleTool {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("tool-done")}}}, nil
				}
			}
			return mockmodel.ToolCall("lookup", "{}"), nil
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("ack:" + lastUserText(req))}}}, nil
	})

	cfg := quietConfig(t)
	cfg.Context.Summary.Enabled = true
	rt, err := New(Options{
		Config:    &cfg,
		DataDir:   t.TempDir(),
		Model:     mdl,
		ToolSpecs: []ToolSpec{{Tool: lookup, Kind: "read"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Turn 1: image attachment + tool call + tool result.
	runCompletedTurn(t, rt, agent.RunRequest{
		UserID:      "u",
		SessionID:   "s",
		Message:     "inspect-image-and-tool",
		Attachments: []agent.Attachment{{Kind: "image", MIME: "image/png", Data: pngBytes}},
	})
	// Turn 2: inline file attachment (kept as recent turn).
	runCompletedTurn(t, rt, agent.RunRequest{
		UserID:      "u",
		SessionID:   "s",
		Message:     "keep-recent-file",
		Attachments: []agent.Attachment{{Kind: "file", Name: "report.txt", MIME: "text/plain", Data: fileBytes}},
	})

	res, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
	if err != nil || res.Status != agent.SessionSummaryCreated {
		t.Fatalf("SummarizeSession: %+v err=%v", res, err)
	}

	// Verify original persisted history, tool call/result links, and attachments remain readable verbatim.
	rows, err := rt.SessionHistory(ctx, "u", "s", 0)
	if err != nil {
		t.Fatal(err)
	}
	var sawImgRef, sawFileRef *agent.AttachmentRef
	var toolCallID, toolResultID string
	for _, row := range rows {
		for _, a := range row.Attachments {
			ref := a.Ref
			if a.Kind == "image" {
				sawImgRef = &ref
			}
			if a.Kind == "file" && a.Name == "report.txt" {
				sawFileRef = &ref
			}
		}
		for _, tc := range row.ToolCalls {
			if tc.Name == "lookup" {
				toolCallID = tc.ID
			}
		}
		if row.Role == "tool" && strings.Contains(row.Text, "TOOL_EVIDENCE_RESULT") {
			toolResultID = row.ToolID
		}
	}
	if sawImgRef == nil || sawFileRef == nil {
		t.Fatalf("missing attachment refs in history: img=%v file=%v", sawImgRef, sawFileRef)
	}
	if toolCallID == "" || toolResultID == "" || toolCallID != toolResultID {
		t.Fatalf("tool call/result link broken: call=%q result=%q", toolCallID, toolResultID)
	}
	img, err := rt.ReadAttachment(ctx, "u", "s", *sawImgRef)
	if err != nil || !bytes.Equal(img.Data, pngBytes) {
		t.Fatalf("image attachment altered: err=%v len=%d", err, len(img.Data))
	}
	fileAtt, err := rt.ReadAttachment(ctx, "u", "s", *sawFileRef)
	if err != nil || !bytes.Equal(fileAtt.Data, fileBytes) {
		t.Fatalf("file attachment altered: err=%v data=%q", err, string(fileAtt.Data))
	}

	// Turn 3 must receive summary + Turn 2 with its file attachment intact, without Turn 1's raw tool result.
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "after-summary"})
	reqs := mdl.Requests()
	turn3 := reqs[len(reqs)-1]
	if !strings.Contains(requestSystemText(turn3), "SUMMARY_WITH_TOOL_RESULT") {
		t.Fatalf("turn 3 missing summary: %q", requestSystemText(turn3))
	}
	var sawRecentFilePart bool
	for _, msg := range turn3.Messages {
		if msg.Role != model.RoleSystem && strings.Contains(msg.Content, "TOOL_EVIDENCE_RESULT") {
			t.Fatalf("summarized tool result re-injected: %+v", turn3.Messages)
		}
		for _, p := range msg.ContentParts {
			if p.File != nil && p.File.Name == "report.txt" && bytes.Equal(p.File.Data, fileBytes) {
				sawRecentFilePart = true
			}
		}
	}
	if !sawRecentFilePart {
		t.Fatalf("recent turn file attachment was not preserved in turn 3 request: %+v", turn3.Messages)
	}
}

func TestExplicitSummaryForkRewindRestartAndCheckpoints(t *testing.T) {
	ctx := context.Background()
	var sumCount atomic.Int32
	var failTurn atomic.Bool
	mdl := mockmodel.New("lifecycle", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if isSummaryRequest(req) {
			n := sumCount.Add(1)
			if n == 1 {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("SUMMARY_T1_T2")}}}, nil
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("SUMMARY_MAIN_LATER")}}}, nil
		}
		if failTurn.Load() {
			return nil, errors.New("simulated turn failure")
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("ok:" + lastUserText(req))}}}, nil
	})

	cfg := quietConfig(t)
	cfg.Context.Summary.Enabled = true
	dir := t.TempDir()
	open := func() *Runtime {
		rt, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}
	rt := open()
	defer func() { _ = rt.Close() }()

	h1 := runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn1-secret-topic"})
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn2-middle-topic"})
	h3 := runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn3-recent-topic"})

	// A failed turn after h3 must NOT advance the completed boundary used by SummarizeSession.
	failTurn.Store(true)
	hf, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn4-failed-uncommitted"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hf)
	if hf.Status().Status != "failed" {
		t.Fatalf("expected failed turn, got %+v", hf.Status())
	}
	failTurn.Store(false)

	res, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
	if err != nil || res.Status != agent.SessionSummaryCreated {
		t.Fatalf("SummarizeSession: %+v err=%v", res, err)
	}
	if res.Checkpoint != h3.ID() {
		t.Fatalf("checkpoint=%q want %q", res.Checkpoint, h3.ID())
	}
	reqs := mdl.Requests()
	if requestHasText(reqs[len(reqs)-1], "turn4-failed-uncommitted") {
		t.Fatal("failed uncommitted turn leaked into summary")
	}

	// Fork BEFORE summary boundary (at turn 1): must NOT carry SUMMARY_T1_T2!
	forkBefore, err := rt.ForkSession(ctx, "u", "s", h1.ID())
	if err != nil {
		t.Fatal(err)
	}
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: forkBefore, Message: "fork-before-probe"})
	reqs = mdl.Requests()
	fbReq := reqs[len(reqs)-1]
	if strings.Contains(requestSystemText(fbReq), "SUMMARY_T1_T2") {
		t.Fatalf("fork before summary boundary leaked post-fork summary: %q", requestSystemText(fbReq))
	}
	if !requestHasText(fbReq, "turn1-secret-topic") || requestHasText(fbReq, "turn2-middle-topic") {
		t.Fatalf("forkBefore history mismatch: %+v", fbReq.Messages)
	}

	// Fork AT/AFTER summary boundary (at turn 3): retains valid pre-fork SUMMARY_T1_T2.
	forkAfter, err := rt.ForkSession(ctx, "u", "s", h3.ID())
	if err != nil {
		t.Fatal(err)
	}
	// Advance main session and re-summarize; forkAfter must stay isolated.
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "main-turn4"})
	if resMain, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); err != nil || resMain.Status != agent.SessionSummaryCreated {
		t.Fatalf("main rolling summary: %+v err=%v", resMain, err)
	}

	// Restart Runtime and verify boundary + isolation survive restart.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt = open()

	// Calling SummarizeSession on forkAfter right after restart must see persisted boundary -> no_content.
	if noop, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: forkAfter}); err != nil || noop.Status != agent.SessionSummaryNoContent {
		t.Fatalf("expected no_content after restart on forkAfter, got %+v err=%v", noop, err)
	}
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: forkAfter, Message: "fork-after-restart"})
	reqs = mdl.Requests()
	faReq := reqs[len(reqs)-1]
	if !strings.Contains(requestSystemText(faReq), "SUMMARY_T1_T2") || strings.Contains(requestSystemText(faReq), "SUMMARY_MAIN_LATER") {
		t.Fatalf("forkAfter summary after restart mismatch: %q", requestSystemText(faReq))
	}
	for _, msg := range faReq.Messages {
		if msg.Role != model.RoleSystem && (strings.Contains(msg.Content, "turn1-secret-topic") || strings.Contains(msg.Content, "turn2-middle-topic")) {
			t.Fatalf("old summarized messages re-injected after restart: %+v", faReq.Messages)
		}
	}
	if !requestHasText(faReq, "turn3-recent-topic") {
		t.Fatalf("recent turn missing after restart: %+v", faReq.Messages)
	}

	// Rewind main session back to turn 1: old summary must be invalidated!
	if err := rt.RewindSession(ctx, "u", "s", h1.ID()); err != nil {
		t.Fatal(err)
	}
	runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "after-rewind"})
	reqs = mdl.Requests()
	rwReq := reqs[len(reqs)-1]
	if strings.Contains(requestSystemText(rwReq), "SUMMARY_") {
		t.Fatalf("old summary survived RewindSession: %q", requestSystemText(rwReq))
	}
	if !requestHasText(rwReq, "turn1-secret-topic") || requestHasText(rwReq, "turn2-middle-topic") {
		t.Fatalf("rewound session history mismatch: %+v", rwReq.Messages)
	}
}

func TestExplicitSummaryConcurrencyAndStaleOverwriteProtection(t *testing.T) {
	ctx := context.Background()

	t.Run("same_runtime_lock_and_reject_concurrent", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("lock", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if isSummaryRequest(req) {
				close(entered)
				<-release
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("LOCKED_SUMMARY")}}}, nil
			}
			return mockmodel.Echo(ctx, req)
		})
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = true
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mdl, RejectConcurrentSession: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t1"})
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t2"})

		done := make(chan error, 1)
		go func() {
			_, e := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
			done <- e
		}()
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("summary not entered")
		}
		if _, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "concurrent-turn"}); !errors.Is(err, agent.ErrSession) {
			t.Fatalf("expected concurrent Start rejected with ErrSession, got %v", err)
		}
		if _, err := rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrSession) {
			t.Fatalf("expected concurrent SummarizeSession rejected with ErrSession, got %v", err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("SummarizeSession failed: %v", err)
		}
	})

	t.Run("same_runtime_parallel_calls_serialize_safely", func(t *testing.T) {
		var calls atomic.Int32
		mdl := mockmodel.New("serialize", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if isSummaryRequest(req) {
				n := calls.Add(1)
				time.Sleep(30 * time.Millisecond)
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("SER_SUMMARY_" + string(rune('0'+n)))}}}, nil
			}
			return mockmodel.Echo(ctx, req)
		})
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = true
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mdl})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t1"})
		runCompletedTurn(t, rt, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t2"})

		var wg sync.WaitGroup
		results := make([]agent.SessionSummaryResult, 2)
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = rt.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
			}(i)
		}
		wg.Wait()
		var created, noContent int
		for i := 0; i < 2; i++ {
			if errs[i] != nil {
				t.Fatalf("goroutine %d err: %v", i, errs[i])
			}
			switch results[i].Status {
			case agent.SessionSummaryCreated:
				created++
			case agent.SessionSummaryNoContent:
				noContent++
			}
		}
		if created != 1 || noContent != 1 || calls.Load() != 1 {
			t.Fatalf("expected 1 created + 1 no_content + 1 model call, got created=%d noContent=%d calls=%d", created, noContent, calls.Load())
		}
	})

	t.Run("external_newer_summary_not_overwritten_by_stale_writer", func(t *testing.T) {
		dir := t.TempDir()
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = true

		staleEntered := make(chan struct{})
		staleRelease := make(chan struct{})
		mdl1 := mockmodel.New("rt1", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if isSummaryRequest(req) {
				close(staleEntered)
				<-staleRelease
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("STALE_OLDER_SUMMARY")}}}, nil
			}
			return mockmodel.Echo(ctx, req)
		})
		mdl2 := mockmodel.New("rt2", mockmodel.Echo)

		rt1, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl1, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt1.Close()
		rt2, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl2, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt2.Close()

		runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t1"})
		runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t2"})
		runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t3"})

		// rt1 begins summarizing t1..t2 (boundary at t2) and pauses in its slow model call.
		staleErr := make(chan error, 1)
		go func() {
			_, e := rt1.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
			staleErr <- e
		}()
		select {
		case <-staleEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("rt1 summary did not enter model")
		}

		// Meanwhile another process/writer advances the session with t4 and commits a NEWER summary
		// covering t1..t3 directly in SQLite (separate processes do not share tRPC's in-process
		// sessionSummaryLocks).
		runCompletedTurn(t, rt2, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t4"})
		sess2, err := rt2.sessions.GetSession(ctx, session.Key{AppName: rt2.appName, UserID: "u", SessionID: "s"})
		if err != nil || sess2 == nil || len(sess2.Events) < 6 {
			t.Fatalf("get sess2: %v len=%d", err, len(sess2.GetEvents()))
		}
		// t3's final assistant event is index 5 (after t1[0,1], t2[2,3], t3[4,5]).
		newerBoundaryEvt := sess2.Events[5]
		newerSum := session.Summary{
			Summary:   "NEWER_SUMMARY_T1_T3",
			UpdatedAt: newerBoundaryEvt.Timestamp.UTC(),
			Boundary:  session.NewSummaryBoundaryWithEventID(rt2.appName, newerBoundaryEvt.Timestamp.UTC(), newerBoundaryEvt.ID),
		}
		rawNewer, err := json.Marshal(newerSum)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt2.nativeDB.ExecContext(ctx, `INSERT INTO session_summaries(app_name, user_id, session_id, filter_key, summary, updated_at, expires_at, deleted_at)
			VALUES(?, ?, ?, ?, ?, ?, NULL, NULL)`, rt2.appName, "u", "s", rt2.appName, rawNewer, newerSum.UpdatedAt.UnixNano()); err != nil {
			t.Fatal(err)
		}

		// Release rt1's stale summary; it must be refused and must NOT overwrite newer!
		close(staleRelease)
		if err := <-staleErr; !errors.Is(err, agent.ErrSession) {
			t.Fatalf("expected stale summary refused with ErrSession, got %v", err)
		}

		// Also verify SQLite's atomic BEFORE UPDATE trigger blocks an older updated_at directly.
		olderTs := newerSum.UpdatedAt.Add(-time.Second).UnixNano()
		if _, err := rt2.nativeDB.ExecContext(ctx, `INSERT INTO session_summaries(app_name, user_id, session_id, filter_key, summary, updated_at, expires_at, deleted_at)
			VALUES(?, ?, ?, ?, ?, ?, NULL, NULL)
			ON CONFLICT(app_name, user_id, session_id, filter_key) DO UPDATE SET
			  summary = excluded.summary, updated_at = excluded.updated_at, expires_at = excluded.expires_at, deleted_at = NULL`,
			rt2.appName, "u", "s", rt2.appName, []byte(`{"summary":"OLDER_BY_SQL"}`), olderTs); err == nil || !strings.Contains(err.Error(), "stale session summary") {
			t.Fatalf("expected SQLite stale summary trigger error, got %v", err)
		}

		// Verify next turn on rt2 still injects NEWER_SUMMARY_T1_T3.
		runCompletedTurn(t, rt2, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t5"})
		reqs := mdl2.Requests()
		last := reqs[len(reqs)-1]
		sys := requestSystemText(last)
		if !strings.Contains(sys, "NEWER_SUMMARY_T1_T3") || strings.Contains(sys, "STALE_OLDER_SUMMARY") {
			t.Fatalf("newer summary was overwritten: %q", sys)
		}
	})

	t.Run("cross_runtime_rewind_blocks_stale_summary_resurrection", func(t *testing.T) {
		dir := t.TempDir()
		cfg := quietConfig(t)
		cfg.Context.Summary.Enabled = true

		entered := make(chan struct{})
		release := make(chan struct{})
		mdl1 := mockmodel.New("rt1", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if isSummaryRequest(req) {
				close(entered)
				<-release
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("STALE_RESURRECTED")}}}, nil
			}
			return mockmodel.Echo(ctx, req)
		})
		mdl2 := mockmodel.New("rt2", mockmodel.Echo)

		rt1, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl1, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt1.Close()
		rt2, err := New(Options{Config: &cfg, DataDir: dir, Model: mdl2, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt2.Close()

		h1 := runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t1"})
		runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t2"})
		runCompletedTurn(t, rt1, agent.RunRequest{UserID: "u", SessionID: "s", Message: "t3"})

		errCh := make(chan error, 1)
		go func() {
			_, e := rt1.SummarizeSession(ctx, agent.SessionSummaryRequest{UserID: "u", SessionID: "s"})
			errCh <- e
		}()
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("rt1 summary not entered")
		}

		// Rewind on rt2 deletes t2 and t3 while rt1 is mid-summarization.
		if err := rt2.RewindSession(ctx, "u", "s", h1.ID()); err != nil {
			t.Fatal(err)
		}
		close(release)
		if err := <-errCh; !errors.Is(err, agent.ErrSession) {
			t.Fatalf("expected stale summary after rewind rejected with ErrSession, got %v", err)
		}
		runCompletedTurn(t, rt2, agent.RunRequest{UserID: "u", SessionID: "s", Message: "post-rewind"})
		reqs := mdl2.Requests()
		if strings.Contains(requestSystemText(reqs[len(reqs)-1]), "STALE_RESURRECTED") {
			t.Fatal("stale summary resurrected after rewind")
		}
	})
}
