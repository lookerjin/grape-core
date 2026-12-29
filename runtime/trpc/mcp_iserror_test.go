package trpcruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/agent/llmagent"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func buildMCPStdioBin(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "mcpstdio")
	build := exec.Command("go", "build", "-o", bin, "./testdata/mcpstdio")
	build.Dir = moduleRoot(t)
	build.Env = append(os.Environ(), "CGO_ENABLED=1", "GOTOOLCHAIN=local")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build server: %v\n%s", err, out)
	}
	return bin
}

func collectToolEndsBySuffix(t *testing.T, events []agent.Event) map[string]agent.ToolPayload {
	t.Helper()
	out := map[string]agent.ToolPayload{}
	for _, evt := range events {
		if evt.Kind != agent.EventToolEnd {
			continue
		}
		var body agent.ToolPayload
		if err := json.Unmarshal(evt.Payload, &body); err != nil {
			t.Fatalf("unmarshal tool_end: %v", err)
		}
		if evt.ToolCallID != body.CallID {
			t.Fatalf("event ToolCallID %q != payload CallID %q", evt.ToolCallID, body.CallID)
		}
		out[body.CallID] = body
	}
	return out
}

func findByIDSubstring[T any](t *testing.T, m map[string]T, sub string) (string, T) {
	t.Helper()
	var matchedKey string
	var matchedVal T
	count := 0
	for k, v := range m {
		if k == sub || strings.Contains(k, ":"+sub+":") {
			matchedKey = k
			matchedVal = v
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected 1 match for call id %q, got %d in keys %v", sub, count, mapKeys(m))
	}
	return matchedKey, matchedVal
}

func mapKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func historyToolRows(rows []agent.HistoryMessage) map[string]agent.HistoryMessage {
	out := map[string]agent.HistoryMessage{}
	for _, row := range rows {
		if row.Role == "tool" && row.ToolID != "" {
			out[row.ToolID] = row
		}
	}
	return out
}

func TestMCPStdioIsErrorSameBodyEmptyTruncatedTransportAndHistoryReopen(t *testing.T) {
	bin := buildMCPStdioBin(t)
	dataDir := t.TempDir()
	const secret = "mcp-iserror-secret-987654"
	t.Setenv("GRAPE_MCP_TEST_SECRET", secret)

	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Model.APIKeyEnv = "GRAPE_MCP_TEST_SECRET"
	cfg.Journal.MaxFieldBytes = 96
	cfg.MCP.Servers = []config.MCPServerConfig{{
		Name: "echo", Transport: "stdio", Command: bin, Trust: "host",
	}}

	localTool := function.NewFunctionTool(
		func(ctx context.Context, in struct {
			Message string `json:"message"`
		}) (map[string]any, error) {
			return map[string]any{"text": "echo:" + in.Message}, nil
		},
		function.WithName("local_echo"),
		function.WithDescription("Non-MCP local echo"),
	)

	longBody := secret + "-" + strings.Repeat("payload-segment-", 25)
	longArgs, err := json.Marshal(map[string]any{"message": longBody, "is_error": true})
	if err != nil {
		t.Fatal(err)
	}

	var round atomic.Int32
	mdl := mockmodel.New("mcp-iserror-suite", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		mcpName := "echo"
		for toolName := range req.Tools {
			if strings.Contains(toolName, "echo") && toolName != "local_echo" {
				mcpName = toolName
				break
			}
		}
		switch round.Add(1) {
		case 1:
			return &model.Response{Choices: []model.Choice{{
				Message: model.Message{
					Role: model.RoleAssistant,
					ToolCalls: []model.ToolCall{
						{
							ID:   "call-ok",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"message":"identical-body"}`),
							},
						},
						{
							ID:   "call-err-body",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"message":"identical-body","is_error":true}`),
							},
						},
						{
							ID:   "call-err-empty",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"message":"unused","is_error":true,"empty":true}`),
							},
						},
						{
							ID:   "call-err-trunc",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: longArgs,
							},
						},
						{
							ID:   "call-transport",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"message":"boom","transport_error":true}`),
							},
						},
						{
							ID:   "call-non-mcp",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      "local_echo",
								Arguments: []byte(`{"message":"identical-body"}`),
							},
						},
					},
				},
			}}}, nil
		default:
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("handled all tool outcomes")}}}, nil
		}
	})

	opts := Options{
		Config:    &cfg,
		Model:     mdl,
		DataDir:   dataDir,
		ToolSpecs: []ToolSpec{{Tool: localTool, Kind: "read"}},
	}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}

	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "mcp-outcomes", Message: "run all cases",
	})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	events := collect(t, h)
	if !events[len(events)-1].Terminal() || events[len(events)-1].Kind != agent.EventCompleted || h.Status().Status != "completed" {
		rt.Close()
		t.Fatalf("tool failures should not automatically fail the turn: status=%+v last=%+v", h.Status(), events[len(events)-1])
	}

	ends := collectToolEndsBySuffix(t, events)
	if len(ends) != 6 {
		rt.Close()
		t.Fatalf("expected 6 tool_end events, got %d: %+v", len(ends), ends)
	}

	okID, okEnd := findByIDSubstring(t, ends, "call-ok")
	errBodyID, errBodyEnd := findByIDSubstring(t, ends, "call-err-body")
	errEmptyID, errEmptyEnd := findByIDSubstring(t, ends, "call-err-empty")
	errTruncID, errTruncEnd := findByIDSubstring(t, ends, "call-err-trunc")
	transportID, transportEnd := findByIDSubstring(t, ends, "call-transport")
	nonMCPID, nonMCPEnd := findByIDSubstring(t, ends, "call-non-mcp")

	// 1. Same body, only isError flag differs.
	if string(okEnd.Result) != string(errBodyEnd.Result) {
		t.Fatalf("expected identical content for ok and err-body:\nok:  %s\nerr: %s", okEnd.Result, errBodyEnd.Result)
	}
	if !strings.Contains(string(okEnd.Result), "echo:identical-body") {
		t.Fatalf("unexpected ok result: %s", okEnd.Result)
	}
	if okEnd.Status != agent.ToolStatusOK || okEnd.IsError == nil || *okEnd.IsError || okEnd.Error != "" {
		t.Fatalf("ok tool_end wrong status: %+v", okEnd)
	}
	if errBodyEnd.Status != agent.ToolStatusResultError || errBodyEnd.IsError == nil || !*errBodyEnd.IsError || errBodyEnd.Error == "" {
		t.Fatalf("err-body tool_end wrong status: %+v", errBodyEnd)
	}

	// 2. Empty content failure preserves empty result slice and marks result_error.
	if errEmptyEnd.Status != agent.ToolStatusResultError || errEmptyEnd.IsError == nil || !*errEmptyEnd.IsError || errEmptyEnd.Error == "" {
		t.Fatalf("err-empty tool_end wrong status: %+v", errEmptyEnd)
	}
	if !strings.Contains(string(errEmptyEnd.Result), `\"result\":[]`) {
		t.Fatalf("err-empty result did not preserve empty content: %s", errEmptyEnd.Result)
	}

	// 3. Truncated content failure preserves truncation, redaction, and result_error.
	if errTruncEnd.Status != agent.ToolStatusResultError || errTruncEnd.IsError == nil || !*errTruncEnd.IsError || errTruncEnd.Error == "" {
		t.Fatalf("err-trunc tool_end wrong status: %+v", errTruncEnd)
	}
	if !errTruncEnd.Truncated {
		t.Fatalf("expected err-trunc to be truncated: %+v", errTruncEnd)
	}
	if strings.Contains(string(errTruncEnd.Result), secret) || strings.Contains(errTruncEnd.Error, secret) {
		t.Fatalf("secret leaked in err-trunc: %+v", errTruncEnd)
	}

	// 4. Transport error is distinct from result_error and has nil IsError.
	if transportEnd.Status != agent.ToolStatusTransportError || transportEnd.IsError != nil || transportEnd.Error == "" {
		t.Fatalf("transport tool_end wrong status: %+v", transportEnd)
	}

	// 5. Non-MCP tool remains stateless and unmarked.
	if nonMCPEnd.Status != "" || nonMCPEnd.IsError != nil || nonMCPEnd.Error != "" {
		t.Fatalf("non-MCP tool was mis-labeled: %+v", nonMCPEnd)
	}
	rawNonMCP, err := json.Marshal(nonMCPEnd)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawNonMCP), `"status"`) || strings.Contains(string(rawNonMCP), `"is_error"`) {
		t.Fatalf("non-MCP JSON unexpectedly carried structured status: %s", rawNonMCP)
	}

	// 6. Close and reopen SQLite session; verify SessionHistory restores every status by CallID.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedCfg := quietConfig(t)
	reopenedCfg.Model.APIKeyEnv = "GRAPE_MCP_TEST_SECRET"
	reopened, err := New(Options{
		Config:  &reopenedCfg,
		Model:   mockmodel.New("reopened", mockmodel.Echo),
		DataDir: dataDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	rows, err := reopened.SessionHistory(context.Background(), "u", "mcp-outcomes", 0)
	if err != nil {
		t.Fatal(err)
	}
	byID := historyToolRows(rows)
	if len(byID) != 6 {
		t.Fatalf("expected 6 tool rows in reopened history, got %d: %+v", len(byID), rows)
	}

	if r := byID[okID]; r.ToolStatus != agent.ToolStatusOK || r.ToolIsError == nil || *r.ToolIsError || r.ToolError != "" || !strings.Contains(r.Text, "echo:identical-body") {
		t.Fatalf("reopened ok row mismatch: %+v", r)
	}
	if r := byID[errBodyID]; r.ToolStatus != agent.ToolStatusResultError || r.ToolIsError == nil || !*r.ToolIsError || r.ToolError == "" || r.Text != byID[okID].Text {
		t.Fatalf("reopened err-body row mismatch: %+v (ok text=%q)", r, byID[okID].Text)
	}
	if r := byID[errEmptyID]; r.ToolStatus != agent.ToolStatusResultError || r.ToolIsError == nil || !*r.ToolIsError || r.ToolError == "" || !strings.Contains(r.Text, `"result":[]`) {
		t.Fatalf("reopened err-empty row mismatch: %+v", r)
	}
	if r := byID[errTruncID]; r.ToolStatus != agent.ToolStatusResultError || r.ToolIsError == nil || !*r.ToolIsError || r.ToolError == "" || strings.Contains(r.Text, secret) || !strings.Contains(r.Text, "payload-segment-") {
		t.Fatalf("reopened err-trunc row mismatch: %+v", r)
	}
	if r := byID[transportID]; r.ToolStatus != agent.ToolStatusTransportError || r.ToolIsError != nil || r.ToolError == "" {
		t.Fatalf("reopened transport row mismatch: %+v", r)
	}
	if r := byID[nonMCPID]; r.ToolStatus != "" || r.ToolIsError != nil || r.ToolError != "" {
		t.Fatalf("reopened non-MCP row was mis-labeled: %+v", r)
	}
}

func TestMCPStdioProcessExitTransportError(t *testing.T) {
	bin := buildMCPStdioBin(t)
	dataDir := t.TempDir()
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.MCP.Servers = []config.MCPServerConfig{{
		Name: "echo", Transport: "stdio", Command: bin, Trust: "host",
	}}
	mdl := mockmodel.New("mcp-exit", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("recovered after crash")}}}, nil
		}
		mcpName := "echo"
		for toolName := range req.Tools {
			if strings.Contains(toolName, "echo") {
				mcpName = toolName
				break
			}
		}
		return toolCallID(mcpName, `{"message":"crash","exit":true}`, "call-exit"), nil
	})
	rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "exit-sess", Message: "trigger process exit",
	})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	events := collect(t, h)
	if h.Status().Status != "completed" {
		rt.Close()
		t.Fatalf("expected completed run after MCP transport crash, got %+v", h.Status())
	}
	ends := collectToolEndsBySuffix(t, events)
	callID, end := findByIDSubstring(t, ends, "call-exit")
	if end.Status != agent.ToolStatusTransportError || end.IsError != nil || end.Error == "" {
		rt.Close()
		t.Fatalf("expected transport_error on stdio exit, got %+v", end)
	}
	// Closing after the stdio child exited may report already-closed pipe descriptors.
	_ = rt.Close()

	reopenedCfg := quietConfig(t)
	reopened, err := New(Options{Config: &reopenedCfg, Model: mockmodel.New("reopened", mockmodel.Echo), DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rows, err := reopened.SessionHistory(context.Background(), "u", "exit-sess", 0)
	if err != nil {
		t.Fatal(err)
	}
	byID := historyToolRows(rows)
	row, ok := byID[callID]
	if !ok || row.ToolStatus != agent.ToolStatusTransportError || row.ToolIsError != nil || row.ToolError == "" {
		t.Fatalf("reopened stdio exit row mismatch: %+v", row)
	}
}

type fakeRetryResult struct {
	text  string
	isErr bool
}

func (r fakeRetryResult) MarshalJSON() ([]byte, error) {
	return json.Marshal([]map[string]string{{"type": "text", "text": r.text}})
}

func (r fakeRetryResult) RetryResultError() bool { return r.isErr }

type barrierMCPTool struct {
	name    string
	entered chan string
	release map[string]chan struct{}
	mu      sync.Mutex
}

func (b *barrierMCPTool) Declaration() *tool.Declaration {
	return &tool.Declaration{Name: b.name, Description: "barrier test mcp tool"}
}

func (b *barrierMCPTool) Call(ctx context.Context, args []byte) (any, error) {
	var in struct {
		Tag       string `json:"tag"`
		IsError   bool   `json:"is_error"`
		Transport string `json:"transport"`
	}
	_ = json.Unmarshal(args, &in)
	if b.entered != nil {
		b.entered <- in.Tag
	}
	b.mu.Lock()
	ch := b.release[in.Tag]
	b.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if in.Transport != "" {
		return nil, errors.New(in.Transport)
	}
	return fakeRetryResult{text: "same-parallel-body", isErr: in.IsError}, nil
}

type staticToolSet struct {
	name  string
	tools []tool.Tool
}

func (s *staticToolSet) Tools(context.Context) []tool.Tool { return s.tools }
func (s *staticToolSet) Close() error                      { return nil }
func (s *staticToolSet) Name() string                      { return s.name }

func TestMCPConcurrentSameNameToolsDoNotMixStatus(t *testing.T) {
	t.Run("parallel_same_turn", func(t *testing.T) {
		dataDir := t.TempDir()
		const secret = "parallel-transport-secret-112233"
		t.Setenv("GRAPE_PARALLEL_SECRET", secret)

		entered := make(chan string, 3)
		relOK := make(chan struct{})
		relErr := make(chan struct{})
		relTrans := make(chan struct{})
		rawTool := &barrierMCPTool{
			name:    "echo",
			entered: entered,
			release: map[string]chan struct{}{
				"ok":    relOK,
				"err":   relErr,
				"trans": relTrans,
			},
		}
		localTool := function.NewFunctionTool(
			func(ctx context.Context, in struct {
				Text string `json:"text"`
			}) (string, error) {
				return "same-parallel-body", nil
			},
			function.WithName("local_echo"),
		)

		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Model.APIKeyEnv = "GRAPE_PARALLEL_SECRET"

		mdl := mockmodel.New("parallel-mcp", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parallel done")}}}, nil
			}
			mcpName := "echo_echo"
			for toolName := range req.Tools {
				if strings.Contains(toolName, "echo") && toolName != "local_echo" {
					mcpName = toolName
					break
				}
			}
			return &model.Response{Choices: []model.Choice{{
				Message: model.Message{
					Role: model.RoleAssistant,
					ToolCalls: []model.ToolCall{
						{
							ID:   "p-ok",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"tag":"ok","is_error":false}`),
							},
						},
						{
							ID:   "p-err",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"tag":"err","is_error":true}`),
							},
						},
						{
							ID:   "p-trans",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      mcpName,
								Arguments: []byte(`{"tag":"trans","transport":"upstream ` + secret + ` failed"}`),
							},
						},
						{
							ID:   "p-local",
							Type: "function",
							Function: model.FunctionDefinitionParam{
								Name:      "local_echo",
								Arguments: []byte(`{"text":"same"}`),
							},
						},
					},
				},
			}}}, nil
		})

		liveSet, _ := newLiveMCP(context.Background(), &staticToolSet{name: "echo", tools: []tool.Tool{rawTool}}, nil, "read")
		fixed := llmagent.New(
			"parallel-root",
			llmagent.WithModel(mdl),
			llmagent.WithEnableParallelTools(true),
			llmagent.WithEnableCodeExecutionResponseProcessor(false),
			llmagent.WithTools([]tool.Tool{localTool}),
			llmagent.WithToolSets([]tool.ToolSet{liveSet}),
		)

		rt, err := New(Options{Config: &cfg, Model: mdl, FixedAgent: fixed, DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		liveSet.rt = rt
		for _, item := range liveSet.tools {
			if ht, ok := item.(*hostMCPTool); ok {
				ht.rt = rt
			}
		}

		// Force all 3 same-name MCP calls to overlap, then release in reverse order.
		go func() {
			for range 3 {
				<-entered
			}
			close(relTrans)
			close(relErr)
			close(relOK)
		}()

		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "parallel-sess", Message: "go parallel",
		})
		if err != nil {
			rt.Close()
			t.Fatal(err)
		}
		events := collect(t, h)
		if h.Status().Status != "completed" {
			rt.Close()
			t.Fatalf("parallel run failed: %+v", h.Status())
		}

		ends := collectToolEndsBySuffix(t, events)
		okID, okEnd := findByIDSubstring(t, ends, "p-ok")
		errID, errEnd := findByIDSubstring(t, ends, "p-err")
		transID, transEnd := findByIDSubstring(t, ends, "p-trans")
		localID, localEnd := findByIDSubstring(t, ends, "p-local")

		if okEnd.Status != agent.ToolStatusOK || okEnd.IsError == nil || *okEnd.IsError || okEnd.Error != "" {
			t.Fatalf("p-ok mismatch: %+v", okEnd)
		}
		if errEnd.Status != agent.ToolStatusResultError || errEnd.IsError == nil || !*errEnd.IsError || errEnd.Error == "" {
			t.Fatalf("p-err mismatch: %+v", errEnd)
		}
		if string(okEnd.Result) != string(errEnd.Result) {
			t.Fatalf("expected identical content for parallel ok and err:\nok:  %s\nerr: %s", okEnd.Result, errEnd.Result)
		}
		if transEnd.Status != agent.ToolStatusTransportError || transEnd.IsError != nil || transEnd.Error == "" || strings.Contains(transEnd.Error, secret) {
			t.Fatalf("p-trans mismatch: %+v", transEnd)
		}
		if localEnd.Status != "" || localEnd.IsError != nil || localEnd.Error != "" {
			t.Fatalf("p-local mis-labeled: %+v", localEnd)
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}

		reopenedCfg := quietConfig(t)
		reopenedCfg.Model.APIKeyEnv = "GRAPE_PARALLEL_SECRET"
		reopened, err := New(Options{Config: &reopenedCfg, Model: mockmodel.New("reopened", mockmodel.Echo), DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		rows, err := reopened.SessionHistory(context.Background(), "u", "parallel-sess", 0)
		if err != nil {
			t.Fatal(err)
		}
		byID := historyToolRows(rows)
		if r := byID[okID]; r.ToolStatus != agent.ToolStatusOK || r.ToolIsError == nil || *r.ToolIsError || r.ToolError != "" {
			t.Fatalf("reopened p-ok mismatch: %+v", r)
		}
		if r := byID[errID]; r.ToolStatus != agent.ToolStatusResultError || r.ToolIsError == nil || !*r.ToolIsError || r.ToolError == "" {
			t.Fatalf("reopened p-err mismatch: %+v", r)
		}
		if r := byID[transID]; r.ToolStatus != agent.ToolStatusTransportError || r.ToolIsError != nil || r.ToolError == "" || strings.Contains(r.ToolError, secret) {
			t.Fatalf("reopened p-trans mismatch: %+v", r)
		}
		if r := byID[localID]; r.ToolStatus != "" || r.ToolIsError != nil || r.ToolError != "" {
			t.Fatalf("reopened p-local mis-labeled: %+v", r)
		}
		// Verify the persisted extension itself does not contain the unredacted secret.
		db, err := sql.Open("sqlite3", filepath.Join(dataDir, "session.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var extText sql.NullString
		if err := db.QueryRow(`SELECT json_extract(CAST(event AS TEXT), '$.extensions."grape_core.tool_outcomes"') FROM session_events WHERE json_extract(CAST(event AS TEXT), '$.extensions."grape_core.tool_outcomes"') IS NOT NULL LIMIT 1`).Scan(&extText); err != nil {
			t.Fatal(err)
		}
		if !extText.Valid || strings.Contains(extText.String, secret) {
			t.Fatalf("persisted tool_outcomes extension leaked secret or missing: %+v", extText)
		}
	})

	t.Run("concurrent_sessions_stdio", func(t *testing.T) {
		bin := buildMCPStdioBin(t)
		dataDir := t.TempDir()
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.MCP.Servers = []config.MCPServerConfig{{
			Name: "echo", Transport: "stdio", Command: bin, Trust: "host",
		}}
		mdl := mockmodel.New("concurrent-stdio", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			mcpName := "echo"
			for toolName := range req.Tools {
				if strings.Contains(toolName, "echo") {
					mcpName = toolName
					break
				}
			}
			if lastUserText(req) == "want-error" {
				return toolCallID(mcpName, `{"message":"same","is_error":true,"delay_ms":10}`, "sess-err"), nil
			}
			return toolCallID(mcpName, `{"message":"same","is_error":false,"delay_ms":40}`, "sess-ok"), nil
		})
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		type outcome struct {
			callID string
			end    agent.ToolPayload
			status string
			err    error
		}
		resOK := outcome{}
		resErr := outcome{}
		wg.Add(2)
		go func() {
			defer wg.Done()
			h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "s-ok", Message: "want-ok"})
			if err != nil {
				resOK.err = err
				return
			}
			ev := collect(t, h)
			resOK.status = h.Status().Status
			ends := collectToolEndsBySuffix(t, ev)
			resOK.callID, resOK.end = findByIDSubstring(t, ends, "sess-ok")
		}()
		go func() {
			defer wg.Done()
			h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "s-err", Message: "want-error"})
			if err != nil {
				resErr.err = err
				return
			}
			ev := collect(t, h)
			resErr.status = h.Status().Status
			ends := collectToolEndsBySuffix(t, ev)
			resErr.callID, resErr.end = findByIDSubstring(t, ends, "sess-err")
		}()
		wg.Wait()
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		if resOK.err != nil || resOK.status != "completed" {
			t.Fatalf("s-ok failed: %+v", resOK)
		}
		if resErr.err != nil || resErr.status != "completed" {
			t.Fatalf("s-err failed: %+v", resErr)
		}
		if resOK.end.Status != agent.ToolStatusOK || resOK.end.IsError == nil || *resOK.end.IsError || resOK.end.Error != "" {
			t.Fatalf("s-ok end mismatch: %+v", resOK.end)
		}
		if resErr.end.Status != agent.ToolStatusResultError || resErr.end.IsError == nil || !*resErr.end.IsError || resErr.end.Error == "" {
			t.Fatalf("s-err end mismatch: %+v", resErr.end)
		}
		if string(resOK.end.Result) != string(resErr.end.Result) {
			t.Fatalf("expected identical body across concurrent sessions:\nok:  %s\nerr: %s", resOK.end.Result, resErr.end.Result)
		}

		reopenedCfg := quietConfig(t)
		reopened, err := New(Options{Config: &reopenedCfg, Model: mockmodel.New("reopened", mockmodel.Echo), DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		rowsOK, err := reopened.SessionHistory(context.Background(), "u", "s-ok", 0)
		if err != nil {
			t.Fatal(err)
		}
		rowsErr, err := reopened.SessionHistory(context.Background(), "u", "s-err", 0)
		if err != nil {
			t.Fatal(err)
		}
		if r := historyToolRows(rowsOK)[resOK.callID]; r.ToolStatus != agent.ToolStatusOK || r.ToolIsError == nil || *r.ToolIsError || r.ToolError != "" {
			t.Fatalf("reopened s-ok mismatch: %+v", r)
		}
		if r := historyToolRows(rowsErr)[resErr.callID]; r.ToolStatus != agent.ToolStatusResultError || r.ToolIsError == nil || !*r.ToolIsError || r.ToolError == "" {
			t.Fatalf("reopened s-err mismatch: %+v", r)
		}
	})
}
