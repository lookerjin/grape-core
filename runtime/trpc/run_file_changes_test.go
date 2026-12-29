package trpcruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	"github.com/lookerjin/grape-core/sandbox"
	"github.com/mattn/go-sqlite3"
	"trpc.group/trpc-go/trpc-agent-go/model"
	mcp "trpc.group/trpc-go/trpc-mcp-go"
)

func TestRunFileChangesMultiWriteManualEditAndRestart(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	ws := t.TempDir()
	extra := t.TempDir()
	resolvedWS, err := coding.Resolve(ws)
	if err != nil {
		t.Fatal(err)
	}
	resolvedExtra, err := coding.Resolve(extra)
	if err != nil {
		t.Fatal(err)
	}
	appFile := filepath.Join(ws, "app.go")
	if err := os.WriteFile(appFile, []byte("v0\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	wantAppMode := os.FileMode(0o640)
	if runtime.GOOS == "windows" {
		info, err := os.Stat(appFile)
		if err != nil {
			t.Fatal(err)
		}
		wantAppMode = info.Mode().Perm()
	}

	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.ExtraRoots = []string{extra}
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

	var turnCalls map[string][]model.ToolCall
	stepByMsg := map[string]int{}
	mdl := mockmodel.New("multi-write", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		key := lastUserText(req)
		calls := turnCalls[key]
		idx := stepByMsg[key]
		if idx >= len(calls) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		stepByMsg[key] = idx + 1
		return &model.Response{Choices: []model.Choice{{
			Message: model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{calls[idx]}},
		}}}, nil
	})
	extraArgs, _ := json.Marshal(saveIn{Root: extra, FileName: "note.txt", Contents: "extra-v1\n"})
	turnCalls = map[string][]model.ToolCall{
		"r1": {
			{ID: "r1-save", Type: "function", Function: model.FunctionDefinitionParam{Name: "save_file", Arguments: []byte(`{"file_name":"app.go","contents":"v1\n","overwrite":true}`)}},
			{ID: "r1-rep", Type: "function", Function: model.FunctionDefinitionParam{Name: "replace_content", Arguments: []byte(`{"file_name":"app.go","old_string":"v1","new_string":"v2","num_replacements":1}`)}},
			{ID: "r1-extra", Type: "function", Function: model.FunctionDefinitionParam{Name: "save_file", Arguments: extraArgs}},
		},
		"r2": {
			{ID: "r2-rep", Type: "function", Function: model.FunctionDefinitionParam{Name: "replace_content", Arguments: []byte(`{"file_name":"app.go","old_string":"v2","new_string":"v3","num_replacements":1}`)}},
		},
	}

	openRT := func() *Runtime {
		rt, err := New(Options{Config: &cfg, DataDir: data, Model: mdl, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}
	rt := openRT()
	runTurn := func(msg string) string {
		t.Helper()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: msg})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("turn %s failed: %+v", msg, h.Status())
		}
		return h.ID()
	}
	r1 := runTurn("r1")
	r2 := runTurn("r2")

	// User manually edits app.go and deletes the extra-root file after the runs.
	if err := os.WriteFile(filepath.Join(ws, "app.go"), []byte("manual-user-edit\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(extra, "note.txt")); err != nil {
		t.Fatal(err)
	}

	// Restart runtime against the same SQLite database.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt = openRT()
	defer rt.Close()

	// Verify Run 1 recorded all three changes in exact execution order.
	got1, err := rt.RunFileChanges(ctx, "u", "s", r1)
	if err != nil {
		t.Fatal(err)
	}
	if got1.RunID != r1 || len(got1.TrackingScope) != 2 || len(got1.Changes) != 3 {
		t.Fatalf("unexpected r1 changes: %+v", got1)
	}
	if !(got1.Changes[0].Sequence < got1.Changes[1].Sequence && got1.Changes[1].Sequence < got1.Changes[2].Sequence) {
		t.Fatalf("sequences not strictly ordered: %+v", got1.Changes)
	}

	want1 := []struct {
		root, path, source, before, after string
		beforeExists                      bool
		mode                              os.FileMode
	}{
		{resolvedWS, "app.go", "save_file", "v0\n", "v1\n", true, wantAppMode},
		{resolvedWS, "app.go", "replace_content", "v1\n", "v2\n", true, wantAppMode},
		{resolvedExtra, "note.txt", "save_file", "", "extra-v1\n", false, 0o644},
	}
	for i, w := range want1 {
		c := got1.Changes[i]
		if c.Root != w.root || c.Path != w.path || c.Source != w.source || c.Status != agent.FileChangeStatusApplied || !c.HasAfter {
			t.Fatalf("r1[%d] metadata mismatch: %+v", i, c)
		}
		before, after, hasAfter, err := rt.RunFileChangeImages(ctx, "u", "s", r1, c.Sequence)
		if err != nil || !hasAfter {
			t.Fatalf("r1[%d] images: err=%v hasAfter=%v", i, err, hasAfter)
		}
		if before.Exists != w.beforeExists || string(before.Data) != w.before || !after.Exists || string(after.Data) != w.after || after.Mode.Perm() != w.mode {
			t.Fatalf("r1[%d] before=%+v after=%+v", i, before, after)
		}
		if before.Digest() != c.BeforeDigest || after.Digest() != c.AfterDigest {
			t.Fatalf("r1[%d] digest mismatch: meta=%+v before=%s after=%s", i, c, before.Digest(), after.Digest())
		}
	}

	// Verify Run 2 independently reconstructs v2 -> v3 despite manual user edit on disk.
	got2, err := rt.RunFileChanges(ctx, "u", "s", r2)
	if err != nil || len(got2.Changes) != 1 {
		t.Fatalf("unexpected r2 changes: %+v err=%v", got2, err)
	}
	c2 := got2.Changes[0]
	if c2.Root != resolvedWS || c2.Path != "app.go" || c2.Source != "replace_content" || c2.Status != agent.FileChangeStatusApplied || !c2.HasAfter {
		t.Fatalf("r2 metadata mismatch: %+v", c2)
	}
	b2, a2, hasAfter, err := rt.RunFileChangeImages(ctx, "u", "s", r2, c2.Sequence)
	if err != nil || !hasAfter || string(b2.Data) != "v2\n" || string(a2.Data) != "v3\n" {
		t.Fatalf("r2 images mismatch: before=%q after=%q hasAfter=%v err=%v", b2.Data, a2.Data, hasAfter, err)
	}
}

func TestRunFileChangesStatusesFailuresCancelAndNonManaged(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	data := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "note.txt"), []byte("orig\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Local streamable HTTP MCP server that mutates a workspace file directly.
	mcpTarget := filepath.Join(ws, "from_mcp.txt")
	server := mcp.NewServer("ext", "1")
	server.RegisterTool(
		mcp.NewTool("touch_file", mcp.WithDescription("Write file directly via MCP"), mcp.WithInputStruct[struct{}]()),
		mcp.NewTypedToolHandler(func(context.Context, *mcp.CallToolRequest, struct{}) (echoOut, error) {
			if err := os.WriteFile(mcpTarget, []byte("mcp-data\n"), 0o644); err != nil {
				return echoOut{}, err
			}
			return echoOut{Text: "written"}, nil
		}),
	)
	srv := httptest.NewServer(server.HTTPHandler())
	defer srv.Close()

	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionDangerFullAccess
	cfg.Sandbox.Mode = sandbox.ModeDangerFullAccess
	cfg.MCP.Strict = true
	cfg.MCP.Servers = []config.MCPServerConfig{{Name: "ext", Transport: "streamable", URL: srv.URL + "/mcp"}}

	cancelWritten := make(chan struct{})
	mdl := mockmodel.New("statuses", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		msg := lastUserText(req)
		firstStep := req.Messages[len(req.Messages)-1].Role == model.RoleUser
		switch msg {
		case "cancel-after-write":
			if firstStep {
				return mockmodel.ToolCall("save_file", `{"file_name":"note.txt","contents":"from-cancel\n","overwrite":true}`), nil
			}
			close(cancelWritten)
			<-ctx.Done()
			return nil, ctx.Err()
		case "fail-after-write":
			if firstStep {
				return mockmodel.ToolCall("replace_content", `{"file_name":"note.txt","old_string":"from-cancel","new_string":"from-fail","num_replacements":1}`), nil
			}
			return nil, errors.New("provider failure after managed write")
		case "shell-only":
			if firstStep {
				return mockmodel.ToolCall("run_command", `{"argv":["sh","-c","printf 'from-shell\n' > from_shell.txt"]}`), nil
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		case "mcp-only":
			if firstStep {
				for k := range req.Tools {
					if strings.HasSuffix(k, "touch_file") {
						return mockmodel.ToolCall(k, `{}`), nil
					}
				}
				return nil, errors.New("missing mcp touch_file")
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		default:
			return mockmodel.Echo(ctx, req)
		}
	})

	rt, err := New(Options{Config: &cfg, DataDir: data, Model: mdl, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// 1. Cancelled run after managed save_file: still queryable by its run ID.
	hCancel, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "cancel-after-write"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelWritten:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled run never wrote")
	}
	if err := hCancel.Cancel(); err != nil {
		t.Fatal(err)
	}
	collect(t, hCancel)
	if hCancel.Status().Status != "cancelled" {
		t.Fatalf("expected cancelled, got %+v", hCancel.Status())
	}
	cancelChanges, err := rt.RunFileChanges(ctx, "u", "s", hCancel.ID())
	if err != nil || len(cancelChanges.Changes) != 1 || cancelChanges.Changes[0].Status != agent.FileChangeStatusApplied || cancelChanges.Changes[0].Source != "save_file" {
		t.Fatalf("cancelled run changes: %+v err=%v", cancelChanges, err)
	}

	// 2. Failed run after managed replace_content: still queryable by its run ID.
	hFail, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "fail-after-write"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hFail)
	if hFail.Status().Status != "failed" {
		t.Fatalf("expected failed, got %+v", hFail.Status())
	}
	failRunChanges, err := rt.RunFileChanges(ctx, "u", "s", hFail.ID())
	if err != nil || len(failRunChanges.Changes) != 1 || failRunChanges.Changes[0].Status != agent.FileChangeStatusApplied || failRunChanges.Changes[0].Source != "replace_content" {
		t.Fatalf("failed run changes: %+v err=%v", failRunChanges, err)
	}

	// 3. Shell-only and MCP-only runs write on disk, but must NOT be attributed to managed tools.
	hShell, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "shell-only"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hShell)
	if b, err := os.ReadFile(filepath.Join(ws, "from_shell.txt")); err != nil || string(b) != "from-shell\n" {
		t.Fatalf("shell write did not occur: %q %v", b, err)
	}
	shellChanges, err := rt.RunFileChanges(ctx, "u", "s", hShell.ID())
	if err != nil || len(shellChanges.Changes) != 0 {
		t.Fatalf("shell write wrongly attributed: %+v err=%v", shellChanges, err)
	}

	hMCP, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "mcp-only"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hMCP)
	if b, err := os.ReadFile(mcpTarget); err != nil || string(b) != "mcp-data\n" {
		t.Fatalf("mcp write did not occur: %q %v", b, err)
	}
	mcpChanges, err := rt.RunFileChanges(ctx, "u", "s", hMCP.ID())
	if err != nil || len(mcpChanges.Changes) != 0 {
		t.Fatalf("mcp write wrongly attributed: %+v err=%v", mcpChanges, err)
	}

	// 4. Failed write (ReplaceImage fails due to concurrent external edit) and pending write (unconfirmed outcome).
	if err := os.WriteFile(filepath.Join(ws, "raced.txt"), []byte("v0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	conn, err := rt.turnDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = conn.Raw(func(c any) error {
		return c.(*sqlite3.SQLiteConn).RegisterFunc("race_edit", func() (int, error) {
			return 0, os.WriteFile(filepath.Join(ws, "raced.txt"), []byte("external-race\n"), 0o644)
		}, false)
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.turnDB.ExecContext(ctx, "CREATE TRIGGER test_race AFTER INSERT ON grape_file_changes WHEN NEW.path='raced.txt' BEGIN SELECT race_edit(); END"); err != nil {
		t.Fatal(err)
	}
	dir, err := coding.OpenDirectory(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	stFail := newRunState("run-status-mix", "s", agent.ModeDefault)
	stFail.user = "u"
	if err := rt.saveTracked(withState(ctx, stFail), dir, saveIn{FileName: "raced.txt", Contents: "attempted\n", Overwrite: true}); err == nil {
		t.Fatal("expected ReplaceImage race failure")
	}
	if _, err := rt.turnDB.ExecContext(ctx, "DROP TRIGGER test_race"); err != nil {
		t.Fatal(err)
	}
	// Record an applied write and flip it to pending to simulate crash before confirmation.
	if err := rt.saveTracked(withState(ctx, stFail), dir, saveIn{FileName: "uncertain.txt", Contents: "maybe\n", Overwrite: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.turnDB.ExecContext(ctx, "UPDATE grape_file_changes SET status='pending' WHERE run='run-status-mix' AND path='uncertain.txt'"); err != nil {
		t.Fatal(err)
	}

	mixed, err := rt.RunFileChanges(ctx, "u", "s", "run-status-mix")
	if err != nil || len(mixed.Changes) != 2 {
		t.Fatalf("unexpected mixed status changes: %+v err=%v", mixed, err)
	}
	if mixed.Changes[0].Path != "raced.txt" || mixed.Changes[0].Status != agent.FileChangeStatusFailed || mixed.Changes[0].Source != "save_file" || !mixed.Changes[0].HasAfter {
		t.Fatalf("expected failed write record: %+v", mixed.Changes[0])
	}
	if mixed.Changes[1].Path != "uncertain.txt" || mixed.Changes[1].Status != agent.FileChangeStatusPending || mixed.Changes[1].Source != "save_file" || !mixed.Changes[1].HasAfter {
		t.Fatalf("expected pending write record: %+v", mixed.Changes[1])
	}
	// Existing PreviewFiles still ignores failed rows and flags pending rows as interrupted conflicts.
	plan, err := rt.PreviewFiles(ctx, "u", "s", agent.SessionBaselineID)
	if err != nil {
		t.Fatal(err)
	}
	var sawRaced, sawUncertainConflict bool
	for _, f := range plan.Files {
		if f.Path == "raced.txt" {
			sawRaced = true
		}
		if f.Path == "uncertain.txt" && strings.Contains(f.Conflict, "interrupted") {
			sawUncertainConflict = true
		}
	}
	if sawRaced || !sawUncertainConflict {
		t.Fatalf("unexpected restore plan: %+v", plan.Files)
	}
}

func TestRunFileChangesLegacySchemaDoesNotFabricateAfter(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	ws := t.TempDir()
	resolvedWS, err := coding.Resolve(ws)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

	// Bootstrap a session, then recreate grape_file_changes with the pre-upgrade 8-column schema.
	rt, err := New(Options{Config: &cfg, DataDir: data, Model: mockmodel.New("legacy", mockmodel.Echo), TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "init"})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	collect(t, h)

	beforeImg := coding.FileImage{Exists: true, Data: []byte("legacy-before\n"), Mode: 0o640}
	beforeRaw, _ := json.Marshal(beforeImg)
	expectedDigest := coding.FileImage{Exists: true, Data: []byte("legacy-after\n"), Mode: 0o640}.Digest()

	legacySQL := `
		DROP TABLE grape_file_changes;
		CREATE TABLE grape_file_changes(
			id INTEGER PRIMARY KEY,
			state_id INTEGER NOT NULL REFERENCES session_states(id) ON DELETE CASCADE,
			run TEXT NOT NULL,
			root TEXT NOT NULL,
			path TEXT NOT NULL,
			before BLOB NOT NULL,
			expected TEXT NOT NULL,
			status TEXT NOT NULL
		);
		CREATE INDEX grape_changes_scope ON grape_file_changes(state_id,id);
	`
	if _, err := rt.turnDB.ExecContext(ctx, legacySQL); err != nil {
		rt.Close()
		t.Fatal(err)
	}
	if _, err := rt.turnDB.ExecContext(ctx,
		`INSERT INTO grape_file_changes(state_id,run,root,path,before,expected,status)
		 SELECT id,'run-legacy',?,?,?,?,'applied' FROM session_states WHERE `+sessionScope,
		resolvedWS, "old.txt", beforeRaw, expectedDigest, rt.appName, "u", "s",
	); err != nil {
		rt.Close()
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	// Put unrelated bytes on disk; legacy query MUST NOT read disk to fabricate after-image.
	if err := os.WriteFile(filepath.Join(ws, "old.txt"), []byte("unrelated-disk-content\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Reopen with TurnCheckpoints enabled (runs additive migration).
	rt, err = New(Options{Config: &cfg, DataDir: data, Model: mockmodel.New("upgraded", mockmodel.Echo), TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	res, err := rt.RunFileChanges(ctx, "u", "s", "run-legacy")
	if err != nil || len(res.Changes) != 1 {
		t.Fatalf("legacy query failed: %+v err=%v", res, err)
	}
	c := res.Changes[0]
	if c.Root != resolvedWS || c.Path != "old.txt" || c.Source != "" || c.HasAfter || c.BeforeDigest != beforeImg.Digest() || c.AfterDigest != expectedDigest || c.Status != agent.FileChangeStatusApplied {
		t.Fatalf("legacy row fabricated or mismatched: %+v", c)
	}
	before, after, hasAfter, err := rt.RunFileChangeImages(ctx, "u", "s", "run-legacy", c.Sequence)
	if err != nil || hasAfter || string(before.Data) != "legacy-before\n" || after.Exists || len(after.Data) != 0 {
		t.Fatalf("legacy images fabricated: before=%+v after=%+v hasAfter=%v err=%v", before, after, hasAfter, err)
	}

	// New writes on the upgraded DB populate source and after cleanly.
	dir, err := coding.OpenDirectory(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	stNew := newRunState("run-new", "s", agent.ModeDefault)
	stNew.user = "u"
	if err := rt.saveTracked(withState(ctx, stNew), dir, saveIn{FileName: "fresh.txt", Contents: "fresh\n"}); err != nil {
		t.Fatal(err)
	}
	fresh, err := rt.RunFileChanges(ctx, "u", "s", "run-new")
	if err != nil || len(fresh.Changes) != 1 || fresh.Changes[0].Source != "save_file" || !fresh.Changes[0].HasAfter {
		t.Fatalf("post-upgrade write mismatch: %+v err=%v", fresh, err)
	}
}

func TestRunFileChangesCrossAppAndCrossUserScope(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	ws := t.TempDir()
	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Session.Path = filepath.Join(data, "shared.db")

	mdl := mockmodel.New("scope", mockmodel.ToolThenText("save_file", `{"file_name":"a.txt","contents":"secret\n","overwrite":true}`, "done"))
	rtA, err := New(Options{Config: &cfg, AppName: "app-a", DataDir: data, Model: mdl, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	h, err := rtA.Start(ctx, agent.RunRequest{UserID: "alice", SessionID: "s", Message: "write"})
	if err != nil {
		rtA.Close()
		t.Fatal(err)
	}
	collect(t, h)
	runID := h.ID()
	got, err := rtA.RunFileChanges(ctx, "alice", "s", runID)
	if err != nil || len(got.Changes) != 1 {
		rtA.Close()
		t.Fatalf("owner query failed: %+v err=%v", got, err)
	}
	seq := got.Changes[0].Sequence

	// Cross-user access on same app must be rejected.
	if _, err := rtA.RunFileChanges(ctx, "bob", "s", runID); !errors.Is(err, agent.ErrSessionNotFound) {
		rtA.Close()
		t.Fatalf("cross-user RunFileChanges allowed: %v", err)
	}
	if _, _, _, err := rtA.RunFileChangeImages(ctx, "bob", "s", runID, seq); !errors.Is(err, agent.ErrSessionNotFound) {
		rtA.Close()
		t.Fatalf("cross-user RunFileChangeImages allowed: %v", err)
	}
	if err := rtA.Close(); err != nil {
		t.Fatal(err)
	}

	// Cross-app access on the same SQLite DB must be rejected.
	rtB, err := New(Options{Config: &cfg, AppName: "app-b", DataDir: data, Model: mockmodel.New("b", mockmodel.Echo), TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rtB.RunFileChanges(ctx, "alice", "s", runID); !errors.Is(err, agent.ErrSessionNotFound) {
		rtB.Close()
		t.Fatalf("cross-app RunFileChanges allowed: %v", err)
	}
	if _, _, _, err := rtB.RunFileChangeImages(ctx, "alice", "s", runID, seq); !errors.Is(err, agent.ErrSessionNotFound) {
		rtB.Close()
		t.Fatalf("cross-app RunFileChangeImages allowed: %v", err)
	}
	if err := rtB.Close(); err != nil {
		t.Fatal(err)
	}

	// Registry-scoped principal mismatch returns ErrPermissionDenied.
	reg, err := infra.Open(infra.Options{
		Scope:    infra.Scope{App: "app-a", User: "alice"},
		Database: filepath.Join(t.TempDir(), "registry.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	rtReg, err := New(Options{Config: &cfg, AppName: "app-a", DataDir: data, ModelRegistry: reg, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rtReg.Close()
	if _, err := rtReg.RunFileChanges(ctx, "bob", "s", runID); !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatalf("registry cross-user expected ErrPermissionDenied, got %v", err)
	}
	if err := rtReg.DeleteSession(ctx, "alice", "s"); err != nil {
		t.Fatal(err)
	}
	if _, err := rtReg.RunFileChanges(ctx, "alice", "s", runID); !errors.Is(err, agent.ErrSessionNotFound) {
		t.Fatalf("deleted session still queryable: %v", err)
	}
}

func TestRunFileChangesForkAndRewindSourceConsistency(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "a.txt"), []byte("v0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "b.txt"), []byte("b0\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	mdl := mockmodel.New("fork-rewind", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		last := req.Messages[len(req.Messages)-1]
		if last.Role != model.RoleUser {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		switch last.Content {
		case "r1":
			return mockmodel.ToolCall("save_file", `{"file_name":"a.txt","contents":"v1\n","overwrite":true}`), nil
		case "r2":
			return mockmodel.ToolCall("replace_content", `{"file_name":"a.txt","old_string":"v1","new_string":"v2","num_replacements":1}`), nil
		case "r3":
			return mockmodel.ToolCall("replace_content", `{"file_name":"b.txt","old_string":"b0","new_string":"b1","num_replacements":1}`), nil
		default:
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
	})

	rt, err := New(Options{Config: &cfg, DataDir: data, Model: mdl, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	run := func(sess, msg string) string {
		t.Helper()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: sess, Message: msg})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("%s/%s: %+v", sess, msg, h.Status())
		}
		return h.ID()
	}

	r1 := run("s", "r1")
	r2 := run("s", "r2")

	// Fork session at r1.
	fork, err := rt.ForkSession(ctx, "u", "s", r1)
	if err != nil {
		t.Fatal(err)
	}
	// Fork must inherit r1's change and source, exclude r2, and have an empty restore plan at r1.
	forkR1, err := rt.RunFileChanges(ctx, "u", fork, r1)
	if err != nil || len(forkR1.Changes) != 1 || forkR1.Changes[0].Source != "save_file" || !forkR1.Changes[0].HasAfter || forkR1.Changes[0].Status != agent.FileChangeStatusApplied {
		t.Fatalf("fork r1 mismatch: %+v err=%v", forkR1, err)
	}
	fb, fa, ok, err := rt.RunFileChangeImages(ctx, "u", fork, r1, forkR1.Changes[0].Sequence)
	if err != nil || !ok || string(fb.Data) != "v0\n" || string(fa.Data) != "v1\n" {
		t.Fatalf("fork r1 images: before=%q after=%q ok=%v err=%v", fb.Data, fa.Data, ok, err)
	}
	forkR2, err := rt.RunFileChanges(ctx, "u", fork, r2)
	if err != nil || len(forkR2.Changes) != 0 {
		t.Fatalf("fork leaked post-fork run r2: %+v err=%v", forkR2, err)
	}
	forkPlan, err := rt.PreviewFiles(ctx, "u", fork, r1)
	if err != nil || len(forkPlan.Files) != 0 {
		t.Fatalf("fork restore plan at fork point should be empty: %+v err=%v", forkPlan, err)
	}

	// Run r3 on the forked session and verify isolation from parent session.
	r3 := run(fork, "r3")
	forkR3, err := rt.RunFileChanges(ctx, "u", fork, r3)
	if err != nil || len(forkR3.Changes) != 1 || forkR3.Changes[0].Source != "replace_content" || forkR3.Changes[0].Path != "b.txt" {
		t.Fatalf("fork r3 mismatch: %+v err=%v", forkR3, err)
	}
	parentR3, err := rt.RunFileChanges(ctx, "u", "s", r3)
	if err != nil || len(parentR3.Changes) != 0 {
		t.Fatalf("parent leaked forked run r3: %+v err=%v", parentR3, err)
	}
	forkPlan, err = rt.PreviewFiles(ctx, "u", fork, r1)
	if err != nil || len(forkPlan.Files) != 1 || forkPlan.Files[0].Path != "b.txt" {
		t.Fatalf("fork restore plan after r3: %+v err=%v", forkPlan, err)
	}

	// Rewind conversation and restore files on parent session back to r1; sources remain consistent.
	if err := rt.RewindSession(ctx, "u", "s", r1); err != nil {
		t.Fatal(err)
	}
	parentPlan, err := rt.PreviewFiles(ctx, "u", "s", r1)
	if err != nil || len(parentPlan.Files) != 1 || parentPlan.Files[0].Path != "a.txt" {
		t.Fatalf("parent restore plan: %+v err=%v", parentPlan, err)
	}
	rec, err := rt.RestoreFiles(ctx, "u", "s", r1, parentPlan.Digest)
	if err != nil || rec.Status != "completed" {
		t.Fatalf("parent restore: %+v err=%v", rec, err)
	}
	if b, _ := os.ReadFile(filepath.Join(ws, "a.txt")); string(b) != "v1\n" {
		t.Fatalf("a.txt not restored to v1: %q", b)
	}

	parentR1, err := rt.RunFileChanges(ctx, "u", "s", r1)
	if err != nil || len(parentR1.Changes) != 1 || parentR1.Changes[0].Source != "save_file" || parentR1.Changes[0].Status != agent.FileChangeStatusApplied {
		t.Fatalf("parent r1 after rewind/restore: %+v err=%v", parentR1, err)
	}
	parentR2, err := rt.RunFileChanges(ctx, "u", "s", r2)
	if err != nil || len(parentR2.Changes) != 1 || parentR2.Changes[0].Source != "replace_content" || parentR2.Changes[0].Status != agent.FileChangeStatusRestored || !parentR2.Changes[0].HasAfter {
		t.Fatalf("parent r2 after rewind/restore: %+v err=%v", parentR2, err)
	}

	// Deleting parent session must not disturb the forked session's history.
	if err := rt.DeleteSession(ctx, "u", "s"); err != nil {
		t.Fatal(err)
	}
	forkR1Again, err := rt.RunFileChanges(ctx, "u", fork, r1)
	if err != nil || len(forkR1Again.Changes) != 1 || forkR1Again.Changes[0].Source != "save_file" {
		t.Fatalf("fork r1 affected by parent deletion: %+v err=%v", forkR1Again, err)
	}
}

func TestRunFileChangesCapacityLimits(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("cap", mockmodel.Echo), TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "base"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)

	dir, err := coding.OpenDirectory(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	limits := rt.RecoveryLimits()

	// Seed an initial managed write so we also verify existing records stay intact on limit failure.
	st := newRunState("run-cap", "s", agent.ModeDefault)
	st.user = "u"
	if err := rt.saveTracked(withState(ctx, st), dir, saveIn{FileName: "ok.txt", Contents: "v1\n", Overwrite: true}); err != nil {
		t.Fatal(err)
	}

	// Single-file limit (> 1 MiB) fails before mutation.
	if err := rt.saveTracked(withState(ctx, st), dir, saveIn{FileName: "ok.txt", Contents: strings.Repeat("x", limits.FileBytes+1), Overwrite: true}); !errors.Is(err, agent.ErrCheckpointLimit) {
		t.Fatalf("expected ErrCheckpointLimit for single file, got %v", err)
	}

	// Session change cap (32 MiB counting before + after blobs) fails before mutation.
	pad := make([]byte, limits.SessionChangeBytes-1024)
	if _, err := rt.turnDB.ExecContext(ctx,
		`INSERT INTO grape_file_changes(state_id,run,root,path,source,before,after,expected,status)
		 SELECT id,'run-pad',?,?,'save_file',?,?,?,'applied' FROM session_states WHERE `+sessionScope,
		dir.Path(), "pad.txt", pad, []byte(`{"Exists":true}`), "pad", rt.appName, "u", "s",
	); err != nil {
		t.Fatal(err)
	}
	if err := rt.saveTracked(withState(ctx, st), dir, saveIn{FileName: "ok.txt", Contents: strings.Repeat("a", 2048), Overwrite: true}); !errors.Is(err, agent.ErrCheckpointLimit) {
		t.Fatalf("expected ErrCheckpointLimit for session change cap, got %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(ws, "ok.txt")); err != nil || string(b) != "v1\n" {
		t.Fatalf("over-cap write mutated ok.txt: %q %v", b, err)
	}
	changes, err := rt.RunFileChanges(ctx, "u", "s", "run-cap")
	if err != nil || len(changes.Changes) != 1 || changes.Changes[0].Path != "ok.txt" {
		t.Fatalf("existing run changes corrupted after cap failure: %+v err=%v", changes, err)
	}
}

func TestRunFileChangesRejectsMissingTurnCheckpointsOrEmptyRun(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	rtOff, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("off", mockmodel.Echo)})
	if err != nil {
		t.Fatal(err)
	}
	defer rtOff.Close()
	if _, err := rtOff.RunFileChanges(ctx, "u", "s", "r1"); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when TurnCheckpoints off, got %v", err)
	}
	rtOn, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("on", mockmodel.Echo), TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rtOn.Close()
	if _, err := rtOn.RunFileChanges(ctx, "u", "s", ""); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for empty run ID, got %v", err)
	}
	if _, _, _, err := rtOn.RunFileChangeImages(ctx, "u", "s", "r1", 0); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for non-positive sequence, got %v", err)
	}
	// Verify lookup of nonexistent sequence in valid session fails with ErrSession / sql.ErrNoRows.
	h, err := rtOn.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)
	if _, _, _, err := rtOn.RunFileChangeImages(ctx, "u", "s", h.ID(), 999); !errors.Is(err, agent.ErrSession) || !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ErrSession+sql.ErrNoRows, got %v", err)
	}
}

func TestRunFileChangesWithApprovalPreviewVersionBindingAndOversizedGuard(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	resolvedWS, err := coding.Resolve(ws)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "doc.txt"), []byte("v0\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "conflict.txt"), []byte("c0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	oneMiB := strings.Repeat("a", coding.MaxImageBytes)
	if err := os.WriteFile(filepath.Join(ws, "amp.txt"), []byte(oneMiB), 0o644); err != nil {
		t.Fatal(err)
	}

	calls := []model.ToolCall{
		// 0: approved save_file -> recorded in grape_file_changes with source & after.
		{ID: "a-save", Type: "function", Function: model.FunctionDefinitionParam{Name: "save_file", Arguments: []byte(`{"file_name":"doc.txt","contents":"v1\n","overwrite":true}`)}},
		// 1: approved replace_content -> recorded in grape_file_changes with source & after.
		{ID: "a-rep", Type: "function", Function: model.FunctionDefinitionParam{Name: "replace_content", Arguments: []byte(`{"file_name":"doc.txt","old_string":"v1","new_string":"v2","num_replacements":1}`)}},
		// 2: external edit during approval wait -> version conflict before commitTrackedWrite (no row recorded).
		{ID: "a-conflict", Type: "function", Function: model.FunctionDefinitionParam{Name: "save_file", Arguments: []byte(`{"file_name":"conflict.txt","contents":"stale\n","overwrite":true}`)}},
		// 3: oversized amplification replace -> rejected before allocation & before commitTrackedWrite (no row recorded).
		{ID: "a-amp", Type: "function", Function: model.FunctionDefinitionParam{Name: "replace_content", Arguments: []byte(`{"file_name":"amp.txt","old_string":"a","new_string":"` + strings.Repeat("b", 1024) + `","num_replacements":1048576}`)}},
	}

	step := 0
	mdl := mockmodel.New("approval-tracked", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if step >= len(calls) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		call := calls[step]
		step++
		return &model.Response{Choices: []model.Choice{{
			Message: model.Message{Role: model.RoleAssistant, ToolCalls: []model.ToolCall{call}},
		}}}, nil
	})

	cfg := testConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = true

	var previews []*agent.FileChangePreview
	rt, err := New(Options{
		Config:          &cfg,
		DataDir:         t.TempDir(),
		Model:           mdl,
		TurnCheckpoints: true,
		Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			previews = append(previews, req.FileChange)
			if req.FileChange != nil && req.FileChange.Path == "conflict.txt" {
				if err := os.WriteFile(filepath.Join(ws, "conflict.txt"), []byte("external-newer\n"), 0o644); err != nil {
					t.Error(err)
				}
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "run"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("unexpected run status: %+v", h.Status())
	}
	if len(previews) != 4 || !previews[0].Previewable || !previews[1].Previewable || !previews[2].Previewable || previews[3].Previewable || !previews[3].Truncated {
		t.Fatalf("unexpected approval previews: %+v", previews)
	}

	// Only the two committed writes on doc.txt should appear in RunFileChanges.
	got, err := rt.RunFileChanges(ctx, "u", "s", h.ID())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Changes) != 2 {
		t.Fatalf("expected 2 committed changes (excluding conflict and oversized), got %+v", got.Changes)
	}
	if got.Changes[0].Root != resolvedWS || got.Changes[0].Path != "doc.txt" || got.Changes[0].Source != "save_file" || got.Changes[0].Status != agent.FileChangeStatusApplied || !got.Changes[0].HasAfter {
		t.Fatalf("unexpected change[0]: %+v", got.Changes[0])
	}
	if got.Changes[1].Root != resolvedWS || got.Changes[1].Path != "doc.txt" || got.Changes[1].Source != "replace_content" || got.Changes[1].Status != agent.FileChangeStatusApplied || !got.Changes[1].HasAfter {
		t.Fatalf("unexpected change[1]: %+v", got.Changes[1])
	}
	b0, a0, ok0, err := rt.RunFileChangeImages(ctx, "u", "s", h.ID(), got.Changes[0].Sequence)
	if err != nil || !ok0 || string(b0.Data) != "v0\n" || string(a0.Data) != "v1\n" {
		t.Fatalf("change[0] images mismatch: before=%q after=%q ok=%v err=%v", b0.Data, a0.Data, ok0, err)
	}
	b1, a1, ok1, err := rt.RunFileChangeImages(ctx, "u", "s", h.ID(), got.Changes[1].Sequence)
	if err != nil || !ok1 || string(b1.Data) != "v1\n" || string(a1.Data) != "v2\n" {
		t.Fatalf("change[1] images mismatch: before=%q after=%q ok=%v err=%v", b1.Data, a1.Data, ok1, err)
	}
	if b, _ := os.ReadFile(filepath.Join(ws, "conflict.txt")); string(b) != "external-newer\n" {
		t.Fatalf("conflict.txt overwritten: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(ws, "amp.txt")); string(b) != oneMiB {
		t.Fatalf("amp.txt modified: len=%d", len(b))
	}
}
