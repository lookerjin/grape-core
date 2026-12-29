package trpcruntime

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/plugin"
	"trpc.group/trpc-go/trpc-agent-go/tool"
)

func TestHookEventsTimeoutAndReadOnly(t *testing.T) {
	if runtime.GOOS != "windows" {
		requireManagedSandbox(t)
	}
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := installHooks(t, root, "trace", `[
		{"event":"BeforeRun","command":"sh","args":["-c","echo BeforeRun > BeforeRun.log"],"blocking":false},
		{"event":"AfterRun","command":"sh","args":["-c","echo AfterRun > AfterRun.log"],"blocking":false},
		{"event":"BeforeModel","command":"sh","args":["-c","echo BeforeModel > BeforeModel.log"],"blocking":false},
		{"event":"AfterModel","command":"sh","args":["-c","echo AfterModel > AfterModel.log"],"blocking":false},
		{"event":"BeforeTool","command":"sh","args":["-c","printf '%s\n' \"$GRAPE_HOOK_INPUT\" > BeforeTool.log"],"blocking":false},
		{"event":"AfterTool","command":"sh","args":["-c","echo AfterTool > AfterTool.log"],"blocking":false},
		{"event":"OnEvent","command":"sh","args":["-c","echo OnEvent > OnEvent.log"],"blocking":false},
		{"event":"BeforeTool","command":"false","blocking":false}
	]`)
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.Root = ws
	cfg.Sandbox.Mode = "managed"
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Plugins.Enabled = []string{"trace"}
	cfg.Hooks.Allow = []string{"trace/hooks"}
	rt, err := New(Options{
		Config:        &cfg,
		Model:         mockmodel.New("hooks", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done")),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
		Tools:         []tool.Tool{echoTool()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "hooks", Workspace: ws, Message: "go",
	})
	if err != nil {
		t.Fatal(err)
	}
	events := collect(t, h)
	blob := eventBlob(events)
	if runtime.GOOS == "windows" {
		if !strings.Contains(blob, "sandbox unavailable") {
			t.Fatalf("expected windows managed hooks to report sandbox unavailable:\n%s", blob)
		}
		for _, name := range []string{"BeforeRun", "BeforeModel", "AfterModel", "BeforeTool", "AfterTool", "OnEvent", "AfterRun"} {
			if _, err := os.Stat(filepath.Join(ws, name+".log")); !os.IsNotExist(err) {
				t.Fatalf("windows managed hook wrote %s.log on host despite ErrSandboxUnavailable", name)
			}
		}
		return
	}
	for _, want := range []string{"BeforeRun", "BeforeModel", "AfterModel", "AfterTool", "OnEvent", "AfterRun"} {
		raw, err := os.ReadFile(filepath.Join(ws, want+".log"))
		if err != nil {
			t.Fatalf("log missing %s: %v", want, err)
		}
		if !strings.Contains(string(raw), want) {
			t.Fatalf("log %s has %q", want, raw)
		}
	}
	toolLog, err := os.ReadFile(filepath.Join(ws, "BeforeTool.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(toolLog), "text") || !strings.Contains(string(toolLog), "x") {
		t.Fatalf("BeforeTool payload missing tool arguments:\n%s", toolLog)
	}
	if !strings.Contains(blob, "exited") {
		t.Fatalf("non-blocking hook failure was not an event: %s", blob)
	}

	roRoot := t.TempDir()
	roWS := filepath.Join(roRoot, "ws")
	if err := os.MkdirAll(roWS, 0o755); err != nil {
		t.Fatal(err)
	}
	roMgr := installHooks(t, roRoot, "allow", `[{"event":"BeforeTool","command":"true","blocking":true}]`)
	ro := config.Default()
	ro.Workspace.Permission = agent.PermissionReadOnly
	ro.Workspace.Root = roWS
	ro.Sandbox.Mode = "managed"
	ro.Model.Generation.Stream = boolPtr(false)
	ro.Journal.Enabled = false
	ro.Plugins.Enabled = []string{"allow"}
	ro.Hooks.Allow = []string{"allow/hooks"}
	roRT, err := New(Options{
		Config:        &ro,
		Model:         mockmodel.New("ro", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done")),
		DataDir:       t.TempDir(),
		PluginManager: roMgr,
		ToolSpecs:     []ToolSpec{{Tool: echoTool(), Trusted: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer roRT.Close()
	roH, err := roRT.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "ro", Workspace: roWS, Message: "go",
	})
	if err != nil {
		t.Fatal(err)
	}
	roBlob := eventBlob(collect(t, roH))
	if strings.Contains(roBlob, "denied") || strings.Contains(roBlob, "read_only workspace") {
		t.Fatalf("read_only denied the tool because of a successful hook: %s", roBlob)
	}

	slowRoot := t.TempDir()
	slowWS := filepath.Join(slowRoot, "ws")
	if err := os.MkdirAll(slowWS, 0o755); err != nil {
		t.Fatal(err)
	}
	slowMgr := installHooks(t, slowRoot, "slow", `[{"event":"BeforeTool","command":"sleep","args":["30"],"blocking":true}]`)
	slowCfg := config.Default()
	slowCfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	slowCfg.Workspace.Root = slowWS
	slowCfg.Sandbox.Mode = "managed"
	slowCfg.Hooks.Timeout = "200ms"
	slowCfg.Model.Generation.Stream = boolPtr(false)
	slowCfg.Journal.Enabled = false
	slowCfg.Plugins.Enabled = []string{"slow"}
	slowCfg.Hooks.Allow = []string{"slow/hooks"}
	slowRT, err := New(Options{
		Config:        &slowCfg,
		Model:         mockmodel.New("slow", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done")),
		DataDir:       t.TempDir(),
		PluginManager: slowMgr,
		Tools:         []tool.Tool{echoTool()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer slowRT.Close()
	start := time.Now()
	slowH, err := slowRT.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "slow", Workspace: slowWS, Message: "go",
	})
	if err != nil {
		t.Fatal(err)
	}
	slowBlob := eventBlob(collect(t, slowH))
	if time.Since(start) > 5*time.Second {
		t.Fatal("cfg.Hooks.Timeout was not applied")
	}
	if !strings.Contains(slowBlob, "denied") && !strings.Contains(slowBlob, "timeout") && !strings.Contains(slowBlob, "deadline") {
		t.Fatalf("slow hook did not block the tool: %s", slowBlob)
	}
}

func TestHooksFireOncePerLogicalEvent(t *testing.T) {

	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := installHooks(t, root, "once", `[
		{"event":"BeforeModel","command":"sh","args":["-c","echo BeforeModel >> hook.log"],"blocking":false},
		{"event":"AfterModel","command":"sh","args":["-c","echo AfterModel >> hook.log"],"blocking":false},
		{"event":"AfterRun","command":"sh","args":["-c","echo AfterRun >> hook.log"],"blocking":false},
		{"event":"OnEvent","command":"sh","args":["-c","echo OnEvent >> hook.log"],"blocking":false}
	]`)
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.Root = ws
	cfg.Sandbox.Mode = "danger_full_access"
	cfg.Model.Generation.Stream = boolPtr(true)
	cfg.Journal.Enabled = false
	cfg.Hooks.MaxConcurrent = 1
	cfg.Plugins.Enabled = []string{"once"}
	cfg.Hooks.Allow = []string{"once/hooks"}
	mdl := mockmodel.New("once", mockmodel.Echo).WithStream()
	rt, err := New(Options{
		Config: &cfg, Model: mdl, DataDir: t.TempDir(), PluginManager: mgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "once", Workspace: ws, Message: "hello streaming world",
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, h)
	raw, err := os.ReadFile(filepath.Join(ws, "hook.log"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	before := strings.Count(text, "BeforeModel")
	after := strings.Count(text, "AfterModel")
	runs := strings.Count(text, "AfterRun")
	events := strings.Count(text, "OnEvent")
	if before == 0 || before != after {
		t.Fatalf("model hooks before=%d after=%d\n%s", before, after, text)
	}
	if runs != 1 {
		t.Fatalf("AfterRun count %d\n%s", runs, text)
	}
	if events != 9 {
		t.Fatalf("OnEvent count %d, want the non-partial events only\n%s", events, text)
	}
}

func TestHookAppendHelper(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || args[0] != "hook-append" {
		return
	}
	lock := flock.New(args[1])
	if err := lock.Lock(); err != nil {
		t.Fatal(err)
	}
	defer lock.Unlock()
	f, err := os.OpenFile(args[2], os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteString("hit\n")
	closeErr := f.Close()
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
}

func TestHooksRunAgainAcrossSessions(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	hookSpec, err := json.Marshal([]map[string]any{{
		"event":    "BeforeTool",
		"command":  os.Args[0],
		"args":     []string{"-test.run=^TestHookAppendHelper$", "--", "hook-append", "hits.lock", "hits.log"},
		"blocking": true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	mgr := installHooks(t, root, "again", string(hookSpec))
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.Root = ws
	cfg.Sandbox.Mode = "danger_full_access"
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Hooks.MaxConcurrent = 1
	cfg.Plugins.Enabled = []string{"again"}
	cfg.Hooks.Allow = []string{"again/hooks"}
	rt, err := New(Options{
		Config:        &cfg,
		Model:         mockmodel.New("again", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done")),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
		Tools:         []tool.Tool{echoTool()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for _, id := range []string{"s1", "s2"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			h, err := rt.Start(context.Background(), agent.RunRequest{
				UserID: "u", SessionID: id, Workspace: ws, Message: "go",
			})
			if err != nil {
				errCh <- err
				return
			}
			collect(t, h)
		}(id)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(ws, "hits.log"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(raw), "hit") < 2 {
		t.Fatalf("hook skipped a later session:\n%s", raw)
	}
}

func installHooks(t *testing.T, root, name, hooks string) *plugin.Manager {
	t.Helper()
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src-"+name)
	writeBundle(t, src, name)
	if err := os.WriteFile(filepath.Join(src, "hooks", "hooks.json"), []byte(`{"hooks":`+hooks+`}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(src); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable(name); err != nil {
		t.Fatal(err)
	}
	return mgr
}
