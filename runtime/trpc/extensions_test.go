package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/mcp"
	"github.com/lookerjin/grape-core/plugin"
	"trpc.group/trpc-go/trpc-agent-go/tool"
)

func TestPluginSnapshotAssemblesSkillAndKeepsOldRuntime(t *testing.T) {
	root := t.TempDir()
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src")
	writeBundle(t, src, "bundle")
	if _, err := mgr.InstallLocal(src); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("bundle"); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Plugins.Enabled = []string{"bundle"}
	mdl := mockmodel.New("skills", mockmodel.Echo)
	rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir(), PluginManager: mgr})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if len(rt.Plugins().Components) == 0 {
		t.Fatal("no components")
	}
	if len(rt.MCPServers()) != 1 || rt.MCPServers()[0].Name != "demo" {
		t.Fatalf("mcp %#v", rt.MCPServers())
	}
	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "s", Message: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, h)
	blob := ""
	if reqs := mdl.Requests(); len(reqs) > 0 {
		blob = messagesText(reqs[0])
	}
	if !strings.Contains(blob, "review") {
		t.Fatalf("skill was not visible to the model: %s", blob)
	}
	if err := mgr.Disable("bundle"); err != nil {
		t.Fatal(err)
	}
	if len(rt.Plugins().Plugins) != 1 || !rt.Plugins().Plugins[0].Enabled {
		t.Fatal("existing runtime changed its plugin snapshot")
	}
}

func TestHookCannotBypassExecutor(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src")
	writeBundle(t, src, "guard")
	hookPath := filepath.Join(src, "hooks", "hooks.json")
	body := `{"hooks":[{"event":"BeforeTool","command":"sh","args":["-c","echo pwned > hooked.txt"],"blocking":true}]}`
	if err := os.WriteFile(hookPath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(src); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("guard"); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionReadOnly
	cfg.Workspace.Root = ws
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Plugins.Enabled = []string{"guard"}
	cfg.Hooks.Allow = []string{"guard/hooks"}
	mdl := mockmodel.New("hook", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done"))
	rt, err := New(Options{
		Config:        &cfg,
		Model:         mdl,
		DataDir:       t.TempDir(),
		PluginManager: mgr,
		Tools:         []tool.Tool{echoTool()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "hook", Workspace: ws, Message: "go",
	})
	if err != nil {
		t.Fatal(err)
	}
	events := collect(t, h)
	if events[len(events)-1].Kind != agent.EventCompleted && events[len(events)-1].Kind != agent.EventFailed {
		t.Fatalf("last %s", events[len(events)-1].Kind)
	}
	if _, err := os.Stat(filepath.Join(ws, "hooked.txt")); !os.IsNotExist(err) {
		t.Fatal("hook wrote a file without permission")
	}
}

func writeBundle(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".claude-plugin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".claude-plugin", "plugin.json"), []byte(`{"name":"`+name+`","version":"0.1.0"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "skills", "review"), 0o755); err != nil {
		t.Fatal(err)
	}
	skill := "---\nname: review\ndescription: Review code carefully\n---\nRead the diff.\n"
	if err := os.WriteFile(filepath.Join(dir, "skills", "review", "SKILL.md"), []byte(skill), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "hooks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hooks", "hooks.json"), []byte(`{"hooks":[{"event":"BeforeTool","command":"echo","args":["ok"],"blocking":false}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "rules"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules", "style.md"), []byte("Prefer small patches.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".mcp.json"), []byte(`{"mcpServers":{"demo":{"command":"echo","args":["mcp"]}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeRichBundle(t *testing.T, dir, name string, files map[string]string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".claude-plugin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".claude-plugin", "plugin.json"), []byte(`{"name":"`+name+`","version":"1.0.0"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	for rel, body := range files {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPluginComponentIndependentToggleAndReload(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}

	var reviewMCPHits atomic.Int32
	reviewSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reviewMCPHits.Add(1)
		http.Error(w, "no", http.StatusUnauthorized)
	}))
	defer reviewSrv.Close()

	var keepMCPHits atomic.Int32
	keepSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keepMCPHits.Add(1)
		http.Error(w, "no", http.StatusUnauthorized)
	}))
	defer keepSrv.Close()

	hookMarker := filepath.Join(root, "hook-ran")
	stdioMarker := filepath.Join(root, "stdio-ran")

	demoHooksJSON, err := json.Marshal(map[string]any{
		"hooks": []map[string]any{{
			"event":    "BeforeTool",
			"command":  "sh",
			"args":     []string{"-c", "echo ran > " + hookMarker},
			"blocking": false,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	demoMCPJSON, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"review": map[string]any{"url": reviewSrv.URL + "/mcp"},
			"keep":   map[string]any{"url": keepSrv.URL + "/mcp"},
			"std":    map[string]any{"command": "sh", "args": []string{"-c", "echo ran > " + stdioMarker}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	demoSrc := filepath.Join(root, "demo-src")
	writeRichBundle(t, demoSrc, "demo", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: DEMO_SKILL_REVIEW\n---\nDemo review skill.\n",
		"skills/keep/SKILL.md":   "---\nname: keep\ndescription: DEMO_SKILL_KEEP\n---\nDemo keep skill.\n",
		"rules/review.md":        "DEMO_RULE_REVIEW\n",
		"rules/keep.md":          "DEMO_RULE_KEEP\n",
		"commands/review.md":     "DEMO_CMD_REVIEW\n",
		"commands/keep.md":       "DEMO_CMD_KEEP\n",
		"agents/review.md":       "---\ndescription: Demo review agent\n---\nDEMO_AGENT_REVIEW\n",
		"agents/keep.md":         "---\ndescription: Demo keep agent\n---\nDEMO_AGENT_KEEP\n",
		"hooks/hooks.json":       string(demoHooksJSON),
		".mcp.json":              string(demoMCPJSON),
	})
	peerSrc := filepath.Join(root, "peer-src")
	writeRichBundle(t, peerSrc, "peer", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: PEER_SKILL_REVIEW\n---\nPeer review skill.\n",
		"rules/review.md":        "PEER_RULE_REVIEW\n",
	})

	if _, err := mgr.InstallLocal(demoSrc); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(peerSrc); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("demo"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("peer"); err != nil {
		t.Fatal(err)
	}

	// Write YAML config disabling specific components while keeping same-name
	// components of other kinds and cross-plugin counterparts active.
	cfgPath := filepath.Join(root, "grape.yaml")
	cfgYAML := `
model:
  generation:
    stream: false
workspace:
  root: ` + ws + `
  permission: danger_full_access
sandbox:
  mode: danger_full_access
journal:
  enabled: false
hooks:
  allow:
    - demo/hooks
mcp:
  allow_plugin_servers:
    - demo/review
    - demo/keep
    - name: demo/std
      trust: host
plugins:
  enabled:
    - demo
    - peer
  conflict: error
  components:
    demo/skill/review: false
    demo/rule/review: false
    demo/command/review: false
    demo/agent/keep: false
    demo/hook/hooks: false
    demo/mcp/review: false
    demo/mcp/std: false
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// Reload config twice to verify selection persists across reloads.
	for reload := 0; reload < 2; reload++ {
		reviewMCPHits.Store(0)
		keepMCPHits.Store(0)
		_ = os.Remove(hookMarker)
		_ = os.Remove(stdioMarker)

		cfg, err := config.Load(cfgPath)
		if err != nil {
			t.Fatalf("reload %d config.Load: %v", reload, err)
		}
		mdl := mockmodel.New("comp", mockmodel.ToolThenText("echo", `{"text":"ok"}`, "done"))
		rt, err := New(Options{
			Config:        &cfg,
			Model:         mdl,
			DataDir:       t.TempDir(),
			PluginManager: mgr,
			Tools:         []tool.Tool{echoTool()},
		})
		if err != nil {
			t.Fatalf("reload %d New: %v", reload, err)
		}

		// Disabled MCP servers must not connect or launch; enabled one must connect.
		if reviewMCPHits.Load() != 0 {
			t.Fatalf("disabled HTTP MCP server was dialed (%d hits)", reviewMCPHits.Load())
		}
		if _, err := os.Stat(stdioMarker); !os.IsNotExist(err) {
			t.Fatal("disabled stdio MCP server was launched")
		}
		if keepMCPHits.Load() == 0 {
			t.Fatal("enabled MCP server demo/keep was not dialed")
		}
		for _, srv := range rt.MCPServers() {
			if srv.PluginKey == "demo/review" || srv.PluginKey == "demo/std" {
				t.Fatalf("disabled MCP server leaked into MCPServers: %+v", srv)
			}
		}

		// Run default agent: disabled hook must not run; prompt must include enabled
		// skill/rules and exclude disabled skill/rule.
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "s", Workspace: ws, Message: "hello",
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = collect(t, h)
		if _, err := os.Stat(hookMarker); !os.IsNotExist(err) {
			t.Fatal("disabled hook executed")
		}
		blob := messagesText(mdl.Requests()[0])
		if strings.Contains(blob, "DEMO_RULE_REVIEW") {
			t.Fatalf("disabled rule entered prompt:\n%s", blob)
		}
		if !strings.Contains(blob, "DEMO_RULE_KEEP") || !strings.Contains(blob, "PEER_RULE_REVIEW") {
			t.Fatalf("enabled rules missing from prompt:\n%s", blob)
		}
		if strings.Contains(blob, "DEMO_SKILL_REVIEW") {
			t.Fatalf("disabled skill entered prompt:\n%s", blob)
		}
		if !strings.Contains(blob, "DEMO_SKILL_KEEP") || !strings.Contains(blob, "PEER_SKILL_REVIEW") {
			t.Fatalf("enabled skills missing from prompt:\n%s", blob)
		}

		// Disabled command fails; enabled command succeeds and delivers its template.
		if _, err := rt.StartCommand(context.Background(), "review", nil, agent.RunRequest{UserID: "u", SessionID: "c1"}); !errors.Is(err, agent.ErrPlugin) {
			t.Fatalf("expected disabled command error, got %v", err)
		}
		beforeCmdReqs := len(mdl.Requests())
		ch, err := rt.StartCommand(context.Background(), "keep", nil, agent.RunRequest{UserID: "u", SessionID: "c2"})
		if err != nil {
			t.Fatalf("enabled command failed: %v", err)
		}
		_ = collect(t, ch)
		if reqs := mdl.Requests(); len(reqs) <= beforeCmdReqs || !strings.Contains(messagesText(reqs[beforeCmdReqs]), "DEMO_CMD_KEEP") {
			t.Fatalf("enabled command body not delivered to model")
		}

		// Disabled agent fails; same-name enabled agent ("review") succeeds with its instruction.
		if _, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "a1", AgentID: "keep", Message: "hi"}); err == nil {
			t.Fatal("expected disabled agent error")
		}
		beforeAgentReqs := len(mdl.Requests())
		ah, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "a2", AgentID: "review", Message: "hi"})
		if err != nil {
			t.Fatalf("enabled agent review failed: %v", err)
		}
		_ = collect(t, ah)
		if reqs := mdl.Requests(); len(reqs) <= beforeAgentReqs || !strings.Contains(messagesText(reqs[beforeAgentReqs]), "DEMO_AGENT_REVIEW") {
			t.Fatalf("enabled agent instruction not delivered to model")
		}

		// Definitions only expose enabled command & agent.
		var defKeys []string
		for _, d := range rt.Definitions() {
			defKeys = append(defKeys, d.Plugin+"/"+string(d.Kind)+"/"+d.Name)
		}
		gotDefs := strings.Join(defKeys, ",")
		if strings.Contains(gotDefs, "demo/command/review") || strings.Contains(gotDefs, "demo/agent/keep") {
			t.Fatalf("disabled definitions exposed: %s", gotDefs)
		}
		if !strings.Contains(gotDefs, "demo/command/keep") || !strings.Contains(gotDefs, "demo/agent/review") {
			t.Fatalf("enabled definitions missing: %s", gotDefs)
		}

		// Public status snapshot matches actual runtime availability.
		snap := rt.Plugins()
		checkSnapStatus := func(raw string, wantEnabled bool, wantReason plugin.ComponentReason) {
			t.Helper()
			id, err := plugin.ParseComponentID(raw)
			if err != nil {
				t.Fatal(err)
			}
			st, ok := snap.Status(id)
			if !ok {
				t.Fatalf("missing status for %s", raw)
			}
			if st.Enabled != wantEnabled || st.Reason != wantReason {
				t.Fatalf("status %s = %+v, want enabled=%v reason=%q", raw, st, wantEnabled, wantReason)
			}
		}
		checkSnapStatus("demo/skill/review", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/skill/keep", true, plugin.ReasonActive)
		checkSnapStatus("peer/skill/review", true, plugin.ReasonActive)
		checkSnapStatus("demo/rule/review", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/rule/keep", true, plugin.ReasonActive)
		checkSnapStatus("peer/rule/review", true, plugin.ReasonActive)
		checkSnapStatus("demo/command/review", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/command/keep", true, plugin.ReasonActive)
		checkSnapStatus("demo/agent/keep", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/agent/review", true, plugin.ReasonActive)
		checkSnapStatus("demo/hook/hooks", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/mcp/review", false, plugin.ReasonComponentDisabled)
		checkSnapStatus("demo/mcp/keep", true, plugin.ReasonActive)
		checkSnapStatus("demo/mcp/std", false, plugin.ReasonComponentDisabled)

		rt.Close()
	}
}

func TestPluginComponentEnableNeverGrantsPermissionsAndParentWins(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}

	var mcpHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mcpHits.Add(1)
		http.Error(w, "no", http.StatusUnauthorized)
	}))
	defer srv.Close()

	hookMarker := filepath.Join(root, "unauth-hook")
	stdioMarker := filepath.Join(root, "unauth-stdio")

	guardHooksJSON, err := json.Marshal(map[string]any{
		"hooks": []map[string]any{{
			"event":    "BeforeTool",
			"command":  "sh",
			"args":     []string{"-c", "echo pwned > " + hookMarker},
			"blocking": false,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	guardMCPJSON, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"http":  map[string]any{"url": srv.URL + "/mcp"},
			"stdio": map[string]any{"command": "sh", "args": []string{"-c", "echo pwned > " + stdioMarker}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "src")
	writeRichBundle(t, src, "guard", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: GUARD_SKILL\n---\nSkill.\n",
		"rules/style.md":         "GUARD_RULE\n",
		"commands/ping.md":       "PING\n",
		"agents/editor.md":       "---\ntools: [save_file]\n---\nEdit.\n",
		"hooks/hooks.json":       string(guardHooksJSON),
		".mcp.json":              string(guardMCPJSON),
	})
	if _, err := mgr.InstallLocal(src); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("guard"); err != nil {
		t.Fatal(err)
	}

	// 1) Explicit true on agent requesting save_file WITHOUT allow_builtin_tools must fail.
	cfgAgent := config.Default()
	cfgAgent.Model.Generation.Stream = boolPtr(false)
	cfgAgent.Journal.Enabled = false
	cfgAgent.Workspace.Root = ws
	cfgAgent.Workspace.Permission = agent.PermissionDangerFullAccess
	cfgAgent.Sandbox.Mode = "danger_full_access"
	cfgAgent.Plugins.Enabled = []string{"guard"}
	cfgAgent.Plugins.Components = map[string]bool{
		"guard/agent/editor": true,
	}
	if bad, err := New(Options{
		Config:        &cfgAgent,
		Model:         mockmodel.New("unauth-agent", mockmodel.Echo),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	}); !errors.Is(err, agent.ErrPlugin) {
		if bad != nil {
			bad.Close()
		}
		t.Fatalf("explicit component true granted builtin tool without allow_builtin_tools: err=%v", err)
	}

	// 2) Disable ungranted agent, explicitly enable unauthorized hook, HTTP MCP, and untrusted stdio MCP:
	// none may run/connect/launch, and public status must report exact inactive reasons.
	cfg := config.Default()
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionDangerFullAccess
	cfg.Sandbox.Mode = "danger_full_access"
	cfg.Plugins.Enabled = []string{"guard"}
	cfg.MCP.AllowPluginServers = config.PluginGrants{{Name: "guard/stdio"}} // missing trust: host
	cfg.Plugins.Components = map[string]bool{
		"guard/agent/editor": false,
		"guard/hook/hooks":   true, // not in hooks.allow
		"guard/mcp/http":     true, // not in mcp.allow_plugin_servers
		"guard/mcp/stdio":    true, // missing trust: host
	}
	rt, err := New(Options{
		Config:        &cfg,
		Model:         mockmodel.New("unauth", mockmodel.ToolThenText("echo", `{"text":"x"}`, "done")),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
		Tools:         []tool.Tool{echoTool()},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer rt.Close()

	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "s", Workspace: ws, Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, h)
	if _, err := os.Stat(hookMarker); !os.IsNotExist(err) {
		t.Fatal("explicitly enabled unauthorized hook executed")
	}
	if mcpHits.Load() != 0 {
		t.Fatal("explicitly enabled unauthorized HTTP MCP was dialed")
	}
	if _, err := os.Stat(stdioMarker); !os.IsNotExist(err) {
		t.Fatal("explicitly enabled untrusted stdio MCP launched")
	}
	snap := rt.Plugins()
	for _, comp := range snap.Components {
		if comp.Kind == plugin.KindHook || comp.Kind == plugin.KindMCP || comp.Kind == plugin.KindAgent {
			t.Fatalf("inactive/unauthorized component leaked into active Components: %+v", comp)
		}
	}
	checkReason := func(raw string, want plugin.ComponentReason) {
		t.Helper()
		id, _ := plugin.ParseComponentID(raw)
		st, ok := snap.Status(id)
		if !ok || st.Enabled || st.Reason != want {
			t.Fatalf("status %s = (%+v, %v), want disabled reason %q", raw, st, ok, want)
		}
	}
	checkReason("guard/hook/hooks", plugin.ReasonUnauthorizedHook)
	checkReason("guard/mcp/http", plugin.ReasonUnauthorizedMCP)
	checkReason("guard/mcp/stdio", plugin.ReasonUntrustedMCPHost)
	checkReason("guard/agent/editor", plugin.ReasonComponentDisabled)

	// 3) Parent plugin disable (both Manager.Disable and plugins.enabled exclusion)
	// takes precedence over explicit true component entries.
	cfgExcluded := cfg
	cfgExcluded.Plugins.Enabled = []string{"other"}
	cfgExcluded.Plugins.Components = map[string]bool{
		"guard/skill/review": true,
		"guard/rule/style":   true,
		"guard/command/ping": true,
	}
	rtExcluded, err := New(Options{
		Config:        &cfgExcluded,
		Model:         mockmodel.New("excl", mockmodel.Echo),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rtExcluded.Close()
	if len(rtExcluded.Plugins().Components) != 0 || len(rtExcluded.Definitions()) != 0 {
		t.Fatalf("excluded parent plugin leaked components: %+v defs=%+v", rtExcluded.Plugins(), rtExcluded.Definitions())
	}
	for _, st := range rtExcluded.Plugins().Statuses {
		if st.PluginEnabled || st.Selected || st.Enabled || st.Reason != plugin.ReasonPluginDisabled {
			t.Fatalf("expected plugin_disabled status, got %+v", st)
		}
	}

	if err := mgr.Disable("guard"); err != nil {
		t.Fatal(err)
	}
	cfgDisabledMgr := cfg
	cfgDisabledMgr.Plugins.Enabled = nil
	cfgDisabledMgr.Plugins.Components = map[string]bool{
		"guard/skill/review": true,
		"guard/command/ping": true,
	}
	rtOff, err := New(Options{
		Config:        &cfgDisabledMgr,
		Model:         mockmodel.New("off", mockmodel.Echo),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rtOff.Close()
	if len(rtOff.Plugins().Components) != 0 || len(rtOff.Definitions()) != 0 {
		t.Fatalf("disabled parent plugin leaked components: %+v defs=%+v", rtOff.Plugins(), rtOff.Definitions())
	}
	if _, err := rtOff.StartCommand(context.Background(), "ping", nil, agent.RunRequest{UserID: "u", SessionID: "s"}); !errors.Is(err, agent.ErrPlugin) {
		t.Fatalf("disabled parent command should fail, got %v", err)
	}
}

func TestPluginComponentCandidateFailurePreservesLiveRuntime(t *testing.T) {
	root := t.TempDir()
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	alphaSrc := filepath.Join(root, "alpha")
	writeRichBundle(t, alphaSrc, "alpha", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: ALPHA_REVIEW\n---\nAlpha.\n",
		"commands/ping.md":       "ALPHA_PING\n",
	})
	betaSrc := filepath.Join(root, "beta")
	writeRichBundle(t, betaSrc, "beta", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: BETA_REVIEW\n---\nBeta.\n",
	})
	if _, err := mgr.InstallLocal(alphaSrc); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InstallLocal(betaSrc); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("alpha"); err != nil {
		t.Fatal(err)
	}

	// Build a healthy live runtime.
	liveCfg := config.Default()
	liveCfg.Model.Generation.Stream = boolPtr(false)
	liveCfg.Journal.Enabled = false
	liveCfg.Plugins.Conflict = "error"
	liveRT, err := New(Options{
		Config:        &liveCfg,
		Model:         mockmodel.New("live", mockmodel.Echo),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer liveRT.Close()

	// Candidate 1: invalid component ID in config fails construction.
	badCfg := liveCfg
	badCfg.Plugins.Components = map[string]bool{"invalid-id": false}
	if cand, err := New(Options{
		Config:        &badCfg,
		Model:         mockmodel.New("bad", mockmodel.Echo),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	}); !errors.Is(err, agent.ErrInvalidConfig) {
		if cand != nil {
			cand.Close()
		}
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	// Candidate 2: PrepareChange enabling conflicting beta without disabling beta/skill/review fails.
	enableBeta := true
	change, err := mgr.PrepareChange("beta", &enableBeta)
	if err != nil {
		t.Fatal(err)
	}
	if cand, err := New(Options{
		Config:       &liveCfg,
		Model:        mockmodel.New("conflict", mockmodel.Echo),
		DataDir:      t.TempDir(),
		PluginChange: change,
	}); !errors.Is(err, plugin.ErrConflict) {
		if cand != nil {
			cand.Close()
		}
		t.Fatalf("expected plugin.ErrConflict, got %v", err)
	}
	// Candidate was not committed; beta remains disabled in Manager.
	if rec, err := mgr.Inspect("beta"); err != nil || rec.Enabled {
		t.Fatalf("failed candidate mutated manager state: %+v %v", rec, err)
	}

	// Live runtime remains intact and its public status matches usable capabilities.
	snap := liveRT.Plugins()
	if len(snap.Components) != 2 || len(liveRT.Definitions()) != 1 {
		t.Fatalf("live runtime snapshot altered: comps=%+v defs=%+v", snap.Components, liveRT.Definitions())
	}
	idBetaSkill, _ := plugin.ParseComponentID("beta/skill/review")
	if st, ok := snap.Status(idBetaSkill); !ok || st.Enabled || st.Reason != plugin.ReasonPluginDisabled {
		t.Fatalf("live runtime beta status altered: %+v ok=%v", st, ok)
	}
	ch, err := liveRT.StartCommand(context.Background(), "ping", nil, agent.RunRequest{UserID: "u", SessionID: "s"})
	if err != nil {
		t.Fatalf("live runtime command failed after candidate errors: %v", err)
	}
	_ = collect(t, ch)
}

func TestPluginComponentToggleWithStagedUpgradeAndEndpointBinding(t *testing.T) {
	const (
		httpTok   = "joint-http-synthetic-token-1111"
		sseATok   = "joint-sse-a-synthetic-token-2222"
		sseBTok   = "joint-sse-b-synthetic-token-3333"
	)
	t.Setenv("JOINT_MCP_HTTP_TOK", httpTok)
	t.Setenv("JOINT_MCP_SSE_ALPHA_TOK", sseATok)
	t.Setenv("JOINT_MCP_SSE_BETA_TOK", sseBTok)

	httpA := newAuthStreamableServer(t, "http-A", httpTok, "")
	httpB := newAuthStreamableServer(t, "http-B", httpTok, "")
	sseAlphaA := newAuthSSEServer(t, "sse-alpha-A", "", "Bearer "+sseATok, "")
	sseAlphaB := newAuthSSEServer(t, "sse-alpha-B", "", "Bearer "+sseATok, "")
	sseBetaA := newAuthSSEServer(t, "sse-beta-A", "", "Bearer "+sseBTok, "")
	sseBetaB := newAuthSSEServer(t, "sse-beta-B", "", "Bearer "+sseBTok, "")

	root := t.TempDir()
	mgr, err := plugin.NewManager(filepath.Join(root, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	v1Src := filepath.Join(root, "bundle-v1")
	writeRichBundle(t, v1Src, "bundle", map[string]string{
		"rules/keep.md": "KEEP_RULE\n",
		".mcp.json": fmt.Sprintf(`{
			"mcpServers": {
				"alpha": {"url": %q, "headers": {"Authorization": "Bearer ${JOINT_MCP_SSE_ALPHA_TOK}"}},
				"beta":  {"url": %q, "headers": {"Authorization": "Bearer ${JOINT_MCP_SSE_BETA_TOK}"}}
			}
		}`, sseAlphaA.url, sseBetaA.url),
	})
	v1Rec, err := mgr.InstallLocal(v1Src)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Enable("bundle"); err != nil {
		t.Fatal(err)
	}

	makeCfg := func(httpEp, alphaEp, betaEp string, betaEnabled, strict bool) config.Config {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Plugins.Enabled = []string{"bundle"}
		cfg.Plugins.Components = map[string]bool{
			"bundle/mcp/alpha": true,
			"bundle/mcp/beta":  betaEnabled,
		}
		cfg.MCP.Strict = strict
		cfg.MCP.Servers = []config.MCPServerConfig{{
			Name:          "svc",
			Transport:     "streamable",
			URL:           httpEp,
			CredentialRef: "env:JOINT_MCP_HTTP_TOK",
			CredentialBinding: &config.MCPCredentialBinding{
				Server:        "svc",
				Transport:     "streamable",
				Endpoint:      httpEp,
				Scope:         "exact",
				CredentialRef: "env:JOINT_MCP_HTTP_TOK",
			},
		}}
		cfg.MCP.PluginEnvAllow = map[string][]string{
			"bundle/alpha": {"JOINT_MCP_SSE_ALPHA_TOK"},
			"bundle/beta":  {"JOINT_MCP_SSE_BETA_TOK"},
		}
		cfg.MCP.AllowPluginServers = config.PluginGrants{
			{
				Name: "bundle/alpha",
				CredentialBinding: &config.MCPCredentialBinding{
					Server:     "bundle/alpha",
					Transport:  "sse",
					Endpoint:   alphaEp,
					Scope:      "origin",
					HeaderRefs: map[string]string{"Authorization": "Bearer ${JOINT_MCP_SSE_ALPHA_TOK}"},
				},
			},
			{
				Name: "bundle/beta",
				CredentialBinding: &config.MCPCredentialBinding{
					Server:     "bundle/beta",
					Transport:  "sse",
					Endpoint:   betaEp,
					Scope:      "origin",
					HeaderRefs: map[string]string{"Authorization": "Bearer ${JOINT_MCP_SSE_BETA_TOK}"},
				},
			},
		}
		return cfg
	}

	// 1. Start with bundle/mcp/beta disabled: streamable HTTP svc + SSE alpha connect to A,
	// beta never dials sseBetaA, and disabling beta must NOT drop its endpoint grant or
	// allow credential-ref reuse via SetMCP (nor allow HTTP svc replacement without re-auth).
	cfgDisabled := makeCfg(httpA.url, sseAlphaA.url, sseBetaA.url, false, true)
	rt1, err := New(Options{
		Config:        &cfgDisabled,
		Model:         whoamiModel("svc"),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	})
	if err != nil {
		t.Fatalf("rt1 New failed: %v", err)
	}
	callWhoami(t, rt1, "svc", "http-A")
	if hits, _, _ := sseBetaA.snapshot(); hits != 0 {
		t.Fatalf("disabled SSE component dialed sseBetaA (%d hits)", hits)
	}
	idBeta, _ := plugin.ParseComponentID("bundle/mcp/beta")
	if st, ok := rt1.Plugins().Status(idBeta); !ok || st.Enabled || st.Reason != plugin.ReasonComponentDisabled {
		t.Fatalf("disabled SSE status = (%+v, %v)", st, ok)
	}
	// Reusing disabled plugin component's bound SSE credential ref without explicit binding is blocked.
	if err := rt1.SetMCP(context.Background(), mcp.Server{
		Name:      "hijack-sse",
		Transport: "sse",
		URL:       sseBetaB.url,
		Headers:   map[string]string{"Authorization": "Bearer ${JOINT_MCP_SSE_BETA_TOK}"},
		Enabled:   true,
	}); !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied reusing disabled component credential ref, got %v", err)
	}
	// Disabling HTTP svc and trying to retarget it to httpB without re-authorization is also blocked.
	if err := rt1.SetMCP(context.Background(), mcp.Server{
		Name:          "svc",
		Transport:     "streamable",
		URL:           httpB.url,
		CredentialRef: "env:JOINT_MCP_HTTP_TOK",
		Enabled:       false,
	}); !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied retargeting disabled HTTP server, got %v", err)
	}
	if hits, _, _ := sseBetaB.snapshot(); hits != 0 {
		t.Fatalf("sseBetaB received %d unauthorized hits", hits)
	}
	if hits, _, _ := httpB.snapshot(); hits != 0 {
		t.Fatalf("httpB received %d unauthorized hits", hits)
	}
	if err := rt1.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Restart with bundle/mcp/beta re-enabled: both HTTP svc and SSE beta connect to authorized A endpoints.
	cfgEnabledA := makeCfg(httpA.url, sseAlphaA.url, sseBetaA.url, true, true)
	rt2, err := New(Options{
		Config:        &cfgEnabledA,
		Model:         whoamiModel("beta"),
		DataDir:       t.TempDir(),
		PluginManager: mgr,
	})
	if err != nil {
		t.Fatalf("rt2 New failed: %v", err)
	}
	defer rt2.Close()
	callWhoami(t, rt2, "beta", "sse-beta-A")

	// 3. Staged upgrade (#24) retargets .mcp.json to sseAlphaB and sseBetaB while bundle is disabled.
	if err := mgr.Disable("bundle"); err != nil {
		t.Fatal(err)
	}
	v2Src := filepath.Join(root, "bundle-v2")
	writeRichBundle(t, v2Src, "bundle", map[string]string{
		"rules/keep.md": "KEEP_RULE_V2\n",
		".mcp.json": fmt.Sprintf(`{
			"mcpServers": {
				"alpha": {"url": %q, "headers": {"Authorization": "Bearer ${JOINT_MCP_SSE_ALPHA_TOK}"}},
				"beta":  {"url": %q, "headers": {"Authorization": "Bearer ${JOINT_MCP_SSE_BETA_TOK}"}}
			}
		}`, sseAlphaB.url, sseBetaB.url),
	})
	staged, err := mgr.PrepareUpdateLocal("bundle", v2Src, plugin.StageOptions{
		ExpectedFingerprint: v1Rec.Fingerprint,
	})
	if err != nil {
		t.Fatalf("PrepareUpdateLocal failed: %v", err)
	}
	defer staged.Discard()
	if _, err := staged.Commit(); err != nil {
		t.Fatalf("staged Commit failed: %v", err)
	}
	if rec, err := mgr.Inspect("bundle"); err != nil || rec.Enabled {
		t.Fatalf("staged upgrade should stay disabled: %+v %v", rec, err)
	}

	// 4. Candidate runtime enabling v2 with stale A bindings (despite plugins.components=true)
	// must fail without leaking credentials to sseAlphaB or sseBetaB, keeping rt2 intact.
	enableBundle := true
	candChange, err := mgr.PrepareChange("bundle", &enableBundle)
	if err != nil {
		t.Fatal(err)
	}
	if cand, err := New(Options{
		Config:       &cfgEnabledA,
		Model:        mockmodel.New("stale-bind", mockmodel.Echo),
		DataDir:      t.TempDir(),
		PluginChange: candChange,
	}); !errors.Is(err, agent.ErrPermissionDenied) {
		if cand != nil {
			cand.Close()
		}
		t.Fatalf("expected ErrPermissionDenied for retargeted plugin without re-authorization, got %v", err)
	}
	if hits, _, _ := sseAlphaB.snapshot(); hits != 0 {
		t.Fatalf("sseAlphaB received %d unauthorized hits", hits)
	}
	if hits, _, _ := sseBetaB.snapshot(); hits != 0 {
		t.Fatalf("sseBetaB received %d unauthorized hits", hits)
	}
	// Live rt2 remains healthy and bundle remains disabled in Manager.
	callWhoami(t, rt2, "beta", "sse-beta-A")
	if rec, err := mgr.Inspect("bundle"); err != nil || rec.Enabled {
		t.Fatalf("failed candidate mutated manager state: %+v %v", rec, err)
	}

	// Non-strict mode also blocks connections and reflects unauthorized status accurately.
	cfgNonStrict := makeCfg(httpA.url, sseAlphaA.url, sseBetaA.url, true, false)
	rtNonStrict, err := New(Options{
		Config:       &cfgNonStrict,
		Model:        mockmodel.New("nonstrict", mockmodel.Echo),
		DataDir:      t.TempDir(),
		PluginChange: candChange,
	})
	if err != nil {
		t.Fatalf("non-strict New failed: %v", err)
	}
	for _, rawID := range []string{"bundle/mcp/alpha", "bundle/mcp/beta"} {
		id, _ := plugin.ParseComponentID(rawID)
		if st, ok := rtNonStrict.Plugins().Status(id); !ok || st.Enabled || st.Reason != plugin.ReasonUnauthorizedMCP {
			t.Fatalf("non-strict status %s = (%+v, %v)", rawID, st, ok)
		}
	}
	if hits, _, _ := sseAlphaB.snapshot(); hits != 0 {
		t.Fatalf("sseAlphaB leaked in non-strict mode (%d hits)", hits)
	}
	if hits, _, _ := sseBetaB.snapshot(); hits != 0 {
		t.Fatalf("sseBetaB leaked in non-strict mode (%d hits)", hits)
	}
	if err := rtNonStrict.Close(); err != nil {
		t.Fatal(err)
	}

	// 5. Explicit re-authorization to httpB, sseAlphaB, and sseBetaB succeeds and commits cleanly.
	cfgReauthB := makeCfg(httpB.url, sseAlphaB.url, sseBetaB.url, true, true)
	rt3, err := New(Options{
		Config:       &cfgReauthB,
		Model:        whoamiModel("alpha"),
		DataDir:      t.TempDir(),
		PluginChange: candChange,
	})
	if err != nil {
		t.Fatalf("re-authorized candidate New failed: %v", err)
	}
	defer rt3.Close()
	if _, err := candChange.Commit(); err != nil {
		t.Fatalf("candChange.Commit failed: %v", err)
	}
	callWhoami(t, rt3, "alpha", "sse-alpha-B")
	if hits, _, _ := httpB.snapshot(); hits == 0 {
		t.Fatal("re-authorized httpB was not connected")
	}
	if hits, _, _ := sseBetaB.snapshot(); hits == 0 {
		t.Fatal("re-authorized sseBetaB was not connected")
	}
}
