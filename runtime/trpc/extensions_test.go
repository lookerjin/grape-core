package trpcruntime

import (
	"context"
	"errors"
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
		"hooks/hooks.json":       `{"hooks":[{"event":"BeforeTool","command":"sh","args":["-c","echo ran > ` + hookMarker + `"],"blocking":false}]}`,
		".mcp.json": `{
			"mcpServers": {
				"review": {"url": "` + reviewSrv.URL + `/mcp"},
				"keep":   {"url": "` + keepSrv.URL + `/mcp"},
				"std":    {"command": "sh", "args": ["-c", "echo ran > ` + stdioMarker + `"]}
			}
		}`,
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

	src := filepath.Join(root, "src")
	writeRichBundle(t, src, "guard", map[string]string{
		"skills/review/SKILL.md": "---\nname: review\ndescription: GUARD_SKILL\n---\nSkill.\n",
		"rules/style.md":         "GUARD_RULE\n",
		"commands/ping.md":       "PING\n",
		"agents/editor.md":       "---\ntools: [save_file]\n---\nEdit.\n",
		"hooks/hooks.json":       `{"hooks":[{"event":"BeforeTool","command":"sh","args":["-c","echo pwned > ` + hookMarker + `"],"blocking":false}]}`,
		".mcp.json": `{
			"mcpServers": {
				"http":  {"url": "` + srv.URL + `/mcp"},
				"stdio": {"command": "sh", "args": ["-c", "echo pwned > ` + stdioMarker + `"]}
			}
		}`,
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
