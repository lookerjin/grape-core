package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lookerjin/grape-core/agent"
)

func TestLoadMergePriorityAndExplicitFalse(t *testing.T) {
	dir := t.TempDir()
	user := filepath.Join(dir, "user.yaml")
	workspace := filepath.Join(dir, "workspace.yaml")
	if err := os.WriteFile(user, []byte(`
model:
  name: user-model
  timeout: 10s
memory:
  enabled: true
context:
  max_llm_calls: 4
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(workspace, []byte(`
model:
  timeout: 2s
workspace:
  permission: workspace_write
memory:
  enabled: false
`), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(user, workspace)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Model.Name != "user-model" {
		t.Fatalf("name %q", cfg.Model.Name)
	}
	if cfg.Model.Timeout != "2s" {
		t.Fatalf("timeout %q", cfg.Model.Timeout)
	}
	if cfg.Workspace.Permission != "workspace_write" {
		t.Fatalf("permission %q", cfg.Workspace.Permission)
	}
	if cfg.Memory.Enabled {
		t.Fatal("explicit false was lost")
	}
	if cfg.Context.MaxLLMCalls == nil || *cfg.Context.MaxLLMCalls != 4 {
		t.Fatalf("max calls %v", cfg.Context.MaxLLMCalls)
	}
	if cfg.Evolution.Enabled {
		t.Fatal("evolution defaulted on")
	}
	if !cfg.KnowledgeOnly() {
		t.Fatal("knowledge only default")
	}
	if cfg.Runtime.Provider != "trpc" {
		t.Fatalf("provider %q", cfg.Runtime.Provider)
	}
}

func TestLoadExpandsEnv(t *testing.T) {
	t.Setenv("MODEL_BASE_URL", "http://127.0.0.1:9/v1")
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(path, []byte("model:\n  base_url: ${MODEL_BASE_URL}\n  name: ${MISSING:-demo}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Model.BaseURL != "http://127.0.0.1:9/v1" {
		t.Fatalf("base %q", cfg.Model.BaseURL)
	}
	if cfg.Model.Name != "demo" {
		t.Fatalf("name %q", cfg.Model.Name)
	}
}

func TestLoadUnknownField(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(path, []byte("model:\n  not_a_field: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil || !agent.AsKind(err, agent.ErrInvalidConfig) {
		t.Fatalf("err=%v", err)
	}
}

func TestLoadRejectsRawHeaderSecret(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	body := "mcp:\n  servers:\n    - name: demo\n      headers:\n        Authorization: sk-secret\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil || !agent.AsKind(err, agent.ErrInvalidConfig) {
		t.Fatalf("err=%v", err)
	}
}

func TestRedactedYAMLRemovesKeyMaterial(t *testing.T) {
	t.Setenv("MODEL_API_KEY", "sk-test-secret-value")
	cfg := Default()
	cfg.Model.APIKeyEnv = "MODEL_API_KEY"
	cfg.Model.BaseURL = "http://example.test/?key=sk-test-secret-value"
	cfg.MCP.Servers = []MCPServerConfig{{
		Name:    "demo",
		Headers: map[string]string{"Authorization": "env:MODEL_API_KEY"},
	}}
	out := cfg.RedactedYAML()
	if strings.Contains(out, "sk-test-secret-value") {
		t.Fatalf("secret leaked: %s", out)
	}
	if strings.Contains(out, "env:MODEL_API_KEY") && !strings.Contains(out, "***") {
		t.Fatalf("header not masked: %s", out)
	}
}

func TestValidateExternalBackendRequired(t *testing.T) {
	cfg := Default()
	cfg.Sandbox.Mode = "external"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error")
	}
}

func TestDefaultMemoryAndEvolutionOff(t *testing.T) {
	cfg := Default()
	if cfg.Memory.Enabled || cfg.Evolution.Enabled {
		t.Fatalf("%+v", cfg)
	}
}

func TestNilBudgetDefaultsAndExplicitZeroStaysUnlimited(t *testing.T) {
	cfg := Default()
	if cfg.Context.MaxLLMCalls == nil || *cfg.Context.MaxLLMCalls != 128 {
		t.Fatalf("llm default %v", cfg.Context.MaxLLMCalls)
	}
	if cfg.Context.MaxToolIterations == nil || *cfg.Context.MaxToolIterations != 64 {
		t.Fatalf("tool default %v", cfg.Context.MaxToolIterations)
	}
	if cfg.Context.TotalMaxLLMCalls == nil || *cfg.Context.TotalMaxLLMCalls != 128 {
		t.Fatalf("total llm %v", cfg.Context.TotalMaxLLMCalls)
	}
	if cfg.Context.TotalMaxToolIterations == nil || *cfg.Context.TotalMaxToolIterations != 64 {
		t.Fatalf("total tools %v", cfg.Context.TotalMaxToolIterations)
	}
	if cfg.Context.MaxToolCalls != nil {
		t.Fatalf("tool calls default %v", cfg.Context.MaxToolCalls)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	body := "context:\n  max_llm_calls: 0\n  max_tool_iterations: 0\n  total_max_llm_calls: 0\n  total_max_tool_iterations: 0\n  max_tool_calls: 0\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []*int{
		loaded.Context.MaxLLMCalls,
		loaded.Context.MaxToolIterations,
		loaded.Context.TotalMaxLLMCalls,
		loaded.Context.TotalMaxToolIterations,
		loaded.Context.MaxToolCalls,
	} {
		if p == nil || *p != 0 {
			t.Fatalf("explicit zero became %v", p)
		}
	}
}

func TestSessionSummaryConfigDefaultsAndValidation(t *testing.T) {
	cfg := Default()
	if cfg.Context.Summary.Enabled {
		t.Fatal("summary should default off")
	}
	if cfg.Context.Summary.KeepRecentTurns == nil || *cfg.Context.Summary.KeepRecentTurns != 1 {
		t.Fatalf("keep_recent_turns default=%v", cfg.Context.Summary.KeepRecentTurns)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "summary.yaml")
	body := `
context:
  summary:
    enabled: true
    keep_recent_turns: 0
    max_words: 120
    prompt: "Keep under {max_summary_words} words:\n{conversation_text}"
    system_prompt: "Be concise."
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !loaded.Context.Summary.Enabled || loaded.Context.Summary.KeepRecentTurns == nil || *loaded.Context.Summary.KeepRecentTurns != 0 || loaded.Context.Summary.MaxWords != 120 {
		t.Fatalf("loaded=%+v", loaded.Context.Summary)
	}

	cases := []struct {
		name string
		mod  func(*Config)
	}{
		{"negative keep_recent_turns", func(c *Config) { c.Context.Summary.KeepRecentTurns = Int(-1) }},
		{"negative max_words", func(c *Config) { c.Context.Summary.MaxWords = -1 }},
		{"prompt missing conversation_text", func(c *Config) { c.Context.Summary.Prompt = "Summarize this." }},
		{"system_prompt has conversation_text", func(c *Config) { c.Context.Summary.SystemPrompt = "{conversation_text}" }},
		{"system_prompt has previous_summary", func(c *Config) { c.Context.Summary.SystemPrompt = "{previous_summary}" }},
		{"max_words with custom prompt missing placeholder", func(c *Config) {
			c.Context.Summary.MaxWords = 50
			c.Context.Summary.Prompt = "{conversation_text}"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			tc.mod(&c)
			err := c.Validate()
			if err == nil || !agent.AsKind(err, agent.ErrInvalidConfig) {
				t.Fatalf("expected invalid config error, got %v", err)
			}
		})
	}
}
