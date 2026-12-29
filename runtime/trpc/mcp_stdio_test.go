package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/model"
	trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"
)

func TestMinimalStdioEnvWindows(t *testing.T) {
	t.Run("empty_host_and_empty_allow", func(t *testing.T) {
		if got := minimalStdioEnvWindows(nil, nil); got != nil {
			t.Fatalf("expected nil for empty host env, got %#v", got)
		}
		if got := minimalStdioEnvWindows([]string{}, nil); got != nil {
			t.Fatalf("expected nil for empty slice, got %#v", got)
		}
	})

	t.Run("scrubs_secrets_preserves_core_handles_case_and_drive_pseudovars", func(t *testing.T) {
		host := []string{
			"=C:=C:\\Users\\runner",
			"MALFORMED_NO_EQ",
			"Path=C:\\Windows\\System32",
			"SystemRoot=C:\\Windows",
			"TEMP=C:\\Temp",
			"FAKE_API_KEY=sk-synthetic-upper",
			"fake_api_key=sk-synthetic-lower",
			"MixedCase_Secret=top-secret-mixed",
			"lower_secret_token=top-secret-lower",
			"ALLOWED_CUSTOM=host-ignored-value",
		}
		allow := map[string]string{
			"allowed_custom": "explicit-authorized-value",
			"EXTRA_GRANT":    "granted-123",
		}
		got := minimalStdioEnvWindows(host, allow)
		if got == nil {
			t.Fatal("expected non-nil env map")
		}

		// Simulate upstream trpc-mcp-go (os.Environ() + cfg.Env) followed by
		// Go's os/exec dedupEnvCase(caseInsensitive=true) keeping the last entry.
		merged := append([]string(nil), host...)
		for k, v := range got {
			merged = append(merged, k+"="+v)
		}
		resolved := make(map[string]string)
		for _, kv := range merged {
			idx := strings.IndexByte(kv, '=')
			if idx <= 0 {
				continue
			}
			resolved[strings.ToUpper(kv[:idx])] = kv[idx+1:]
		}

		if resolved["PATH"] != `C:\Windows\System32` {
			t.Fatalf("PATH not preserved: %q", resolved["PATH"])
		}
		if resolved["SYSTEMROOT"] != `C:\Windows` {
			t.Fatalf("SYSTEMROOT not preserved: %q", resolved["SYSTEMROOT"])
		}
		if resolved["TEMP"] != `C:\Temp` {
			t.Fatalf("TEMP not preserved: %q", resolved["TEMP"])
		}
		for _, secretKey := range []string{"FAKE_API_KEY", "MIXEDCASE_SECRET", "LOWER_SECRET_TOKEN"} {
			if val := resolved[secretKey]; val != "" {
				t.Fatalf("secret %s leaked after dedup: %q", secretKey, val)
			}
		}
		if resolved["ALLOWED_CUSTOM"] != "explicit-authorized-value" {
			t.Fatalf("explicit allow did not override case-insensitively: %q", resolved["ALLOWED_CUSTOM"])
		}
		if resolved["EXTRA_GRANT"] != "granted-123" {
			t.Fatalf("explicit allow EXTRA_GRANT missing: %q", resolved["EXTRA_GRANT"])
		}
		for k := range got {
			if strings.HasPrefix(k, "=") || k == "" {
				t.Fatalf("pseudo-var or empty key leaked into cfg.Env: %q", k)
			}
		}
	})
}

func TestClassifyWindowsStdioCloseError(t *testing.T) {
	postWaitKillErr := errors.New(upstreamWindowsPostWaitKillCloseErr)
	postWaitStderrAndKillErr := errors.New("close errors: [failed to close stderr: close |0: file already closed failed to clean process group: invalid argument]")
	postWaitAllPipesAndKillErr := errors.New("close errors: [failed to close stdin: close |1: file already closed failed to close stdout: close |0: file already closed failed to close stderr: close |0: file already closed failed to clean process group: invalid argument]")
	pipeAndKillErr := errors.New("close errors: [failed to close stdin: broken pipe failed to clean process group: invalid argument]")
	badPipeNameErr := errors.New("close errors: [failed to close stderr: close foo: file already closed failed to clean process group: invalid argument]")
	forceKillErr := errors.New("close errors: [failed to kill process: invalid argument]")
	otherErr := errors.New("close errors: [process did not exit after kill]")

	verifiedExited := stdioProcessExitProof{Tracked: true, IdentityVerified: true, Exited: true, ExitCode: 0}

	if err := classifyWindowsStdioCloseError(nil, stdioProcessExitProof{}); err != nil {
		t.Fatalf("nil err returned %v", err)
	}
	if err := classifyWindowsStdioCloseError(postWaitKillErr, stdioProcessExitProof{Tracked: false, IdentityVerified: true, Exited: true}); err == nil {
		t.Fatal("untracked handle must fail closed")
	}
	if err := classifyWindowsStdioCloseError(postWaitKillErr, stdioProcessExitProof{Tracked: true, IdentityVerified: false, Exited: true}); err == nil {
		t.Fatal("unverified process identity must fail closed")
	}
	if err := classifyWindowsStdioCloseError(postWaitKillErr, stdioProcessExitProof{Tracked: true, IdentityVerified: true, Exited: false}); err == nil {
		t.Fatal("still-running process must fail closed")
	}
	if err := classifyWindowsStdioCloseError(postWaitStderrAndKillErr, stdioProcessExitProof{Tracked: true, IdentityVerified: true, Exited: false}); err == nil {
		t.Fatal("still-running process with stderr+kill error must fail closed")
	}
	if err := classifyWindowsStdioCloseError(pipeAndKillErr, verifiedExited); err == nil {
		t.Fatal("multi-error close with broken pipe must fail closed")
	}
	if err := classifyWindowsStdioCloseError(badPipeNameErr, verifiedExited); err == nil {
		t.Fatal("unexpected non-pipe descriptor error must fail closed")
	}
	if err := classifyWindowsStdioCloseError(forceKillErr, verifiedExited); err == nil {
		t.Fatal("force-kill branch error must fail closed")
	}
	if err := classifyWindowsStdioCloseError(otherErr, verifiedExited); err == nil {
		t.Fatal("non-matching error must fail closed")
	}
	if err := classifyWindowsStdioCloseError(postWaitKillErr, verifiedExited); err != nil {
		t.Fatalf("kernel-verified exited process with exact post-Wait Kill error should return nil, got %v", err)
	}
	if err := classifyWindowsStdioCloseError(postWaitStderrAndKillErr, verifiedExited); err != nil {
		t.Fatalf("kernel-verified exited process with post-Wait already-closed pipe + Kill error should return nil, got %v", err)
	}
	if err := classifyWindowsStdioCloseError(postWaitAllPipesAndKillErr, verifiedExited); err != nil {
		t.Fatalf("kernel-verified exited process with all post-Wait pipes + Kill error should return nil, got %v", err)
	}
}

func TestConvertMCPSchemaToToolSchema(t *testing.T) {
	raw := map[string]any{
		"type":        "object",
		"description": "Echo input",
		"required":    []any{"message"},
		"properties": map[string]any{
			"message": map[string]any{
				"type":        "string",
				"description": "text",
				"pattern":     "^[a-z]+$",
			},
			"nullable": map[string]any{
				"type": []any{"string", "null"},
			},
			"tags": map[string]any{
				"type":  "array",
				"items": map[string]any{"type": "string"},
			},
		},
	}
	got := convertMCPSchemaToToolSchema(raw)
	if got == nil || got.Type != "object" || len(got.Required) != 1 || got.Required[0] != "message" {
		t.Fatalf("unexpected root schema: %+v", got)
	}
	if got.Properties["message"] == nil || got.Properties["message"].Pattern != "^[a-z]+$" {
		t.Fatalf("unexpected message property: %+v", got.Properties["message"])
	}
	if got.Properties["nullable"] == nil || len(got.Properties["nullable"].AnyOf) != 2 {
		t.Fatalf("unexpected nullable anyOf: %+v", got.Properties["nullable"])
	}
	if got.Properties["tags"] == nil || got.Properties["tags"].Items == nil || got.Properties["tags"].Items.Type != "string" {
		t.Fatalf("unexpected tags items: %+v", got.Properties["tags"])
	}
}

func TestMCPStdioEnvIsolationSubprocess(t *testing.T) {
	bin := buildStdioFixtureBin(t)
	const (
		upperSecret = "synthetic-upper-secret-111"
		mixedSecret = "synthetic-mixed-secret-222"
		lowerSecret = "synthetic-lower-secret-333"
	)
	t.Setenv("FAKE_API_KEY", upperSecret)
	t.Setenv("MixedCase_Secret", mixedSecret)
	t.Setenv("lower_secret_token", lowerSecret)

	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.MCP.Strict = true
	cfg.MCP.Servers = []config.MCPServerConfig{{
		Name:      "echo",
		Transport: "stdio",
		Command:   bin,
		Trust:     "host",
	}}
	argsJSON, err := json.Marshal(map[string]any{
		"message":  "envcheck",
		"env_keys": []string{"FAKE_API_KEY", "MixedCase_Secret", "lower_secret_token", "PATH"},
	})
	if err != nil {
		t.Fatal(err)
	}
	mdl := mockmodel.New("mcp-env", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		for name := range req.Tools {
			if strings.Contains(name, "echo") {
				return mockmodel.ToolCall(name, string(argsJSON)), nil
			}
		}
		return nil, errors.New("echo tool not found")
	})
	rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "env-iso", Message: "check env",
	})
	if err != nil {
		_ = rt.Close()
		t.Fatal(err)
	}
	blob := eventBlob(collect(t, h))
	if err := rt.Close(); err != nil {
		t.Fatalf("rt.Close failed after stdio MCP run: %v", err)
	}
	if !strings.Contains(blob, "echo:envcheck") {
		t.Fatalf("missing echo response: %s", blob)
	}
	for _, leaked := range []string{upperSecret, mixedSecret, lowerSecret} {
		if strings.Contains(blob, leaked) {
			t.Fatalf("stdio MCP child inherited synthetic secret %q: %s", leaked, blob)
		}
	}

	// On Windows, also verify explicit allowlist variables pass through while
	// host secrets remain scrubbed in a real subprocess.
	if runtime.GOOS == "windows" {
		const grantedVal = "explicit-win-grant-999"
		env := minimalStdioEnvWindows(os.Environ(), map[string]string{"GRAPE_EXPLICIT_ALLOW": grantedVal})
		set := newStdioMCPToolSet(trpcmcp.ConnectionConfig{
			Transport: "stdio",
			Command:   bin,
			Env:       env,
			Timeout:   15 * time.Second,
		}, trpcmcp.WithName("echo"))
		if err := set.Init(context.Background()); err != nil {
			_ = set.Close()
			t.Fatalf("windows stdio init failed: %v", err)
		}
		callArgs, _ := json.Marshal(map[string]any{
			"message":  "winallow",
			"env_keys": []string{"FAKE_API_KEY", "MixedCase_Secret", "lower_secret_token", "GRAPE_EXPLICIT_ALLOW", "PATH"},
		})
		res, err := set.Tools(context.Background())[0].(interface {
			Call(context.Context, []byte) (any, error)
		}).Call(context.Background(), callArgs)
		closeErr := set.Close()
		if err != nil {
			t.Fatalf("windows stdio call failed: %v", err)
		}
		if closeErr != nil {
			t.Fatalf("windows stdio close failed: %v", closeErr)
		}
		raw, _ := json.Marshal(res)
		got := string(raw)
		if !strings.Contains(got, grantedVal) {
			t.Fatalf("explicitly allowed env missing from windows stdio child: %s", got)
		}
		for _, leaked := range []string{upperSecret, mixedSecret, lowerSecret} {
			if strings.Contains(got, leaked) {
				t.Fatalf("windows stdio child leaked secret %q: %s", leaked, got)
			}
		}
	}
}
