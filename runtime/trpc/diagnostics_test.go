package trpcruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/mcp"
	a2alog "trpc.group/trpc-go/trpc-a2a-go/log"
	trpclog "trpc.group/trpc-go/trpc-agent-go/log"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

const (
	diagnosticsHelperCaseEnv   = "GRAPE_DIAGNOSTICS_HELPER_CASE"
	diagnosticsHelperMCPBinEnv = "GRAPE_DIAGNOSTICS_HELPER_MCP_BIN"
)

type hostJSONRecord struct {
	Type       string `json:"type"`
	Status     string `json:"status,omitempty"`
	Reply      string `json:"reply,omitempty"`
	ToolEchoed bool   `json:"tool_echoed,omitempty"`
	HasError   bool   `json:"has_error,omitempty"`
	Stage      string `json:"stage,omitempty"`
	Reason     string `json:"reason,omitempty"`
	HTTPStatus int    `json:"http_status,omitempty"`
}

func runDiagnosticsSubprocess(t *testing.T, caseName string, extraEnv ...string) (stdout, stderr string, exitCode int, err error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDiagnosticsHelperProcess$")
	env := append(os.Environ(), diagnosticsHelperCaseEnv+"="+caseName)
	env = append(env, extraEnv...)
	cmd.Env = env
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err = cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return outBuf.String(), errBuf.String(), exitCode, err
}

func buildStdioMCPFixture(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "mcpstdio")
	build := exec.Command("go", "build", "-o", bin, "./testdata/mcpstdio")
	build.Dir = moduleRoot(t)
	build.Env = append(os.Environ(), "CGO_ENABLED=1", "GOTOOLCHAIN=local")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mcpstdio fixture: %v\n%s", err, out)
	}
	return bin
}

func TestDiagnosticsQuietIsolatedStreams(t *testing.T) {
	bin := buildStdioMCPFixture(t)
	stdout, stderr, exitCode, err := runDiagnosticsSubprocess(t, "quiet_streams", diagnosticsHelperMCPBinEnv+"="+bin)
	if err != nil || exitCode != 0 {
		t.Fatalf("quiet_streams failed: exit=%d err=%v\nstdout:\n%s\nstderr:\n%s", exitCode, err, stdout, stderr)
	}
	if stderr != "" {
		t.Fatalf("expected empty stderr in quiet mode, got:\n%s", stderr)
	}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected exactly 2 host JSON lines on stdout, got %d:\n%s", len(lines), stdout)
	}
	var records []hostJSONRecord
	for i, line := range lines {
		var rec hostJSONRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line %d is not valid host JSON (%v): %q", i, err, line)
		}
		records = append(records, rec)
	}
	if records[0].Type != "host_start" || records[1].Type != "host_run_completed" || records[1].Status != "completed" || !records[1].ToolEchoed || records[1].Reply != "host-visible-reply" {
		t.Fatalf("unexpected host JSON records: %+v", records)
	}
	for _, marker := range []string{"DIAG-DEFAULT", "DIAG-CTX", "DIAG-A2A", "DIAG-MCP", "Started stdio process"} {
		if strings.Contains(stdout, marker) || strings.Contains(stderr, marker) {
			t.Fatalf("SDK diagnostic marker %q leaked: stdout=%q stderr=%q", marker, stdout, stderr)
		}
	}
}

func TestDiagnosticsDefaultPreservesUpstreamBehavior(t *testing.T) {
	bin := buildStdioMCPFixture(t)
	for _, caseName := range []string{"default_unconfigured", "default_explicit"} {
		t.Run(caseName, func(t *testing.T) {
			stdout, stderr, exitCode, err := runDiagnosticsSubprocess(t, caseName, diagnosticsHelperMCPBinEnv+"="+bin)
			if err != nil || exitCode != 0 {
				t.Fatalf("%s failed: exit=%d err=%v\nstdout:\n%s\nstderr:\n%s", caseName, exitCode, err, stdout, stderr)
			}
			for _, want := range []string{"DIAG-DEFAULT-CTRL", "DIAG-CTX-CTRL", "DIAG-A2A-CTRL"} {
				if !strings.Contains(stdout, want) {
					t.Fatalf("%s missing expected upstream stdout diagnostic %q:\nstdout:\n%s\nstderr:\n%s", caseName, want, stdout, stderr)
				}
			}
			for _, want := range []string{"DIAG-MCP-CTRL", "Started stdio process"} {
				if !strings.Contains(stderr, want) {
					t.Fatalf("%s missing expected upstream stderr diagnostic %q:\nstdout:\n%s\nstderr:\n%s", caseName, want, stdout, stderr)
				}
			}
		})
	}
}

func TestDiagnosticsQuietSensitiveMarkersAndBusinessErrors(t *testing.T) {
	stdout, stderr, exitCode, err := runDiagnosticsSubprocess(t, "quiet_redaction_and_errors")
	if err != nil || exitCode != 0 {
		t.Fatalf("quiet_redaction_and_errors failed: exit=%d err=%v\nstdout:\n%s\nstderr:\n%s", exitCode, err, stdout, stderr)
	}
	if stderr != "" {
		t.Fatalf("expected empty stderr in quiet mode, got:\n%s", stderr)
	}
	forbidden := []string{
		"SYNTH-CRED-TOKEN-9911",
		"SYNTH-PROMPT-SECRET-9922",
		"SYNTH-REPLY-SECRET-9933",
		"SYNTH-TOOL-PAYLOAD-9944",
		"SYNTH-UNAUDITED-ERR-BODY-9955",
	}
	assertNoSensitiveLeak(t, "stdout", stdout, forbidden...)
	assertNoSensitiveLeak(t, "stderr", stderr, forbidden...)

	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 host JSON summary lines, got %d:\n%s", len(lines), stdout)
	}
	var got []hostJSONRecord
	for i, line := range lines {
		var rec hostJSONRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout line %d invalid JSON (%v): %q", i, err, line)
		}
		got = append(got, rec)
	}
	if got[0].Type != "normal_run" || got[0].Status != "completed" || !got[0].ToolEchoed {
		t.Fatalf("unexpected normal_run record: %+v", got[0])
	}
	if got[1].Type != "model_error_run" || got[1].Status != "failed" || !got[1].HasError {
		t.Fatalf("unexpected model_error_run record: %+v", got[1])
	}
	if got[2].Type != "tool_error_run" || !got[2].HasError {
		t.Fatalf("unexpected tool_error_run record: %+v", got[2])
	}
	if got[3].Type != "mcp_startup_error" || !got[3].HasError || got[3].Stage != string(mcp.StageInitialize) || got[3].Reason != string(mcp.ReasonAuthFailed) || got[3].HTTPStatus != http.StatusUnauthorized {
		t.Fatalf("unexpected mcp_startup_error record: %+v", got[3])
	}
}

func TestDiagnosticsQuietPreservesFatalSemantics(t *testing.T) {
	for _, caseName := range []string{"fatal_trpc", "fatal_trpc_context", "fatal_a2a", "fatal_mcp"} {
		t.Run(caseName, func(t *testing.T) {
			stdout, stderr, exitCode, err := runDiagnosticsSubprocess(t, caseName)
			if err == nil || exitCode != 1 {
				t.Fatalf("%s expected exit code 1, got exit=%d err=%v\nstdout:\n%s\nstderr:\n%s", caseName, exitCode, err, stdout, stderr)
			}
			if stdout != "" || stderr != "" {
				t.Fatalf("%s expected zero console output on fatal in quiet mode, got stdout=%q stderr=%q", caseName, stdout, stderr)
			}
		})
	}
}

func TestDiagnosticsPolicyLifecycleAndConflicts(t *testing.T) {
	cases := []struct {
		name           string
		wantEmptyOut   bool
		wantEmptyErr   bool
		wantOutContain string
		wantErrContain string
	}{
		{name: "idempotent_and_conflict_quiet", wantEmptyOut: true, wantEmptyErr: true},
		{name: "idempotent_and_conflict_default", wantOutContain: "DEFAULT-STILL-ACTIVE", wantErrContain: "MCP-DEFAULT-STILL-ACTIVE"},
		{name: "after_new_locks_default", wantOutContain: "AFTER-NEW-DEFAULT", wantErrContain: "AFTER-NEW-MCP"},
		{name: "after_failed_new_locks_default", wantOutContain: "AFTER-FAILED-NEW-DEFAULT", wantErrContain: "AFTER-FAILED-NEW-MCP"},
		{name: "quiet_multi_runtime_concurrent_and_failures", wantEmptyOut: true, wantEmptyErr: true},
		{name: "default_http_mcp_discard_preserved", wantEmptyOut: true, wantEmptyErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, exitCode, err := runDiagnosticsSubprocess(t, tc.name)
			if err != nil || exitCode != 0 {
				t.Fatalf("%s failed: exit=%d err=%v\nstdout:\n%s\nstderr:\n%s", tc.name, exitCode, err, stdout, stderr)
			}
			if tc.name == "default_http_mcp_discard_preserved" {
				assertNoSensitiveLeak(t, "stdout", stdout, "SYNTH-HTTP-CRED-4411", "SYNTH-HTTP-UNAUDITED-BODY-4422")
				assertNoSensitiveLeak(t, "stderr", stderr, "SYNTH-HTTP-CRED-4411", "SYNTH-HTTP-UNAUDITED-BODY-4422")
			}
			if tc.wantEmptyOut && stdout != "" {
				t.Fatalf("%s expected empty stdout, got:\n%s", tc.name, stdout)
			}
			if tc.wantEmptyErr && stderr != "" {
				t.Fatalf("%s expected empty stderr, got:\n%s", tc.name, stderr)
			}
			if tc.wantOutContain != "" && !strings.Contains(stdout, tc.wantOutContain) {
				t.Fatalf("%s missing %q in stdout:\n%s", tc.name, tc.wantOutContain, stdout)
			}
			if tc.wantErrContain != "" && !strings.Contains(stderr, tc.wantErrContain) {
				t.Fatalf("%s missing %q in stderr:\n%s", tc.name, tc.wantErrContain, stderr)
			}
		})
	}
}

func TestDiagnosticsHelperProcess(t *testing.T) {
	caseName := os.Getenv(diagnosticsHelperCaseEnv)
	if caseName == "" {
		return
	}
	if err := runDiagnosticsHelperCase(t, caseName); err != nil {
		fmt.Fprintf(os.Stderr, "helper %s failed: %v\n", caseName, err)
		os.Exit(2)
	}
	os.Exit(0)
}

func writeHostJSON(rec hostJSONRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, string(raw))
	return err
}

func emitAllFourSDKPaths(ctx context.Context, prefix string) {
	trpclog.Debug(prefix + "-DEFAULT-DEBUG")
	trpclog.Info(prefix + "-DEFAULT-INFO")
	trpclog.Warnf("%s-DEFAULT-WARN", prefix)
	trpclog.Error(prefix + "-DEFAULT-ERROR")
	trpclog.Tracef("%s-DEFAULT-TRACE", prefix)

	trpclog.DebugContext(ctx, prefix+"-CTX-DEBUG")
	trpclog.InfoContext(ctx, prefix+"-CTX-INFO")
	trpclog.WarnfContext(ctx, "%s-CTX-WARN", prefix)
	trpclog.ErrorContext(ctx, prefix+"-CTX-ERROR")
	trpclog.TracefContext(ctx, "%s-CTX-TRACE", prefix)

	a2alog.Debug(prefix + "-A2A-DEBUG")
	a2alog.Info(prefix + "-A2A-INFO")
	a2alog.Warnf("%s-A2A-WARN", prefix)
	a2alog.Error(prefix + "-A2A-ERROR")

	mcpLogger := mcpclient.GetDefaultLogger()
	mcpLogger.Debug(prefix + "-MCP-DEBUG")
	mcpLogger.Info(prefix + "-MCP-INFO")
	mcpLogger.Warnf("%s-MCP-WARN", prefix)
	mcpLogger.Error(prefix + "-MCP-ERROR")
}

func runStdioMCPEchoRuntime(t *testing.T, bin string, reply string) (status string, echoed bool, err error) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.MCP.Servers = []config.MCPServerConfig{{
		Name:      "echo",
		Transport: "stdio",
		Command:   bin,
		Trust:     "host",
	}}
	mdl := mockmodel.New("diag-mcp", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage(reply)}}}, nil
		}
		name := "echo_echo"
		if req != nil {
			for toolName := range req.Tools {
				if strings.Contains(toolName, "echo") {
					name = toolName
					break
				}
			}
		}
		return &model.Response{Choices: []model.Choice{{
			Message: model.Message{
				Role: model.RoleAssistant,
				ToolCalls: []model.ToolCall{{
					ID:   "call-diag-mcp",
					Type: "function",
					Function: model.FunctionDefinitionParam{
						Name:      name,
						Arguments: []byte(`{"message":"diag-ping"}`),
					},
				}},
			},
		}}}, nil
	})
	rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
	if err != nil {
		return "", false, err
	}
	defer rt.Close()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "diag-mcp", Message: "ping mcp",
	})
	if err != nil {
		return "", false, err
	}
	var blob strings.Builder
	for evt := range h.Events() {
		blob.Write(evt.Payload)
	}
	return h.Status().Status, strings.Contains(blob.String(), "echo:diag-ping"), nil
}

func runDiagnosticsHelperCase(t *testing.T, caseName string) error {
	ctx := context.Background()
	switch caseName {
	case "quiet_streams":
		origStdout, origStderr := os.Stdout, os.Stderr
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		if os.Stdout != origStdout || os.Stderr != origStderr {
			return errors.New("ConfigureDiagnostics must not redirect os.Stdout or os.Stderr")
		}
		trpclog.SetTraceEnabled(true)
		if err := writeHostJSON(hostJSONRecord{Type: "host_start"}); err != nil {
			return err
		}
		emitAllFourSDKPaths(ctx, "DIAG")
		status, echoed, err := runStdioMCPEchoRuntime(t, os.Getenv(diagnosticsHelperMCPBinEnv), "host-visible-reply")
		if err != nil {
			return err
		}
		emitAllFourSDKPaths(ctx, "DIAG-AFTER")
		return writeHostJSON(hostJSONRecord{
			Type:       "host_run_completed",
			Status:     status,
			Reply:      "host-visible-reply",
			ToolEchoed: echoed,
		})

	case "default_unconfigured", "default_explicit":
		if caseName == "default_explicit" {
			if err := ConfigureDiagnostics(DiagnosticsDefault); err != nil {
				return err
			}
		}
		emitAllFourSDKPaths(ctx, "DIAG")
		trpclog.Info("DIAG-DEFAULT-CTRL")
		trpclog.InfoContext(ctx, "DIAG-CTX-CTRL")
		a2alog.Info("DIAG-A2A-CTRL")
		mcpclient.GetDefaultLogger().Info("DIAG-MCP-CTRL")
		status, echoed, err := runStdioMCPEchoRuntime(t, os.Getenv(diagnosticsHelperMCPBinEnv), "ctrl-reply")
		if err != nil {
			return err
		}
		if status != "completed" || !echoed {
			return fmt.Errorf("unexpected default run result: status=%q echoed=%v", status, echoed)
		}
		return nil

	case "quiet_redaction_and_errors":
		const (
			credMarker          = "SYNTH-CRED-TOKEN-9911"
			promptMarker        = "SYNTH-PROMPT-SECRET-9922"
			replyMarker         = "SYNTH-REPLY-SECRET-9933"
			toolPayloadMarker   = "SYNTH-TOOL-PAYLOAD-9944"
			unauditedBodyMarker = "SYNTH-UNAUDITED-ERR-BODY-9955"
		)
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		// 1. Emit all four SDK paths containing every synthetic marker.
		allMarkers := strings.Join([]string{credMarker, promptMarker, replyMarker, toolPayloadMarker, unauditedBodyMarker}, " ")
		emitAllFourSDKPaths(ctx, allMarkers)

		// 2. Normal run carrying prompt, tool payload, and reply markers.
		type echoToolIn struct {
			Payload string `json:"payload"`
		}
		echoTool := function.NewFunctionTool(
			func(ctx context.Context, in echoToolIn) (string, error) {
				trpclog.InfofContext(ctx, "tool-diag %s", in.Payload)
				return "out:" + in.Payload, nil
			},
			function.WithName("marker_echo"),
			function.WithDescription("Echo synthetic payload"),
		)
		cfg := quietConfig(t)
		normalModel := mockmodel.New("quiet-normal", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage(replyMarker)}}}, nil
			}
			args, _ := json.Marshal(echoToolIn{Payload: toolPayloadMarker})
			return mockmodel.ToolCall("marker_echo", string(args)), nil
		})
		rt, err := New(Options{
			Config:    &cfg,
			DataDir:   t.TempDir(),
			Model:     normalModel,
			ToolSpecs: []ToolSpec{{Tool: echoTool, Kind: "read"}},
		})
		if err != nil {
			return err
		}
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-normal", Message: promptMarker})
		if err != nil {
			_ = rt.Close()
			return err
		}
		var normalBlob strings.Builder
		for evt := range h.Events() {
			normalBlob.Write(evt.Payload)
		}
		normalStatus := h.Status()
		_ = rt.Close()
		if !strings.Contains(normalBlob.String(), replyMarker) || !strings.Contains(normalBlob.String(), toolPayloadMarker) {
			return errors.New("domain events lost normal reply or tool payload")
		}
		if err := writeHostJSON(hostJSONRecord{
			Type:       "normal_run",
			Status:     normalStatus.Status,
			ToolEchoed: strings.Contains(normalBlob.String(), "out:"+toolPayloadMarker),
		}); err != nil {
			return err
		}

		// 3. Model failure still surfaces via terminal failed event & status.
		failModel := mockmodel.New("quiet-fail", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			trpclog.ErrorfContext(ctx, "upstream failure %s", unauditedBodyMarker)
			return nil, errors.New("synthetic provider failure " + unauditedBodyMarker)
		})
		rtFail, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: failModel})
		if err != nil {
			return err
		}
		hFail, err := rtFail.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-fail", Message: promptMarker})
		if err != nil {
			_ = rtFail.Close()
			return err
		}
		var sawErrorEvent, sawFailedEvent bool
		for evt := range hFail.Events() {
			if evt.Kind == agent.EventError {
				sawErrorEvent = true
			}
			if evt.Kind == agent.EventFailed {
				sawFailedEvent = true
			}
		}
		failStatus := hFail.Status()
		_ = rtFail.Close()
		if !sawErrorEvent || !sawFailedEvent || failStatus.Status != "failed" {
			return fmt.Errorf("expected error and failed terminal events, got err=%v failed=%v status=%+v", sawErrorEvent, sawFailedEvent, failStatus)
		}
		if err := writeHostJSON(hostJSONRecord{
			Type:     "model_error_run",
			Status:   failStatus.Status,
			HasError: sawErrorEvent,
		}); err != nil {
			return err
		}

		// 4. Tool error still surfaces through domain events.
		failTool := function.NewFunctionTool(
			func(ctx context.Context, in echoToolIn) (string, error) {
				return "", errors.New("tool boom")
			},
			function.WithName("marker_fail"),
			function.WithDescription("Always fail"),
		)
		toolFailModel := mockmodel.New("quiet-tool-fail", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("recovered")}}}, nil
			}
			return mockmodel.ToolCall("marker_fail", `{"payload":"`+toolPayloadMarker+`"}`), nil
		})
		rtToolFail, err := New(Options{
			Config:    &cfg,
			DataDir:   t.TempDir(),
			Model:     toolFailModel,
			ToolSpecs: []ToolSpec{{Tool: failTool, Kind: "read"}},
		})
		if err != nil {
			return err
		}
		hToolFail, err := rtToolFail.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-tool-fail", Message: "call fail tool"})
		if err != nil {
			_ = rtToolFail.Close()
			return err
		}
		var sawToolBoom bool
		for evt := range hToolFail.Events() {
			if strings.Contains(string(evt.Payload), "tool boom") {
				sawToolBoom = true
			}
		}
		_ = rtToolFail.Close()
		if err := writeHostJSON(hostJSONRecord{
			Type:     "tool_error_run",
			Status:   hToolFail.Status().Status,
			HasError: sawToolBoom,
		}); err != nil {
			return err
		}

		// 5. Strict HTTP MCP startup failure returns audited StartupError without leaking cred or unaudited body.
		t.Setenv("DIAG_MCP_CRED", credMarker)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "rejected "+r.Header.Get("Authorization")+" "+unauditedBodyMarker, http.StatusUnauthorized)
		}))
		defer srv.Close()
		mcpCfg := quietConfig(t)
		mcpCfg.MCP.Strict = true
		mcpCfg.MCP.Servers = []config.MCPServerConfig{{
			Name:          "authfail",
			Transport:     "streamable",
			URL:           srv.URL + "/mcp",
			CredentialRef: "env:DIAG_MCP_CRED",
		}}
		badRT, mcpErr := New(Options{Config: &mcpCfg, DataDir: t.TempDir(), Model: mockmodel.New("mcp-fail", mockmodel.Echo)})
		if badRT != nil {
			_ = badRT.Close()
		}
		var se *mcp.StartupError
		if !errors.As(mcpErr, &se) {
			return fmt.Errorf("expected *mcp.StartupError, got %v", mcpErr)
		}
		if strings.Contains(mcpErr.Error(), credMarker) || strings.Contains(mcpErr.Error(), unauditedBodyMarker) {
			return fmt.Errorf("MCP StartupError leaked sensitive marker: %v", mcpErr)
		}
		return writeHostJSON(hostJSONRecord{
			Type:       "mcp_startup_error",
			HasError:   true,
			Stage:      string(se.Stage),
			Reason:     string(se.Reason),
			HTTPStatus: se.HTTPStatus,
		})

	case "fatal_trpc":
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		trpclog.Fatal("SYNTH-FATAL-TRPC")
		return errors.New("trpclog.Fatal returned unexpectedly")

	case "fatal_trpc_context":
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		trpclog.FatalfContext(ctx, "SYNTH-FATAL-CTX %s", "secret")
		return errors.New("trpclog.FatalfContext returned unexpectedly")

	case "fatal_a2a":
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		a2alog.Fatalf("SYNTH-FATAL-A2A %s", "secret")
		return errors.New("a2alog.Fatalf returned unexpectedly")

	case "fatal_mcp":
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		mcpclient.GetDefaultLogger().Fatal("SYNTH-FATAL-MCP")
		return errors.New("mcpclient.GetDefaultLogger().Fatal returned unexpectedly")

	case "idempotent_and_conflict_quiet":
		// Invalid modes must fail with ErrInvalidConfig (not conflict) and not lock state.
		for _, bad := range []DiagnosticsMode{"", "verbose"} {
			err := ConfigureDiagnostics(bad)
			if !errors.Is(err, agent.ErrInvalidConfig) || errors.Is(err, ErrDiagnosticsConflict) {
				return fmt.Errorf("invalid mode %q gave unexpected error: %v", bad, err)
			}
		}
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		// Repeated identical configuration must be idempotent, including concurrently.
		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			return fmt.Errorf("idempotent quiet call failed: %w", err)
		}
		// Conflicting switch to default must fail clearly and leave quiet intact.
		if err := ConfigureDiagnostics(DiagnosticsDefault); !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("expected conflict error switching quiet->default, got %v", err)
		}
		// Invalid mode after lock remains invalid config (not conflict).
		if err := ConfigureDiagnostics("bogus"); !errors.Is(err, agent.ErrInvalidConfig) || errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("expected invalid config for bogus mode after lock, got %v", err)
		}
		emitAllFourSDKPaths(ctx, "STILL-QUIET")
		return nil

	case "idempotent_and_conflict_default":
		if err := ConfigureDiagnostics(DiagnosticsDefault); err != nil {
			return err
		}
		if err := ConfigureDiagnostics(DiagnosticsDefault); err != nil {
			return fmt.Errorf("repeated default call failed: %w", err)
		}
		if err := ConfigureDiagnostics(DiagnosticsQuiet); !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("expected conflict error switching default->quiet, got %v", err)
		}
		trpclog.Info("DEFAULT-STILL-ACTIVE")
		mcpclient.GetDefaultLogger().Info("MCP-DEFAULT-STILL-ACTIVE")
		return nil

	case "after_new_locks_default":
		cfg := quietConfig(t)
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("lock", mockmodel.Echo)})
		if err != nil {
			return err
		}
		if err := rt.Close(); err != nil {
			return err
		}
		if err := ConfigureDiagnostics(DiagnosticsQuiet); !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("expected conflict error after New, got %v", err)
		}
		if err := ConfigureDiagnostics(DiagnosticsDefault); err != nil {
			return fmt.Errorf("matching default after New should be idempotent, got %v", err)
		}
		trpclog.Info("AFTER-NEW-DEFAULT")
		mcpclient.GetDefaultLogger().Info("AFTER-NEW-MCP")
		return nil

	case "after_failed_new_locks_default":
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if rt, err := New(Options{StartupContext: canceledCtx}); rt != nil || !errors.Is(err, context.Canceled) {
			return fmt.Errorf("expected canceled New, got rt=%v err=%v", rt, err)
		}
		if err := ConfigureDiagnostics(DiagnosticsQuiet); !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("expected conflict error after failed New, got %v", err)
		}
		if err := ConfigureDiagnostics(DiagnosticsDefault); err != nil {
			return fmt.Errorf("matching default after failed New should be idempotent, got %v", err)
		}
		trpclog.Info("AFTER-FAILED-NEW-DEFAULT")
		mcpclient.GetDefaultLogger().Info("AFTER-FAILED-NEW-MCP")
		return nil

	case "quiet_multi_runtime_concurrent_and_failures":
		if err := ConfigureDiagnostics(DiagnosticsQuiet); err != nil {
			return err
		}
		// 1. Early validation failure in New must not reset Quiet.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if rt, err := New(Options{StartupContext: canceledCtx}); rt != nil || !errors.Is(err, context.Canceled) {
			return fmt.Errorf("expected canceled New, got rt=%v err=%v", rt, err)
		}
		// 2. Late initialization failure in New (missing extra root) must not reset Quiet.
		badCfg := quietConfig(t)
		badCfg.Workspace.ExtraRoots = []string{filepath.Join(t.TempDir(), "does-not-exist")}
		if rt, err := New(Options{Config: &badCfg, DataDir: t.TempDir(), Model: mockmodel.New("fail-late", mockmodel.Echo)}); rt != nil || !errors.Is(err, agent.ErrInvalidConfig) {
			return fmt.Errorf("expected late New failure, got rt=%v err=%v", rt, err)
		}
		emitAllFourSDKPaths(ctx, "AFTER-NEW-FAILURES")

		// 3. Concurrently create two Runtimes under Quiet while concurrently calling ConfigureDiagnostics.
		var (
			wg         sync.WaitGroup
			rt1, rt2   *Runtime
			err1, err2 error
		)
		cfg1, cfg2 := quietConfig(t), quietConfig(t)
		dir1, dir2 := t.TempDir(), t.TempDir()
		wg.Add(4)
		go func() {
			defer wg.Done()
			rt1, err1 = New(Options{Config: &cfg1, DataDir: dir1, Model: mockmodel.New("m1", mockmodel.Echo)})
		}()
		go func() {
			defer wg.Done()
			rt2, err2 = New(Options{Config: &cfg2, DataDir: dir2, Model: mockmodel.New("m2", mockmodel.Echo)})
		}()
		var idemErr, conflictErr error
		go func() {
			defer wg.Done()
			idemErr = ConfigureDiagnostics(DiagnosticsQuiet)
		}()
		go func() {
			defer wg.Done()
			conflictErr = ConfigureDiagnostics(DiagnosticsDefault)
		}()
		wg.Wait()
		if err1 != nil || err2 != nil {
			return fmt.Errorf("concurrent New failed: err1=%v err2=%v", err1, err2)
		}
		if idemErr != nil {
			return fmt.Errorf("concurrent idempotent ConfigureDiagnostics failed: %v", idemErr)
		}
		if !errors.Is(conflictErr, agent.ErrInvalidConfig) || !errors.Is(conflictErr, ErrDiagnosticsConflict) {
			return fmt.Errorf("concurrent conflicting ConfigureDiagnostics gave %v", conflictErr)
		}

		// 4. Run both Runtimes concurrently, emit diagnostics concurrently, then close rt1 twice.
		runOnce := func(rt *Runtime, session string) error {
			h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: session, Message: "hello"})
			if err != nil {
				return err
			}
			for range h.Events() {
			}
			if h.Status().Status != "completed" {
				return fmt.Errorf("run %s status=%+v", session, h.Status())
			}
			return nil
		}
		var runErr1, runErr2 error
		wg.Add(3)
		go func() { defer wg.Done(); runErr1 = runOnce(rt1, "s1") }()
		go func() { defer wg.Done(); runErr2 = runOnce(rt2, "s2") }()
		go func() { defer wg.Done(); emitAllFourSDKPaths(ctx, "CONCURRENT-RUN") }()
		wg.Wait()
		if runErr1 != nil || runErr2 != nil {
			_ = rt1.Close()
			_ = rt2.Close()
			return fmt.Errorf("concurrent runs failed: %v / %v", runErr1, runErr2)
		}

		// Close rt1 repeatedly; rt2 must continue obeying Quiet.
		if err := rt1.Close(); err != nil {
			_ = rt2.Close()
			return err
		}
		if err := rt1.Close(); err != nil {
			_ = rt2.Close()
			return fmt.Errorf("repeated close on rt1 failed: %w", err)
		}
		emitAllFourSDKPaths(ctx, "AFTER-RT1-DOUBLE-CLOSE")
		if err := runOnce(rt2, "s2-after-rt1-close"); err != nil {
			_ = rt2.Close()
			return err
		}
		if err := rt2.Close(); err != nil {
			return err
		}
		if err := rt2.Close(); err != nil {
			return fmt.Errorf("repeated close on rt2 failed: %w", err)
		}
		// Policy must still be locked to Quiet after all Runtimes close.
		if err := ConfigureDiagnostics(DiagnosticsDefault); !errors.Is(err, agent.ErrInvalidConfig) || !errors.Is(err, ErrDiagnosticsConflict) {
			return fmt.Errorf("Close must not reset global diagnostics policy, got %v", err)
		}
		// Third Runtime created after all closes must still obey Quiet.
		cfg3 := quietConfig(t)
		rt3, err := New(Options{Config: &cfg3, DataDir: t.TempDir(), Model: mockmodel.New("m3", mockmodel.Echo)})
		if err != nil {
			return err
		}
		if err := runOnce(rt3, "s3"); err != nil {
			_ = rt3.Close()
			return err
		}
		if err := rt3.Close(); err != nil {
			return err
		}
		emitAllFourSDKPaths(ctx, "AFTER-RT3-CLOSE")
		return nil

	case "default_http_mcp_discard_preserved":
		// Even in default mode (without Quiet), Core's HTTP MCP client still uses discardMCPLogger.
		const cred = "SYNTH-HTTP-CRED-4411"
		const body = "SYNTH-HTTP-UNAUDITED-BODY-4422"
		t.Setenv("DIAG_DEFAULT_HTTP_CRED", cred)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "denied "+r.Header.Get("Authorization")+" "+body, http.StatusUnauthorized)
		}))
		defer srv.Close()
		cfg := quietConfig(t)
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{{
			Name:          "http-isolated",
			Transport:     "streamable",
			URL:           srv.URL + "/mcp",
			CredentialRef: "env:DIAG_DEFAULT_HTTP_CRED",
		}}
		rt, err := New(Options{Config: &cfg, DataDir: t.TempDir(), Model: mockmodel.New("http-iso", mockmodel.Echo)})
		if rt != nil {
			_ = rt.Close()
		}
		var se *mcp.StartupError
		if !errors.As(err, &se) || se.Reason != mcp.ReasonAuthFailed || se.HTTPStatus != http.StatusUnauthorized {
			return fmt.Errorf("unexpected HTTP MCP error: %v", err)
		}
		if strings.Contains(err.Error(), cred) || strings.Contains(err.Error(), body) {
			return fmt.Errorf("HTTP MCP error leaked sensitive text: %v", err)
		}
		return nil

	default:
		return fmt.Errorf("unknown helper case %q", caseName)
	}
}
