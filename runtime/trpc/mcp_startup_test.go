package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/mcp"
	"trpc.group/trpc-go/trpc-agent-go/model"
	mcpclient "trpc.group/trpc-go/trpc-mcp-go"
)

func buildStdioFixtureBin(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "mcpstdio")
	build := exec.Command("go", "build", "-o", bin, "./testdata/mcpstdio")
	build.Dir = moduleRoot(t)
	build.Env = append(os.Environ(), "CGO_ENABLED=1", "GOTOOLCHAIN=local")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mcpstdio: %v\n%s", err, out)
	}
	return bin
}

func trackedStdioServerConfig(name, bin, pidFile string) config.MCPServerConfig {
	return config.MCPServerConfig{
		Name:      name,
		Transport: "stdio",
		Command:   "sh",
		Args:      []string{"-c", `echo $$ > "$1" && exec "$2"`, "sh", pidFile, bin},
		Trust:     "host",
	}
}

func readPIDFile(t *testing.T, pidFile string) int {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("expected stdio server to have started (read %s): %v", pidFile, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid pid %q in %s: %v", string(raw), pidFile, err)
	}
	return pid
}

func waitProcessExited(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("stdio MCP process pid %d is still alive after startup failure cleanup", pid)
}

func newLocalStreamableMCPServer(t *testing.T, name string) string {
	t.Helper()
	server := mcpclient.NewServer(name, "1.0.0")
	server.RegisterTool(
		mcpclient.NewTool("ping", mcpclient.WithDescription("Ping server"), mcpclient.WithInputStruct[struct{}]()),
		mcpclient.NewTypedToolHandler(func(context.Context, *mcpclient.CallToolRequest, struct{}) (map[string]string, error) {
			return map[string]string{"reply": "pong:" + name}, nil
		}),
	)
	srv := httptest.NewServer(server.HTTPHandler())
	t.Cleanup(srv.Close)
	return srv.URL + "/mcp"
}

func newFailingListToolsMCPServer(t *testing.T) string {
	t.Helper()
	baseSrv := mcpclient.NewServer("list-fail", "1.0.0")
	base := baseSrv.HTTPHandler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Method string `json:"method"`
		}
		if r.Method == http.MethodPost && r.Body != nil {
			var raw json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&raw); err == nil {
				_ = json.Unmarshal(raw, &body)
				if body.Method == "tools/list" {
					http.Error(w, "UNAUDITED-LIST-TOOLS-ERROR", http.StatusServiceUnavailable)
					return
				}
				req := r.Clone(r.Context())
				req.Body = &bytesReadCloser{Reader: strings.NewReader(string(raw))}
				req.ContentLength = int64(len(raw))
				base.ServeHTTP(w, req)
				return
			}
		}
		base.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/mcp"
}

type bytesReadCloser struct {
	*strings.Reader
}

func (bytesReadCloser) Close() error { return nil }

func callPingTool(t *testing.T, rt *Runtime, serverName string) {
	t.Helper()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "ping-" + serverName, Message: "ping",
	})
	if err != nil {
		t.Fatalf("start run for %s: %v", serverName, err)
	}
	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("run status %+v", h.Status())
	}
	blob := eventBlob(events)
	if !strings.Contains(blob, "pong:"+serverName) {
		t.Fatalf("expected pong:%s in events, got %s", serverName, blob)
	}
}

func pingMockModel(serverName string) model.Model {
	return mockmodel.New("ping-"+serverName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("ok")}}}, nil
		}
		want := serverName + "_ping"
		for name := range req.Tools {
			if name == want || (strings.HasSuffix(name, "_ping") && strings.Contains(name, serverName)) {
				return mockmodel.ToolCall(name, `{}`), nil
			}
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("no tool")}}}, nil
	})
}

func TestMCPStrictSecondServerFailureMatchesNormalAndKeepsGoodServerUsable(t *testing.T) {
	stdioBin := buildStdioFixtureBin(t)
	goodURL := newLocalStreamableMCPServer(t, "first")
	listFailURL := newFailingListToolsMCPServer(t)

	badInitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "UNAUDITED-INIT-BODY", http.StatusInternalServerError)
	}))
	defer badInitSrv.Close()

	badProtoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-sse"))
	}))
	defer badProtoSrv.Close()

	cases := []struct {
		name       string
		second     config.MCPServerConfig
		wantStage  mcp.Stage
		wantReason mcp.Reason
		wantHTTP   int
	}{
		{
			name: "missing_credential_ref",
			second: config.MCPServerConfig{
				Name:          "second",
				Transport:     "streamable",
				URL:           goodURL,
				CredentialRef: "env:MISSING_STRICT_TEST_CRED",
			},
			wantStage:  mcp.StageCredentials,
			wantReason: mcp.ReasonCredentialMissing,
		},
		{
			name: "initialize_http_500",
			second: config.MCPServerConfig{
				Name:      "second",
				Transport: "streamable",
				URL:       badInitSrv.URL + "/mcp",
			},
			wantStage:  mcp.StageInitialize,
			wantReason: mcp.ReasonHTTPStatus,
			wantHTTP:   http.StatusInternalServerError,
		},
		{
			name: "list_tools_http_503",
			second: config.MCPServerConfig{
				Name:      "second",
				Transport: "streamable",
				URL:       listFailURL,
			},
			wantStage:  mcp.StageListTools,
			wantReason: mcp.ReasonHTTPStatus,
			wantHTTP:   http.StatusServiceUnavailable,
		},
		{
			name: "sse_protocol_invalid_content_type",
			second: config.MCPServerConfig{
				Name:      "second",
				Transport: "sse",
				URL:       badProtoSrv.URL + "/sse",
			},
			wantStage:  mcp.StageInitialize,
			wantReason: mcp.ReasonProtocol,
		},
		{
			name: "stdio_unknown_exit",
			second: config.MCPServerConfig{
				Name:      "second",
				Transport: "stdio",
				Command:   "sh",
				Args:      []string{"-c", "exit 0"},
				Trust:     "host",
			},
			wantStage:  mcp.StageInit,
			wantReason: mcp.ReasonUnknown,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "first.pid")
			cfg := quietConfig(t)
			cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
			cfg.MCP.Strict = true
			cfg.MCP.Servers = []config.MCPServerConfig{
				trackedStdioServerConfig("first-stdio", stdioBin, pidFile),
				tc.second,
			}

			rt, err := New(Options{Config: &cfg, Model: mockmodel.New("strict", mockmodel.Echo), DataDir: t.TempDir()})
			if rt != nil || err == nil {
				if rt != nil {
					rt.Close()
				}
				t.Fatalf("expected strict mode failure, got rt=%v err=%v", rt, err)
			}
			var se *mcp.StartupError
			if !errors.As(err, &se) {
				t.Fatalf("expected *mcp.StartupError, got %T: %v", err, err)
			}
			if se.Server != "second" || se.Stage != tc.wantStage || se.Reason != tc.wantReason || se.HTTPStatus != tc.wantHTTP {
				t.Fatalf("strict StartupError mismatch: got %+v want server=second stage=%s reason=%s http=%d", se, tc.wantStage, tc.wantReason, tc.wantHTTP)
			}
			// First stdio server must have started and then been cleaned up on failure.
			waitProcessExited(t, readPIDFile(t, pidFile))

			// Normal mode: exact same classification on second server, first local HTTP server still usable.
			cfg.MCP.Strict = false
			cfg.MCP.Servers = []config.MCPServerConfig{
				{Name: "first", Transport: "streamable", URL: goodURL},
				tc.second,
			}
			normalRT, err := New(Options{Config: &cfg, Model: pingMockModel("first"), DataDir: t.TempDir()})
			if err != nil {
				t.Fatalf("normal mode failed: %v", err)
			}
			defer normalRT.Close()

			var firstSt, secondSt mcp.Status
			for _, st := range normalRT.MCPStatus() {
				switch st.Name {
				case "first":
					firstSt = st
				case "second":
					secondSt = st
				}
			}
			if firstSt.State != "connected" || len(firstSt.Tools) == 0 {
				t.Fatalf("first server not connected in normal mode: %+v", firstSt)
			}
			if secondSt.State != "failed" || secondSt.Stage != se.Stage || secondSt.Reason != se.Reason || secondSt.HTTPStatus != se.HTTPStatus || secondSt.Detail != se.Detail {
				t.Fatalf("normal second status %+v != strict StartupError %+v", secondSt, se)
			}
			callPingTool(t, normalRT, "first")
		})
	}
}

func TestMCPStartupDeadlineCancelCleanupAndRetry(t *testing.T) {
	stdioBin := buildStdioFixtureBin(t)
	goodURL := newLocalStreamableMCPServer(t, "good")
	secondGoodURL := newLocalStreamableMCPServer(t, "second")

	slowEntered := make(chan struct{}, 4)
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slowEntered <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer slowSrv.Close()

	t.Run("startup_context_deadline", func(t *testing.T) {
		dataDir := t.TempDir()
		pidFile := filepath.Join(dataDir, "first.pid")
		cfg := quietConfig(t)
		cfg.Session.Path = filepath.Join(dataDir, "session.db")
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{
			trackedStdioServerConfig("first", stdioBin, pidFile),
			{Name: "slow", Transport: "streamable", URL: slowSrv.URL + "/mcp"},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		rt, err := New(Options{StartupContext: ctx, Config: &cfg, Model: mockmodel.New("dl", mockmodel.Echo), DataDir: dataDir})
		if rt != nil || err == nil {
			if rt != nil {
				rt.Close()
			}
			t.Fatal("expected deadline failure")
		}
		var se *mcp.StartupError
		if !errors.As(err, &se) {
			t.Fatalf("expected *mcp.StartupError, got %T: %v", err, err)
		}
		if se.Server != "slow" || se.Stage != mcp.StageInitialize || se.Reason != mcp.ReasonTimeout {
			t.Fatalf("unexpected deadline StartupError: %+v", se)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected errors.Is(context.DeadlineExceeded), got %v", err)
		}
		waitProcessExited(t, readPIDFile(t, pidFile))
		assertNoOpenFD(t, cfg.Session.Path)
	})

	t.Run("per_server_timeout_normal_and_strict", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{
			{Name: "good", Transport: "streamable", URL: goodURL},
			{Name: "slow-stdio", Transport: "stdio", Command: "sh", Args: []string{"-c", "sleep 5"}, Trust: "host", Timeout: "120ms"},
		}
		rt, err := New(Options{Config: &cfg, Model: pingMockModel("good"), DataDir: t.TempDir()})
		if rt != nil || err == nil {
			if rt != nil {
				rt.Close()
			}
			t.Fatal("expected per-server stdio timeout failure")
		}
		var se *mcp.StartupError
		if !errors.As(err, &se) {
			t.Fatalf("expected *mcp.StartupError, got %T: %v", err, err)
		}
		if se.Server != "slow-stdio" || se.Stage != mcp.StageInit || se.Reason != mcp.ReasonTimeout || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected stdio timeout StartupError: %+v", se)
		}

		// Normal mode keeps good server running while classifying slow-stdio as timeout.
		cfg.MCP.Strict = false
		normalRT, err := New(Options{Config: &cfg, Model: pingMockModel("good"), DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("normal mode should survive per-server timeout: %v", err)
		}
		defer normalRT.Close()
		var slowSt mcp.Status
		for _, st := range normalRT.MCPStatus() {
			if st.Name == "slow-stdio" {
				slowSt = st
			}
		}
		if slowSt.State != "failed" || slowSt.Stage != mcp.StageInit || slowSt.Reason != mcp.ReasonTimeout {
			t.Fatalf("normal mode slow-stdio status mismatch: %+v", slowSt)
		}
		callPingTool(t, normalRT, "good")
	})

	t.Run("active_cancel_cleanup_and_retry_without_leaks", func(t *testing.T) {
		for len(slowEntered) > 0 {
			<-slowEntered
		}
		dataDir := t.TempDir()
		sessionPath := filepath.Join(dataDir, "session.db")
		pidFile1 := filepath.Join(dataDir, "first-1.pid")

		cfg := quietConfig(t)
		cfg.Session.Path = sessionPath
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{
			trackedStdioServerConfig("first", stdioBin, pidFile1),
			{Name: "slow", Transport: "streamable", URL: slowSrv.URL + "/mcp"},
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-slowEntered
			cancel()
		}()

		rt, err := New(Options{StartupContext: ctx, Config: &cfg, Model: mockmodel.New("cancel", mockmodel.Echo), DataDir: dataDir})
		if rt != nil || err == nil {
			if rt != nil {
				rt.Close()
			}
			t.Fatal("expected cancellation failure")
		}
		var se *mcp.StartupError
		if !errors.As(err, &se) {
			t.Fatalf("expected *mcp.StartupError, got %T: %v", err, err)
		}
		if se.Server != "slow" || se.Stage != mcp.StageInitialize || se.Reason != mcp.ReasonCancelled {
			t.Fatalf("unexpected cancel StartupError: %+v", se)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected errors.Is(context.Canceled), got %v", err)
		}
		firstPID := readPIDFile(t, pidFile1)
		waitProcessExited(t, firstPID)
		assertNoOpenFD(t, sessionPath)

		// Retry on the exact same DataDir & session DB with both servers healthy.
		pidFile2 := filepath.Join(dataDir, "first-2.pid")
		cfg.MCP.Servers = []config.MCPServerConfig{
			trackedStdioServerConfig("first", stdioBin, pidFile2),
			{Name: "second", Transport: "streamable", URL: secondGoodURL},
		}
		retried, err := New(Options{Config: &cfg, Model: pingMockModel("second"), DataDir: dataDir})
		if err != nil {
			t.Fatalf("retry New failed: %v", err)
		}
		secondPID := readPIDFile(t, pidFile2)
		if secondPID == firstPID {
			t.Fatalf("expected fresh stdio process on retry, got same pid %d", secondPID)
		}
		callPingTool(t, retried, "second")
		if err := retried.Close(); err != nil {
			t.Fatalf("retried Close failed: %v", err)
		}
		waitProcessExited(t, secondPID)
		assertNoOpenFD(t, sessionPath)
	})
}

func assertNoOpenFD(t *testing.T, targetPath string) {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return
	}
	for _, fd := range fds {
		link, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
		if err == nil && link == targetPath {
			t.Fatalf("leaked open file descriptor to %s", targetPath)
		}
	}
}
