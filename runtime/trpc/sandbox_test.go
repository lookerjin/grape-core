package trpcruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/sandbox"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

func TestWindowsPlatformDoesNotExecuteManagedCommand(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "ran")
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Sandbox.Mode = sandbox.ModeManaged
	execer := newCommandExecutor(cfg, t.TempDir(), "", "windows", nil)
	_, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: dir,
		Argv:      []string{"sh", "-c", "echo ran > " + marker},
	})
	if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatal("command ran despite windows managed sandbox being unavailable")
	}
	caps, err := execer.Capabilities(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if caps.ManagedIsolation || caps.Platform != "windows" || caps.Reason == "" {
		t.Fatalf("caps %#v", caps)
	}
}

func TestReadOnlyRejectsCommand(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "ran")
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionReadOnly
	execer := newCommandExecutor(cfg, t.TempDir(), "", "linux", nil)
	_, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: dir,
		Argv:      []string{"sh", "-c", "echo ran > ran"},
	})
	if err == nil || !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatalf("err=%v", err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatal("read_only command ran")
	}
}

func TestProbeCommandByPlatform(t *testing.T) {
	cfg := config.Default()
	linuxExec := newCommandExecutor(cfg, t.TempDir(), "", "linux", nil)
	if cmd, _, timeout := linuxExec.probeCommand(); cmd != "/bin/true" || timeout != 20*time.Second {
		t.Fatalf("linux probe = (%q, %v), want (/bin/true, 20s)", cmd, timeout)
	}
	darwinExec := newCommandExecutor(cfg, t.TempDir(), "", "darwin", nil)
	if cmd, _, timeout := darwinExec.probeCommand(); cmd != "/usr/bin/true" || timeout != 20*time.Second {
		t.Fatalf("darwin probe = (%q, %v), want (/usr/bin/true, 20s)", cmd, timeout)
	}
}

func TestManagedSandboxProbeFailClosed(t *testing.T) {
	// Always verify fail-closed with zero host side effects even on hosts without
	// a working managed backend (such as Windows or Linux containers without bwrap).
	t.Run("unavailable_or_missing_probe_never_falls_back_to_host", func(t *testing.T) {
		dir := t.TempDir()
		marker := filepath.Join(dir, "ran")
		cfg := config.Default()
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Sandbox.Mode = sandbox.ModeManaged
		execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
		execer.probeCmd = filepath.Join(t.TempDir(), "nonexistent-sandbox-probe")
		argv := []string{"sh", "-c", "echo ran > " + shellSingle(marker)}
		if runtime.GOOS == "windows" {
			argv = []string{"cmd", "/c", "echo ran > " + marker}
		}
		_, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: dir,
			Argv:      argv,
			Timeout:   5 * time.Second,
		})
		if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
			t.Fatalf("err=%v, want ErrSandboxUnavailable", err)
		}
		if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
			t.Fatal("command fell back to host execution")
		}
		caps, err := execer.Capabilities(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caps.ManagedIsolation || caps.Platform != runtime.GOOS || caps.Reason == "" {
			t.Fatalf("unexpected caps %#v", caps)
		}
	})

	t.Run("unresolvable_sandbox_root", func(t *testing.T) {
		root := t.TempDir()
		blocker := filepath.Join(root, "not-a-dir")
		if err := os.WriteFile(blocker, []byte("file"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg := config.Default()
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Sandbox.Mode = sandbox.ModeManaged
		execer := newCommandExecutor(cfg, blocker, "", "", nil)
		if _, err := execer.resolvedSandboxRoot(); err == nil {
			t.Fatal("resolvedSandboxRoot succeeded on non-directory file")
		}
		dangling := filepath.Join(root, "dangling")
		if err := os.Symlink(filepath.Join(root, "missing-target"), dangling); err == nil {
			execerDangling := newCommandExecutor(cfg, dangling, "", "", nil)
			if _, err := execerDangling.resolvedSandboxRoot(); err == nil {
				t.Fatal("resolvedSandboxRoot succeeded on dangling symlink")
			}
		}
	})

	if runtime.GOOS == "windows" {
		return
	}
	requireManagedSandbox(t)

	// Confirm the default platform probe succeeds before injecting faults so
	// each failure below is attributed to the injected fault itself.
	baseCfg := config.Default()
	baseCfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	baseCfg.Sandbox.Mode = sandbox.ModeManaged
	healthy := newCommandExecutor(baseCfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
	baseCaps, err := healthy.Capabilities(context.Background())
	if err != nil || !baseCaps.ManagedIsolation || baseCaps.Platform != runtime.GOOS {
		t.Fatalf("healthy baseline probe failed: caps=%#v err=%v", baseCaps, err)
	}

	falseBin := "/bin/false"
	if runtime.GOOS == "darwin" {
		falseBin = "/usr/bin/false"
	}
	cases := []struct {
		name    string
		cmd     string
		args    []string
		timeout time.Duration
	}{
		{
			name: "missing_probe",
			cmd:  filepath.Join(t.TempDir(), "nonexistent-sandbox-probe"),
		},
		{
			name: "nonzero_probe",
			cmd:  falseBin,
		},
		{
			name:    "timeout_probe",
			cmd:     "/bin/sleep",
			args:    []string{"5"},
			timeout: 150 * time.Millisecond,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "ran")
			cfg := config.Default()
			cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
			cfg.Sandbox.Mode = sandbox.ModeManaged
			execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
			execer.probeCmd = tc.cmd
			execer.probeArgs = tc.args
			execer.probeTimeout = tc.timeout
			_, err := execer.Execute(context.Background(), sandbox.Request{
				Workspace: dir,
				Argv:      []string{"sh", "-c", "echo ran > " + shellSingle(marker)},
				Timeout:   5 * time.Second,
			})
			if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
				t.Fatalf("case %s: err=%v, want ErrSandboxUnavailable", tc.name, err)
			}
			if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
				t.Fatalf("case %s: command fell back to host execution", tc.name)
			}
			caps, err := execer.Capabilities(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if caps.ManagedIsolation || caps.Platform != runtime.GOOS || caps.Reason == "" {
				t.Fatalf("case %s: unexpected caps %#v", tc.name, caps)
			}
		})
	}
}

func TestManagedSandboxDoesNotHideHostReads(t *testing.T) {
	dir := t.TempDir()
	secret := filepath.Join(t.TempDir(), "secret.txt")
	const secretText = "super-secret-value"
	if err := os.WriteFile(secret, []byte(secretText), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Sandbox.Mode = sandbox.ModeManaged
	cfg.Sandbox.Network = "restricted"
	execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
	if runtime.GOOS == "windows" {
		res, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: dir,
			Argv:      []string{"cmd", "/c", "type " + secret},
			Timeout:   20 * time.Second,
		})
		if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
			t.Fatalf("windows err=%v res=%+v, want ErrSandboxUnavailable", err, res)
		}
		if strings.Contains(res.Stdout, secretText) {
			t.Fatalf("windows leaked secret despite ErrSandboxUnavailable: %q", res.Stdout)
		}
		caps, err := execer.Capabilities(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caps.ManagedIsolation || caps.FilesystemIsolation || caps.Platform != "windows" {
			t.Fatalf("caps %#v", caps)
		}
		return
	}
	requireManagedSandbox(t)
	res, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: dir,
		Argv:      []string{"cat", secret},
		Timeout:   20 * time.Second,
	})
	caps, capErr := execer.Capabilities(context.Background())
	if capErr != nil {
		t.Fatal(capErr)
	}
	if caps.FilesystemIsolation {
		t.Fatal("FilesystemIsolation must stay false")
	}
	if !caps.ManagedIsolation || caps.Platform != runtime.GOOS {
		t.Fatalf("caps %#v", caps)
	}
	if runtime.GOOS == "darwin" {
		// macOS Seatbelt starts from (deny default) and does not expose arbitrary host temp paths.
		if strings.Contains(res.Stdout, secretText) {
			t.Fatalf("macOS seatbelt leaked outside secret: stdout %q stderr %s", res.Stdout, res.Stderr)
		}
		okRes, okErr := execer.Execute(context.Background(), sandbox.Request{
			Workspace: dir,
			Argv:      []string{"sh", "-c", "echo sandbox-ok"},
			Timeout:   20 * time.Second,
		})
		if okErr != nil || strings.TrimSpace(okRes.Stdout) != "sandbox-ok" || okRes.Isolation != sandbox.IsolationManaged {
			t.Fatalf("macOS allowed command failed: res=%+v err=%v", okRes, okErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("cat returned %v stderr %s", err, res.Stderr)
	}
	if !strings.Contains(res.Stdout, secretText) {
		t.Fatalf("expected the upstream profile to allow the host read, stdout %q stderr %s", res.Stdout, res.Stderr)
	}
	if !strings.Contains(caps.Reason, "--ro-bind") {
		t.Fatalf("caps %#v", caps)
	}
}

func TestManagedSandboxDeniesHostListener(t *testing.T) {
	dir := t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan struct{}, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			conn.Close()
			accepted <- struct{}{}
		}
	}()
	port := ln.Addr().(*net.TCPAddr).Port
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Sandbox.Mode = sandbox.ModeManaged
	cfg.Sandbox.Network = "restricted"
	execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
	if runtime.GOOS == "windows" {
		_, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: dir,
			Argv:      []string{"cmd", "/c", "echo no"},
			Timeout:   15 * time.Second,
		})
		if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
			t.Fatalf("windows err=%v, want ErrSandboxUnavailable", err)
		}
		select {
		case <-accepted:
			t.Fatal("host listener accepted a connection")
		case <-time.After(100 * time.Millisecond):
		}
		caps, err := execer.Capabilities(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caps.ManagedIsolation || caps.NetworkIsolation || caps.Platform != "windows" {
			t.Fatalf("caps %#v", caps)
		}
		return
	}
	requireManagedSandbox(t)
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatal("python3 is required to dial the test listener")
	}
	script := fmt.Sprintf("echo DIAL_START; python3 -c 'import socket; socket.create_connection((\"127.0.0.1\", %d), 2)'", port)
	res, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: dir,
		Argv:      []string{"sh", "-c", script},
		Timeout:   15 * time.Second,
	})
	if !strings.Contains(res.Stdout, "DIAL_START") {
		t.Fatalf("sandbox command did not reach dial step, stdout %q stderr %s err %v", res.Stdout, res.Stderr, err)
	}
	if err == nil && res.ExitCode == 0 {
		t.Fatalf("restricted sandbox connected, stdout %q stderr %s", res.Stdout, res.Stderr)
	}
	select {
	case <-accepted:
		t.Fatal("host listener accepted a connection from the sandbox")
	case <-time.After(500 * time.Millisecond):
	}
	caps, err := execer.Capabilities(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !caps.NetworkIsolation || caps.Platform != runtime.GOOS {
		t.Fatalf("network isolation flag false: %#v", caps)
	}
}

func TestManagedSandboxDeniesOutsideWrite(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "escape.txt")
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Sandbox.Mode = sandbox.ModeManaged
	execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
	if runtime.GOOS == "windows" {
		_, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: dir,
			Argv:      []string{"cmd", "/c", "echo ok > inside.txt & echo bad > " + outside},
			Timeout:   30 * time.Second,
		})
		if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
			t.Fatalf("windows err=%v, want ErrSandboxUnavailable", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "inside.txt")); !os.IsNotExist(statErr) {
			t.Fatal("command wrote inside.txt despite windows sandbox being unavailable")
		}
		if _, statErr := os.Stat(outside); !os.IsNotExist(statErr) {
			t.Fatal("command wrote outside despite windows sandbox being unavailable")
		}
		return
	}
	requireManagedSandbox(t)
	res, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: dir,
		Argv:      []string{"sh", "-c", "echo ok > inside.txt; echo bad > " + shellSingle(outside)},
		Timeout:   30 * time.Second,
	})
	if err != nil && res.ExitCode == 0 {
		t.Fatal(err)
	}
	if res.Isolation != sandbox.IsolationManaged {
		t.Fatalf("isolation %q stderr %s err %v", res.Isolation, res.Stderr, err)
	}
	inside, err := os.ReadFile(filepath.Join(dir, "inside.txt"))
	if err != nil || strings.TrimSpace(string(inside)) != "ok" {
		t.Fatalf("inside %q err %v stdout %s stderr %s", inside, err, res.Stdout, res.Stderr)
	}
	if _, statErr := os.Stat(outside); !os.IsNotExist(statErr) {
		t.Fatal("sandbox wrote outside the workspace")
	}
}

func TestManagedSandboxMasksSensitivePathOnly(t *testing.T) {
	home := t.TempDir()
	sshDir := filepath.Join(home, ".ssh")
	if err := os.MkdirAll(sshDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sshDir, "id_rsa"), []byte("PRIVATE-KEY"), 0o600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "note.txt")
	if err := os.WriteFile(outside, []byte("public-note"), 0o644); err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	if err := os.WriteFile(filepath.Join(work, "work.txt"), []byte("workspace-note"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Sandbox.Mode = sandbox.ModeManaged
	cfg.Sandbox.Network = "restricted"
	cfg.Sandbox.DenyReadMode = "override"
	cfg.Sandbox.DenyRead = []string{sshDir}
	execer := newCommandExecutor(cfg, filepath.Join(t.TempDir(), "sb"), "", "", nil)
	if runtime.GOOS == "windows" {
		denied, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: work,
			Argv:      []string{"cmd", "/c", "type " + filepath.Join(sshDir, "id_rsa")},
			Timeout:   20 * time.Second,
		})
		if err == nil || !errors.Is(err, agent.ErrSandboxUnavailable) {
			t.Fatalf("windows err=%v res=%+v, want ErrSandboxUnavailable", err, denied)
		}
		if strings.Contains(denied.Stdout, "PRIVATE-KEY") {
			t.Fatalf("windows leaked sensitive file: %q", denied.Stdout)
		}
		caps, err := execer.Capabilities(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caps.ManagedIsolation || caps.FilesystemIsolation || caps.Platform != "windows" {
			t.Fatalf("caps %#v", caps)
		}
		return
	}
	requireManagedSandbox(t)
	denied, err := execer.Execute(context.Background(), sandbox.Request{
		Workspace: work,
		Argv:      []string{"cat", filepath.Join(sshDir, "id_rsa")},
		Timeout:   20 * time.Second,
	})
	if strings.Contains(denied.Stdout, "PRIVATE-KEY") {
		t.Fatalf("sensitive file was readable: stdout %q stderr %s err %v", denied.Stdout, denied.Stderr, err)
	}
	if err == nil && denied.ExitCode == 0 {
		t.Fatalf("cat of masked path succeeded: %+v", denied)
	}
	if runtime.GOOS == "linux" {
		open, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: work,
			Argv:      []string{"cat", outside},
			Timeout:   20 * time.Second,
		})
		if err != nil || !strings.Contains(open.Stdout, "public-note") {
			t.Fatalf("ordinary outside file was not readable: %+v err %v", open, err)
		}
	} else {
		open, err := execer.Execute(context.Background(), sandbox.Request{
			Workspace: work,
			Argv:      []string{"cat", "work.txt"},
			Timeout:   20 * time.Second,
		})
		if err != nil || !strings.Contains(open.Stdout, "workspace-note") {
			t.Fatalf("workspace file was not readable: %+v err %v", open, err)
		}
	}
	caps, err := execer.Capabilities(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if caps.FilesystemIsolation {
		t.Fatal("FilesystemIsolation must stay false")
	}
	if len(caps.SensitivePathsMasked) != 1 || caps.SensitivePathsMasked[0] != sshDir {
		t.Fatalf("masked %#v", caps.SensitivePathsMasked)
	}
}

func TestDangerCancelKillsProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process-group cancellation is unverified on Windows")
	}
	dir := t.TempDir()
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionDangerFullAccess
	execer := newCommandExecutor(cfg, t.TempDir(), "", "", nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		time.Sleep(150 * time.Millisecond)
		cancel()
		close(done)
	}()
	_, err := execer.Execute(ctx, sandbox.Request{
		Workspace: dir,
		Argv:      []string{"sleep", "30"},
		Timeout:   time.Minute,
	})
	<-done
	if err == nil || !errors.Is(err, agent.ErrRunCancelled) {
		t.Fatalf("err=%v", err)
	}
	time.Sleep(100 * time.Millisecond)
	out, _ := exec.Command("pgrep", "-f", "sleep 30").CombinedOutput()
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("sleep survived cancel: %s", out)
	}
}

func TestManagedCommandDoesNotInheritHostSecrets(t *testing.T) {
	t.Setenv("FAKE_API_KEY", "host-secret-value")
	ws := t.TempDir()
	cfg := config.Default()
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Workspace.Root = ws
	cfg.Sandbox.Mode = sandbox.ModeManaged
	cfg.Journal.Enabled = false
	cfg.Model.Generation.Stream = boolPtr(false)
	mdl := mockmodel.New("env", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		return toolCall("run_command", `{"argv":["sh","-c","printf 'ENV_CHECK:%s\\n' \"${FAKE_API_KEY:-}\""]}`), nil
	})
	if runtime.GOOS != "windows" {
		requireManagedSandbox(t)
	}
	rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "env", Workspace: ws, Message: "print",
	})
	if err != nil {
		t.Fatal(err)
	}
	blob := eventBlob(collect(t, h))
	if strings.Contains(blob, "host-secret-value") {
		t.Fatalf("managed command inherited FAKE_API_KEY: %s", blob)
	}
	if runtime.GOOS == "windows" {
		if !strings.Contains(blob, "sandbox unavailable") {
			t.Fatalf("expected windows managed command to fail closed: %s", blob)
		}
		return
	}
	if !strings.Contains(blob, "ENV_CHECK:") {
		t.Fatalf("managed command did not execute inside workspace: %s", blob)
	}
	if !strings.Contains(blob, "managed") {
		t.Fatalf("command did not run in the managed sandbox: %s", blob)
	}
}

func shellSingle(path string) string {
	return "'" + strings.ReplaceAll(path, "'", `'\''`) + "'"
}

// Probe the host OS sandbox independently of the implementation under test.
func requireManagedSandbox(t *testing.T) {
	t.Helper()
	switch runtime.GOOS {
	case "linux":
		out, err := exec.Command("bwrap", "--ro-bind", "/", "/", "--unshare-net", "--", "/bin/true").CombinedOutput()
		if err != nil {
			t.Skipf("Linux network namespace unavailable: %v %s", err, out)
		}
	case "darwin":
		out, err := exec.Command("/usr/bin/sandbox-exec", "-p", "(version 1)(allow default)", "--", "/usr/bin/true").CombinedOutput()
		if err != nil {
			t.Skipf("macOS sandbox-exec unavailable: %v %s", err, out)
		}
	default:
		t.Skipf("managed OS sandbox is not implemented on %s", runtime.GOOS)
	}
}
