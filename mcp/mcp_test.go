package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestClaudeHeaderRefParses(t *testing.T) {
	raw := []byte(`{"mcpServers":{"demo":{"url":"http://127.0.0.1/mcp","headers":{"Authorization":"Bearer ${TOKEN}"}}}}`)
	servers, err := ParseClaudeConfig(raw, "plugin")
	if err != nil {
		t.Fatal(err)
	}
	if len(servers) != 1 || servers[0].Headers["Authorization"] != "Bearer ${TOKEN}" || servers[0].Enabled {
		t.Fatalf("%#v", servers)
	}
}

func TestMergeOrderAndRedaction(t *testing.T) {
	user := []Server{{Name: "a", Transport: "stdio", Command: "echo", Enabled: true, Headers: map[string]string{"Authorization": "env:TOKEN"}}}
	project := []Server{{Name: "a", Transport: "stdio", Command: "other", Enabled: false}, {Name: "b", Transport: "sse", URL: "http://127.0.0.1/mcp", Enabled: true}}
	got, err := Merge(user, project)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "a" || got[0].Command != "other" || got[0].Enabled || got[1].Name != "b" {
		t.Fatalf("%#v", got)
	}
	if _, err := Merge([]Server{{Name: "x", Headers: map[string]string{"Authorization": "sk-plaintext"}}}); err == nil {
		t.Fatal("expected header rejection")
	}
}

func TestStdioPermissionDoesNotConnect(t *testing.T) {
	called := false
	server := Server{Name: "demo", Transport: "stdio", Command: "echo", Enabled: true}
	_, err := Connect(context.Background(), server, func(command string) error {
		return errors.New("denied")
	}, ConnectorFunc(func(ctx context.Context, server Server) (Status, error) {
		called = true
		return Status{}, nil
	}))
	if err == nil {
		t.Fatal("expected denial")
	}
	if called {
		t.Fatal("connector ran after denial")
	}
}

func TestParseClaudeConfig(t *testing.T) {
	raw := []byte(`{"mcpServers":{"z":{"command":"echo","args":["z"]},"a":{"url":"http://127.0.0.1/sse"}}}`)
	got, err := ParseClaudeConfig(raw, "plugin")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "a" || got[0].Transport != "sse" || got[1].Name != "z" || got[1].Transport != "stdio" {
		t.Fatalf("%#v", got)
	}
}

type ConnectorFunc func(context.Context, Server) (Status, error)

func (f ConnectorFunc) Connect(ctx context.Context, server Server) (Status, error) {
	return f(ctx, server)
}

func TestStartupErrorSemanticsAndCredentialSentinels(t *testing.T) {
	cancelled := &StartupError{Server: "s1", Transport: "streamable", Stage: StageInitialize, Reason: ReasonCancelled, Detail: "request cancelled"}
	if !errors.Is(cancelled, context.Canceled) || errors.Is(cancelled, context.DeadlineExceeded) {
		t.Fatalf("unexpected unwrap for cancelled: %v", cancelled.Unwrap())
	}
	timedOut := &StartupError{Server: "s2", Transport: "stdio", Stage: StageInit, Reason: ReasonTimeout, Detail: "request timed out"}
	if !errors.Is(timedOut, context.DeadlineExceeded) || errors.Is(timedOut, context.Canceled) {
		t.Fatalf("unexpected unwrap for timeout: %v", timedOut.Unwrap())
	}
	auth := &StartupError{Server: "s3", Transport: "sse", Stage: StageInitialize, Reason: ReasonAuthFailed, HTTPStatus: 401, Detail: "HTTP status 401"}
	if auth.Unwrap() != nil {
		t.Fatalf("expected nil unwrap for auth failure, got %v", auth.Unwrap())
	}
	if !strings.Contains(auth.Error(), "s3") || !strings.Contains(auth.Error(), "initialize/auth_failed") {
		t.Fatalf("unexpected error string: %q", auth.Error())
	}
	raw, err := json.Marshal(auth)
	if err != nil {
		t.Fatal(err)
	}
	var back StartupError
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back != *auth {
		t.Fatalf("roundtrip mismatch: got %+v want %+v", back, *auth)
	}

	if _, _, err := ResolveHeaders(map[string]string{"Authorization": "env:MISSING_MCP_UNIT_TEST_VAR"}, HeaderPolicy{}); !errors.Is(err, ErrCredentialMissing) {
		t.Fatalf("expected ErrCredentialMissing, got %v", err)
	}
	if _, err := ResolveRef("file:/tmp/nope", HeaderPolicy{Plugin: true}); !errors.Is(err, ErrCredentialDenied) {
		t.Fatalf("expected ErrCredentialDenied for plugin file:, got %v", err)
	}
	if _, err := ResolveRef("env:SECRET", HeaderPolicy{Plugin: true}); !errors.Is(err, ErrCredentialDenied) {
		t.Fatalf("expected ErrCredentialDenied for plugin env:, got %v", err)
	}
}

func TestCheckRefPolicy(t *testing.T) {
	policy := HeaderPolicy{
		Plugin:   true,
		AllowEnv: map[string]struct{}{"ALLOWED_TOKEN": {}},
	}
	if err := CheckRef("env:ALLOWED_TOKEN", policy); err != nil {
		t.Fatalf("allowed env rejected: %v", err)
	}
	if err := CheckRef("Bearer ${ALLOWED_TOKEN}", policy); err != nil {
		t.Fatalf("allowed interpolation rejected: %v", err)
	}
	if err := CheckRef("file:/etc/passwd", policy); !errors.Is(err, ErrCredentialDenied) {
		t.Fatalf("expected plugin file: ErrCredentialDenied, got %v", err)
	}
	if err := CheckRef("env:SECRET_TOKEN", policy); !errors.Is(err, ErrCredentialDenied) {
		t.Fatalf("expected unlisted env: ErrCredentialDenied, got %v", err)
	}
	if err := CheckRef("Bearer ${SECRET_TOKEN}", policy); !errors.Is(err, ErrCredentialDenied) {
		t.Fatalf("expected unlisted ${NAME} ErrCredentialDenied, got %v", err)
	}
	if err := CheckRef("plaintext", policy); err == nil {
		t.Fatal("expected plaintext rejection")
	}
}
