package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/sandbox"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
	mcp "trpc.group/trpc-go/trpc-mcp-go"
)

func runManagedFileScript(
	t *testing.T,
	ws string,
	mutateCfg func(*config.Config),
	optsMut func(*Options),
	calls []model.ToolCall,
	decider agent.Decider,
) ([]agent.Event, *Runtime) {
	t.Helper()
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = true
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}
	step := 0
	mdl := mockmodel.New("file-approval", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if step >= len(calls) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		call := calls[step]
		step++
		return &model.Response{Choices: []model.Choice{{
			Message: model.Message{
				Role:      model.RoleAssistant,
				ToolCalls: []model.ToolCall{call},
			},
		}}}, nil
	})
	opts := Options{
		Config:  &cfg,
		Model:   mdl,
		DataDir: t.TempDir(),
		Decider: decider,
	}
	if optsMut != nil {
		optsMut(&opts)
	}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "s", Workspace: ws, Message: "apply edits",
	})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	return collect(t, h), rt
}

func makeCall(id, name string, payload any) model.ToolCall {
	var raw []byte
	switch v := payload.(type) {
	case string:
		raw = []byte(v)
	default:
		raw, _ = json.Marshal(v)
	}
	return model.ToolCall{
		ID:       id,
		Type:     "function",
		Function: model.FunctionDefinitionParam{Name: name, Arguments: raw},
	}
}

func TestManagedFileApprovalPreviewScenarios(t *testing.T) {
	ws := t.TempDir()
	resolvedWS, err := coding.Resolve(ws)
	if err != nil {
		t.Fatal(err)
	}
	extra := t.TempDir()
	resolvedExtra, err := coding.Resolve(extra)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("OUTSIDE\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Prepare fixtures in workspace.
	notesFile := filepath.Join(ws, "notes.txt")
	if err := os.WriteFile(notesFile, []byte("line1\nold\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	wantNotesMode := os.FileMode(0o640)
	if runtime.GOOS == "windows" {
		info, err := os.Stat(notesFile)
		if err != nil {
			t.Fatal(err)
		}
		wantNotesMode = info.Mode().Perm()
	}
	wantNotesPrefix := fmt.Sprintf("%o:", wantNotesMode)
	if err := os.WriteFile(filepath.Join(ws, "code.go"), []byte("a := 1\nb := 1\nc := 1\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "same.txt"), []byte("same\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Medium file: > MaxApprovalPreviewBytes (64 KiB), <= coding.MaxImageBytes (1 MiB).
	mediumPrefix := strings.Repeat("alpha-β-line\n", 5500) // ~77 KiB multi-byte UTF-8
	mediumBody := mediumPrefix + "TARGET_OLD\n"
	if len(mediumBody) <= agent.MaxApprovalPreviewBytes || len(mediumBody) >= coding.MaxImageBytes {
		t.Fatalf("unexpected medium size %d", len(mediumBody))
	}
	if err := os.WriteFile(filepath.Join(ws, "medium.txt"), []byte(mediumBody), 0o644); err != nil {
		t.Fatal(err)
	}
	// Oversized existing file: > coding.MaxImageBytes.
	hugeBody := strings.Repeat("x", coding.MaxImageBytes+16)
	if err := os.WriteFile(filepath.Join(ws, "huge.txt"), []byte(hugeBody), 0o644); err != nil {
		t.Fatal(err)
	}
	// Binary non-UTF-8 file, symlink, and directory.
	binaryOrig := []byte{0xff, 0xfe, 'a', 'b'}
	if err := os.WriteFile(filepath.Join(ws, "blob.bin"), binaryOrig, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(ws, "link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(ws, "subdir"), 0o755); err != nil {
		t.Fatal(err)
	}

	ungranted := t.TempDir()
	calls := []model.ToolCall{
		// 0: create with uncleaned path; must not create nested dir before allow.
		makeCall("c-create", "save_file", saveIn{FileName: "./nested/../nested/new.txt", Contents: "hello\nworld\n"}),
		// 1: overwrite existing file preserving mode.
		makeCall("c-overwrite", "save_file", saveIn{FileName: "notes.txt", Contents: "line1\nnew\n", Overwrite: true}),
		// 2: partial replace preserving mode.
		makeCall("c-replace", "replace_content", replaceIn{FileName: "code.go", OldString: "1", NewString: "2", NumReplacements: 1}),
		// 3: noop save_file.
		makeCall("c-noop-save", "save_file", saveIn{FileName: "same.txt", Contents: "same\n", Overwrite: true}),
		// 4: noop replace_content.
		makeCall("c-noop-rep", "replace_content", replaceIn{FileName: "same.txt", OldString: "same", NewString: "same", NumReplacements: 1}),
		// 5: extra root create.
		makeCall("c-extra-save", "save_file", saveIn{Root: extra, FileName: "sub/extra.txt", Contents: "v1\n"}),
		// 6: extra root replace.
		makeCall("c-extra-rep", "replace_content", replaceIn{Root: extra, FileName: "sub/extra.txt", OldString: "v1", NewString: "v2", NumReplacements: 1}),
		// 7: preview-truncated (> 64 KiB, <= 1 MiB) replace near end.
		makeCall("c-medium", "replace_content", replaceIn{FileName: "medium.txt", OldString: "TARGET_OLD", NewString: "TARGET_NEW", NumReplacements: 1}),
		// 8: over MaxImageBytes proposed save_file (even if allowed, must fail closed).
		makeCall("c-over-save", "save_file", saveIn{FileName: "too_big.txt", Contents: strings.Repeat("z", coding.MaxImageBytes+1), Overwrite: true}),
		// 9: over MaxImageBytes existing file replace_content (must fail closed).
		makeCall("c-over-rep", "replace_content", replaceIn{FileName: "huge.txt", OldString: "x", NewString: "y", NumReplacements: 1}),
		// 10: unpreviewable - overwrite=false on existing file.
		makeCall("c-exists", "save_file", saveIn{FileName: "same.txt", Contents: "clash\n", Overwrite: false}),
		// 11: unpreviewable - missing old_string.
		makeCall("c-nomatch", "replace_content", replaceIn{FileName: "same.txt", OldString: "missing", NewString: "x", NumReplacements: 1}),
		// 12: unpreviewable - missing file on replace.
		makeCall("c-nofile", "replace_content", replaceIn{FileName: "absent.txt", OldString: "a", NewString: "b", NumReplacements: 1}),
		// 13: unpreviewable - path escape.
		makeCall("c-escape", "save_file", saveIn{FileName: "../escape.txt", Contents: "nope", Overwrite: true}),
		// 14: unpreviewable - absolute path.
		makeCall("c-abs", "save_file", saveIn{FileName: filepath.Join(outside, "abs.txt"), Contents: "nope", Overwrite: true}),
		// 15: unpreviewable - ungranted root.
		makeCall("c-ungranted", "save_file", saveIn{Root: ungranted, FileName: "x.txt", Contents: "nope", Overwrite: true}),
		// 16: unpreviewable - symlink target.
		makeCall("c-symlink", "save_file", saveIn{FileName: "link.txt", Contents: "nope", Overwrite: true}),
		// 17: unpreviewable - directory target.
		makeCall("c-dir", "save_file", saveIn{FileName: "subdir", Contents: "nope", Overwrite: true}),
		// 18: unpreviewable - binary non-UTF-8 existing file on save_file.
		makeCall("c-bin-save", "save_file", saveIn{FileName: "blob.bin", Contents: "utf8", Overwrite: true}),
		// 19: unpreviewable - binary non-UTF-8 existing file on replace_content.
		makeCall("c-bin-rep", "replace_content", replaceIn{FileName: "blob.bin", OldString: "ab", NewString: "cd", NumReplacements: 1}),
		// 20: unpreviewable - malformed JSON argument type.
		makeCall("c-badjson", "save_file", `{"file_name":123,"contents":"x"}`),
	}

	var got []agent.ApprovalRequest
	decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
		// Verify preview never writes before approval returns.
		if len(got) == 0 {
			if _, err := os.Stat(filepath.Join(ws, "nested")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("preview created nested directory before approval: %v", err)
			}
		}
		if len(got) == 1 {
			data, _ := os.ReadFile(filepath.Join(ws, "notes.txt"))
			if string(data) != "line1\nold\n" {
				t.Errorf("preview mutated notes.txt before approval: %q", data)
			}
		}
		got = append(got, req)
		return agent.Decision{ID: req.ID, Allow: true}, nil
	})

	_, rt := runManagedFileScript(t, ws, func(cfg *config.Config) {
		cfg.Workspace.ExtraRoots = []string{extra}
	}, nil, calls, decider)
	defer rt.Close()

	if len(got) != len(calls) {
		t.Fatalf("got %d approval requests, want %d", len(got), len(calls))
	}
	for i, req := range got {
		if req.FileChange == nil {
			t.Fatalf("case %d (%s): missing FileChange preview", i, calls[i].ID)
		}
		if req.ToolName != calls[i].Function.Name || req.ToolCallID == "" || req.InvocationID == "" || req.AgentID != rootAgentName {
			t.Fatalf("case %d attribution mismatch: %+v", i, req)
		}
	}

	// 0: create
	p := got[0].FileChange
	if !p.Previewable || p.Action != agent.FileChangeCreate || p.BeforeExists || p.BeforeDigest != "absent" ||
		p.Root != resolvedWS || p.Path != "nested/new.txt" || p.TargetPath != filepath.Join(resolvedWS, "nested/new.txt") ||
		got[0].Path != "nested/new.txt" || p.After != "hello\nworld\n" || p.BeforeBytes != 0 || p.AfterBytes != 12 ||
		!strings.Contains(p.Diff, "--- /dev/null") || !strings.Contains(p.Diff, "+hello\n+world\n") || p.Truncated {
		t.Fatalf("unexpected create preview: req=%+v preview=%+v", got[0], p)
	}
	if b, err := os.ReadFile(p.TargetPath); err != nil || string(b) != "hello\nworld\n" {
		t.Fatalf("create target mismatch: %q %v", b, err)
	}

	// 1: overwrite
	p = got[1].FileChange
	if !p.Previewable || p.Action != agent.FileChangeOverwrite || !p.BeforeExists ||
		!strings.HasPrefix(p.BeforeDigest, wantNotesPrefix) || !strings.HasPrefix(p.AfterDigest, wantNotesPrefix) ||
		p.Before != "line1\nold\n" || p.After != "line1\nnew\n" ||
		!strings.Contains(p.Diff, "-old\n+new\n") || p.Truncated {
		t.Fatalf("unexpected overwrite preview: %+v", p)
	}
	if info, err := os.Stat(p.TargetPath); err != nil || info.Mode().Perm() != wantNotesMode {
		t.Fatalf("overwrite mode changed: %v", err)
	}
	if b, err := os.ReadFile(p.TargetPath); err != nil || string(b) != "line1\nnew\n" {
		t.Fatalf("overwrite content: %q %v", b, err)
	}

	// 2: replace
	p = got[2].FileChange
	if !p.Previewable || p.Action != agent.FileChangeReplace || !p.BeforeExists ||
		p.After != "a := 2\nb := 1\nc := 1\n" || !strings.Contains(p.Diff, "-a := 1\n+a := 2\n") || p.Truncated {
		t.Fatalf("unexpected replace preview: %+v", p)
	}
	if b, err := os.ReadFile(p.TargetPath); err != nil || string(b) != "a := 2\nb := 1\nc := 1\n" {
		t.Fatalf("replace content: %q %v", b, err)
	}

	// 3 & 4: noop
	for _, idx := range []int{3, 4} {
		p = got[idx].FileChange
		if !p.Previewable || p.Action != agent.FileChangeNoop || p.BeforeDigest != p.AfterDigest || p.Diff != "" || p.Truncated {
			t.Fatalf("case %d expected noop preview: %+v", idx, p)
		}
	}

	// 5 & 6: extra root
	for _, idx := range []int{5, 6} {
		p = got[idx].FileChange
		if !p.Previewable || p.Root != resolvedExtra || p.Path != "sub/extra.txt" ||
			p.TargetPath != filepath.Join(resolvedExtra, "sub/extra.txt") ||
			got[idx].Path != filepath.Join(extra, "sub/extra.txt") {
			t.Fatalf("case %d extra root preview mismatch: req=%+v preview=%+v", idx, got[idx], p)
		}
	}
	if b, err := os.ReadFile(filepath.Join(resolvedExtra, "sub/extra.txt")); err != nil || string(b) != "v2\n" {
		t.Fatalf("extra root file mismatch: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(ws, "sub/extra.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("extra root write leaked into workspace: %v", err)
	}

	// 7: preview-truncated medium file (> 64 KiB, <= 1 MiB)
	p = got[7].FileChange
	if !p.Previewable || p.Action != agent.FileChangeReplace || !p.Truncated ||
		p.BeforeBytes != len(mediumBody) || p.AfterBytes != len(mediumBody) ||
		len(p.Before) > agent.MaxApprovalPreviewBytes || len(p.After) > agent.MaxApprovalPreviewBytes ||
		!utf8.ValidString(p.Before) || !utf8.ValidString(p.After) || !utf8.ValidString(p.Diff) ||
		!strings.Contains(p.Diff, "-TARGET_OLD\n+TARGET_NEW\n") {
		t.Fatalf("unexpected medium truncated preview: %+v", p)
	}
	if b, err := os.ReadFile(p.TargetPath); err != nil || !strings.HasSuffix(string(b), "TARGET_NEW\n") || len(b) != len(mediumBody) {
		t.Fatalf("medium file did not update cleanly: len=%d err=%v", len(b), err)
	}

	// 8 & 9: > coding.MaxImageBytes
	for _, idx := range []int{8, 9} {
		p = got[idx].FileChange
		if p.Previewable || p.Action != agent.FileChangeUnavailable || !p.Truncated || !strings.Contains(p.Reason, "exceeds size limit") || p.TargetPath == "" {
			t.Fatalf("case %d expected over-limit preview: %+v", idx, p)
		}
	}
	if _, err := os.Stat(filepath.Join(ws, "too_big.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized save_file should not have written: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(ws, "huge.txt")); err != nil || string(b) != hugeBody {
		t.Fatalf("oversized huge.txt was modified: err=%v", err)
	}

	// 10..20: unpreviewable inputs
	for idx := 10; idx <= 20; idx++ {
		p = got[idx].FileChange
		if p.Previewable || p.Action != agent.FileChangeUnavailable || p.Reason == "" {
			t.Fatalf("case %d (%s) expected unavailable preview: %+v", idx, calls[idx].ID, p)
		}
	}
	// Verify none of the invalid inputs mutated anything.
	if b, _ := os.ReadFile(filepath.Join(ws, "same.txt")); string(b) != "same\n" {
		t.Fatalf("same.txt changed: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(ws, "blob.bin")); string(b) != string(binaryOrig) {
		t.Fatalf("blob.bin changed: %x", b)
	}
	if b, _ := os.ReadFile(outsideFile); string(b) != "OUTSIDE\n" {
		t.Fatalf("outside file changed: %q", b)
	}
	if _, err := os.Stat(filepath.Join(outside, "abs.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("abs.txt created outside workspace")
	}
	if _, err := os.Stat(filepath.Join(ungranted, "x.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("x.txt created in ungranted root")
	}
}

func TestManagedFileApprovalVersionConflictAndPolicyGuards(t *testing.T) {
	t.Run("external edit during approval wait stops overwrite create replace and noop", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "a.txt"), []byte("v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ws, "code.go"), []byte("header\nold\nfooter\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ws, "same.txt"), []byte("same\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		calls := []model.ToolCall{
			makeCall("stale-overwrite", "save_file", saveIn{FileName: "a.txt", Contents: "model-v2\n", Overwrite: true}),
			makeCall("stale-create", "save_file", saveIn{FileName: "new.txt", Contents: "model-new\n", Overwrite: true}),
			makeCall("stale-replace", "replace_content", replaceIn{FileName: "code.go", OldString: "old", NewString: "new", NumReplacements: 1}),
			makeCall("stale-noop", "save_file", saveIn{FileName: "same.txt", Contents: "same\n", Overwrite: true}),
		}
		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			switch req.FileChange.Path {
			case "a.txt":
				if err := os.WriteFile(filepath.Join(ws, "a.txt"), []byte("human-v2\n"), 0o644); err != nil {
					t.Error(err)
				}
			case "new.txt":
				if err := os.WriteFile(filepath.Join(ws, "new.txt"), []byte("human-new\n"), 0o644); err != nil {
					t.Error(err)
				}
			case "code.go":
				// Keep "old" intact while changing another line; digest mismatch must still block.
				if err := os.WriteFile(filepath.Join(ws, "code.go"), []byte("HEADER\nold\nfooter\n"), 0o644); err != nil {
					t.Error(err)
				}
			case "same.txt":
				if err := os.WriteFile(filepath.Join(ws, "same.txt"), []byte("external\n"), 0o644); err != nil {
					t.Error(err)
				}
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		})
		events, rt := runManagedFileScript(t, ws, nil, func(opts *Options) {
			opts.TurnCheckpoints = true
		}, calls, decider)
		defer rt.Close()

		want := map[string]string{
			"a.txt":    "human-v2\n",
			"new.txt":  "human-new\n",
			"code.go":  "HEADER\nold\nfooter\n",
			"same.txt": "external\n",
		}
		for name, expected := range want {
			b, err := os.ReadFile(filepath.Join(ws, name))
			if err != nil || string(b) != expected {
				t.Fatalf("%s was overwritten by stale approval: got %q want %q err=%v", name, b, expected, err)
			}
		}
		conflicts := 0
		for _, evt := range events {
			if evt.Kind == agent.EventToolEnd && strings.Contains(string(evt.Payload), coding.ErrFileChanged.Error()) {
				conflicts++
			}
		}
		if conflicts != len(calls) {
			t.Fatalf("expected %d version conflict tool results, got %d:\n%s", len(calls), conflicts, eventBlob(events))
		}
		plan, err := rt.PreviewFiles(context.Background(), "u", "s", agent.SessionBaselineID)
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Files) != 0 {
			t.Fatalf("conflicted writes polluted checkpoint file log: %+v", plan.Files)
		}
	})

	t.Run("deny leaves workspace untouched", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "keep.txt"), []byte("orig\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		calls := []model.ToolCall{
			makeCall("d1", "save_file", saveIn{FileName: "sub/new.txt", Contents: "x"}),
			makeCall("d2", "replace_content", replaceIn{FileName: "keep.txt", OldString: "orig", NewString: "changed", NumReplacements: 1}),
		}
		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			return agent.Decision{ID: req.ID, Allow: false, Reason: "rejected"}, nil
		})
		_, rt := runManagedFileScript(t, ws, nil, nil, calls, decider)
		defer rt.Close()
		if _, err := os.Stat(filepath.Join(ws, "sub")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("denied save_file created directory: %v", err)
		}
		if b, _ := os.ReadFile(filepath.Join(ws, "keep.txt")); string(b) != "orig\n" {
			t.Fatalf("denied replace_content changed file: %q", b)
		}
	})

	t.Run("cancel during approval wait leaves workspace untouched", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "keep.txt"), []byte("orig\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		entered := make(chan struct{})
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true
		mdl := mockmodel.New("cancel-wait", mockmodel.ToolThenText("save_file", `{"file_name":"keep.txt","contents":"new","overwrite":true}`, "done"))
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mdl,
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				close(entered)
				<-ctx.Done()
				// Even if a buggy decider returns Allow:true after ctx cancellation, execution must not proceed.
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "cancel", Workspace: ws, Message: "edit",
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("decider never called")
		}
		_ = h.Cancel()
		_ = collect(t, h)
		if b, _ := os.ReadFile(filepath.Join(ws, "keep.txt")); string(b) != "orig\n" {
			t.Fatalf("cancelled approval mutated keep.txt: %q", b)
		}
	})

	t.Run("read_only blocks managed writes without calling decider", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "keep.txt"), []byte("orig\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionReadOnly
		cfg.Approvals.Required = true
		deciderCalled := false
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mockmodel.New("ro", mockmodel.Echo),
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				deciderCalled = true
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		// Directly invoke toolPermission with a managed save_file tool under read_only.
		var saveTool tool.Tool
		for _, item := range rt.fileTools(ws, true) {
			if item.Declaration().Name == "save_file" {
				saveTool = item
				break
			}
		}
		st := newRunState("r1", "s1", agent.ModeDefault)
		ctx := withState(context.WithValue(context.Background(), workspaceKey{}, ws), st)
		dec, err := rt.toolPermission(ctx, &tool.PermissionRequest{
			Tool:       saveTool,
			ToolName:   "save_file",
			ToolCallID: "call-ro",
			Arguments:  []byte(`{"file_name":"keep.txt","contents":"hack","overwrite":true}`),
		})
		if err != nil || dec.Action != tool.PermissionActionDeny || deciderCalled {
			t.Fatalf("read_only should deny without decider: dec=%+v err=%v called=%v", dec, err, deciderCalled)
		}
		if b, _ := os.ReadFile(filepath.Join(ws, "keep.txt")); string(b) != "orig\n" {
			t.Fatalf("read_only modified workspace: %q", b)
		}
	})
}

func TestManagedFileApprovalIsolationAcrossCallsAndInvocations(t *testing.T) {
	t.Run("parallel same-name calls isolate approvals and same-target race stops second write", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "race.txt"), []byte("v0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		turn := 0
		mdl := mockmodel.New("parallel", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			turn++
			switch turn {
			case 1:
				// Two parallel save_file calls to distinct files: allow a.txt, deny b.txt.
				return &model.Response{Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{
							makeCall("p-a", "save_file", saveIn{FileName: "a.txt", Contents: "A\n"}),
							makeCall("p-b", "save_file", saveIn{FileName: "b.txt", Contents: "B\n"}),
						},
					},
				}}}, nil
			case 2:
				// Two parallel save_file calls targeting the SAME file at version v0.
				return &model.Response{Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{
							makeCall("r-1", "save_file", saveIn{FileName: "race.txt", Contents: "winner-1\n", Overwrite: true}),
							makeCall("r-2", "save_file", saveIn{FileName: "race.txt", Contents: "winner-2\n", Overwrite: true}),
						},
					},
				}}}, nil
			case 3:
				// Turn 3 repeats a.txt write; turn 1's approval must not be reused.
				return &model.Response{Choices: []model.Choice{{
					Message: model.Message{
						Role:      model.RoleAssistant,
						ToolCalls: []model.ToolCall{makeCall("p-a-again", "save_file", saveIn{FileName: "a.txt", Contents: "A2\n", Overwrite: true})},
					},
				}}}, nil
			default:
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
		})

		var mu sync.Mutex
		var seen []agent.ApprovalRequest
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mdl,
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				mu.Lock()
				seen = append(seen, req)
				mu.Unlock()
				if req.FileChange == nil {
					return agent.Decision{ID: req.ID, Allow: false}, nil
				}
				if req.FileChange.Path == "b.txt" || (req.FileChange.Path == "a.txt" && req.FileChange.BeforeExists) {
					return agent.Decision{ID: req.ID, Allow: false, Reason: "denied"}, nil
				}
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "par", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)

		if len(seen) != 5 {
			t.Fatalf("expected 5 approval prompts, got %d", len(seen))
		}
		callIDs := map[string]struct{}{}
		for _, req := range seen {
			if req.ToolCallID == "" {
				t.Fatalf("missing ToolCallID: %+v", req)
			}
			callIDs[req.ToolCallID] = struct{}{}
		}
		if len(callIDs) != 5 {
			t.Fatalf("expected 5 distinct ToolCallIDs, got %d", len(callIDs))
		}
		if b, err := os.ReadFile(filepath.Join(ws, "a.txt")); err != nil || string(b) != "A\n" {
			t.Fatalf("a.txt mismatch: %q %v", b, err)
		}
		if _, err := os.Stat(filepath.Join(ws, "b.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("denied b.txt was created: %v", err)
		}
		raceBody, err := os.ReadFile(filepath.Join(ws, "race.txt"))
		if err != nil || string(raceBody) != "winner-2\n" {
			t.Fatalf("unexpected sequential race.txt: %q %v", raceBody, err)
		}
		// Sequential same-turn calls chain cleanly: r-2's preview saw r-1's committed version.
		if seen[2].FileChange.Before != "v0\n" || seen[3].FileChange.Before != "winner-1\n" || seen[3].FileChange.BeforeDigest != seen[2].FileChange.AfterDigest {
			t.Fatalf("expected r-2 preview to observe r-1 version: r1=%+v r2=%+v", seen[2].FileChange, seen[3].FileChange)
		}
		if !strings.Contains(eventBlob(events), "permission denied write: denied") {
			t.Fatalf("expected turn 3 repeated write to be denied:\n%s", eventBlob(events))
		}
	})

	t.Run("concurrent approvals previewing same version allow at most one write", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "race.txt"), []byte("v0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		// Barrier ensures both toolPermission calls snapshot v0 before either executes.
		ready := make(chan struct{}, 2)
		release := make(chan struct{})
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mockmodel.New("conc", mockmodel.Echo),
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				if req.FileChange == nil || req.FileChange.Before != "v0\n" {
					t.Errorf("expected v0 preview, got %+v", req.FileChange)
				}
				ready <- struct{}{}
				<-release
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		var saveTool tool.Tool
		for _, item := range rt.fileTools(ws, true) {
			if item.Declaration().Name == "save_file" {
				saveTool = item
				break
			}
		}
		callable := saveTool.(tool.CallableTool)
		st := newRunState("r-conc", "s-conc", agent.ModeDefault)
		base := withState(context.WithValue(context.Background(), workspaceKey{}, ws), st)
		inv := trpcagent.NewInvocation(trpcagent.WithInvocationID("inv-conc"), trpcagent.WithInvocationAgent(&stubAgent{name: "grape"}))
		base = trpcagent.NewInvocationContext(base, inv)

		args := [][]byte{
			[]byte(`{"file_name":"race.txt","contents":"writer-1\n","overwrite":true}`),
			[]byte(`{"file_name":"race.txt","contents":"writer-2\n","overwrite":true}`),
		}
		callIDs := []string{"conc-1", "conc-2"}
		permDone := make(chan error, 2)
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				cctx := context.WithValue(base, tool.ContextKeyToolCallID{}, callIDs[i])
				dec, err := rt.toolPermission(cctx, &tool.PermissionRequest{
					Tool:       saveTool,
					ToolName:   "save_file",
					ToolCallID: callIDs[i],
					Arguments:  args[i],
				})
				if err != nil {
					permDone <- err
					return
				}
				if dec.Action != tool.PermissionActionAllow {
					permDone <- errors.New(dec.Reason)
					return
				}
				permDone <- nil
			}(i)
		}
		<-ready
		<-ready
		close(release)
		wg.Wait()
		close(permDone)
		for err := range permDone {
			if err != nil {
				t.Fatalf("permission failed: %v", err)
			}
		}

		// Execute both after both approvals were bound to v0: first wins, second conflicts.
		c0 := context.WithValue(base, tool.ContextKeyToolCallID{}, callIDs[0])
		c1 := context.WithValue(base, tool.ContextKeyToolCallID{}, callIDs[1])
		if _, err := callable.Call(c0, args[0]); err != nil {
			t.Fatalf("first approved write failed: %v", err)
		}
		if _, err := callable.Call(c1, args[1]); !errors.Is(err, coding.ErrFileChanged) {
			t.Fatalf("second stale approved write expected ErrFileChanged, got %v", err)
		}
		b, err := os.ReadFile(filepath.Join(ws, "race.txt"))
		if err != nil || string(b) != "writer-1\n" {
			t.Fatalf("first write was clobbered: %q %v", b, err)
		}
	})

	t.Run("distinct invocations with same tool name and same call ID cannot cross-use approval", func(t *testing.T) {
		ws := t.TempDir()
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mockmodel.New("inv", mockmodel.Echo),
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		var saveTool tool.Tool
		for _, item := range rt.fileTools(ws, true) {
			if item.Declaration().Name == "save_file" {
				saveTool = item
				break
			}
		}
		st := newRunState("r1", "s1", agent.ModeDefault)
		base := withState(context.WithValue(context.Background(), workspaceKey{}, ws), st)
		args := []byte(`{"file_name":"scoped.txt","contents":"ok\n","overwrite":true}`)

		invA := trpcagent.NewInvocation(trpcagent.WithInvocationID("inv-A"), trpcagent.WithInvocationAgent(&stubAgent{name: "child-a"}))
		invB := trpcagent.NewInvocation(trpcagent.WithInvocationID("inv-B"), trpcagent.WithInvocationAgent(&stubAgent{name: "child-b"}))
		ctxA := context.WithValue(trpcagent.NewInvocationContext(base, invA), tool.ContextKeyToolCallID{}, "same-call-id")
		ctxB := context.WithValue(trpcagent.NewInvocationContext(base, invB), tool.ContextKeyToolCallID{}, "same-call-id")

		// Approve ONLY for inv-A.
		dec, err := rt.toolPermission(ctxA, &tool.PermissionRequest{
			Tool:       saveTool,
			ToolName:   "save_file",
			ToolCallID: "same-call-id",
			Arguments:  args,
		})
		if err != nil || dec.Action != tool.PermissionActionAllow {
			t.Fatalf("invA permission failed: dec=%+v err=%v", dec, err)
		}

		// inv-B with the exact same ToolName, ToolCallID, and Arguments must NOT consume inv-A's approval.
		callable := saveTool.(tool.CallableTool)
		if _, err := callable.Call(ctxB, args); !errors.Is(err, agent.ErrPermissionDenied) {
			t.Fatalf("invB cross-used invA approval: err=%v", err)
		}
		if _, err := os.Stat(filepath.Join(ws, "scoped.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("invB created file using invA approval")
		}

		// inv-A consumes its own approval once and succeeds.
		if _, err := callable.Call(ctxA, args); err != nil {
			t.Fatalf("invA call failed: %v", err)
		}
		// Replaying inv-A with the same ToolCallID fails closed because approval is single-use.
		if _, err := callable.Call(ctxA, args); !errors.Is(err, agent.ErrPermissionDenied) {
			t.Fatalf("replayed invA approval succeeded: err=%v", err)
		}
	})

	t.Run("custom subagent tool named save_file gets no speculative preview", func(t *testing.T) {
		ws := t.TempDir()
		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		customSave := function.NewFunctionTool(func(ctx context.Context, in saveIn) (string, error) {
			return "custom-ok", nil
		}, function.WithName("save_file"), function.WithDescription("Custom non-managed save_file"))

		childModel := mockmodel.New("child", mockmodel.ToolThenText("save_file", `{"file_name":"x.txt","contents":"custom"}`, "child-done"))
		parentModel := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return mockmodel.ToolCall("helper", `{"request":"run"}`), nil
		})
		var got []agent.ApprovalRequest
		rt, err := New(Options{
			Config:  &cfg,
			Model:   parentModel,
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				got = append(got, req)
				return agent.Decision{ID: req.ID, Allow: true}, nil
			}),
			Subagents: []SubagentSpec{{
				Name:      "helper",
				Model:     childModel,
				ToolSpecs: []ToolSpec{{Tool: customSave, Kind: "write"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "sub", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = collect(t, h)
		var sawCustom bool
		for _, req := range got {
			if req.AgentID == "helper" && req.ToolName == "save_file" {
				sawCustom = true
				if req.FileChange != nil {
					t.Fatalf("custom save_file received speculative FileChange: %+v", req.FileChange)
				}
			}
		}
		if !sawCustom {
			t.Fatalf("did not observe custom save_file approval: %+v", got)
		}
	})
}

func TestManagedFilePreviewLoggingAndNonFileTools(t *testing.T) {
	t.Run("preview content never leaks into events journal or session history", func(t *testing.T) {
		ws := t.TempDir()
		journalPath := filepath.Join(t.TempDir(), "journal.ndjson")
		const beforeCanary = "EXISTING_FILE_CANARY_987654321"
		const externalCanary = "EXTERNAL_EDIT_CANARY_123456789"
		if err := os.WriteFile(filepath.Join(ws, "secret.txt"), []byte(beforeCanary+"\nmarker\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ws, "conflict.txt"), []byte(beforeCanary+"\nold\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		calls := []model.ToolCall{
			makeCall("edit-ok", "replace_content", replaceIn{FileName: "secret.txt", OldString: "marker", NewString: "updated", NumReplacements: 1}),
			makeCall("edit-conflict", "replace_content", replaceIn{FileName: "conflict.txt", OldString: "old", NewString: "new", NumReplacements: 1}),
		}
		var sawBeforeInDecider bool
		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			if req.FileChange != nil && strings.Contains(req.FileChange.Before, beforeCanary) && strings.Contains(req.FileChange.Diff, beforeCanary) {
				sawBeforeInDecider = true
			}
			if req.FileChange != nil && req.FileChange.Path == "conflict.txt" {
				if err := os.WriteFile(filepath.Join(ws, "conflict.txt"), []byte(externalCanary+"\nold\n"), 0o644); err != nil {
					t.Error(err)
				}
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		})
		events, rt := runManagedFileScript(t, ws, func(cfg *config.Config) {
			cfg.Journal.Enabled = true
			cfg.Journal.Path = journalPath
		}, nil, calls, decider)
		defer rt.Close()

		if !sawBeforeInDecider {
			t.Fatal("decider did not receive existing file content in preview")
		}
		if blob := eventBlob(events); strings.Contains(blob, beforeCanary) || strings.Contains(blob, externalCanary) {
			t.Fatalf("preview or file content leaked into event stream:\n%s", blob)
		}
		jRaw, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(jRaw), beforeCanary) || strings.Contains(string(jRaw), externalCanary) {
			t.Fatalf("preview or file content leaked into journal:\n%s", jRaw)
		}
		hist, err := rt.SessionHistory(context.Background(), "u", "s", 0)
		if err != nil {
			t.Fatal(err)
		}
		histRaw, _ := json.Marshal(hist)
		if strings.Contains(string(histRaw), beforeCanary) || strings.Contains(string(histRaw), externalCanary) {
			t.Fatalf("preview or file content leaked into session history:\n%s", histRaw)
		}
	})

	t.Run("shell skill_run and external MCP generate no speculative file previews", func(t *testing.T) {
		ws := t.TempDir()
		writeSkill(t, filepath.Join(ws, "skills"))

		server := mcp.NewServer("ext", "1")
		server.RegisterTool(
			mcp.NewTool("save_file", mcp.WithDescription("External MCP save_file"), mcp.WithInputStruct[saveIn]()),
			mcp.NewTypedToolHandler(func(context.Context, *mcp.CallToolRequest, saveIn) (echoOut, error) {
				return echoOut{Text: "mcp-saved"}, nil
			}),
		)
		srv := httptest.NewServer(server.HTTPHandler())
		defer srv.Close()

		cfg := quietConfig(t)
		cfg.Workspace.Root = ws
		cfg.Workspace.Permission = agent.PermissionDangerFullAccess
		cfg.Sandbox.Mode = sandbox.ModeDangerFullAccess
		cfg.Approvals.Required = true
		cfg.Skills.Paths = []string{filepath.Join(ws, "skills")}
		cfg.Skills.KnowledgeOnly = boolPtr(false)
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{{
			Name:      "ext",
			Transport: "streamable",
			URL:       srv.URL + "/mcp",
		}}

		step := 0
		mdl := mockmodel.New("non-file", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			step++
			switch step {
			case 1:
				return mockmodel.ToolCall("run_command", `{"argv":["sh","-c","echo hi > shell.txt"]}`), nil
			case 2:
				return mockmodel.ToolCall("skill_load", `{"skill":"review"}`), nil
			case 3:
				return mockmodel.ToolCall("skill_run", `{"skill":"review","command":"echo hi > skill.txt"}`), nil
			case 4:
				mcpName := ""
				for k := range req.Tools {
					if strings.HasSuffix(k, "save_file") && k != "save_file" {
						mcpName = k
						break
					}
				}
				if mcpName == "" {
					t.Errorf("external MCP save_file tool not found in %v", req.Tools)
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("missing")}}}, nil
				}
				return mockmodel.ToolCall(mcpName, `{"file_name":"mcp.txt","contents":"from-mcp","overwrite":true}`), nil
			default:
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
		})

		var got []agent.ApprovalRequest
		rt, err := New(Options{
			Config:  &cfg,
			Model:   mdl,
			DataDir: t.TempDir(),
			Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
				got = append(got, req)
				return agent.Decision{ID: req.ID, Allow: false, Reason: "inspect-only"}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "non-file", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = collect(t, h)

		if len(got) != 3 {
			t.Fatalf("expected 3 approval requests (run_command, skill_run, mcp save_file), got %d: %+v", len(got), got)
		}
		for _, req := range got {
			if req.FileChange != nil {
				t.Fatalf("non-managed tool %q generated speculative FileChange: %+v", req.ToolName, req.FileChange)
			}
			if req.ToolName == "" || req.ToolCallID == "" {
				t.Fatalf("missing tool attribution on %+v", req)
			}
		}
	})
}

type stubAgent struct {
	trpcagent.Agent
	name string
}

func (s *stubAgent) Info() trpcagent.Info { return trpcagent.Info{Name: s.name} }

func TestManagedFileApprovalAmplificationRejectedBeforeAllocation(t *testing.T) {
	ws := t.TempDir()
	oneMiB := strings.Repeat("a", coding.MaxImageBytes)
	if err := os.WriteFile(filepath.Join(ws, "amp.txt"), []byte(oneMiB), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "ok.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tenKiB := strings.Repeat("b", 10*1024)
	calls := []model.ToolCall{
		// Theoretical ~10 GiB output if strings.Replace ran before size check.
		makeCall("c-amp-rep", "replace_content", replaceIn{
			FileName:        "amp.txt",
			OldString:       "a",
			NewString:       tenKiB,
			NumReplacements: coding.MaxImageBytes,
		}),
		// Oversized save_file (> 1 MiB) must fail closed without creating big.txt.
		makeCall("c-amp-save", "save_file", saveIn{
			FileName:  "big.txt",
			Contents:  strings.Repeat("z", coding.MaxImageBytes+1),
			Overwrite: true,
		}),
		// Normal write still requires approval and executes cleanly.
		makeCall("c-ok", "replace_content", replaceIn{
			FileName:        "ok.txt",
			OldString:       "hello",
			NewString:       "world",
			NumReplacements: 1,
		}),
	}

	var got []agent.ApprovalRequest
	decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
		got = append(got, req)
		return agent.Decision{ID: req.ID, Allow: true}, nil
	})

	// 1. Direct pre-approval preview check on 1 MiB -> ~10 GiB replace_content
	//    isolates toolPermission/previewManagedFile allocation cleanly.
	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = true
	var directReq agent.ApprovalRequest
	rtDirect, err := New(Options{
		Config:  &cfg,
		Model:   mockmodel.New("direct-amp", mockmodel.Echo),
		DataDir: t.TempDir(),
		Decider: agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			directReq = req
			return agent.Decision{ID: req.ID, Allow: false, Reason: "inspect-only"}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rtDirect.Close()
	var replaceTool tool.Tool
	for _, item := range rtDirect.fileTools(ws, true) {
		if item.Declaration().Name == "replace_content" {
			replaceTool = item
			break
		}
	}
	ampArgs, _ := json.Marshal(replaceIn{
		FileName:        "amp.txt",
		OldString:       "a",
		NewString:       tenKiB,
		NumReplacements: coding.MaxImageBytes,
	})
	st := newRunState("r-amp", "s-amp", agent.ModeDefault)
	pctx := withState(context.WithValue(context.Background(), workspaceKey{}, ws), st)
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	dec, err := rtDirect.toolPermission(pctx, &tool.PermissionRequest{
		Tool:       replaceTool,
		ToolName:   "replace_content",
		ToolCallID: "call-amp-10g",
		Arguments:  ampArgs,
	})
	runtime.ReadMemStats(&m1)
	directAlloc := m1.TotalAlloc - m0.TotalAlloc
	if err != nil || dec.Action != tool.PermissionActionDeny {
		t.Fatalf("expected deny from inspect-only decider, got dec=%+v err=%v", dec, err)
	}
	want10G := coding.MaxImageBytes + coding.MaxImageBytes*(len(tenKiB)-1)
	if directReq.FileChange == nil || directReq.FileChange.Previewable || !directReq.FileChange.Truncated || directReq.FileChange.AfterBytes != want10G {
		t.Fatalf("unexpected direct amplification preview: %+v", directReq.FileChange)
	}
	// Preview of 1 MiB -> 10 GiB must stay near the ~4.5 MiB dir.Image read baseline.
	if directAlloc > 8*coding.MaxImageBytes {
		t.Fatalf("direct pre-approval preview amplified memory: %d bytes", directAlloc)
	}
	t.Logf("direct pre-approval 10GiB preview TotalAlloc=%dB", directAlloc)

	// 2. Full end-to-end run: invalid/oversized writes fail closed even if approved; normal write succeeds.
	_, rt := runManagedFileScript(t, ws, nil, nil, calls, decider)
	defer rt.Close()

	if len(got) != 3 {
		t.Fatalf("expected 3 approval requests, got %d", len(got))
	}
	p0 := got[0].FileChange
	if p0 == nil || p0.Previewable || p0.Action != agent.FileChangeUnavailable || !p0.Truncated ||
		!strings.Contains(p0.Reason, "exceeds size limit") || p0.AfterBytes != want10G || p0.BeforeBytes != coding.MaxImageBytes {
		t.Fatalf("unexpected amplification preview: %+v", p0)
	}
	p1 := got[1].FileChange
	if p1 == nil || p1.Previewable || p1.Action != agent.FileChangeUnavailable || !p1.Truncated ||
		!strings.Contains(p1.Reason, "exceeds size limit") || p1.AfterBytes != coding.MaxImageBytes+1 {
		t.Fatalf("unexpected oversized save preview: %+v", p1)
	}
	p2 := got[2].FileChange
	if p2 == nil || !p2.Previewable || p2.Action != agent.FileChangeReplace {
		t.Fatalf("unexpected normal preview: %+v", p2)
	}

	if b, err := os.ReadFile(filepath.Join(ws, "amp.txt")); err != nil || len(b) != coding.MaxImageBytes || string(b) != oneMiB {
		t.Fatalf("amp.txt was mutated: len=%d err=%v", len(b), err)
	}
	if _, err := os.Stat(filepath.Join(ws, "big.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("big.txt was created: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(ws, "ok.txt")); err != nil || string(b) != "world\n" {
		t.Fatalf("ok.txt was not updated: %q %v", b, err)
	}
}
