package trpcruntime

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/lookerjin/grape-core/internal/paths"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

func TestSessionSQLiteURIAndDurabilityOptions(t *testing.T) {
	names := []string{"session.db", "会话 data #1 %20.db"}
	if runtime.GOOS != "windows" {
		names = append(names, "session ? #1 %20.db")
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			dbDir := t.TempDir()
			dbPath := filepath.Join(dbDir, name)
			cfg := quietConfig(t)
			cfg.Session.Path = dbPath
			rt, err := New(Options{
				Config:  &cfg,
				DataDir: t.TempDir(),
				Model:   mockmodel.New("uri", mockmodel.Echo),
			})
			if err != nil {
				t.Fatal(err)
			}
			checkSessionPragmas := func(t *testing.T, db *sql.DB, label string) {
				t.Helper()
				var journalMode string
				var synchronous, busyTimeout, foreignKeys int
				if err := db.QueryRow("PRAGMA journal_mode").Scan(&journalMode); err != nil || !strings.EqualFold(journalMode, "wal") {
					t.Fatalf("%s: journal_mode = %q, %v; want wal", label, journalMode, err)
				}
				if err := db.QueryRow("PRAGMA synchronous").Scan(&synchronous); err != nil || synchronous != 1 {
					t.Fatalf("%s: synchronous = %d, %v; want 1 (NORMAL)", label, synchronous, err)
				}
				if err := db.QueryRow("PRAGMA busy_timeout").Scan(&busyTimeout); err != nil || busyTimeout != 5000 {
					t.Fatalf("%s: busy_timeout = %d, %v; want 5000", label, busyTimeout, err)
				}
				if err := db.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys); err != nil || foreignKeys != 1 {
					t.Fatalf("%s: foreign_keys = %d, %v; want 1", label, foreignKeys, err)
				}
			}
			checkSessionPragmas(t, rt.nativeDB, "primary")

			// Verify a separate connection opened with the same DSN gets per-connection
			// PRAGMAs (busy_timeout, foreign_keys, journal_mode=WAL, synchronous=NORMAL)
			// across multiple pooled connections.
			dsn, err := paths.SQLiteFileURI(dbPath, "_busy_timeout=5000&_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL")
			if err != nil {
				rt.Close()
				t.Fatal(err)
			}
			peerDB, err := sql.Open("sqlite3", dsn)
			if err != nil {
				rt.Close()
				t.Fatal(err)
			}
			peerDB.SetMaxOpenConns(2)
			c1, err := peerDB.Conn(t.Context())
			if err != nil {
				peerDB.Close()
				rt.Close()
				t.Fatal(err)
			}
			c2, err := peerDB.Conn(t.Context())
			if err != nil {
				c1.Close()
				peerDB.Close()
				rt.Close()
				t.Fatal(err)
			}
			for i, conn := range []*sql.Conn{c1, c2} {
				var jm string
				var syncMode, bt, fk int
				if err := conn.QueryRowContext(t.Context(), "PRAGMA journal_mode").Scan(&jm); err != nil || !strings.EqualFold(jm, "wal") {
					c1.Close()
					c2.Close()
					peerDB.Close()
					rt.Close()
					t.Fatalf("conn[%d] journal_mode = %q, %v; want wal", i, jm, err)
				}
				if err := conn.QueryRowContext(t.Context(), "PRAGMA synchronous").Scan(&syncMode); err != nil || syncMode != 1 {
					c1.Close()
					c2.Close()
					peerDB.Close()
					rt.Close()
					t.Fatalf("conn[%d] synchronous = %d, %v; want 1", i, syncMode, err)
				}
				if err := conn.QueryRowContext(t.Context(), "PRAGMA busy_timeout").Scan(&bt); err != nil || bt != 5000 {
					c1.Close()
					c2.Close()
					peerDB.Close()
					rt.Close()
					t.Fatalf("conn[%d] busy_timeout = %d, %v; want 5000", i, bt, err)
				}
				if err := conn.QueryRowContext(t.Context(), "PRAGMA foreign_keys").Scan(&fk); err != nil || fk != 1 {
					c1.Close()
					c2.Close()
					peerDB.Close()
					rt.Close()
					t.Fatalf("conn[%d] foreign_keys = %d, %v; want 1", i, fk, err)
				}
			}
			_ = c1.Close()
			_ = c2.Close()
			_ = peerDB.Close()

			h, err := rt.Start(t.Context(), agent.RunRequest{
				UserID:    "u",
				SessionID: "s-uri",
				Message:   "hello-uri",
			})
			if err != nil {
				rt.Close()
				t.Fatal(err)
			}
			collect(t, h)
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}

			entries, err := os.ReadDir(dbDir)
			if err != nil || len(entries) != 1 || entries[0].Name() != name {
				t.Fatalf("session directory contains %v, %v; want only %q", entries, err, name)
			}
			info, err := os.Stat(dbPath)
			if err != nil || info.Size() == 0 {
				t.Fatalf("session DB missing or empty: %v", err)
			}

			reopened, err := New(Options{
				Config:  &cfg,
				DataDir: t.TempDir(),
				Model:   mockmodel.New("uri", mockmodel.Echo),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			checkSessionPragmas(t, reopened.nativeDB, "reopened")
			hist, err := reopened.SessionHistory(t.Context(), "u", "s-uri", 0)
			if err != nil || len(hist) < 2 {
				t.Fatalf("reopened history = %+v, %v", hist, err)
			}
		})
	}
}

func TestExplicitDataDirPreserved(t *testing.T) {
	explicit := t.TempDir()
	cfg := quietConfig(t)
	rt, err := New(Options{
		Config:  &cfg,
		DataDir: explicit,
		Model:   mockmodel.New("datadir", mockmodel.Echo),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	wantSession := filepath.Join(explicit, "session.db")
	if rt.Config().Session.Path != wantSession {
		t.Fatalf("Session.Path = %q, want %q", rt.Config().Session.Path, wantSession)
	}
	if _, err := os.Stat(wantSession); err != nil {
		t.Fatalf("explicit DataDir session file missing: %v", err)
	}
}

func TestRecoveryAndPreviewAcrossWorkspaceAliasAndSymlinkRetarget(t *testing.T) {
	ctx := context.Background()
	realWS := t.TempDir()
	otherWS := t.TempDir()
	aliasParent := t.TempDir()
	aliasWS := filepath.Join(aliasParent, "ws-alias")
	if err := os.Symlink(realWS, aliasWS); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	resolvedWS, err := coding.Resolve(realWS)
	if err != nil {
		t.Fatal(err)
	}

	nestedPath := filepath.Join(realWS, "nested", "doc.txt")
	if err := os.MkdirAll(filepath.Dir(nestedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nestedPath, []byte("before\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(otherWS, "nested-other.txt"), []byte("other\n"), 0o640); err != nil {
		t.Fatal(err)
	}

	cfg := testConfig(t)
	cfg.Workspace.Root = aliasWS
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	mdl := mockmodel.New("alias-recovery", func(ctx context.Context, r *model.Request) (*model.Response, error) {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == model.RoleUser && last.Content == "edit" {
			return &model.Response{Choices: []model.Choice{{
				Message: model.Message{
					Role: model.RoleAssistant,
					ToolCalls: []model.ToolCall{{
						ID:   "call-save",
						Type: "function",
						Function: model.FunctionDefinitionParam{
							Name:      "save_file",
							Arguments: []byte(`{"file_name":"nested/doc.txt","contents":"managed\n","overwrite":true}`),
						},
					}},
				},
			}}}, nil
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
	})
	rt, err := New(Options{
		Config:          &cfg,
		DataDir:         t.TempDir(),
		Model:           mdl,
		TurnCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	runTurn := func(msg string) string {
		t.Helper()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Workspace: aliasWS, Message: msg})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatal(h.Status())
		}
		return h.ID()
	}

	baseRun := runTurn("base")
	runTurn("edit")

	// PreviewFile must succeed through both the alias and the canonical root.
	curAlias, tgtAlias, err := rt.PreviewFile(ctx, "u", "s", baseRun, aliasWS, "nested/doc.txt")
	if err != nil || string(curAlias.Data) != "managed\n" || string(tgtAlias.Data) != "before\n" {
		t.Fatalf("PreviewFile(alias) = %q -> %q, err=%v", curAlias.Data, tgtAlias.Data, err)
	}
	curReal, tgtReal, err := rt.PreviewFile(ctx, "u", "s", baseRun, resolvedWS, "nested/doc.txt")
	if err != nil || string(curReal.Data) != "managed\n" || string(tgtReal.Data) != "before\n" {
		t.Fatalf("PreviewFile(real) = %q -> %q, err=%v", curReal.Data, tgtReal.Data, err)
	}
	// Cross-workspace and cross-user access must fail closed.
	if _, _, err := rt.PreviewFile(ctx, "u", "s", baseRun, otherWS, "nested/doc.txt"); err == nil {
		t.Fatal("PreviewFile accepted unrelated workspace")
	}
	if _, _, err := rt.PreviewFile(ctx, "other-user", "s", baseRun, aliasWS, "nested/doc.txt"); err == nil {
		t.Fatal("PreviewFile accepted another user")
	}

	// External modification must still trigger conflict refusal.
	plan, err := rt.PreviewFiles(ctx, "u", "s", baseRun)
	if err != nil || len(plan.Files) != 1 || plan.Files[0].Root != resolvedWS || plan.Files[0].Path != "nested/doc.txt" {
		t.Fatalf("PreviewFiles = %+v, err=%v", plan, err)
	}
	if err := os.WriteFile(nestedPath, []byte("external-edit\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if rec, err := rt.RestoreFiles(ctx, "u", "s", baseRun, plan.Digest); err == nil || rec.Status != "refused" {
		t.Fatalf("expected conflict refusal, got %+v err=%v", rec, err)
	}
	if err := os.WriteFile(nestedPath, []byte("managed\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	plan, err = rt.PreviewFiles(ctx, "u", "s", baseRun)
	if err != nil || strings.Contains(plan.Files[0].Conflict, "differs") {
		t.Fatalf("clean PreviewFiles = %+v, err=%v", plan, err)
	}
	rec, err := rt.RestoreFiles(ctx, "u", "s", baseRun, plan.Digest)
	if err != nil || rec.Status != "completed" {
		t.Fatalf("RestoreFiles = %+v, err=%v", rec, err)
	}

	// RecoveryBackup must succeed through both alias and canonical root.
	bkAlias, err := rt.RecoveryBackup(ctx, "u", "s", rec.ID, aliasWS, "nested/doc.txt")
	if err != nil || string(bkAlias.Data) != "managed\n" {
		t.Fatalf("RecoveryBackup(alias) = %q, err=%v", bkAlias.Data, err)
	}
	bkReal, err := rt.RecoveryBackup(ctx, "u", "s", rec.ID, resolvedWS, "nested/doc.txt")
	if err != nil || string(bkReal.Data) != "managed\n" {
		t.Fatalf("RecoveryBackup(real) = %q, err=%v", bkReal.Data, err)
	}
	// Cross-workspace / session / op isolation must fail closed.
	if _, err := rt.RecoveryBackup(ctx, "u", "s", rec.ID, otherWS, "nested/doc.txt"); err == nil {
		t.Fatal("RecoveryBackup accepted unrelated workspace")
	}
	if _, err := rt.RecoveryBackup(ctx, "u", "other-session", rec.ID, aliasWS, "nested/doc.txt"); err == nil {
		t.Fatal("RecoveryBackup accepted another session")
	}
	if _, err := rt.RecoveryBackup(ctx, "u", "s", "other-op", aliasWS, "nested/doc.txt"); err == nil {
		t.Fatal("RecoveryBackup accepted another op")
	}

	// Retargeting the symlink alias to another workspace must not match the
	// original root key or widen access.
	if err := os.Remove(aliasWS); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(otherWS, aliasWS); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RecoveryBackup(ctx, "u", "s", rec.ID, aliasWS, "nested/doc.txt"); err == nil {
		t.Fatal("RecoveryBackup matched after alias symlink was retargeted")
	}
	if _, _, err := rt.PreviewFile(ctx, "u", "s", baseRun, aliasWS, "nested/doc.txt"); err == nil {
		t.Fatal("PreviewFile matched after alias symlink was retargeted")
	}
	// Missing/non-existent root must never pass PreviewFile permission checks,
	// and invalid relative paths must be rejected by both RecoveryBackup and PreviewFile.
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	if _, _, err := rt.PreviewFile(ctx, "u", "s", baseRun, missingRoot, "nested/doc.txt"); err == nil {
		t.Fatal("PreviewFile accepted missing root")
	}
	for _, badRel := range []string{"", ".", "../escape.txt", "/etc/passwd"} {
		if _, err := rt.RecoveryBackup(ctx, "u", "s", rec.ID, resolvedWS, badRel); err == nil {
			t.Fatalf("RecoveryBackup accepted invalid path %q", badRel)
		}
		if _, _, err := rt.PreviewFile(ctx, "u", "s", baseRun, resolvedWS, badRel); err == nil {
			t.Fatalf("PreviewFile accepted invalid path %q", badRel)
		}
	}
}

func TestSessionWALEventBurstReopenAndRecoveryConsistency(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	dataDir := t.TempDir()
	target := filepath.Join(ws, "state.txt")
	if err := os.WriteFile(target, []byte("initial\n"), 0o640); err != nil {
		t.Fatal(err)
	}

	cfg := quietConfig(t)
	cfg.Workspace.Root = ws
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	limit := 60
	cfg.Context.MaxLLMCalls = &limit
	cfg.Context.MaxToolIterations = &limit

	var steps atomic.Int32
	mdl := mockmodel.New("wal-burst", func(ctx context.Context, r *model.Request) (*model.Response, error) {
		msg := lastUserText(r)
		if msg == "burst" {
			n := steps.Add(1)
			if n <= 20 {
				return mockmodel.ToolCall("read_file", `{"file_name":"state.txt"}`), nil
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("burst-done")}}}, nil
		}
		if msg == "mutate" && r.Messages[len(r.Messages)-1].Role == model.RoleUser {
			return mockmodel.ToolCall("save_file", `{"file_name":"state.txt","contents":"updated\n","overwrite":true}`), nil
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("ok")}}}, nil
	})

	rt, err := New(Options{
		Config:          &cfg,
		DataDir:         dataDir,
		Model:           mdl,
		TurnCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	hBase, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-wal", Workspace: ws, Message: "burst"})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	burstEvents := collect(t, hBase)
	if hBase.Status().Status != "completed" || len(burstEvents) < 40 {
		rt.Close()
		t.Fatalf("burst run status=%+v events=%d", hBase.Status(), len(burstEvents))
	}
	baseRun := hBase.ID()

	hMut, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-wal", Workspace: ws, Message: "mutate"})
	if err != nil {
		rt.Close()
		t.Fatal(err)
	}
	collect(t, hMut)
	if hMut.Status().Status != "completed" {
		rt.Close()
		t.Fatalf("mutate run status=%+v", hMut.Status())
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := New(Options{
		Config:          &cfg,
		DataDir:         dataDir,
		Model:           mockmodel.New("wal-reopen", mockmodel.Echo),
		TurnCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	hist, err := reopened.SessionHistory(ctx, "u", "s-wal", 0)
	if err != nil || len(hist) < 40 {
		t.Fatalf("reopened burst history len=%d err=%v", len(hist), err)
	}
	plan, err := reopened.PreviewFiles(ctx, "u", "s-wal", baseRun)
	if err != nil || len(plan.Files) != 1 || plan.Files[0].Path != "state.txt" {
		t.Fatalf("reopened PreviewFiles=%+v err=%v", plan, err)
	}
	rec, err := reopened.RestoreFiles(ctx, "u", "s-wal", baseRun, plan.Digest)
	if err != nil || rec.Status != "completed" {
		t.Fatalf("reopened RestoreFiles=%+v err=%v", rec, err)
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "initial\n" {
		t.Fatalf("restored file = %q, %v", got, err)
	}
}
