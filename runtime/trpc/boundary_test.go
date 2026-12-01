package trpcruntime

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/mattn/go-sqlite3"
)

func TestTaskIndexMigrationObeysCallerContext(t *testing.T) {
	rt := newTestRuntime(t, mockmodel.New("migration", mockmodel.Echo), quietConfig(t))
	defer rt.Close()
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.write(map[string]taskRecord{"legacy": {
		Task: agent.Task{ID: "legacy", SessionID: "s", UserID: "u", RunID: "unmatched"},
	}}); err != nil {
		t.Fatal(err)
	}
	conn, err := rt.nativeDB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan error, 1)
	go func() {
		_, _, err := host.LookupForUserContext(ctx, "u", "legacy")
		started <- err
	}()
	indexLock := flock.New(host.index + ".lock")
	defer indexLock.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		held, err := indexLock.TryLock()
		if err != nil {
			t.Fatal(err)
		}
		if !held {
			break
		}
		if err := indexLock.Unlock(); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("reader never obtained the index lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-started:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("migration did not report cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("migration waited for the SQLite connection after cancellation")
	}
	rows, err := host.load()
	if err != nil || rows["legacy"].Unassigned {
		t.Fatalf("cancelled migration committed a result: %v %v", rows, err)
	}
}

func TestSessionOriginSurvivesTaskAndRecreation(t *testing.T) {
	cfg := quietConfig(t)
	data := t.TempDir()
	opts := Options{Config: &cfg, DataDir: data, Model: mockmodel.New("origin", mockmodel.Echo), TurnCheckpoints: true}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	run := func(id string) {
		t.Helper()
		h, err := rt.Start(t.Context(), agent.RunRequest{UserID: "u", SessionID: id, Message: "foreground fixture"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
	}
	task := func(id string) agent.Task {
		t.Helper()
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}
		row, err := host.Start(agent.RunRequest{UserID: "u", SessionID: id, Message: "hosted fixture"})
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for {
			got, found, err := host.LookupForUser("u", row.ID)
			if err != nil || !found || time.Now().After(deadline) {
				t.Fatalf("lookup %v %v %v", got, found, err)
			}
			if taskTerminal(got.Status) {
				if got.Status != "completed" {
					t.Fatalf("task did not succeed: %v", got)
				}
				return got
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	assertForeground := func(rt *Runtime, id string, want bool) {
		t.Helper()
		list, err := rt.ListForegroundSessions(t.Context(), "u")
		if err != nil || slices.ContainsFunc(list, func(s agent.SessionInfo) bool { return s.ID == id }) != want {
			t.Fatalf("%s foreground want %t: %v %v", id, want, list, err)
		}
	}
	run("existing")
	task("existing")
	assertForeground(rt, "existing", true)
	background := task("reused")
	assertForeground(rt, "reused", false)
	if history, err := rt.SessionHistory(t.Context(), "u", "reused", 0); err != nil || len(history) == 0 {
		t.Fatalf("explicit background history: %d %v", len(history), err)
	}
	fork, err := rt.ForkSession(t.Context(), "u", "reused", background.RunID)
	if err != nil {
		t.Fatal(err)
	}
	assertForeground(rt, fork, true)
	if err := rt.DeleteSession(t.Context(), "u", "reused"); err != nil {
		t.Fatal(err)
	}
	run("reused")
	reopened, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertForeground(reopened, "reused", true)
	assertForeground(reopened, fork, true)
}

func TestRestoreFilesShutdownWaitsForLedger(t *testing.T) {
	for _, cancelBeforeWrite := range []bool{false, true} {
		name := "after-file-write"
		if cancelBeforeWrite {
			name = "before-file-write"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			ws, data := t.TempDir(), t.TempDir()
			cfg := quietConfig(t)
			cfg.Workspace.Root = ws
			cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
			opts := Options{Config: &cfg, DataDir: data, Model: mockmodel.New("restore", mockmodel.Echo), TurnCheckpoints: true}
			rt, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			collect(t, h)
			root, err := coding.OpenDirectory(ws)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			path := filepath.Join(ws, "file.txt")
			if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			st := newRunState("managed", "s", agent.ModeDefault)
			st.user = "u"
			if err := rt.saveTracked(withState(ctx, st), root, saveIn{FileName: "file.txt", Contents: "managed", Overwrite: true}); err != nil {
				t.Fatal(err)
			}
			plan, err := rt.PreviewFiles(ctx, "u", "s", h.ID())
			if err != nil || len(plan.Files) != 1 {
				t.Fatalf("restore fixture: %v %v", plan, err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			releaseGate := sync.OnceFunc(func() { close(release) })
			defer releaseGate()
			conn, err := rt.turnDB.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			err = conn.Raw(func(c any) error {
				return c.(*sqlite3.SQLiteConn).RegisterFunc("wait_for_test", func() int {
					close(entered)
					<-release
					return 1
				}, false)
			})
			conn.Close()
			if err != nil {
				t.Fatal(err)
			}
			trigger := "CREATE TRIGGER fixture_gate AFTER UPDATE ON grape_file_changes BEGIN SELECT wait_for_test(); END"
			wantContent, wantStatus := "original", "completed"
			if cancelBeforeWrite {
				trigger = "CREATE TRIGGER fixture_gate AFTER INSERT ON grape_backups BEGIN SELECT wait_for_test(); END"
				wantContent, wantStatus = "managed", "refused"
			}
			if _, err = rt.turnDB.ExecContext(ctx, trigger); err != nil {
				t.Fatal(err)
			}
			type result struct {
				record agent.RecoveryRecord
				err    error
			}
			finished := make(chan result, 1)
			go func() {
				r, err := rt.RestoreFiles(ctx, "u", "s", h.ID(), plan.Digest)
				finished <- result{r, err}
			}()
			select {
			case <-entered:
			case r := <-finished:
				t.Fatalf("recovery bypassed synchronization: %v", r)
			case <-time.After(3 * time.Second):
				t.Fatal("recovery never reached the SQLite gate")
			}
			closed := make(chan error, 1)
			go func() { closed <- rt.Close() }()
			select {
			case <-rt.lifetime.Done():
			case <-time.After(time.Second):
				t.Fatal("shutdown never started")
			}
			select {
			case err := <-closed:
				t.Fatalf("runtime closed during recovery: %v", err)
			case <-time.After(60 * time.Millisecond):
			}
			if _, err := rt.PreviewFiles(ctx, "u", "s", h.ID()); !errors.Is(err, agent.ErrInvalidConfig) {
				t.Fatalf("shutdown did not reject a new recovery operation: %v", err)
			}
			releaseGate()
			select {
			case got := <-finished:
				if got.record.Status != wantStatus || (cancelBeforeWrite && !errors.Is(got.err, context.Canceled)) || (!cancelBeforeWrite && got.err != nil) {
					t.Fatalf("restore result: %+v, %v", got.record, got.err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("restore did not finish after release")
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if raw, err := os.ReadFile(path); err != nil || string(raw) != wantContent {
				t.Fatalf("file result: %q %v", raw, err)
			}
			db, err := sql.Open("sqlite3", rt.cfg.Session.Path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var status string
			if err := db.QueryRowContext(ctx, "SELECT status FROM grape_recoveries").Scan(&status); err != nil || status != wantStatus {
				t.Fatalf("durable recovery status: %q, %v", status, err)
			}
		})
	}
}
