package trpcruntime

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"github.com/mattn/go-sqlite3"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

func collectAllSessionPages(
	t *testing.T,
	ctx context.Context,
	limit int,
	fetch func(context.Context, agent.SessionListOptions) (agent.SessionPage, error),
) ([]agent.SessionInfo, int) {
	t.Helper()
	var (
		all    []agent.SessionInfo
		cursor string
		pages  int
	)
	for {
		page, err := fetch(ctx, agent.SessionListOptions{Limit: limit, Cursor: cursor})
		if err != nil {
			t.Fatalf("page %d (limit=%d): %v", pages, limit, err)
		}
		if len(page.Sessions) > limit {
			t.Fatalf("page %d returned %d sessions, want <= %d", pages, len(page.Sessions), limit)
		}
		all = append(all, page.Sessions...)
		pages++
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("final page %d returned non-empty next cursor %q", pages, page.NextCursor)
			}
			return all, pages
		}
		if page.NextCursor == "" {
			t.Fatalf("page %d reported HasMore with empty next cursor", pages)
		}
		cursor = page.NextCursor
		if pages > 1000 {
			t.Fatalf("pagination did not terminate after %d pages", pages)
		}
	}
}

func runHostedTaskToCompletion(t *testing.T, rt *Runtime, userID, sessionID, message string) agent.Task {
	t.Helper()
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}
	row, err := host.Start(agent.RunRequest{UserID: userID, SessionID: sessionID, Message: message})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, found, err := host.LookupForUser(userID, row.ID)
		if err != nil || !found || time.Now().After(deadline) {
			t.Fatalf("lookup task %s: %v %v %v", row.ID, got, found, err)
		}
		if taskTerminal(got.Status) {
			if got.Status != "completed" {
				t.Fatalf("task %s failed: %+v", row.ID, got)
			}
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func setSessionUpdatedAt(t *testing.T, rt *Runtime, appName, userID, sessionID string, ts time.Time) {
	t.Helper()
	res, err := rt.nativeDB.ExecContext(
		t.Context(),
		`UPDATE session_states SET updated_at = ? WHERE app_name = ? AND user_id = ? AND session_id = ? AND deleted_at IS NULL`,
		ts.UTC().UnixNano(), appName, userID, sessionID,
	)
	if err != nil {
		t.Fatal(err)
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		t.Fatalf("set updated_at for %s/%s/%s: rows=%d err=%v", appName, userID, sessionID, n, err)
	}
}

func TestListSessionsPageMatchesFullAndIsolatesScope(t *testing.T) {
	cfg := quietConfig(t)
	data := t.TempDir()
	opts := Options{Config: &cfg, DataDir: data, Model: mockmodel.New("paging", mockmodel.Echo)}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	var _ agent.SessionPageLister = rt

	ctx := t.Context()
	createFG := func(userID, sessionID string) {
		t.Helper()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: userID, SessionID: sessionID, Message: "hello " + sessionID})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
	}
	createBG := func(userID, sessionID string) {
		t.Helper()
		runHostedTaskToCompletion(t, rt, userID, sessionID, "task "+sessionID)
	}

	// Mix foreground, background, other user, other app, legacy unmarked, and tied timestamps.
	createFG("u1", "fg-old")
	createBG("u1", "bg-old")
	createFG("u1", "tie-a")
	createBG("u1", "tie-b")
	createFG("u1", "tie-c")
	createBG("u1", "tie-d")
	createFG("u1", "fg-mid")
	createBG("u1", "bg-block-1")
	createBG("u1", "bg-block-2")
	createBG("u1", "bg-block-3")
	createFG("u1", "fg-new")

	// Other user and other app in the same SQLite database.
	createFG("u2", "other-user-fg")
	createBG("u2", "other-user-bg")
	if _, err := rt.sessions.Service.CreateSession(ctx, session.Key{
		AppName: "other-app", UserID: "u1", SessionID: "other-app-sess",
	}, session.StateMap{sessionOriginKey: []byte(foregroundOrigin)}); err != nil {
		t.Fatal(err)
	}

	// Legacy unmarked sessions (no grape:session-origin key): one foreground, one overlapping a legacy task.
	legacyFG, err := rt.sessions.Service.CreateSession(ctx, session.Key{
		AppName: rt.appName, UserID: "u1", SessionID: "legacy-fg",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	legacyBG, err := rt.sessions.Service.CreateSession(ctx, session.Key{
		AppName: rt.appName, UserID: "u1", SessionID: "legacy-bg",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	host, err := NewTaskHost(rt)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.write(map[string]taskRecord{
		"legacy-task": {
			Task: agent.Task{
				ID:        "legacy-task",
				AppName:   rt.appName,
				SessionID: "legacy-bg",
				UserID:    "u1",
				Status:    "completed",
				CreatedAt: legacyBG.CreatedAt.Add(-time.Second),
				UpdatedAt: legacyBG.CreatedAt.Add(time.Second),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = legacyFG

	// Assign deterministic timestamps including a 4-way tie.
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "fg-old", base.Add(1*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "bg-old", base.Add(2*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "legacy-bg", base.Add(3*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "legacy-fg", base.Add(4*time.Second))
	tieTime := base.Add(5 * time.Second)
	for _, id := range []string{"tie-a", "tie-b", "tie-c", "tie-d"} {
		setSessionUpdatedAt(t, rt, rt.appName, "u1", id, tieTime)
	}
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "fg-mid", base.Add(6*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "bg-block-1", base.Add(7*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "bg-block-2", base.Add(8*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "bg-block-3", base.Add(9*time.Second))
	setSessionUpdatedAt(t, rt, rt.appName, "u1", "fg-new", base.Add(10*time.Second))

	fullAll, err := rt.ListSessions(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	fullFG, err := rt.ListForegroundSessions(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}

	wantAllIDs := []string{
		"fg-new", "bg-block-3", "bg-block-2", "bg-block-1", "fg-mid",
		"tie-d", "tie-c", "tie-b", "tie-a",
		"legacy-fg", "legacy-bg", "bg-old", "fg-old",
	}
	wantFGIDs := []string{"fg-new", "fg-mid", "tie-c", "tie-a", "legacy-fg", "fg-old"}
	gotAllIDs := make([]string, len(fullAll))
	for i, s := range fullAll {
		gotAllIDs[i] = s.ID
	}
	gotFGIDs := make([]string, len(fullFG))
	for i, s := range fullFG {
		gotFGIDs[i] = s.ID
	}
	if !slices.Equal(gotAllIDs, wantAllIDs) {
		t.Fatalf("full all order = %v, want %v", gotAllIDs, wantAllIDs)
	}
	if !slices.Equal(gotFGIDs, wantFGIDs) {
		t.Fatalf("full fg order = %v, want %v", gotFGIDs, wantFGIDs)
	}

	for _, limit := range []int{1, 2, 3, 4, 5, 6, 13, 20} {
		pagedAll, _ := collectAllSessionPages(t, ctx, limit, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
			return rt.ListSessionsPage(c, "u1", o)
		})
		if !slices.Equal(pagedAll, fullAll) {
			t.Fatalf("limit=%d all paged != full:\n got=%+v\nwant=%+v", limit, pagedAll, fullAll)
		}

		pagedFG, _ := collectAllSessionPages(t, ctx, limit, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
			return rt.ListForegroundSessionsPage(c, "u1", o)
		})
		if !slices.Equal(pagedFG, fullFG) {
			t.Fatalf("limit=%d fg paged != full:\n got=%+v\nwant=%+v", limit, pagedFG, fullFG)
		}
	}

	// Cursor remains valid after reopening the runtime with the same DB, app, user, and view.
	first, err := rt.ListForegroundSessionsPage(ctx, "u1", agent.SessionListOptions{Limit: 2})
	if err != nil || !first.HasMore || len(first.Sessions) != 2 {
		t.Fatalf("first page before reopen: %+v err=%v", first, err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rest, _ := collectAllSessionPages(t, ctx, 2, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
		if o.Cursor == "" {
			o.Cursor = first.NextCursor
		}
		return reopened.ListForegroundSessionsPage(c, "u1", o)
	})
	combined := append(first.Sessions, rest...)
	if !slices.Equal(combined, fullFG) {
		t.Fatalf("reopened continuation mismatch:\n got=%+v\nwant=%+v", combined, fullFG)
	}
}

func TestListSessionsPageEdgeCases(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("edges", mockmodel.Echo), cfg)
	defer rt.Close()
	ctx := t.Context()

	// 1. Empty list (both views).
	p, err := rt.ListSessionsPage(ctx, "empty-user", agent.SessionListOptions{Limit: 2})
	if err != nil || len(p.Sessions) != 0 || p.HasMore || p.NextCursor != "" {
		t.Fatalf("empty all page = %+v, err = %v", p, err)
	}
	p, err = rt.ListForegroundSessionsPage(ctx, "empty-user", agent.SessionListOptions{Limit: 2})
	if err != nil || len(p.Sessions) != 0 || p.HasMore || p.NextCursor != "" {
		t.Fatalf("empty fg page = %+v, err = %v", p, err)
	}

	// 2. Invalid page sizes.
	for _, badLimit := range []int{-5, -1, 0, agent.MaxSessionPageLimit + 1} {
		if _, err := rt.ListSessionsPage(ctx, "u", agent.SessionListOptions{Limit: badLimit}); !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("ListSessionsPage(limit=%d) err = %v, want ErrInvalidConfig", badLimit, err)
		}
		if _, err := rt.ListForegroundSessionsPage(ctx, "u", agent.SessionListOptions{Limit: badLimit}); !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("ListForegroundSessionsPage(limit=%d) err = %v, want ErrInvalidConfig", badLimit, err)
		}
	}

	// 3. Empty userID matches existing ListSessions error sentinel.
	if _, err := rt.ListSessionsPage(ctx, "", agent.SessionListOptions{Limit: 2}); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("empty userID err = %v, want ErrSession", err)
	}

	// 4. All-background user spanning multiple underlying pages returns empty with HasMore=false.
	for i := range 5 {
		runHostedTaskToCompletion(t, rt, "bg-only", fmt.Sprintf("bg-%d", i), "task")
	}
	p, err = rt.ListForegroundSessionsPage(ctx, "bg-only", agent.SessionListOptions{Limit: 2})
	if err != nil || len(p.Sessions) != 0 || p.HasMore || p.NextCursor != "" {
		t.Fatalf("bg-only fg page = %+v, err = %v", p, err)
	}

	// 5. Entire leading underlying page(s) are background, followed by foreground, then exact last page.
	base := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	for i := range 4 {
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "mixed", SessionID: fmt.Sprintf("fg-%d", i), Message: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
		setSessionUpdatedAt(t, rt, rt.appName, "mixed", fmt.Sprintf("fg-%d", i), base.Add(time.Duration(i+1)*time.Second))
	}
	for i := range 5 {
		id := fmt.Sprintf("bg-top-%d", i)
		runHostedTaskToCompletion(t, rt, "mixed", id, "task")
		setSessionUpdatedAt(t, rt, rt.appName, "mixed", id, base.Add(time.Duration(10+i)*time.Second))
	}

	// Limit=2 -> batchSize=3. First batch is 3 background sessions (0 foreground).
	// Must continue scanning and return fg-3, fg-2 on page 1, then fg-1, fg-0 with HasMore=false on page 2.
	p1, err := rt.ListForegroundSessionsPage(ctx, "mixed", agent.SessionListOptions{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Sessions) != 2 || p1.Sessions[0].ID != "fg-3" || p1.Sessions[1].ID != "fg-2" || !p1.HasMore {
		t.Fatalf("mixed page 1 = %+v", p1)
	}
	p2, err := rt.ListForegroundSessionsPage(ctx, "mixed", agent.SessionListOptions{Limit: 2, Cursor: p1.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Sessions) != 2 || p2.Sessions[0].ID != "fg-1" || p2.Sessions[1].ID != "fg-0" || p2.HasMore || p2.NextCursor != "" {
		t.Fatalf("mixed last page = %+v", p2)
	}

	// 6. Exact-multiple last page for ListSessionsPage has HasMore=false immediately (no empty trailing page).
	for i := range 4 {
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "exact", SessionID: fmt.Sprintf("s-%d", i), Message: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
	}
	ep1, err := rt.ListSessionsPage(ctx, "exact", agent.SessionListOptions{Limit: 2})
	if err != nil || len(ep1.Sessions) != 2 || !ep1.HasMore {
		t.Fatalf("exact page 1 = %+v, err = %v", ep1, err)
	}
	ep2, err := rt.ListSessionsPage(ctx, "exact", agent.SessionListOptions{Limit: 2, Cursor: ep1.NextCursor})
	if err != nil || len(ep2.Sessions) != 2 || ep2.HasMore || ep2.NextCursor != "" {
		t.Fatalf("exact last page = %+v, err = %v", ep2, err)
	}

	// 7. Invalid / mismatched cursors.
	badCursors := []string{
		"!!!not-base64!!!",
		base64.RawURLEncoding.EncodeToString([]byte("v2:abc:1")),
		base64.RawURLEncoding.EncodeToString([]byte("v1:" + sessionCursorScope(rt.appName, "exact", false) + ":-1")),
		base64.RawURLEncoding.EncodeToString([]byte("v1:" + sessionCursorScope(rt.appName, "exact", false) + ":01")),
		base64.RawURLEncoding.EncodeToString([]byte("v1:" + sessionCursorScope(rt.appName, "exact", false) + ":999999999999999999999999")),
	}
	for _, cur := range badCursors {
		if _, err := rt.ListSessionsPage(ctx, "exact", agent.SessionListOptions{Limit: 2, Cursor: cur}); !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("bad cursor %q err = %v, want ErrInvalidConfig", cur, err)
		}
	}
	// Cursor from ListSessionsPage rejected by ListForegroundSessionsPage and by another user.
	if _, err := rt.ListForegroundSessionsPage(ctx, "exact", agent.SessionListOptions{Limit: 2, Cursor: ep1.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-view cursor err = %v, want ErrInvalidConfig", err)
	}
	if _, err := rt.ListSessionsPage(ctx, "mixed", agent.SessionListOptions{Limit: 2, Cursor: ep1.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-user cursor err = %v, want ErrInvalidConfig", err)
	}

	// 8. Caller cancellation (pre-cancelled and mid-pagination between underlying batches).
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rt.ListSessionsPage(cancelledCtx, "exact", agent.SessionListOptions{Limit: 2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled err = %v, want context.Canceled", err)
	}

	midCtx, midCancel := context.WithCancel(ctx)
	defer midCancel()
	var calls int
	rt.sessions.listSessionsHook = func(c context.Context, key session.UserKey, opts ...session.Option) ([]*session.Session, error) {
		calls++
		got, err := rt.sessions.Service.ListSessions(c, key, opts...)
		if calls == 1 {
			midCancel()
		}
		return got, err
	}
	_, err = rt.ListForegroundSessionsPage(midCtx, "mixed", agent.SessionListOptions{Limit: 2})
	rt.sessions.listSessionsHook = nil
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-scan cancellation err = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("mid-scan cancellation made %d underlying calls, want 1", calls)
	}

	// 9. Closed runtime rejects pagination.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ListSessionsPage(ctx, "exact", agent.SessionListOptions{Limit: 2}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("closed runtime err = %v, want ErrInvalidConfig", err)
	}
}

func TestListSessionsPageDoesNotReadMessageHistory(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("no-events", mockmodel.Echo), cfg)
	defer rt.Close()
	ctx := t.Context()

	largeMsg := strings.Repeat("conversation payload ", 200)
	for i := range 6 {
		h, err := rt.Start(ctx, agent.RunRequest{
			UserID:    "u",
			SessionID: fmt.Sprintf("s-%d", i),
			Message:   largeMsg,
		})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
	}
	// Sanity-check that events were actually persisted.
	if hist, err := rt.SessionHistory(ctx, "u", "s-0", 0); err != nil || len(hist) == 0 {
		t.Fatalf("expected persisted history, got len=%d err=%v", len(hist), err)
	}

	// Deny any SQLite read of session_events, session_summaries, or session_tracks.
	conn, err := rt.nativeDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var forbiddenReads []string
	err = conn.Raw(func(c any) error {
		c.(*sqlite3.SQLiteConn).RegisterAuthorizer(func(action int, arg1, arg2, arg3 string) int {
			if action == sqlite3.SQLITE_READ {
				switch arg1 {
				case "session_events", "session_summaries", "session_tracks":
					forbiddenReads = append(forbiddenReads, arg1+"."+arg2)
					return sqlite3.SQLITE_DENY
				}
			}
			return sqlite3.SQLITE_OK
		})
		return nil
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if c, err := rt.nativeDB.Conn(context.Background()); err == nil {
			_ = c.Raw(func(raw any) error {
				raw.(*sqlite3.SQLiteConn).RegisterAuthorizer(nil)
				return nil
			})
			c.Close()
		}
	}()

	all, _ := collectAllSessionPages(t, ctx, 2, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
		return rt.ListSessionsPage(c, "u", o)
	})
	fg, _ := collectAllSessionPages(t, ctx, 2, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
		return rt.ListForegroundSessionsPage(c, "u", o)
	})
	if len(all) != 6 || len(fg) != 6 {
		t.Fatalf("unexpected counts: all=%d fg=%d", len(all), len(fg))
	}
	if len(forbiddenReads) != 0 {
		t.Fatalf("session list accessed history tables: %v", forbiddenReads)
	}
}

func TestListSessionsPageConcurrentInsertOffsetSemantics(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("concurrent", mockmodel.Echo), cfg)
	defer rt.Close()
	ctx := t.Context()

	base := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("s-%d", i)
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: id, Message: "msg"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
		setSessionUpdatedAt(t, rt, rt.appName, "u", id, base.Add(time.Duration(i)*time.Second))
	}

	// Page 1 returns [s-5, s-4] with offset=2.
	p1, err := rt.ListSessionsPage(ctx, "u", agent.SessionListOptions{Limit: 2})
	if err != nil || len(p1.Sessions) != 2 || p1.Sessions[0].ID != "s-5" || p1.Sessions[1].ID != "s-4" || !p1.HasMore {
		t.Fatalf("page 1 = %+v, err = %v", p1, err)
	}

	// Concurrent insert of a newer session s-6 ahead of offset 2.
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s-6", Message: "newer"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)
	setSessionUpdatedAt(t, rt, rt.appName, "u", "s-6", base.Add(6*time.Second))

	// Under offset pagination, offset=2 now starts at s-4 (repeating s-4) and reaches all older sessions without omission.
	rest, _ := collectAllSessionPages(t, ctx, 2, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
		if o.Cursor == "" {
			o.Cursor = p1.NextCursor
		}
		return rt.ListSessionsPage(c, "u", o)
	})
	var restIDs []string
	for _, s := range rest {
		restIDs = append(restIDs, s.ID)
	}
	wantRest := []string{"s-4", "s-3", "s-2", "s-1"}
	if !slices.Equal(restIDs, wantRest) {
		t.Fatalf("after concurrent insert rest = %v, want %v", restIDs, wantRest)
	}
}

func TestListSessionsPageFirstScreenBounded(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("bounded", mockmodel.Echo), cfg)
	defer rt.Close()
	ctx := t.Context()

	const totalSessions = 200
	const pageLimit = 5
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

	// Create 195 older background sessions and 5 newest foreground sessions (plus another user's sessions).
	for i := range totalSessions {
		id := fmt.Sprintf("sess-%03d", i)
		origin := "task-bg"
		if i >= totalSessions-pageLimit {
			origin = foregroundOrigin
		}
		if _, err := rt.sessions.Service.CreateSession(ctx, session.Key{
			AppName: rt.appName, UserID: "u", SessionID: id,
		}, session.StateMap{sessionOriginKey: []byte(origin)}); err != nil {
			t.Fatal(err)
		}
		setSessionUpdatedAt(t, rt, rt.appName, "u", id, base.Add(time.Duration(i)*time.Second))
	}
	for i := range 50 {
		if _, err := rt.sessions.Service.CreateSession(ctx, session.Key{
			AppName: rt.appName, UserID: "other", SessionID: fmt.Sprintf("other-%03d", i),
		}, session.StateMap{sessionOriginKey: []byte(foregroundOrigin)}); err != nil {
			t.Fatal(err)
		}
	}

	type observedCall struct {
		onlyMeta bool
		page     *session.ListSessionPage
		rows     int
	}
	var observed []observedCall
	rt.sessions.listSessionsHook = func(c context.Context, key session.UserKey, opts ...session.Option) ([]*session.Session, error) {
		var o session.Options
		for _, fn := range opts {
			fn(&o)
		}
		got, err := rt.sessions.Service.ListSessions(c, key, opts...)
		observed = append(observed, observedCall{onlyMeta: o.ListSessionOnlyMeta, page: o.ListSessionPage, rows: len(got)})
		return got, err
	}
	defer func() { rt.sessions.listSessionsHook = nil }()

	// First screen of ListSessionsPage reads at most limit+1 rows in 1 call.
	observed = nil
	allPage, err := rt.ListSessionsPage(ctx, "u", agent.SessionListOptions{Limit: pageLimit})
	if err != nil {
		t.Fatal(err)
	}
	if len(allPage.Sessions) != pageLimit || !allPage.HasMore {
		t.Fatalf("all first page = %+v", allPage)
	}
	if len(observed) != 1 || !observed[0].onlyMeta || observed[0].page == nil ||
		observed[0].page.Offset != 0 || observed[0].page.Limit != pageLimit+1 || observed[0].rows != pageLimit+1 {
		t.Fatalf("all first page underlying calls = %+v", observed)
	}

	// First screen of ListForegroundSessionsPage with 195 trailing background sessions
	// ALSO stays strictly bounded to 1 underlying call and limit+1 rows!
	observed = nil
	fgPage, err := rt.ListForegroundSessionsPage(ctx, "u", agent.SessionListOptions{Limit: pageLimit})
	if err != nil {
		t.Fatal(err)
	}
	if len(fgPage.Sessions) != pageLimit || !fgPage.HasMore {
		t.Fatalf("fg first page = %+v", fgPage)
	}
	if len(observed) != 1 || !observed[0].onlyMeta || observed[0].page == nil ||
		observed[0].page.Offset != 0 || observed[0].page.Limit != pageLimit+1 || observed[0].rows != pageLimit+1 {
		t.Fatalf("fg first page underlying calls = %+v", observed)
	}

	// Draining the remaining trailing background pages completes cleanly with empty page and HasMore=false.
	rest, _ := collectAllSessionPages(t, ctx, pageLimit, func(c context.Context, o agent.SessionListOptions) (agent.SessionPage, error) {
		if o.Cursor == "" {
			o.Cursor = fgPage.NextCursor
		}
		return rt.ListForegroundSessionsPage(c, "u", o)
	})
	if len(rest) != 0 {
		t.Fatalf("expected 0 remaining foreground sessions after first page, got %d", len(rest))
	}
}

func BenchmarkListSessionsFirstPage(b *testing.B) {
	cfg := config.Default()
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Session.Path = filepath.Join(b.TempDir(), "sessions.db")
	rt, err := New(Options{
		Config:  &cfg,
		DataDir: b.TempDir(),
		Model:   mockmodel.New("bench", mockmodel.Echo),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer rt.Close()
	ctx := b.Context()

	const totalSessions = 200
	base := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	for i := range totalSessions {
		id := fmt.Sprintf("bench-%03d", i)
		origin := foregroundOrigin
		if i%5 == 0 {
			origin = "task-bg"
		}
		if _, err := rt.sessions.Service.CreateSession(ctx, session.Key{
			AppName: rt.appName, UserID: "u", SessionID: id,
		}, session.StateMap{sessionOriginKey: []byte(origin)}); err != nil {
			b.Fatal(err)
		}
		if _, err := rt.nativeDB.ExecContext(
			ctx,
			`UPDATE session_states SET updated_at = ? WHERE app_name = ? AND user_id = ? AND session_id = ? AND deleted_at IS NULL`,
			base.Add(time.Duration(i)*time.Second).UTC().UnixNano(), rt.appName, "u", id,
		); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("FirstPage/All/Limit10", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.ListSessionsPage(ctx, "u", agent.SessionListOptions{Limit: 10})
			if err != nil || len(p.Sessions) != 10 {
				b.Fatalf("page=%d err=%v", len(p.Sessions), err)
			}
		}
	})

	b.Run("FirstPage/Foreground/Limit10", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.ListForegroundSessionsPage(ctx, "u", agent.SessionListOptions{Limit: 10})
			if err != nil || len(p.Sessions) != 10 {
				b.Fatalf("page=%d err=%v", len(p.Sessions), err)
			}
		}
	})

	b.Run("Full/All", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			list, err := rt.ListSessions(ctx, "u")
			if err != nil || len(list) != totalSessions {
				b.Fatalf("list=%d err=%v", len(list), err)
			}
		}
	})

	b.Run("Full/Foreground", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			list, err := rt.ListForegroundSessions(ctx, "u")
			if err != nil || len(list) == 0 {
				b.Fatalf("list=%d err=%v", len(list), err)
			}
		}
	})
}
