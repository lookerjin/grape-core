package trpcruntime

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func searchTestPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func insertRawEventForSearch(t *testing.T, rt *Runtime, appName, userID, sessionID string, evt event.Event, createdAt time.Time) {
	t.Helper()
	raw, err := json.Marshal(&evt)
	if err != nil {
		t.Fatal(err)
	}
	ns := createdAt.UTC().UnixNano()
	if _, err := rt.nativeDB.ExecContext(
		t.Context(),
		`INSERT INTO session_events (app_name, user_id, session_id, event, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, NULL)`,
		appName, userID, sessionID, raw, ns, ns,
	); err != nil {
		t.Fatal(err)
	}
}

func collectAllSearchPages(t *testing.T, ctx context.Context, rt *Runtime, userID string, opts agent.SessionSearchOptions) ([]agent.SessionSearchMatch, int) {
	t.Helper()
	var (
		all   []agent.SessionSearchMatch
		pages int
	)
	for {
		p, err := rt.SearchSessions(ctx, userID, opts)
		if err != nil {
			t.Fatalf("search page %d (%+v): %v", pages, opts, err)
		}
		if opts.Limit > 0 && len(p.Matches) > opts.Limit {
			t.Fatalf("search page %d returned %d matches > limit %d", pages, len(p.Matches), opts.Limit)
		}
		all = append(all, p.Matches...)
		pages++
		if !p.HasMore {
			if p.NextCursor != "" {
				t.Fatalf("final search page %d returned non-empty NextCursor %q", pages, p.NextCursor)
			}
			return all, pages
		}
		if p.NextCursor == "" {
			t.Fatalf("search page %d reported HasMore with empty NextCursor", pages)
		}
		opts.Cursor = p.NextCursor
		if pages > 200 {
			t.Fatalf("search pagination did not terminate")
		}
	}
}

// TestSearchDriverAndUpstreamCapabilities empirically verifies the default
// release-build SQLite FTS support and upstream session/sqlite v1.13.0 gaps.
func TestSearchDriverAndUpstreamCapabilities(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("caps", mockmodel.Echo), cfg)
	defer rt.Close()

	// 1. Upstream trpc-agent-go/session/sqlite@v1.13.0 does not implement session.SearchableService.
	if _, ok := any(rt.sessions.Service).(session.SearchableService); ok {
		t.Fatal("unexpectedly found session.SearchableService on sqlite service")
	}

	// 2. Default go-sqlite3@v1.14.53 build (without -tags fts5) does not compile FTS5.
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE VIRTUAL TABLE probe_fts5 USING fts5(body)`); err == nil || !strings.Contains(err.Error(), "no such module: fts5") {
		t.Fatalf("expected default build without fts5 tag to reject fts5, got: %v", err)
	}

	// 3. Default build enables FTS4 + unicode61, but unsegmented Chinese substrings are not recalled.
	if _, err := db.Exec(`CREATE VIRTUAL TABLE probe_fts4 USING fts4(body, tokenize=unicode61)`); err != nil {
		t.Fatalf("expected default build to support fts4+unicode61, got: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO probe_fts4(body) VALUES (?)`, "今天讨论数据库连接池配置问题"); err != nil {
		t.Fatal(err)
	}
	var rawCnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM probe_fts4 WHERE body MATCH ?`, "连接池").Scan(&rawCnt); err != nil {
		t.Fatal(err)
	}
	if rawCnt != 0 {
		t.Fatalf("expected raw fts4 unicode61 to miss unspaced Chinese substring, got %d", rawCnt)
	}
}

func TestSearchSessionsBeyondEventLimitChineseEnglishAndPaging(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Session.EventLimit = 2
	rt := newTestRuntime(t, mockmodel.New("search", mockmodel.Echo), cfg)
	defer rt.Close()

	var _ agent.SessionSearcher = rt
	ctx := t.Context()

	runTurn := func(userID, sessionID, msg string) {
		t.Helper()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: userID, SessionID: sessionID, Message: msg})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, h)
	}

	// Turn 1 in s1 has English, Chinese, mixed terms, special chars, and long text.
	longPrefix := strings.Repeat("前期背景说明 ", 30)
	longSuffix := strings.Repeat(" 后续补充细节", 30)
	runTurn("u1", "s1", longPrefix+"PostgreSQL数据库连接池配置方案 foo-bar C++ OR NOT (error: 404)"+longSuffix)
	// Push Turn 1 outside Session.EventLimit=2 with additional turns.
	runTurn("u1", "s1", "second turn filler alpha")
	runTurn("u1", "s1", "third turn filler beta")
	runTurn("u1", "s1", "fourth turn PostgreSQL 连接池 复盘")

	// Verify SessionHistory(..., 0) indeed truncates Turn 1 due to EventLimit=2.
	recent, err := rt.SessionHistory(ctx, "u1", "s1", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range recent {
		if strings.Contains(m.Text, "配置方案") {
			t.Fatalf("expected Turn 1 to be outside EventLimit=2, but SessionHistory returned: %+v", recent)
		}
	}

	// Second session s2 with Chinese, English, multi-choice, and same-timestamp events.
	runTurn("u1", "s2", "讨论数据库连接池的监控指标")
	tieTS := time.Now().UTC().Add(2 * time.Second)
	insertRawEventForSearch(t, rt, rt.appName, "u1", "s2", event.Event{
		ID:     "multi-choice-evt",
		Author: "grape",
		Response: &model.Response{
			Timestamp: tieTS,
			Choices: []model.Choice{
				{Index: 0, Message: model.NewAssistantMessage("连接池方案 A")},
				{Index: 1, Message: model.NewAssistantMessage("连接池方案 B")},
			},
		},
	}, tieTS)
	insertRawEventForSearch(t, rt, rt.appName, "u1", "s2", event.Event{
		ID:     "tie-evt-2",
		Author: "grape",
		Response: &model.Response{
			Timestamp: tieTS,
			Choices:   []model.Choice{{Message: model.NewAssistantMessage("同时间戳连接池记录")}},
		},
	}, tieTS)

	// 1. Recall Chinese substring beyond EventLimit=2 and verify bounded UTF-8 snippet.
	res, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "配置方案"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Matches) == 0 || res.HasMore {
		t.Fatalf("expected matches for 配置方案, got %+v", res)
	}
	for _, m := range res.Matches {
		if m.SessionID != "s1" || m.EventID == "" {
			t.Fatalf("unexpected match anchor: %+v", m)
		}
		if len(m.Snippet) > agent.MaxSessionSearchSnippetBytes || !utf8.ValidString(m.Snippet) {
			t.Fatalf("invalid snippet len=%d valid=%v snippet=%q", len(m.Snippet), utf8.ValidString(m.Snippet), m.Snippet)
		}
		if !strings.Contains(m.Snippet, "配置方案") {
			t.Fatalf("snippet did not center matched term: %q", m.Snippet)
		}
	}

	// 2. English case-insensitive / prefix + mixed CJK+English + multi-term AND queries.
	for _, q := range []string{"postgres", "POSTGRESQL", "PostgreSQL数据库连接池", "PostgreSQL 连接池", "foo-bar", "C++", "OR NOT", "error: 404"} {
		got, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: q})
		if err != nil || len(got.Matches) == 0 {
			t.Fatalf("query %q expected matches, got %+v err=%v", q, got, err)
		}
	}

	// 3. Pagination stability across small page sizes (including multi-choice & tied timestamps).
	allMatches, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "连接池", Limit: 50})
	if err != nil || len(allMatches.Matches) < 6 || allMatches.HasMore {
		t.Fatalf("full search 连接池 = %d hasMore=%v err=%v", len(allMatches.Matches), allMatches.HasMore, err)
	}
	for _, limit := range []int{1, 2, 3, 4} {
		paged, _ := collectAllSearchPages(t, ctx, rt, "u1", agent.SessionSearchOptions{Query: "连接池", Limit: limit})
		if !reflect.DeepEqual(paged, allMatches.Matches) {
			t.Fatalf("limit=%d paged != full:\n got=%+v\nwant=%+v", limit, paged, allMatches.Matches)
		}
	}

	// 4. Optional SessionID restriction.
	s2Only, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "连接池", SessionID: "s2", Limit: 50})
	if err != nil || len(s2Only.Matches) == 0 {
		t.Fatalf("s2 search = %+v err=%v", s2Only, err)
	}
	for _, m := range s2Only.Matches {
		if m.SessionID != "s2" {
			t.Fatalf("session filter leaked %+v", m)
		}
	}

	// 5. Special-character-only / no-match / FTS syntax injection queries do not fail.
	for _, q := range []string{"???", "---", "***", `"""`, "(())", "no-such-term-xyz", `foo"bar*baz:qux`} {
		got, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: q})
		if err != nil || len(got.Matches) != 0 || got.HasMore {
			t.Fatalf("query %q = %+v err=%v, want empty no-error", q, got, err)
		}
	}

	// 6. Invalid parameters, mismatched cursors, cancellation, and closed runtime.
	p1, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "连接池", Limit: 2})
	if err != nil || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("seed page = %+v err=%v", p1, err)
	}
	for _, bad := range []agent.SessionSearchOptions{
		{Query: ""},
		{Query: "   \t\n  "},
		{Query: strings.Repeat("a", agent.MaxSessionSearchQueryBytes+1)},
		{Query: strings.Repeat("w ", maxSessionSearchTerms+1)},
		{Query: "连接池", Limit: -1},
		{Query: "连接池", Limit: agent.MaxSessionSearchLimit + 1},
		{Query: "连接池", Cursor: "!!!not-base64!!!"},
		{Query: "连接池", Cursor: base64.RawURLEncoding.EncodeToString([]byte("v2:abc:1:1:0"))},
		{Query: "配置方案", Cursor: p1.NextCursor},                 // wrong query
		{Query: "连接池", SessionID: "s1", Cursor: p1.NextCursor}, // wrong session scope
	} {
		if _, err := rt.SearchSessions(ctx, "u1", bad); !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("bad opts %+v err = %v, want ErrInvalidConfig", bad, err)
		}
	}
	if _, err := rt.SearchSessions(ctx, "u2", agent.SessionSearchOptions{Query: "连接池", Cursor: p1.NextCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-user cursor err = %v, want ErrInvalidConfig", err)
	}
	if _, err := rt.SearchSessions(ctx, "", agent.SessionSearchOptions{Query: "连接池"}); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("empty userID err = %v, want ErrSession", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rt.SearchSessions(cancelCtx, "u1", agent.SessionSearchOptions{Query: "连接池"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled err = %v, want context.Canceled", err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "连接池"}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("closed runtime err = %v, want ErrInvalidConfig", err)
	}
}

func TestSearchSessionsSecurityBoundariesAndProtectedContent(t *testing.T) {
	const (
		secretVal      = "sk-search-secret-998877"
		laterSecretVal = "sk-later-rotated-secret-554433"
	)
	cfg := quietConfig(t)
	cfg.Model.APIKeyEnv = "GRAPE_SEARCH_SECRET_KEY"
	t.Setenv(cfg.Model.APIKeyEnv, secretVal)

	lookup := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
		return "tool-private-result-needle " + secretVal, nil
	}, function.WithName("lookup"))
	mdl := mockmodel.New("sec", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		for _, m := range req.Messages {
			if m.Role == model.RoleTool {
				return &model.Response{
					Choices: []model.Choice{{
						Message: model.Message{
							Role:             model.RoleAssistant,
							Content:          "public-reply-marker " + secretVal + " " + laterSecretVal,
							ReasoningContent: "private-reasoning-needle",
						},
					}},
					Done: true,
				}, nil
			}
		}
		return mockmodel.ToolCall("lookup", `{"private_arg":"tool-private-arg-needle"}`), nil
	})

	data := t.TempDir()
	opts := Options{
		Config:    &cfg,
		DataDir:   data,
		Model:     mdl,
		ToolSpecs: []ToolSpec{{Tool: lookup, Kind: "read"}},
	}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	h, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "u",
		SessionID: "s",
		Message:   "public-user-marker " + secretVal,
		Attachments: []agent.Attachment{
			{Kind: "image", MIME: "image/png", Data: searchTestPNG(t)},
			{Kind: "file", Name: "secret-attachment-name.txt", MIME: "text/plain", Data: []byte("attachment-binary-payload-needle")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)

	// Persist synthetic native encrypted history (Responses provider_data) and system/runner-completion events.
	ts := time.Now().UTC().Add(time.Second)
	insertRawEventForSearch(t, rt, rt.appName, "u", "s", event.Event{
		ID:     "native-enc-evt",
		Author: "grape",
		Response: &model.Response{
			Timestamp: ts,
			Choices: []model.Choice{{
				Message: model.Message{
					Role:             model.RoleAssistant,
					Content:          "visible-after-native",
					ReasoningContent: "native-encrypted-reasoning-needle",
				},
			}},
		},
		Extensions: map[string]json.RawMessage{
			"provider_data": json.RawMessage(`{"encrypted_content":"native-encrypted-cipher-needle"}`),
		},
	}, ts)
	insertRawEventForSearch(t, rt, rt.appName, "u", "s", event.Event{
		ID: "system-evt",
		Response: &model.Response{
			Timestamp: ts.Add(time.Millisecond),
			Choices:   []model.Choice{{Message: model.NewSystemMessage("system-internal-needle")}},
		},
	}, ts.Add(time.Millisecond))
	insertRawEventForSearch(t, rt, rt.appName, "u", "s", event.Event{
		ID: "runner-done-evt",
		Response: &model.Response{
			Done:      true,
			Object:    model.ObjectTypeRunnerCompletion,
			Timestamp: ts.Add(2 * time.Millisecond),
			Choices:   []model.Choice{{Message: model.NewAssistantMessage("runner-completion-only-needle")}},
		},
	}, ts.Add(2*time.Millisecond))

	// Public marker IS found and snippet is redacted.
	pub, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "public-reply-marker"})
	if err != nil || len(pub.Matches) != 1 {
		t.Fatalf("public marker = %+v err=%v", pub, err)
	}
	if strings.Contains(pub.Matches[0].Snippet, secretVal) || !strings.Contains(pub.Matches[0].Snippet, "***") {
		t.Fatalf("snippet failed redaction: %q", pub.Matches[0].Snippet)
	}

	// Protected / forbidden content must NEVER be recalled or stored in FTS4.
	forbidden := []string{
		secretVal,
		"tool-private-arg-needle",
		"tool-private-result-needle",
		"attachment-binary-payload-needle",
		"secret-attachment-name",
		"private-reasoning-needle",
		"native-encrypted-reasoning-needle",
		"native-encrypted-cipher-needle",
		"system-internal-needle",
		"runner-completion-only-needle",
	}
	for _, needle := range forbidden {
		got, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: needle})
		if err != nil || len(got.Matches) != 0 {
			t.Fatalf("forbidden needle %q matched: %+v err=%v", needle, got, err)
		}
	}

	// Verify none of the forbidden strings were written into the FTS4 table on disk.
	rows, err := rt.nativeDB.QueryContext(ctx, `SELECT body FROM grape_history_search_fts`)
	if err != nil {
		t.Fatal(err)
	}
	var allIndexed strings.Builder
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		allIndexed.WriteString(body)
		allIndexed.WriteByte('\n')
	}
	rows.Close()
	for _, needle := range forbidden {
		if strings.Contains(allIndexed.String(), needle) {
			t.Fatalf("forbidden content %q leaked into grape_history_search_fts", needle)
		}
	}

	// Query-time defense-in-depth: if a new secret is configured after restart,
	// previously indexed events containing it can no longer be recalled by that
	// secret, and snippets redact it.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Model.SecretIDEnv = "GRAPE_LATER_SECRET_KEY"
	t.Setenv(cfg.Model.SecretIDEnv, laterSecretVal)
	reopened, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	hidden, err := reopened.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: laterSecretVal})
	if err != nil || len(hidden.Matches) != 0 {
		t.Fatalf("newly configured secret still searchable: %+v err=%v", hidden, err)
	}
	redacted, err := reopened.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "public-reply-marker"})
	if err != nil || len(redacted.Matches) != 1 || strings.Contains(redacted.Matches[0].Snippet, laterSecretVal) {
		t.Fatalf("newly configured secret leaked in snippet: %+v err=%v", redacted, err)
	}
}

func TestSearchSessionsScopeIsolationAndLifecycleAcrossRestart(t *testing.T) {
	cfg := quietConfig(t)
	data := t.TempDir()
	optsA := Options{
		AppName:         "app-a",
		Config:          &cfg,
		DataDir:         data,
		Model:           mockmodel.New("life-a", mockmodel.Echo),
		TurnCheckpoints: true,
	}
	rtA, err := New(optsA)
	if err != nil {
		t.Fatal(err)
	}
	optsB := Options{
		AppName: "app-b",
		Config:  &cfg,
		DataDir: data,
		Model:   mockmodel.New("life-b", mockmodel.Echo),
	}
	rtB, err := New(optsB)
	if err != nil {
		rtA.Close()
		t.Fatal(err)
	}
	ctx := t.Context()

	// App A, User 1: Turn 1 (prefix) + Turn 2 (suffix).
	h1, err := rtA.Start(ctx, agent.RunRequest{UserID: "u1", SessionID: "s", Message: "shared-term prefix-alpha-needle"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h1)
	h2, err := rtA.Start(ctx, agent.RunRequest{UserID: "u1", SessionID: "s", Message: "shared-term suffix-beta-needle"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h2)

	// App A, User 2 and App B, User 1 share the same SQLite DB and same term.
	hU2, err := rtA.Start(ctx, agent.RunRequest{UserID: "u2", SessionID: "s", Message: "shared-term user2-only-needle"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hU2)
	hAppB, err := rtB.Start(ctx, agent.RunRequest{UserID: "u1", SessionID: "s", Message: "shared-term appb-only-needle"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, hAppB)

	// Cross-user and cross-app isolation.
	for _, tc := range []struct {
		rt    *Runtime
		user  string
		query string
	}{
		{rtA, "u1", "user2-only-needle"},
		{rtA, "u1", "appb-only-needle"},
		{rtA, "u2", "prefix-alpha-needle"},
		{rtB, "u1", "prefix-alpha-needle"},
	} {
		got, err := tc.rt.SearchSessions(ctx, tc.user, agent.SessionSearchOptions{Query: tc.query})
		if err != nil || len(got.Matches) != 0 {
			t.Fatalf("isolation breach (%s/%s query=%q): %+v err=%v", tc.rt.appName, tc.user, tc.query, got, err)
		}
	}
	if err := rtB.Close(); err != nil {
		t.Fatal(err)
	}

	// Fork at Turn 1: forked session contains ONLY the source prefix, never Turn 2 suffix.
	forkID, err := rtA.ForkSession(ctx, "u1", "s", h1.ID())
	if err != nil {
		t.Fatal(err)
	}
	forkPrefix, err := rtA.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "prefix-alpha-needle", SessionID: forkID})
	if err != nil || len(forkPrefix.Matches) == 0 {
		t.Fatalf("fork should match prefix: %+v err=%v", forkPrefix, err)
	}
	forkSuffix, err := rtA.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "suffix-beta-needle", SessionID: forkID})
	if err != nil || len(forkSuffix.Matches) != 0 {
		t.Fatalf("fork must not match post-checkpoint suffix: %+v err=%v", forkSuffix, err)
	}

	// Rewind original session "s" to Turn 1: Turn 2 suffix must vanish immediately and stay gone after restart.
	if err := rtA.RewindSession(ctx, "u1", "s", h1.ID()); err != nil {
		t.Fatal(err)
	}
	afterRewind, err := rtA.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "suffix-beta-needle"})
	if err != nil || len(afterRewind.Matches) != 0 {
		t.Fatalf("rewound text still searchable: %+v err=%v", afterRewind, err)
	}

	// Delete original session "s": its prefix vanishes from "s" while forkID still matches.
	if err := rtA.DeleteSession(ctx, "u1", "s"); err != nil {
		t.Fatal(err)
	}
	deletedS, err := rtA.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "prefix-alpha-needle", SessionID: "s"})
	if err != nil || len(deletedS.Matches) != 0 {
		t.Fatalf("deleted session still searchable: %+v err=%v", deletedS, err)
	}

	// Reopen Runtime and verify fork, rewind, and delete all hold durably across restart.
	if err := rtA.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(optsA)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if got, err := reopened.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "suffix-beta-needle"}); err != nil || len(got.Matches) != 0 {
		t.Fatalf("rewound text reappeared after restart: %+v err=%v", got, err)
	}
	if got, err := reopened.SearchSessions(ctx, "u1", agent.SessionSearchOptions{Query: "prefix-alpha-needle"}); err != nil || len(got.Matches) == 0 {
		t.Fatalf("fork prefix missing after restart: %+v err=%v", got, err)
	} else {
		for _, m := range got.Matches {
			if m.SessionID != forkID {
				t.Fatalf("deleted session reappeared after restart: %+v", m)
			}
		}
	}

	// Verify FTS table contains zero rows for rewound suffix or deleted session "s".
	var staleCnt int
	if err := reopened.nativeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM grape_history_search_fts WHERE grape_history_search_fts MATCH 'suffix'`).Scan(&staleCnt); err != nil || staleCnt != 0 {
		t.Fatalf("rewound FTS rows remain on disk: cnt=%d err=%v", staleCnt, err)
	}
}

func TestSearchSessionsQueryPlanAndStorageOverhead(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Session.EventLimit = 4
	dir := t.TempDir()
	cfg.Session.Path = filepath.Join(dir, "sessions.db")
	rt, err := New(Options{
		Config:  &cfg,
		DataDir: t.TempDir(),
		Model:   mockmodel.New("scale", mockmodel.Echo),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	ctx := t.Context()

	const (
		numSessions      = 50
		eventsPerSession = 20 // 1,000 events total
	)
	base := time.Now().UTC().Add(-time.Hour)
	for s := range numSessions {
		sid := fmt.Sprintf("sess-%03d", s)
		if _, err := rt.sessions.CreateSession(ctx, session.Key{
			AppName: rt.appName, UserID: "u", SessionID: sid,
		}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.nativeDB.ExecContext(
			ctx,
			`UPDATE session_states SET created_at = ? WHERE app_name = ? AND user_id = ? AND session_id = ?`,
			base.UnixNano(), rt.appName, "u", sid,
		); err != nil {
			t.Fatal(err)
		}
		for e := range eventsPerSession {
			ts := base.Add(time.Duration(s*eventsPerSession+e) * time.Millisecond)
			var msg model.Message
			switch {
			case s == 3 && e == 1:
				msg = model.NewUserMessage("远古会话中的关键中文检索词：分布式事务一致性协议 rare-needle-alpha")
			case s == 27 && e == 0:
				msg = model.NewAssistantMessage("historical milestone note rare-needle-alpha and 分布式事务一致性协议")
			case e%4 == 2:
				msg = model.NewToolMessage("c1", "read_file", "tool-only-bulk-content "+strings.Repeat("z", 120))
			case e%2 == 0:
				msg = model.NewUserMessage(fmt.Sprintf("session %03d turn %02d regular discussion about build pipeline and 日志监控", s, e))
			default:
				msg = model.NewAssistantMessage(fmt.Sprintf("session %03d reply %02d confirming configuration status and 性能评估", s, e))
			}
			insertRawEventForSearch(t, rt, rt.appName, "u", sid, event.Event{
				ID:     fmt.Sprintf("ev-%03d-%02d", s, e),
				Author: "grape",
				Response: &model.Response{
					Timestamp: ts,
					Choices:   []model.Choice{{Message: msg}},
				},
			}, ts)
		}
	}

	// Measure base DB size before syncing FTS4 index.
	if _, err := rt.nativeDB.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(cfg.Session.Path)
	if err != nil {
		t.Fatal(err)
	}

	// First search catches up all 1,000 events lazily and recalls both needles (both outside EventLimit=4).
	syncStart := time.Now()
	first, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "分布式事务一致性协议"})
	syncDur := time.Since(syncStart)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Matches) != 2 {
		t.Fatalf("expected 2 matches for 分布式事务一致性协议, got %+v", first.Matches)
	}
	gotSessions := []string{first.Matches[0].SessionID, first.Matches[1].SessionID}
	if !slices.Equal(gotSessions, []string{"sess-027", "sess-003"}) {
		t.Fatalf("unexpected match sessions/order: %v", gotSessions)
	}

	// Measure steady-state query latency after index is warm.
	warmStart := time.Now()
	warm, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "rare-needle-alpha"})
	warmDur := time.Since(warmStart)
	if err != nil || len(warm.Matches) != 2 {
		t.Fatalf("warm search = %+v err=%v", warm, err)
	}

	// Measure DB size after FTS4 population.
	if _, err := rt.nativeDB.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	afterInfo, err := os.Stat(cfg.Session.Path)
	if err != nil {
		t.Fatal(err)
	}
	var ftsRows int
	if err := rt.nativeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM grape_history_search_fts`).Scan(&ftsRows); err != nil {
		t.Fatal(err)
	}
	// Verify tool rows (25% of 1000 = 250) were NOT indexed into FTS4.
	if ftsRows >= numSessions*eventsPerSession {
		t.Fatalf("expected tool events to be excluded from FTS4, got %d/%d indexed", ftsRows, numSessions*eventsPerSession)
	}

	// Verify EXPLAIN QUERY PLAN uses FTS4 virtual table + PK + unique session index.
	matchExpr, _ := buildFTS4MatchExpr(searchScopeToken(rt.appName, "u"), []string{"rare-needle-alpha"})
	rows, err := rt.nativeDB.QueryContext(
		ctx,
		`EXPLAIN QUERY PLAN
SELECT e.id, e.session_id, e.event, e.created_at
FROM grape_history_search_fts f
CROSS JOIN session_events e ON e.id = f.docid
JOIN session_states s
  ON s.app_name = e.app_name
 AND s.user_id = e.user_id
 AND s.session_id = e.session_id
 AND s.deleted_at IS NULL
WHERE f.grape_history_search_fts MATCH ?
  AND e.app_name = ?
  AND e.user_id = ?
  AND e.deleted_at IS NULL
  AND (s.expires_at IS NULL OR s.expires_at > ?)
  AND e.created_at >= s.created_at
ORDER BY e.created_at DESC, e.id DESC
LIMIT 21`,
		matchExpr, rt.appName, "u", time.Now().UTC().UnixNano(),
	)
	if err != nil {
		t.Fatal(err)
	}
	var plans []string
	for rows.Next() {
		var a, b, c int
		var detail string
		if err := rows.Scan(&a, &b, &c, &detail); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plans = append(plans, detail)
	}
	rows.Close()
	joinedPlan := strings.Join(plans, " | ")
	if !strings.Contains(joinedPlan, "VIRTUAL TABLE") || !strings.Contains(joinedPlan, "INTEGER PRIMARY KEY") || !strings.Contains(joinedPlan, "idx_session_states_unique_active") {
		t.Fatalf("unexpected query plan: %s", joinedPlan)
	}

	t.Logf("dataset=%d sessions x %d events (%d total, %d indexed public rows) | baseDB=%d B | withFTS=%d B (+%d B, %.1f%%) | initialSync+Search=%v | warmSearch=%v | plan=%s",
		numSessions, eventsPerSession, numSessions*eventsPerSession, ftsRows,
		beforeInfo.Size(), afterInfo.Size(), afterInfo.Size()-beforeInfo.Size(),
		float64(afterInfo.Size()-beforeInfo.Size())*100/float64(beforeInfo.Size()),
		syncDur, warmDur, joinedPlan,
	)
}

func BenchmarkSearchSessions(b *testing.B) {
	cfg := config.Default()
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Session.Path = filepath.Join(b.TempDir(), "sessions.db")
	rt, err := New(Options{
		Config:  &cfg,
		DataDir: b.TempDir(),
		Model:   mockmodel.New("bench-search", mockmodel.Echo),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer rt.Close()
	ctx := b.Context()

	const (
		numSessions      = 50
		eventsPerSession = 20 // 1,000 events total
	)
	base := time.Now().UTC().Add(-time.Hour)
	for s := range numSessions {
		sid := fmt.Sprintf("bench-%03d", s)
		if _, err := rt.sessions.CreateSession(ctx, session.Key{
			AppName: rt.appName, UserID: "u", SessionID: sid,
		}, nil); err != nil {
			b.Fatal(err)
		}
		if _, err := rt.nativeDB.ExecContext(
			ctx,
			`UPDATE session_states SET created_at = ? WHERE app_name = ? AND user_id = ? AND session_id = ?`,
			base.UnixNano(), rt.appName, "u", sid,
		); err != nil {
			b.Fatal(err)
		}
		for e := range eventsPerSession {
			ts := base.Add(time.Duration(s*eventsPerSession+e) * time.Millisecond)
			msg := model.NewAssistantMessage(fmt.Sprintf("session %03d event %02d regular deployment log and 服务监控状态", s, e))
			if e%2 == 0 {
				msg = model.NewUserMessage(fmt.Sprintf("session %03d event %02d request about 数据库查询优化", s, e))
			}
			if (s == 2 || s == 25 || s == 48) && e == 1 {
				msg = model.NewUserMessage("专项排查：PostgreSQL连接池超时故障 rare-bench-needle")
			}
			raw, err := json.Marshal(&event.Event{
				ID:     fmt.Sprintf("bev-%03d-%02d", s, e),
				Author: "grape",
				Response: &model.Response{
					Timestamp: ts,
					Choices:   []model.Choice{{Message: msg}},
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			ns := ts.UTC().UnixNano()
			if _, err := rt.nativeDB.ExecContext(
				ctx,
				`INSERT INTO session_events (app_name, user_id, session_id, event, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, NULL)`,
				rt.appName, "u", sid, raw, ns, ns,
			); err != nil {
				b.Fatal(err)
			}
		}
	}

	// Warm index once before timing steady-state searches.
	if _, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "rare-bench-needle"}); err != nil {
		b.Fatal(err)
	}

	b.Run("EnglishRare/1000Events", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "rare-bench-needle", Limit: 10})
			if err != nil || len(p.Matches) != 3 {
				b.Fatalf("len=%d err=%v", len(p.Matches), err)
			}
		}
	})

	b.Run("ChineseRare/1000Events", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "连接池超时故障", Limit: 10})
			if err != nil || len(p.Matches) != 3 {
				b.Fatalf("len=%d err=%v", len(p.Matches), err)
			}
		}
	})

	b.Run("ChineseBroadFirstPage/1000Events", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.SearchSessions(ctx, "u", agent.SessionSearchOptions{Query: "数据库查询优化", Limit: 10})
			if err != nil || len(p.Matches) != 10 || !p.HasMore {
				b.Fatalf("len=%d hasMore=%v err=%v", len(p.Matches), p.HasMore, err)
			}
		}
	})
}
