package trpcruntime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 12, G: 34, B: 56, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func insertRawSessionEvent(t *testing.T, rt *Runtime, appName, userID, sessionID string, evt event.Event, createdAt time.Time) {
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

func collectHistoryBackward(
	t *testing.T,
	ctx context.Context,
	rt *Runtime,
	userID, sessionID string,
	limit int,
) ([]agent.HistoryMessage, int, int) {
	t.Helper()
	var (
		pages      [][]agent.HistoryMessage
		cursor     string
		pageCount  int
		emptyPages int
	)
	for {
		p, err := rt.SessionHistoryPage(ctx, userID, sessionID, agent.HistoryPageOptions{
			Direction: agent.HistoryDirectionBefore,
			Limit:     limit,
			Cursor:    cursor,
		})
		if err != nil {
			t.Fatalf("backward page %d (limit=%d): %v", pageCount, limit, err)
		}
		if len(p.Messages) == 0 {
			emptyPages++
		}
		pages = append(pages, p.Messages)
		pageCount++
		if !p.HasBefore {
			if p.BeforeCursor != "" {
				t.Fatalf("final backward page %d returned non-empty BeforeCursor %q", pageCount, p.BeforeCursor)
			}
			break
		}
		if p.BeforeCursor == "" {
			t.Fatalf("backward page %d had HasBefore=true with empty BeforeCursor", pageCount)
		}
		cursor = p.BeforeCursor
		if pageCount > 500 {
			t.Fatalf("backward pagination did not terminate")
		}
	}
	out := []agent.HistoryMessage{}
	for i := len(pages) - 1; i >= 0; i-- {
		out = append(out, pages[i]...)
	}
	return out, pageCount, emptyPages
}

func collectHistoryForward(
	t *testing.T,
	ctx context.Context,
	rt *Runtime,
	userID, sessionID string,
	limit int,
) ([]agent.HistoryMessage, int, int) {
	t.Helper()
	var (
		out        = []agent.HistoryMessage{}
		cursor     string
		pageCount  int
		emptyPages int
	)
	for {
		p, err := rt.SessionHistoryPage(ctx, userID, sessionID, agent.HistoryPageOptions{
			Direction: agent.HistoryDirectionAfter,
			Limit:     limit,
			Cursor:    cursor,
		})
		if err != nil {
			t.Fatalf("forward page %d (limit=%d): %v", pageCount, limit, err)
		}
		if len(p.Messages) == 0 {
			emptyPages++
		}
		out = append(out, p.Messages...)
		pageCount++
		if !p.HasAfter {
			if p.AfterCursor != "" {
				t.Fatalf("final forward page %d returned non-empty AfterCursor %q", pageCount, p.AfterCursor)
			}
			break
		}
		if p.AfterCursor == "" {
			t.Fatalf("forward page %d had HasAfter=true with empty AfterCursor", pageCount)
		}
		cursor = p.AfterCursor
		if pageCount > 500 {
			t.Fatalf("forward pagination did not terminate")
		}
	}
	return out, pageCount, emptyPages
}

// TestUpstreamSQLiteHistoryPagingGaps documents and verifies the concrete
// v1.13.0 trpc-agent-go/session/sqlite limitations that motivate the thin
// SQLite adapter in SessionHistoryPage.
func TestUpstreamSQLiteHistoryPagingGaps(t *testing.T) {
	cfg := quietConfig(t)
	lookup := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
		return "tool output", nil
	}, function.WithName("lookup"))
	mdl := mockmodel.New("gap-proof", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		for _, m := range req.Messages {
			if m.Role == model.RoleTool {
				return mockmodel.Echo(ctx, req)
			}
		}
		return mockmodel.ToolCall("lookup", "{}"), nil
	})
	rt, err := New(Options{
		Config:    &cfg,
		DataDir:   t.TempDir(),
		Model:     mdl,
		ToolSpecs: []ToolSpec{{Tool: lookup, Kind: "read"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	ctx := t.Context()
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "run tool"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h)

	key := session.Key{AppName: rt.appName, UserID: "u", SessionID: "s"}

	// Gap 1: SQLite GetSession rejects WithGetSessionEventPage with ErrEventPageUnsupported.
	if _, err := rt.sessions.GetSession(ctx, key, session.WithGetSessionEventPage(0, 2)); !errors.Is(err, session.ErrEventPageUnsupported) {
		t.Fatalf("expected ErrEventPageUnsupported from sqlite GetSession event page, got: %v", err)
	}

	full, err := rt.SessionHistory(ctx, "u", "s", 0)
	if err != nil {
		t.Fatal(err)
	}
	var userEvtID, toolCallEvtID string
	for _, m := range full {
		if m.Role == "user" && userEvtID == "" {
			userEvtID = m.EventID
		}
		if len(m.ToolCalls) > 0 && toolCallEvtID == "" {
			toolCallEvtID = m.EventID
		}
	}
	if userEvtID == "" || toolCallEvtID == "" {
		t.Fatalf("expected user and tool-call events in SessionHistory, got: %+v", full)
	}

	// Gap 2a: SQLite GetEventWindow rejects a tool-call event as anchor (ExtractEventText drops ToolCalls).
	if _, err := rt.sessions.GetEventWindow(ctx, session.EventWindowRequest{
		Key: key, AnchorEventID: toolCallEvtID, Before: 5, After: 5,
	}); !errors.Is(err, session.ErrEventWindowAnchorNotFound) {
		t.Fatalf("expected ErrEventWindowAnchorNotFound for tool-call anchor in v1.13.0 GetEventWindow, got: %v", err)
	}

	// Gap 2b: SQLite GetEventWindow anchored on the user message silently drops the assistant tool-call neighbor.
	win, err := rt.sessions.GetEventWindow(ctx, session.EventWindowRequest{
		Key: key, AnchorEventID: userEvtID, Before: 0, After: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range win.Entries {
		if e.Event.ID == toolCallEvtID {
			t.Fatalf("expected v1.13.0 GetEventWindow to drop tool-call event %s, but it was present", toolCallEvtID)
		}
	}
}

func TestSessionHistoryPageBidirectionalParity(t *testing.T) {
	const secretVal = "sk-super-secret-history-token"
	cfg := quietConfig(t)
	cfg.Model.APIKeyEnv = "GRAPE_HISTORY_PAGE_SECRET"
	t.Setenv(cfg.Model.APIKeyEnv, secretVal)

	lookup := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
		return "found " + secretVal, nil
	}, function.WithName("lookup"))

	mdl := mockmodel.New("parity", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if strings.Contains(lastUserText(req), "trigger-tool") {
			for _, m := range req.Messages {
				if m.Role == model.RoleTool {
					return mockmodel.Echo(ctx, req)
				}
			}
			return mockmodel.ToolCall("lookup", `{"token":"`+secretVal+`"}`), nil
		}
		return mockmodel.Echo(ctx, req)
	})

	rt, err := New(Options{
		Config:    &cfg,
		DataDir:   t.TempDir(),
		Model:     mdl,
		ToolSpecs: []ToolSpec{{Tool: lookup, Kind: "read"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	ctx := t.Context()
	pngBytes := testPNGBytes(t)

	// Turn 1: user message with attachment + secret text.
	h1, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "u",
		SessionID: "s",
		Message:   "attach " + secretVal,
		Attachments: []agent.Attachment{{
			Kind: "image",
			MIME: "image/png",
			Data: pngBytes,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h1)

	// Turn 2: user message -> assistant tool call -> tool result -> assistant reply.
	h2, err := rt.Start(ctx, agent.RunRequest{
		UserID:    "u",
		SessionID: "s",
		Message:   "trigger-tool " + secretVal,
	})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h2)

	// Append synthetic edge events directly in session_events (same persisted format):
	// 1. A contiguous block of 3 non-displayable events (causes filtered-out empty page at Limit=2).
	// 2. A multi-choice event (1 persisted event -> 2 HistoryMessages).
	// 3. Three distinct events with identical created_at timestamps.
	ts := time.Now().UTC().Add(time.Second)
	insertRawSessionEvent(t, rt, rt.appName, "u", "s", event.Event{
		ID:       "nd-runner-completion",
		Response: &model.Response{Done: true, Object: model.ObjectTypeRunnerCompletion, Choices: []model.Choice{{Message: model.NewAssistantMessage("completion-only")}}},
	}, ts.Add(1*time.Millisecond))
	insertRawSessionEvent(t, rt, rt.appName, "u", "s", event.Event{
		ID:       "nd-partial",
		Response: &model.Response{IsPartial: true, Choices: []model.Choice{{Message: model.NewAssistantMessage("partial-only")}}},
	}, ts.Add(2*time.Millisecond))
	insertRawSessionEvent(t, rt, rt.appName, "u", "s", event.Event{
		ID:       "nd-empty-role",
		Response: &model.Response{Choices: []model.Choice{{Message: model.Message{Content: "no-role"}}}},
	}, ts.Add(3*time.Millisecond))

	insertRawSessionEvent(t, rt, rt.appName, "u", "s", event.Event{
		ID:     "evt-multi-choice",
		Author: "grape",
		Response: &model.Response{
			Timestamp: ts.Add(4 * time.Millisecond),
			Choices: []model.Choice{
				{Index: 0, Message: model.NewAssistantMessage("choice-zero " + secretVal)},
				{Index: 1, Message: model.NewAssistantMessage("choice-one")},
			},
		},
	}, ts.Add(4*time.Millisecond))

	tieTS := ts.Add(5 * time.Millisecond)
	for _, id := range []string{"evt-tie-1", "evt-tie-2", "evt-tie-3"} {
		insertRawSessionEvent(t, rt, rt.appName, "u", "s", event.Event{
			ID:     id,
			Author: "grape",
			Response: &model.Response{
				Timestamp: tieTS,
				Choices:   []model.Choice{{Message: model.NewAssistantMessage("body-" + id)}},
			},
		}, tieTS)
	}

	full, err := rt.SessionHistory(ctx, "u", "s", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) < 8 {
		t.Fatalf("expected rich full history, got %d messages: %+v", len(full), full)
	}

	// Verify parity in both directions across multiple page sizes.
	var sawEmptyPage bool
	for _, limit := range []int{1, 2, 3, 4, 7, 50} {
		bwd, _, bEmpty := collectHistoryBackward(t, ctx, rt, "u", "s", limit)
		if !reflect.DeepEqual(bwd, full) {
			t.Fatalf("backward limit=%d mismatch:\n got=%+v\nwant=%+v", limit, bwd, full)
		}
		fwd, _, fEmpty := collectHistoryForward(t, ctx, rt, "u", "s", limit)
		if !reflect.DeepEqual(fwd, full) {
			t.Fatalf("forward limit=%d mismatch:\n got=%+v\nwant=%+v", limit, fwd, full)
		}
		if limit == 2 && (bEmpty > 0 || fEmpty > 0) {
			sawEmptyPage = true
		}
	}
	if !sawEmptyPage {
		t.Fatal("expected at least one filtered-out empty page at limit=2")
	}

	// Verify multi-choice event is never split at Limit=1.
	multiPage, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction:     agent.HistoryDirectionBefore,
		Limit:         1,
		AnchorEventID: "evt-tie-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(multiPage.Messages) != 2 || multiPage.Messages[0].EventID != "evt-multi-choice" || multiPage.Messages[1].EventID != "evt-multi-choice" {
		t.Fatalf("multi-choice page at limit=1 = %+v", multiPage.Messages)
	}

	// Verify secrets are redacted and attachment references remain readable via ReadAttachment.
	var attChecked int
	for _, msg := range full {
		if strings.Contains(msg.Text, secretVal) || strings.Contains(msg.Author, secretVal) {
			t.Fatalf("secret leaked in message: %+v", msg)
		}
		for _, tc := range msg.ToolCalls {
			if strings.Contains(tc.Arguments, secretVal) {
				t.Fatalf("secret leaked in tool call args: %+v", tc)
			}
		}
		for _, att := range msg.Attachments {
			got, err := rt.ReadAttachment(ctx, "u", "s", att.Ref)
			if err != nil {
				t.Fatalf("ReadAttachment(%+v): %v", att.Ref, err)
			}
			if !bytes.Equal(got.Data, pngBytes) {
				t.Fatalf("attachment bytes mismatch: got %d want %d", len(got.Data), len(pngBytes))
			}
			attChecked++
		}
	}
	if attChecked == 0 {
		t.Fatal("expected at least one attachment verified via ReadAttachment")
	}

	// Verify AnchorEventID splits strictly around a tool-call event without duplicating the anchor.
	var toolCallIdx int = -1
	for i, m := range full {
		if len(m.ToolCalls) > 0 {
			toolCallIdx = i
			break
		}
	}
	if toolCallIdx < 0 {
		t.Fatal("missing tool-call message in history")
	}
	anchorID := full[toolCallIdx].EventID
	beforeAnchor, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction:     agent.HistoryDirectionBefore,
		Limit:         50,
		AnchorEventID: anchorID,
	})
	if err != nil {
		t.Fatal(err)
	}
	afterAnchor, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction:     agent.HistoryDirectionAfter,
		Limit:         50,
		AnchorEventID: anchorID,
	})
	if err != nil {
		t.Fatal(err)
	}
	stitched := append(append([]agent.HistoryMessage{}, beforeAnchor.Messages...), full[toolCallIdx])
	stitched = append(stitched, afterAnchor.Messages...)
	if !reflect.DeepEqual(stitched, full) {
		t.Fatalf("anchor split mismatch:\n got=%+v\nwant=%+v", stitched, full)
	}

	// Verify bidirectional reversal mid-stream: start newest -> step back -> step forward back to newest.
	pLatest, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{Limit: 3})
	if err != nil || !pLatest.HasBefore || pLatest.HasAfter {
		t.Fatalf("latest page = %+v err=%v", pLatest, err)
	}
	pOlder, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     3,
		Cursor:    pLatest.BeforeCursor,
	})
	if err != nil || !pOlder.HasAfter || pOlder.AfterCursor == "" {
		t.Fatalf("older page = %+v err=%v", pOlder, err)
	}
	pBackToLatest, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionAfter,
		Limit:     3,
		Cursor:    pOlder.AfterCursor,
	})
	if err != nil || pBackToLatest.HasAfter {
		t.Fatalf("returned latest page = %+v err=%v", pBackToLatest, err)
	}
	if !reflect.DeepEqual(pBackToLatest.Messages, pLatest.Messages) {
		t.Fatalf("bidirectional reversal mismatch:\n got=%+v\nwant=%+v", pBackToLatest.Messages, pLatest.Messages)
	}
}

func TestSessionHistoryPageLifecycleAndErrors(t *testing.T) {
	cfg := quietConfig(t)
	data := t.TempDir()
	opts := Options{
		Config:          &cfg,
		DataDir:         data,
		Model:           mockmodel.New("lifecycle", mockmodel.Echo),
		TurnCheckpoints: true,
	}
	rt, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	ctx := t.Context()

	// 1. Empty session (created, zero events).
	if _, err := rt.sessions.CreateSession(ctx, session.Key{
		AppName: rt.appName, UserID: "u", SessionID: "empty",
	}, nil); err != nil {
		t.Fatal(err)
	}
	ep, err := rt.SessionHistoryPage(ctx, "u", "empty", agent.HistoryPageOptions{Limit: 5})
	if err != nil || len(ep.Messages) != 0 || ep.HasBefore || ep.HasAfter || ep.BeforeCursor != "" || ep.AfterCursor != "" {
		t.Fatalf("empty session page = %+v err=%v", ep, err)
	}

	// 2. Two turns on session "s" for rewind, restart, and isolation checks.
	h1, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-1"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h1)
	h2, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "s", Message: "turn-2"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, h2)

	fullBeforeRewind, err := rt.SessionHistory(ctx, "u", "s", 0)
	if err != nil || len(fullBeforeRewind) < 4 {
		t.Fatalf("expected >=4 messages, got %d err=%v", len(fullBeforeRewind), err)
	}

	// Capture cursor before restart.
	p1, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     2,
	})
	if err != nil || !p1.HasBefore || p1.BeforeCursor == "" {
		t.Fatalf("page 1 = %+v err=%v", p1, err)
	}
	turn2EventID := fullBeforeRewind[len(fullBeforeRewind)-1].EventID

	// 3. Cross-user and cross-app isolation.
	if _, err := rt.SessionHistoryPage(ctx, "other-user", "s", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, agent.ErrSessionNotFound) || !errors.Is(err, agent.ErrSession) {
		t.Fatalf("cross-user err = %v, want ErrSessionNotFound + ErrSession", err)
	}
	otherRT, err := New(Options{AppName: "another-app", Config: &cfg, DataDir: data, Model: mockmodel.New("other-app", mockmodel.Echo)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherRT.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, agent.ErrSessionNotFound) || !errors.Is(err, agent.ErrSession) {
		otherRT.Close()
		t.Fatalf("cross-app err = %v, want ErrSessionNotFound + ErrSession", err)
	}
	if _, err := otherRT.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{Limit: 2, Cursor: p1.BeforeCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		otherRT.Close()
		t.Fatalf("cross-app cursor err = %v, want ErrInvalidConfig", err)
	}
	otherRT.Close()

	// Cross-user / cross-session cursor rejected.
	if _, err := rt.SessionHistoryPage(ctx, "other-user", "s", agent.HistoryPageOptions{Limit: 2, Cursor: p1.BeforeCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-user cursor err = %v, want ErrInvalidConfig", err)
	}
	if _, err := rt.SessionHistoryPage(ctx, "u", "empty", agent.HistoryPageOptions{Limit: 2, Cursor: p1.BeforeCursor}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("cross-session cursor err = %v, want ErrInvalidConfig", err)
	}

	// 4. Invalid parameters & cancellation.
	for _, bad := range []agent.HistoryPageOptions{
		{Limit: -1},
		{Limit: 0},
		{Limit: agent.MaxHistoryPageLimit + 1},
		{Limit: 2, Direction: "sideways"},
		{Limit: 2, Cursor: p1.BeforeCursor, AnchorEventID: turn2EventID},
		{Limit: 2, AnchorEventID: "   "},
		{Limit: 2, Cursor: "!!!not-base64!!!"},
		{Limit: 2, Cursor: base64.RawURLEncoding.EncodeToString([]byte("v2:abc:1:1:e"))},
		{Limit: 2, Cursor: base64.RawURLEncoding.EncodeToString([]byte("v1:" + historyCursorScope(rt.appName, "u", "s") + ":0:100:e"))},
		{Limit: 2, Cursor: base64.RawURLEncoding.EncodeToString([]byte("v1:" + historyCursorScope(rt.appName, "u", "s") + ":01:100:e"))},
	} {
		if _, err := rt.SessionHistoryPage(ctx, "u", "s", bad); !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("bad opts %+v err = %v, want ErrInvalidConfig", bad, err)
		}
	}
	if _, err := rt.SessionHistoryPage(ctx, "", "s", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("empty userID err = %v, want ErrSession", err)
	}
	if _, err := rt.SessionHistoryPage(ctx, "u", "", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("empty sessionID err = %v, want ErrSession", err)
	}
	if _, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{Limit: 2, AnchorEventID: "does-not-exist"}); !errors.Is(err, agent.ErrHistoryAnchorNotFound) || !errors.Is(err, agent.ErrSession) {
		t.Fatalf("missing anchor err = %v, want ErrHistoryAnchorNotFound + ErrSession", err)
	}

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rt.SessionHistoryPage(cancelCtx, "u", "s", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled err = %v, want context.Canceled", err)
	}

	// 5. Restart continuation with previously saved cursor.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{Limit: 2}); !errors.Is(err, agent.ErrInvalidConfig) {
		t.Fatalf("closed runtime err = %v, want ErrInvalidConfig", err)
	}

	reopened, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	p2, err := reopened.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     10,
		Cursor:    p1.BeforeCursor,
	})
	if err != nil {
		t.Fatal(err)
	}
	reconstructed := append(append([]agent.HistoryMessage{}, p2.Messages...), p1.Messages...)
	if !reflect.DeepEqual(reconstructed, fullBeforeRewind) {
		t.Fatalf("restart continuation mismatch:\n got=%+v\nwant=%+v", reconstructed, fullBeforeRewind)
	}

	// 6. Rewind deletes Turn 2 events: cursors/anchors pointing to deleted Turn 2 fail with ErrHistoryAnchorNotFound,
	// while a cursor pointing to surviving Turn 1 still works.
	if err := reopened.RewindSession(ctx, "u", "s", h1.ID()); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     2,
		Cursor:    p1.BeforeCursor,
	}); !errors.Is(err, agent.ErrHistoryAnchorNotFound) || !errors.Is(err, agent.ErrSession) {
		t.Fatalf("rewound cursor err = %v, want ErrHistoryAnchorNotFound + ErrSession", err)
	}
	if _, err := reopened.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction:     agent.HistoryDirectionBefore,
		Limit:         2,
		AnchorEventID: turn2EventID,
	}); !errors.Is(err, agent.ErrHistoryAnchorNotFound) || !errors.Is(err, agent.ErrSession) {
		t.Fatalf("rewound anchor event err = %v, want ErrHistoryAnchorNotFound + ErrSession", err)
	}
	afterTurn1, err := reopened.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionAfter,
		Limit:     2,
		Cursor:    p2.AfterCursor,
	})
	if err != nil || len(afterTurn1.Messages) != 0 || afterTurn1.HasBefore || afterTurn1.HasAfter {
		t.Fatalf("after surviving turn-1 cursor = %+v err=%v", afterTurn1, err)
	}
}

func TestSessionHistoryPageEarlyReadDoesNotLoadAll(t *testing.T) {
	cfg := quietConfig(t)
	rt := newTestRuntime(t, mockmodel.New("bounded-history", mockmodel.Echo), cfg)
	defer rt.Close()
	ctx := t.Context()

	if _, err := rt.sessions.CreateSession(ctx, session.Key{
		AppName: rt.appName, UserID: "u", SessionID: "big",
	}, nil); err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Add(time.Second)
	const total = 120
	for i := range total {
		insertRawSessionEvent(t, rt, rt.appName, "u", "big", event.Event{
			ID:     fmt.Sprintf("ev-%03d", i),
			Author: "grape",
			Response: &model.Response{
				Timestamp: base.Add(time.Duration(i) * time.Millisecond),
				Choices:   []model.Choice{{Message: model.NewAssistantMessage(fmt.Sprintf("msg-%03d", i))}},
			},
		}, base.Add(time.Duration(i)*time.Millisecond))
	}

	// Corrupt a middle event JSON row (ev-060). Any full-session read fails on this row;
	// bounded early/late page reads never touch or unmarshal it.
	if _, err := rt.nativeDB.ExecContext(
		ctx,
		`UPDATE session_events SET event = X'7B626164' WHERE app_name = ? AND user_id = ? AND session_id = ? AND instr(CAST(event AS TEXT), '"ev-060"') > 0`,
		rt.appName, "u", "big",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SessionHistory(ctx, "u", "big", 0); err == nil {
		t.Fatal("expected full SessionHistory to fail on corrupted middle event")
	}

	// Oldest two pages succeed without scanning the middle row.
	old1, err := rt.SessionHistoryPage(ctx, "u", "big", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionAfter,
		Limit:     5,
	})
	if err != nil || len(old1.Messages) != 5 || old1.Messages[0].EventID != "ev-000" || old1.Messages[4].EventID != "ev-004" || !old1.HasAfter || old1.HasBefore {
		t.Fatalf("oldest page 1 = %+v err=%v", old1, err)
	}
	old2, err := rt.SessionHistoryPage(ctx, "u", "big", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionAfter,
		Limit:     5,
		Cursor:    old1.AfterCursor,
	})
	if err != nil || len(old2.Messages) != 5 || old2.Messages[0].EventID != "ev-005" || old2.Messages[4].EventID != "ev-009" || !old2.HasAfter || !old2.HasBefore {
		t.Fatalf("oldest page 2 = %+v err=%v", old2, err)
	}

	// Newest two pages also succeed without scanning the middle row.
	new1, err := rt.SessionHistoryPage(ctx, "u", "big", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     5,
	})
	if err != nil || len(new1.Messages) != 5 || new1.Messages[0].EventID != "ev-115" || new1.Messages[4].EventID != "ev-119" || !new1.HasBefore || new1.HasAfter {
		t.Fatalf("newest page 1 = %+v err=%v", new1, err)
	}
	new2, err := rt.SessionHistoryPage(ctx, "u", "big", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionBefore,
		Limit:     5,
		Cursor:    new1.BeforeCursor,
	})
	if err != nil || len(new2.Messages) != 5 || new2.Messages[0].EventID != "ev-110" || new2.Messages[4].EventID != "ev-114" || !new2.HasBefore || !new2.HasAfter {
		t.Fatalf("newest page 2 = %+v err=%v", new2, err)
	}

	// Verify SQLite uses the existing upstream idx_session_events_lookup index.
	var (
		id, parent, notused int
		detail              string
	)
	if err := rt.nativeDB.QueryRowContext(
		ctx,
		`EXPLAIN QUERY PLAN
SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
ORDER BY created_at ASC, id ASC
LIMIT ?`,
		rt.appName, "u", "big", 0, 6,
	).Scan(&id, &parent, &notused, &detail); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(detail, "idx_session_events_lookup") {
		t.Fatalf("expected query plan to use idx_session_events_lookup, got: %s", detail)
	}
}

func BenchmarkSessionHistoryPage(b *testing.B) {
	cfg := config.Default()
	cfg.Model.Generation.Stream = boolPtr(false)
	cfg.Journal.Enabled = false
	cfg.Session.Path = filepath.Join(b.TempDir(), "sessions.db")
	rt, err := New(Options{
		Config:  &cfg,
		DataDir: b.TempDir(),
		Model:   mockmodel.New("bench-history", mockmodel.Echo),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer rt.Close()
	ctx := b.Context()

	if _, err := rt.sessions.CreateSession(ctx, session.Key{
		AppName: rt.appName, UserID: "u", SessionID: "s",
	}, nil); err != nil {
		b.Fatal(err)
	}
	const totalEvents = 200
	base := time.Now().UTC().Add(time.Second)
	for i := range totalEvents {
		msg := model.NewAssistantMessage(fmt.Sprintf("payload-%03d %s", i, strings.Repeat("x", 128)))
		if i%2 == 0 {
			msg = model.NewUserMessage(fmt.Sprintf("prompt-%03d %s", i, strings.Repeat("x", 128)))
		}
		evt := event.Event{
			ID:     fmt.Sprintf("ev-%03d", i),
			Author: "grape",
			Response: &model.Response{
				Timestamp: base.Add(time.Duration(i) * time.Millisecond),
				Choices:   []model.Choice{{Message: msg}},
			},
		}
		raw, err := json.Marshal(&evt)
		if err != nil {
			b.Fatal(err)
		}
		ns := base.Add(time.Duration(i) * time.Millisecond).UTC().UnixNano()
		if _, err := rt.nativeDB.ExecContext(
			ctx,
			`INSERT INTO session_events (app_name, user_id, session_id, event, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, NULL)`,
			rt.appName, "u", "s", raw, ns, ns,
		); err != nil {
			b.Fatal(err)
		}
	}

	firstOld, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
		Direction: agent.HistoryDirectionAfter,
		Limit:     10,
	})
	if err != nil || !firstOld.HasAfter {
		b.Fatalf("seed page = %+v err=%v", firstOld, err)
	}

	b.Run("OldestPage/Limit10", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
				Direction: agent.HistoryDirectionAfter,
				Limit:     10,
			})
			if err != nil || len(p.Messages) != 10 {
				b.Fatalf("len=%d err=%v", len(p.Messages), err)
			}
		}
	})

	b.Run("NextPageByCursor/Limit10", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := rt.SessionHistoryPage(ctx, "u", "s", agent.HistoryPageOptions{
				Direction: agent.HistoryDirectionAfter,
				Limit:     10,
				Cursor:    firstOld.AfterCursor,
			})
			if err != nil || len(p.Messages) != 10 {
				b.Fatalf("len=%d err=%v", len(p.Messages), err)
			}
		}
	})

	b.Run("Full/SessionHistory", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			list, err := rt.SessionHistory(ctx, "u", "s", 0)
			if err != nil || len(list) != totalEvents {
				b.Fatalf("len=%d err=%v", len(list), err)
			}
		}
	})
}
