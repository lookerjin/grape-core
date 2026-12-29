package trpcruntime

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/redact"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

const historyCursorVersion = "v1"

var (
	_ agent.SessionHistoryReader = (*Runtime)(nil)
	_ agent.SessionHistoryPager  = (*Runtime)(nil)
)

func choiceText(msg model.Message) string {
	var text strings.Builder
	text.WriteString(msg.Content)
	for _, part := range msg.ContentParts {
		if part.Text != nil {
			text.WriteString(*part.Text)
		}
	}
	return text.String()
}

// SessionHistory reads tRPC's persisted conversation, scoped to this app and user.
func (rt *Runtime) SessionHistory(ctx context.Context, userID, sessionID string, eventLimit int) ([]agent.HistoryMessage, error) {
	if eventLimit < 0 {
		return nil, agent.Invalid("eventLimit", fmt.Errorf("must be non-negative"))
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	key := session.Key{AppName: rt.appName, UserID: userID, SessionID: sessionID}
	sess, err := rt.sessions.GetSession(ctx, key, session.WithEventNum(eventLimit))
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "history", err)
	}
	if sess == nil {
		return nil, agent.Wrap(agent.ErrSession, "history", agent.ErrSessionNotFound)
	}
	return projectHistoryEvents(sess.GetEvents(), rt.secretSnapshot()), nil
}

// SessionHistoryPage reads one bounded page of persisted conversation history
// in chronological order (oldest to newest), advancing strictly before or after
// an optional cursor or anchor event ID.
//
// Upstream gap in trpc-agent-go@v1.13.0 / session/sqlite@v1.13.0:
//   - GetSession with WithGetSessionEventPage returns session.ErrEventPageUnsupported
//     (session/sqlite/service.go:416).
//   - GetSession with WithEventNum loads all session_events rows before slicing
//     (session/sqlite/event_query.go:42-119).
//   - SQLite GetEventWindow unconditionally filters every anchor and neighbor
//     through session/internal/window.ExtractEventText (session/sqlite/window.go:179,220;
//     session/internal/window/window.go:135-167), which drops assistant tool-call
//     events, attachment-only/empty-text events, and non-first choices, requires
//     a non-empty anchor, and conflates missing session with missing anchor.
//
// This thin adapter reuses tRPC SQLite's existing session_states/session_events
// tables and idx_session_events_lookup index with the same active-session scope
// and (created_at, id) keyset order, then delegates projection and redaction to
// projectHistoryEvents.
func (rt *Runtime) SessionHistoryPage(ctx context.Context, userID, sessionID string, opts agent.HistoryPageOptions) (agent.HistoryPage, error) {
	dir, cur, anchorEventID, err := rt.validateHistoryPageOptions(userID, sessionID, opts)
	if err != nil {
		return agent.HistoryPage{}, err
	}
	key := session.Key{AppName: rt.appName, UserID: userID, SessionID: sessionID}
	if err := key.CheckSessionKey(); err != nil {
		return agent.HistoryPage{}, agent.Wrap(agent.ErrSession, "history", err)
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return agent.HistoryPage{}, err
	}
	defer done()

	rows, hasBefore, hasAfter, err := rt.readHistoryEventPage(ctx, key, dir, opts.Limit, cur, anchorEventID)
	if err != nil {
		return agent.HistoryPage{}, err
	}
	events := make([]event.Event, len(rows))
	for i := range rows {
		events[i] = rows[i].event
	}
	page := agent.HistoryPage{
		Messages: projectHistoryEvents(events, rt.secretSnapshot()),
	}
	if len(rows) > 0 {
		page.HasBefore = hasBefore
		page.HasAfter = hasAfter
		if hasBefore {
			first := rows[0]
			page.BeforeCursor = encodeHistoryCursor(rt.appName, userID, sessionID, first.rowID, first.createdNs, first.event.ID)
		}
		if hasAfter {
			last := rows[len(rows)-1]
			page.AfterCursor = encodeHistoryCursor(rt.appName, userID, sessionID, last.rowID, last.createdNs, last.event.ID)
		}
	}
	return page, nil
}

type historyEventRow struct {
	rowID     int64
	createdNs int64
	event     event.Event
}

type historyCursor struct {
	rowID     int64
	createdNs int64
	eventID   string
}

type historyEventPage struct {
	rows             []historyEventRow
	sessionCreatedNs int64
	anchorRow        *historyEventRow
	nextRow          *historyEventRow
	hasBefore        bool
	hasAfter         bool
}

type historyPageReadOptions struct {
	expectedCreatedNs int64
}

func (r historyEventRow) cursor() historyCursor {
	return historyCursor{
		rowID:     r.rowID,
		createdNs: r.createdNs,
		eventID:   r.event.ID,
	}
}

func compareHistoryRow(a, b historyEventRow) int {
	if a.createdNs < b.createdNs {
		return -1
	}
	if a.createdNs > b.createdNs {
		return 1
	}
	if a.rowID < b.rowID {
		return -1
	}
	if a.rowID > b.rowID {
		return 1
	}
	return 0
}

func (rt *Runtime) validateHistoryPageOptions(userID, sessionID string, opts agent.HistoryPageOptions) (agent.HistoryDirection, *historyCursor, string, error) {
	if opts.Limit <= 0 || opts.Limit > agent.MaxHistoryPageLimit {
		return "", nil, "", agent.Invalid("limit", fmt.Errorf("must be between 1 and %d", agent.MaxHistoryPageLimit))
	}
	dir := opts.Direction
	if dir == "" {
		dir = agent.HistoryDirectionBefore
	}
	if dir != agent.HistoryDirectionBefore && dir != agent.HistoryDirectionAfter {
		return "", nil, "", agent.Invalid("direction", fmt.Errorf("unsupported direction %q", opts.Direction))
	}
	if opts.AnchorEventID != "" && strings.TrimSpace(opts.AnchorEventID) == "" {
		return "", nil, "", agent.Invalid("anchor_event_id", errors.New("must not be blank"))
	}
	anchorEventID := strings.TrimSpace(opts.AnchorEventID)
	if opts.Cursor != "" && anchorEventID != "" {
		return "", nil, "", agent.Invalid("anchor", errors.New("cursor and anchor_event_id are mutually exclusive"))
	}
	var cur *historyCursor
	if opts.Cursor != "" {
		decoded, err := decodeHistoryCursor(opts.Cursor, rt.appName, userID, sessionID)
		if err != nil {
			return "", nil, "", err
		}
		cur = &decoded
	}
	return dir, cur, anchorEventID, nil
}

func (rt *Runtime) readHistoryEventPage(
	ctx context.Context,
	key session.Key,
	dir agent.HistoryDirection,
	limit int,
	cur *historyCursor,
	anchorEventID string,
) ([]historyEventRow, bool, bool, error) {
	page, err := rt.readHistoryEventPageWithOpts(ctx, key, dir, limit, cur, anchorEventID, historyPageReadOptions{})
	if err != nil {
		return nil, false, false, err
	}
	return page.rows, page.hasBefore, page.hasAfter, nil
}

func (rt *Runtime) readHistoryEventPageWithOpts(
	ctx context.Context,
	key session.Key,
	dir agent.HistoryDirection,
	limit int,
	cur *historyCursor,
	anchorEventID string,
	opts historyPageReadOptions,
) (historyEventPage, error) {
	var empty historyEventPage
	tx, err := rt.nativeDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return empty, ctxErr
		}
		return empty, agent.Wrap(agent.ErrSession, "history", err)
	}
	defer tx.Rollback()

	var sessionCreatedNs int64
	err = tx.QueryRowContext(
		ctx,
		`SELECT created_at FROM session_states
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND (expires_at IS NULL OR expires_at > ?)
AND deleted_at IS NULL`,
		key.AppName,
		key.UserID,
		key.SessionID,
		time.Now().UTC().UnixNano(),
	).Scan(&sessionCreatedNs)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, agent.Wrap(agent.ErrSession, "history", agent.ErrSessionNotFound)
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return empty, ctxErr
		}
		return empty, agent.Wrap(agent.ErrSession, "history", err)
	}
	if opts.expectedCreatedNs > 0 && sessionCreatedNs != opts.expectedCreatedNs {
		return empty, agent.Wrap(agent.ErrSession, "history", errStaleSummary)
	}

	var (
		hasAnchor       bool
		anchorCreatedNs int64
		anchorRowID     int64
		anchorRow       *historyEventRow
	)
	switch {
	case cur != nil:
		var (
			eventBytes []byte
			createdNs  int64
		)
		err = tx.QueryRowContext(
			ctx,
			`SELECT event, created_at FROM session_events
WHERE id = ?
AND app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL`,
			cur.rowID,
			key.AppName,
			key.UserID,
			key.SessionID,
			sessionCreatedNs,
		).Scan(&eventBytes, &createdNs)
		if errors.Is(err, sql.ErrNoRows) {
			return empty, agent.Wrap(agent.ErrSession, "history", agent.ErrHistoryAnchorNotFound)
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return empty, ctxErr
			}
			return empty, agent.Wrap(agent.ErrSession, "history", err)
		}
		var anchorEvt event.Event
		if err := json.Unmarshal(eventBytes, &anchorEvt); err != nil {
			return empty, agent.Wrap(agent.ErrSession, "history", fmt.Errorf("unmarshal anchor event: %w", err))
		}
		if createdNs != cur.createdNs || anchorEvt.ID != cur.eventID {
			return empty, agent.Wrap(agent.ErrSession, "history", agent.ErrHistoryAnchorNotFound)
		}
		hasAnchor = true
		anchorCreatedNs = cur.createdNs
		anchorRowID = cur.rowID
		anchorRow = &historyEventRow{rowID: cur.rowID, createdNs: createdNs, event: anchorEvt}

	case anchorEventID != "":
		quotedID, _ := json.Marshal(anchorEventID)
		rows, err := tx.QueryContext(
			ctx,
			`SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
AND instr(CAST(event AS TEXT), ?) > 0
ORDER BY created_at ASC, id ASC`,
			key.AppName,
			key.UserID,
			key.SessionID,
			sessionCreatedNs,
			string(quotedID),
		)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return empty, ctxErr
			}
			return empty, agent.Wrap(agent.ErrSession, "history", err)
		}
		for rows.Next() {
			row, scanErr := scanHistoryEventRow(rows)
			if scanErr != nil {
				rows.Close()
				return empty, agent.Wrap(agent.ErrSession, "history", scanErr)
			}
			if row.event.ID == anchorEventID {
				hasAnchor = true
				anchorCreatedNs = row.createdNs
				anchorRowID = row.rowID
				copied := row
				anchorRow = &copied
				break
			}
		}
		iterErr := rows.Err()
		rows.Close()
		if iterErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return empty, ctxErr
			}
			return empty, agent.Wrap(agent.ErrSession, "history", iterErr)
		}
		if !hasAnchor {
			return empty, agent.Wrap(agent.ErrSession, "history", agent.ErrHistoryAnchorNotFound)
		}
	}

	var (
		query string
		args  []any
	)
	fetchLimit := limit + 1
	switch {
	case !hasAnchor && dir == agent.HistoryDirectionBefore:
		query = `SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
ORDER BY created_at DESC, id DESC
LIMIT ?`
		args = []any{key.AppName, key.UserID, key.SessionID, sessionCreatedNs, fetchLimit}

	case !hasAnchor && dir == agent.HistoryDirectionAfter:
		query = `SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
ORDER BY created_at ASC, id ASC
LIMIT ?`
		args = []any{key.AppName, key.UserID, key.SessionID, sessionCreatedNs, fetchLimit}

	case hasAnchor && dir == agent.HistoryDirectionBefore:
		query = `SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
AND ((created_at < ?) OR (created_at = ? AND id < ?))
ORDER BY created_at DESC, id DESC
LIMIT ?`
		args = []any{key.AppName, key.UserID, key.SessionID, sessionCreatedNs, anchorCreatedNs, anchorCreatedNs, anchorRowID, fetchLimit}

	default: // hasAnchor && dir == agent.HistoryDirectionAfter
		query = `SELECT id, event, created_at FROM session_events
WHERE app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL
AND ((created_at > ?) OR (created_at = ? AND id > ?))
ORDER BY created_at ASC, id ASC
LIMIT ?`
		args = []any{key.AppName, key.UserID, key.SessionID, sessionCreatedNs, anchorCreatedNs, anchorCreatedNs, anchorRowID, fetchLimit}
	}

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return empty, ctxErr
		}
		return empty, agent.Wrap(agent.ErrSession, "history", err)
	}
	defer rows.Close()

	out := make([]historyEventRow, 0, fetchLimit)
	for rows.Next() {
		row, scanErr := scanHistoryEventRow(rows)
		if scanErr != nil {
			return empty, agent.Wrap(agent.ErrSession, "history", scanErr)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return empty, ctxErr
		}
		return empty, agent.Wrap(agent.ErrSession, "history", err)
	}

	var nextRow *historyEventRow
	hasMoreInDir := len(out) > limit
	if hasMoreInDir {
		peek := out[limit]
		nextRow = &peek
		out = out[:limit]
	}
	res := historyEventPage{
		rows:             out,
		sessionCreatedNs: sessionCreatedNs,
		anchorRow:        anchorRow,
		nextRow:          nextRow,
	}
	if dir == agent.HistoryDirectionBefore {
		slices.Reverse(res.rows)
		res.hasBefore = hasMoreInDir
		res.hasAfter = hasAnchor && len(res.rows) > 0
		return res, nil
	}
	res.hasBefore = hasAnchor && len(res.rows) > 0
	res.hasAfter = hasMoreInDir
	return res, nil
}

func scanHistoryEventRow(rows *sql.Rows) (historyEventRow, error) {
	var (
		rowID      int64
		eventBytes []byte
		createdNs  int64
	)
	if err := rows.Scan(&rowID, &eventBytes, &createdNs); err != nil {
		return historyEventRow{}, fmt.Errorf("scan history event: %w", err)
	}
	var evt event.Event
	if err := json.Unmarshal(eventBytes, &evt); err != nil {
		return historyEventRow{}, fmt.Errorf("unmarshal history event: %w", err)
	}
	return historyEventRow{
		rowID:     rowID,
		createdNs: createdNs,
		event:     evt,
	}, nil
}

func projectHistoryEvents(events []event.Event, secrets []string) []agent.HistoryMessage {
	out := []agent.HistoryMessage{}
	clean := func(s string) string { return redact.Text(s, secrets) }
	for _, evt := range events {
		if evt.Response == nil || evt.IsPartial || evt.IsRunnerCompletion() {
			continue
		}
		outcomes := toolOutcomesFromEvent(&evt)
		for ci, choice := range evt.Choices {
			msg := choice.Message
			if msg.Role == "" {
				continue
			}
			row := agent.HistoryMessage{EventID: evt.ID, Time: evt.Timestamp, Author: clean(evt.Author), Role: string(msg.Role), Text: clean(choiceText(msg)), ToolID: clean(msg.ToolID), ToolName: clean(msg.ToolName)}
			if msg.Role == model.RoleTool && msg.ToolID != "" {
				if outcome, ok := outcomes[msg.ToolID]; ok {
					row.ToolStatus = outcome.Status
					row.ToolIsError = cloneBoolPtr(outcome.IsError)
					row.ToolError = clean(outcome.Error)
				}
			}
			if msg.Role == "user" {
				for i, p := range msg.ContentParts {
					if a, ok := attachmentPart(p); ok {
						row.Attachments = append(row.Attachments, agent.AttachmentInfo{Ref: agent.AttachmentRef{EventID: evt.ID, Choice: ci, Part: i}, Kind: a.Kind, Name: clean(a.Name), MIME: a.MIME, ConnectionID: a.ConnectionID, FileID: clean(a.FileID), Size: len(a.Data)})
					}
				}
			}
			for _, call := range msg.ToolCalls {
				row.ToolCalls = append(row.ToolCalls, agent.HistoryToolCall{ID: clean(call.ID), Name: clean(call.Function.Name), Arguments: clean(string(call.Function.Arguments))})
			}
			out = append(out, row)
		}
	}
	return out
}

func historyCursorScope(appName, userID, sessionID string) string {
	sum := sha256.Sum256([]byte(appName + "\x00" + userID + "\x00" + sessionID))
	return hex.EncodeToString(sum[:8])
}

func encodeHistoryCursor(appName, userID, sessionID string, rowID, createdNs int64, eventID string) string {
	raw := fmt.Sprintf("%s:%s:%d:%d:%s", historyCursorVersion, historyCursorScope(appName, userID, sessionID), rowID, createdNs, eventID)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeHistoryCursor(cursor, appName, userID, sessionID string) (historyCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return historyCursor{}, agent.Invalid("cursor", errors.New("invalid history page cursor"))
	}
	parts := strings.SplitN(string(raw), ":", 5)
	if len(parts) != 5 || parts[0] != historyCursorVersion || parts[1] != historyCursorScope(appName, userID, sessionID) {
		return historyCursor{}, agent.Invalid("cursor", errors.New("invalid history page cursor"))
	}
	rowID, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || rowID <= 0 || strconv.FormatInt(rowID, 10) != parts[2] {
		return historyCursor{}, agent.Invalid("cursor", errors.New("invalid history page cursor"))
	}
	createdNs, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || strconv.FormatInt(createdNs, 10) != parts[3] {
		return historyCursor{}, agent.Invalid("cursor", errors.New("invalid history page cursor"))
	}
	return historyCursor{
		rowID:     rowID,
		createdNs: createdNs,
		eventID:   parts[4],
	}, nil
}
