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
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/redact"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

const (
	historySearchIndexVersion = 1
	searchCursorVersion       = "v1"
	defaultSessionSearchLimit = 20
	maxSessionSearchTerms     = 32
	searchSyncBatchSize       = 256
	appendSearchSyncBatchSize = 64
)

const initHistorySearch = `
CREATE VIRTUAL TABLE IF NOT EXISTS grape_history_search_fts USING fts4(
	scope,
	body,
	tokenize=unicode61
);
CREATE TABLE IF NOT EXISTS grape_history_search_meta (
	app_name TEXT PRIMARY KEY,
	version INTEGER NOT NULL,
	watermark INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_grape_history_search_events
	ON session_events(app_name, id)
	WHERE deleted_at IS NULL;`

var _ agent.SessionSearcher = (*Runtime)(nil)

// SearchSessions searches persisted public user and assistant message text
// within this runtime's app and the supplied user scope (optionally restricted
// to opts.SessionID), including events outside session.event_limit.
//
// Upstream & driver evidence (trpc-agent-go@v1.13.0, session/sqlite@v1.13.0,
// mattn/go-sqlite3@v1.14.53 on default CGO_ENABLED=1 build without extra tags):
//   - trpc-agent-go/session/sqlite@v1.13.0 does not implement session.SearchableService
//     (session/session.go:982-1000 documents SearchEvents as vector-backend only).
//   - mattn/go-sqlite3@v1.14.53 gates FTS5 behind build tag sqlite_fts5/fts5
//     (sqlite3_opt_fts5.go:6), so default builds return "no such module: fts5".
//   - Default builds enable FTS3/FTS4 + unicode61 (sqlite3.go:17-18), which does
//     not split unspaced CJK runs.
//
// This adapter reuses SQLite's native FTS4 unicode61 inverted index keyed by
// session_events.id, normalizes CJK runs for substring/phrase recall, restricts
// indexing and query verification to redacted public user/assistant text, and
// stays consistent with AppendEvent, ForkSession, RewindSession, and DeleteSession.
func (rt *Runtime) SearchSessions(ctx context.Context, userID string, opts agent.SessionSearchOptions) (agent.SessionSearchPage, error) {
	query, rawTerms, limit, cur, err := rt.validateSearchOptions(userID, opts)
	if err != nil {
		return agent.SessionSearchPage{}, err
	}
	userKey := session.UserKey{AppName: rt.appName, UserID: userID}
	if err := userKey.CheckUserKey(); err != nil {
		return agent.SessionSearchPage{}, agent.Wrap(agent.ErrSession, "search", err)
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return agent.SessionSearchPage{}, err
	}
	defer done()

	matchExpr, ok := buildFTS4MatchExpr(searchScopeToken(rt.appName, userID), rawTerms)
	if !ok {
		return agent.SessionSearchPage{Matches: []agent.SessionSearchMatch{}}, nil
	}

	if err := rt.syncHistorySearchIndex(ctx); err != nil {
		return agent.SessionSearchPage{}, err
	}

	return rt.queryHistorySearch(ctx, userID, opts.SessionID, query, rawTerms, matchExpr, limit, cur)
}

type searchCursor struct {
	createdNs int64
	rowID     int64
	choice    int
}

type searchableChoice struct {
	choice int
	msg    agent.HistoryMessage
}

func (rt *Runtime) validateSearchOptions(userID string, opts agent.SessionSearchOptions) (string, []string, int, *searchCursor, error) {
	if len(opts.Query) > agent.MaxSessionSearchQueryBytes {
		return "", nil, 0, nil, agent.Invalid("query", fmt.Errorf("exceeds %d bytes", agent.MaxSessionSearchQueryBytes))
	}
	query := strings.TrimSpace(opts.Query)
	if query == "" {
		return "", nil, 0, nil, agent.Invalid("query", errors.New("query must not be empty"))
	}
	rawTerms := strings.Fields(query)
	if len(rawTerms) > maxSessionSearchTerms {
		return "", nil, 0, nil, agent.Invalid("query", fmt.Errorf("exceeds %d terms", maxSessionSearchTerms))
	}
	limit := opts.Limit
	if limit == 0 {
		limit = defaultSessionSearchLimit
	}
	if limit < 0 || limit > agent.MaxSessionSearchLimit {
		return "", nil, 0, nil, agent.Invalid("limit", fmt.Errorf("must be between 1 and %d", agent.MaxSessionSearchLimit))
	}
	var cur *searchCursor
	if opts.Cursor != "" {
		decoded, err := decodeSearchCursor(opts.Cursor, rt.appName, userID, opts.SessionID, query)
		if err != nil {
			return "", nil, 0, nil, err
		}
		cur = &decoded
	}
	return query, rawTerms, limit, cur, nil
}

func (rt *Runtime) indexAppendedEvent(c *session.AppendEventContext, next func() error) error {
	if err := next(); err != nil {
		return err
	}
	ctx := c.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil
	}
	// Best-effort bounded write-through after session_events commit: process at
	// most one small batch under the caller's context. Cancellation or indexing
	// errors never fail the already-committed event; watermark stays unchanged
	// and SearchSessions catches up remaining rows in the query context.
	// Note: bounding row count bounds batches/transactions per append, not
	// absolute wall-clock latency when individual event blobs are large or
	// another connection holds the SQLite write lock.
	_, _ = rt.syncHistorySearchBatch(ctx, rt.secretSnapshot(), appendSearchSyncBatchSize)
	return nil
}

func (rt *Runtime) syncHistorySearchIndex(ctx context.Context) error {
	secrets := rt.secretSnapshot()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		more, err := rt.syncHistorySearchBatch(ctx, secrets, searchSyncBatchSize)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return agent.Wrap(agent.ErrSession, "search index", err)
		}
		if !more {
			return nil
		}
	}
}

func (rt *Runtime) hasPendingHistorySearchRows(ctx context.Context) (bool, error) {
	var hasPending int
	err := rt.nativeDB.QueryRowContext(
		ctx,
		`SELECT EXISTS(
			SELECT 1
			FROM session_events
			WHERE app_name = ?
			  AND deleted_at IS NULL
			  AND id > COALESCE(
				(SELECT watermark FROM grape_history_search_meta WHERE app_name = ? AND version = ?),
				0
			  )
		)`,
		rt.appName, rt.appName, historySearchIndexVersion,
	).Scan(&hasPending)
	if err != nil {
		return false, err
	}
	return hasPending != 0, nil
}

func (rt *Runtime) syncHistorySearchBatch(ctx context.Context, secrets []string, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Fast read-only probe so up-to-date searches acquire no SQLite write lock.
	hasPending, err := rt.hasPendingHistorySearchRows(ctx)
	if err != nil || !hasPending {
		return false, err
	}

	// Use BEGIN IMMEDIATE on a dedicated connection so concurrent multi-runtime
	// writers/searchers serialize via SQLite busy_timeout rather than failing
	// immediately with SQLITE_BUSY_SNAPSHOT when upgrading a DEFERRED read tx.
	conn, err := rt.nativeDB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return false, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), `ROLLBACK`)
		}
	}()

	var watermark int64
	err = conn.QueryRowContext(
		ctx,
		`SELECT watermark FROM grape_history_search_meta WHERE app_name = ? AND version = ?`,
		rt.appName, historySearchIndexVersion,
	).Scan(&watermark)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	rows, err := conn.QueryContext(
		ctx,
		`SELECT id, user_id, event
		FROM session_events
		WHERE app_name = ? AND id > ? AND deleted_at IS NULL
		ORDER BY id ASC
		LIMIT ?`,
		rt.appName, watermark, limit,
	)
	if err != nil {
		return false, err
	}

	type pendingRow struct {
		id         int64
		userID     string
		eventBytes []byte
	}
	var batch []pendingRow
	for rows.Next() {
		var r pendingRow
		if err := rows.Scan(&r.id, &r.userID, &r.eventBytes); err != nil {
			rows.Close()
			return false, err
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, err
	}
	rows.Close()

	if len(batch) == 0 {
		return false, nil
	}

	for _, r := range batch {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(r.eventBytes) == 0 {
			continue
		}
		if err := indexEventRow(ctx, conn, r.id, rt.appName, r.userID, r.eventBytes, secrets); err != nil {
			return false, err
		}
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	lastID := batch[len(batch)-1].id
	if _, err := conn.ExecContext(
		ctx,
		`INSERT INTO grape_history_search_meta(app_name, version, watermark)
		VALUES (?, ?, ?)
		ON CONFLICT(app_name) DO UPDATE SET
			version = excluded.version,
			watermark = MAX(watermark, excluded.watermark)`,
		rt.appName, historySearchIndexVersion, lastID,
	); err != nil {
		return false, err
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return false, err
	}
	committed = true
	return len(batch) == limit, nil
}

// indexSessionEventsTx indexes all active events of one session inside an
// existing SQLite transaction (used by ForkSession to index the forked prefix
// atomically).
func (rt *Runtime) indexSessionEventsTx(ctx context.Context, tx *sql.Tx, userID, sessionID string) error {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT id, event FROM session_events WHERE `+sessionScope+` ORDER BY id ASC`,
		rt.appName, userID, sessionID,
	)
	if err != nil {
		return err
	}
	type rawRow struct {
		id         int64
		eventBytes []byte
	}
	var copied []rawRow
	for rows.Next() {
		var r rawRow
		if err := rows.Scan(&r.id, &r.eventBytes); err != nil {
			rows.Close()
			return err
		}
		copied = append(copied, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	secrets := rt.secretSnapshot()
	for _, r := range copied {
		if err := indexEventRow(ctx, tx, r.id, rt.appName, userID, r.eventBytes, secrets); err != nil {
			return err
		}
	}
	return nil
}

type sqlExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func indexEventRow(ctx context.Context, exec sqlExecer, rowID int64, appName, userID string, eventBytes []byte, secrets []string) error {
	var evt event.Event
	if err := json.Unmarshal(eventBytes, &evt); err != nil {
		return nil
	}
	choices := searchablePublicMessages(evt, secrets)
	if len(choices) == 0 {
		return nil
	}
	var joined strings.Builder
	for i, c := range choices {
		if i > 0 {
			joined.WriteByte('\n')
		}
		joined.WriteString(c.msg.Text)
	}
	body := indexSearchBody(joined.String())
	if body == "" {
		return nil
	}
	_, err := exec.ExecContext(
		ctx,
		`INSERT OR REPLACE INTO grape_history_search_fts(docid, scope, body) VALUES (?, ?, ?)`,
		rowID, searchScopeToken(appName, userID), body,
	)
	return err
}

func (rt *Runtime) queryHistorySearch(
	ctx context.Context,
	userID, sessionID, query string,
	rawTerms []string,
	matchExpr string,
	limit int,
	cur *searchCursor,
) (agent.SessionSearchPage, error) {
	tx, err := rt.nativeDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return agent.SessionSearchPage{}, ctxErr
		}
		return agent.SessionSearchPage{}, agent.Wrap(agent.ErrSession, "search", err)
	}
	defer tx.Rollback()

	secrets := rt.secretSnapshot()
	lowerTerms := make([]string, len(rawTerms))
	for i, term := range rawTerms {
		lowerTerms[i] = strings.ToLower(term)
	}

	nowNs := time.Now().UTC().UnixNano()
	matches := make([]agent.SessionSearchMatch, 0, limit)
	var lastMatch searchCursor

	hasBound := cur != nil
	boundInclusive := cur != nil
	var boundCreatedNs, boundRowID int64
	if cur != nil {
		boundCreatedNs = cur.createdNs
		boundRowID = cur.rowID
	}

	batchSize := limit + 1
	for {
		if err := ctx.Err(); err != nil {
			return agent.SessionSearchPage{}, err
		}

		var (
			sb   strings.Builder
			args []any
		)
		sb.WriteString(`SELECT e.id, e.session_id, e.event, e.created_at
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
  AND e.created_at >= s.created_at`)
		args = append(args, matchExpr, rt.appName, userID, nowNs)
		if sessionID != "" {
			sb.WriteString(` AND e.session_id = ?`)
			args = append(args, sessionID)
		}
		if hasBound {
			if boundInclusive {
				sb.WriteString(` AND ((e.created_at < ?) OR (e.created_at = ? AND e.id <= ?))`)
			} else {
				sb.WriteString(` AND ((e.created_at < ?) OR (e.created_at = ? AND e.id < ?))`)
			}
			args = append(args, boundCreatedNs, boundCreatedNs, boundRowID)
		}
		sb.WriteString(` ORDER BY e.created_at DESC, e.id DESC LIMIT ?`)
		args = append(args, batchSize)

		rows, err := tx.QueryContext(ctx, sb.String(), args...)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return agent.SessionSearchPage{}, ctxErr
			}
			return agent.SessionSearchPage{}, agent.Wrap(agent.ErrSession, "search", err)
		}

		type candRow struct {
			id         int64
			sessionID  string
			eventBytes []byte
			createdNs  int64
		}
		cands := make([]candRow, 0, batchSize)
		for rows.Next() {
			var r candRow
			if err := rows.Scan(&r.id, &r.sessionID, &r.eventBytes, &r.createdNs); err != nil {
				rows.Close()
				return agent.SessionSearchPage{}, agent.Wrap(agent.ErrSession, "search", err)
			}
			cands = append(cands, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			if ctxErr := ctx.Err(); ctxErr != nil {
				return agent.SessionSearchPage{}, ctxErr
			}
			return agent.SessionSearchPage{}, agent.Wrap(agent.ErrSession, "search", err)
		}
		rows.Close()

		for _, r := range cands {
			if err := ctx.Err(); err != nil {
				return agent.SessionSearchPage{}, err
			}
			var evt event.Event
			if err := json.Unmarshal(r.eventBytes, &evt); err != nil {
				continue
			}
			choices := searchablePublicMessages(evt, secrets)
			for _, sc := range choices {
				if cur != nil && r.id == cur.rowID && sc.choice <= cur.choice {
					continue
				}
				if !matchesAllTerms(sc.msg.Text, lowerTerms) {
					continue
				}
				if len(matches) < limit {
					matches = append(matches, agent.SessionSearchMatch{
						SessionID: r.sessionID,
						EventID:   sc.msg.EventID,
						Choice:    sc.choice,
						Role:      sc.msg.Role,
						Author:    sc.msg.Author,
						Time:      sc.msg.Time,
						Snippet:   buildSearchSnippet(sc.msg.Text, rawTerms, agent.MaxSessionSearchSnippetBytes),
					})
					lastMatch = searchCursor{
						createdNs: r.createdNs,
						rowID:     r.id,
						choice:    sc.choice,
					}
					continue
				}
				return agent.SessionSearchPage{
					Matches:    matches,
					NextCursor: encodeSearchCursor(rt.appName, userID, sessionID, query, lastMatch),
					HasMore:    true,
				}, nil
			}
		}

		if len(cands) < batchSize {
			return agent.SessionSearchPage{
				Matches: matches,
				HasMore: false,
			}, nil
		}
		last := cands[len(cands)-1]
		hasBound = true
		boundInclusive = false
		boundCreatedNs = last.createdNs
		boundRowID = last.id
		if batchSize < 32 {
			batchSize = 32
		}
	}
}

// searchablePublicMessages extracts only public user and assistant message text
// using the same redaction and text-assembly rules as SessionHistory. Tool
// calls, tool results, system messages, reasoning, native encrypted payloads,
// streaming partials, runner completions, and attachment binaries/metadata are
// excluded.
func searchablePublicMessages(evt event.Event, secrets []string) []searchableChoice {
	if evt.Response == nil || evt.IsPartial || evt.IsRunnerCompletion() {
		return nil
	}
	var out []searchableChoice
	clean := func(s string) string { return redact.Text(s, secrets) }
	for ci, choice := range evt.Choices {
		msg := choice.Message
		if msg.Role != model.RoleUser && msg.Role != model.RoleAssistant {
			continue
		}
		text := clean(choiceText(msg))
		if strings.TrimSpace(text) == "" {
			continue
		}
		out = append(out, searchableChoice{
			choice: ci,
			msg: agent.HistoryMessage{
				EventID: evt.ID,
				Time:    evt.Timestamp,
				Author:  clean(evt.Author),
				Role:    string(msg.Role),
				Text:    text,
			},
		})
	}
	return out
}

func isCJK(r rune) bool {
	return unicode.Is(unicode.Han, r) ||
		unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) ||
		unicode.Is(unicode.Hangul, r)
}

// indexSearchBody separates CJK runes with spaces so SQLite FTS4's unicode61
// tokenizer indexes every CJK character positionally while preserving whole
// non-CJK words.
func indexSearchBody(s string) string {
	var b strings.Builder
	b.Grow(len(s) + len(s)/4)
	prevSpace := true
	for _, r := range s {
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		if isCJK(r) {
			if !prevSpace {
				b.WriteByte(' ')
			}
			b.WriteRune(r)
			b.WriteByte(' ')
			prevSpace = true
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	return strings.TrimSpace(b.String())
}

func extractIndexTokens(term string) []string {
	var (
		tokens []string
		word   strings.Builder
	)
	flush := func() {
		if word.Len() > 0 {
			tokens = append(tokens, word.String())
			word.Reset()
		}
	}
	for _, r := range term {
		if isCJK(r) {
			flush()
			tokens = append(tokens, string(r))
			continue
		}
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			word.WriteRune(unicode.ToLower(r))
			continue
		}
		flush()
	}
	flush()
	return tokens
}

func buildFTS4MatchExpr(scopeToken string, rawTerms []string) (string, bool) {
	var clauses []string
	for _, term := range rawTerms {
		toks := extractIndexTokens(term)
		if len(toks) == 0 {
			continue
		}
		if len(toks) == 1 {
			r, _ := utf8.DecodeRuneInString(toks[0])
			if isCJK(r) {
				clauses = append(clauses, `"`+toks[0]+`"`)
			} else {
				// toks[0] is strictly lowercased letters/digits, so it cannot
				// be an FTS4 operator (OR/AND/NOT/NEAR) or syntax punctuation.
				clauses = append(clauses, toks[0]+"*")
			}
			continue
		}
		clauses = append(clauses, `"`+strings.Join(toks, " ")+`"`)
	}
	if len(clauses) == 0 {
		return "", false
	}
	return "scope:" + scopeToken + " " + strings.Join(clauses, " "), true
}

func matchesAllTerms(text string, lowerTerms []string) bool {
	lowerText := strings.ToLower(text)
	for _, term := range lowerTerms {
		if !strings.Contains(lowerText, term) {
			return false
		}
	}
	return true
}

func buildSearchSnippet(text string, terms []string, maxBytes int) string {
	collapsed := strings.Join(strings.Fields(text), " ")
	if maxBytes <= 0 || len(collapsed) <= maxBytes {
		return collapsed
	}

	// Locate the earliest case-insensitive match by rune index so byte offsets
	// stay exact even for Unicode characters whose lowercase form changes length.
	runes := []rune(collapsed)
	lowerRunes := make([]rune, len(runes))
	for i, r := range runes {
		lowerRunes[i] = unicode.ToLower(r)
	}
	matchRune := -1
	for _, term := range terms {
		needle := []rune(strings.ToLower(term))
		if len(needle) == 0 || len(needle) > len(lowerRunes) {
			continue
		}
		for i := 0; i <= len(lowerRunes)-len(needle); i++ {
			ok := true
			for j := range needle {
				if lowerRunes[i+j] != needle[j] {
					ok = false
					break
				}
			}
			if ok {
				if matchRune < 0 || i < matchRune {
					matchRune = i
				}
				break
			}
		}
	}

	// Build rune-to-byte offset table.
	offsets := make([]int, len(runes)+1)
	pos := 0
	for i, r := range runes {
		offsets[i] = pos
		pos += utf8.RuneLen(r)
	}
	offsets[len(runes)] = pos

	matchByte := 0
	if matchRune >= 0 {
		matchByte = offsets[matchRune]
	}

	// Choose start rune ~1/3 of the window before matchByte.
	targetStart := max(matchByte-maxBytes/3, 0)
	startIdx := 0
	for startIdx < len(runes) && offsets[startIdx] < targetStart {
		startIdx++
	}

	const ellipsis = "..."
	budget := maxBytes
	prefix := ""
	if startIdx > 0 {
		prefix = ellipsis
		budget -= len(ellipsis)
	}

	// Fit as many complete runes as possible within budget (leaving room for
	// trailing ellipsis if the text continues beyond endIdx).
	endIdx := startIdx
	for endIdx < len(runes) {
		nextBytes := offsets[endIdx+1] - offsets[startIdx]
		needSuffix := 0
		if endIdx+1 < len(runes) {
			needSuffix = len(ellipsis)
		}
		if nextBytes+needSuffix > budget {
			break
		}
		endIdx++
	}

	suffix := ""
	if endIdx < len(runes) {
		suffix = ellipsis
	}
	return prefix + collapsed[offsets[startIdx]:offsets[endIdx]] + suffix
}

func searchScopeToken(appName, userID string) string {
	sum := sha256.Sum256([]byte(appName + "\x00" + userID))
	return "sc" + hex.EncodeToString(sum[:8])
}

func searchCursorScope(appName, userID, sessionID, query string) string {
	sum := sha256.Sum256([]byte(appName + "\x00" + userID + "\x00" + sessionID + "\x00" + query))
	return hex.EncodeToString(sum[:8])
}

func encodeSearchCursor(appName, userID, sessionID, query string, c searchCursor) string {
	raw := fmt.Sprintf("%s:%s:%d:%d:%d", searchCursorVersion, searchCursorScope(appName, userID, sessionID, query), c.createdNs, c.rowID, c.choice)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeSearchCursor(cursor, appName, userID, sessionID, query string) (searchCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return searchCursor{}, agent.Invalid("cursor", errors.New("invalid search cursor"))
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 5 || parts[0] != searchCursorVersion || parts[1] != searchCursorScope(appName, userID, sessionID, query) {
		return searchCursor{}, agent.Invalid("cursor", errors.New("invalid search cursor"))
	}
	createdNs, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || strconv.FormatInt(createdNs, 10) != parts[2] {
		return searchCursor{}, agent.Invalid("cursor", errors.New("invalid search cursor"))
	}
	rowID, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || rowID <= 0 || strconv.FormatInt(rowID, 10) != parts[3] {
		return searchCursor{}, agent.Invalid("cursor", errors.New("invalid search cursor"))
	}
	choice, err := strconv.Atoi(parts[4])
	if err != nil || choice < 0 || strconv.Itoa(choice) != parts[4] {
		return searchCursor{}, agent.Invalid("cursor", errors.New("invalid search cursor"))
	}
	return searchCursor{
		createdNs: createdNs,
		rowID:     rowID,
		choice:    choice,
	}, nil
}
