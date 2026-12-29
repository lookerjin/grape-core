package trpcruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/redact"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
	"trpc.group/trpc-go/trpc-agent-go/session/summary"
)

var _ agent.SessionSummarizer = (*Runtime)(nil)

const (
	defaultSummaryBatchEvents  = 64
	defaultSummaryBatchBytes   = 128 << 10
	maxSingleTurnSummaryEvents = 1024
)

// Guard SQLite's ON CONFLICT DO UPDATE in session/sqlite@v1.13.0/summary.go
// against overwriting a newer persisted summary with an older one.
const initSessionSummaryGuard = `CREATE TRIGGER IF NOT EXISTS grape_keep_newer_summary
BEFORE UPDATE OF summary, updated_at ON session_summaries
WHEN OLD.deleted_at IS NULL AND NEW.deleted_at IS NULL AND NEW.updated_at < OLD.updated_at
BEGIN
	SELECT RAISE(ABORT, 'stale session summary');
END`

var errStaleSummary = errors.New("session summary is stale; a newer summary or state change was committed")

type summaryCallKey struct{}

type summaryCall struct {
	summarizer summary.SessionSummarizer
}

func (rt *Runtime) newSessionSummarizer() summary.SessionSummarizer {
	return summary.NewDynamicSummarizer(func(ctx context.Context, _ *session.Session) (summary.SessionSummarizer, error) {
		call, _ := ctx.Value(summaryCallKey{}).(*summaryCall)
		if call == nil || call.summarizer == nil {
			// Returning nil disables automatic force=false summary checks.
			return nil, nil
		}
		return call.summarizer, nil
	})
}

// SummarizeSession explicitly generates and persists a session summary up to
// the latest completed conversation boundary while leaving recent turns verbatim.
//
// Upstream gap in trpc-agent-go/session/sqlite@v1.13.0:
//   - GetSession with WithEventNum slices to only the newest N events (default
//     sessionEventLimit=1000) after loading all rows into memory
//     (session/sqlite/event_query.go:42-119), so summarizing from GetSession
//     would silently skip uncovered prefix events whenever persisted history
//     exceeds EventLimit, or load unbounded history into memory with MaxInt.
//   - GetSession with WithGetSessionEventPage returns session.ErrEventPageUnsupported
//     (session/sqlite/service.go:416).
//   - GetSessionSummaryText returns only text without SummaryBoundary.
//
// This implementation reuses the shared raw keyset reader
// (readHistoryEventPageWithOpts) to pin the session epoch, validate any prior
// summary anchor, locate the completed and keep-recent upper bounds from the
// tail, and roll uncovered raw events forward in bounded turn-aligned batches
// through native sqlitesession.CreateSessionSummary. It never rewrites or
// deletes persisted events, attachments, or checkpoints.
func (rt *Runtime) SummarizeSession(ctx context.Context, req agent.SessionSummaryRequest) (agent.SessionSummaryResult, error) {
	var res agent.SessionSummaryResult
	if rt == nil || rt.sessions == nil {
		return res, agent.Invalid("summarize", errors.New("runtime is closed"))
	}
	if !rt.cfg.Context.Summary.Enabled {
		return res, agent.Wrap(agent.ErrInvalidConfig, "summarize", agent.ErrSummaryNotConfigured)
	}
	if req.UserID == "" || req.SessionID == "" {
		return res, agent.Invalid("session", errors.New("user_id and session_id are required"))
	}
	if req.KeepRecentTurns != nil && *req.KeepRecentTurns < 0 {
		return res, agent.Invalid("keep_recent_turns", errors.New("must be non-negative"))
	}
	if rt.registry != nil && rt.registry.Scope().User != req.UserID {
		return res, agent.ErrPermissionDenied
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return res, agent.Wrap(agent.ErrRunCancelled, "summarize", err)
		}
		return res, err
	}
	defer done()
	unlock, err := rt.lockSession(ctx, req.UserID, req.SessionID)
	if err != nil {
		return res, err
	}
	defer unlock()

	selected, owner, key, err := rt.selectSummaryModel(ctx, req)
	if err != nil {
		return res, err
	}
	binding, err := rt.readNativeSession(ctx, rt.nativeDB, req.UserID, req.SessionID)
	if err != nil {
		return res, err
	}
	if err := binding.check(nativeModelOwner(selected)); err != nil {
		return res, err
	}

	sessKey := session.Key{AppName: rt.appName, UserID: req.UserID, SessionID: req.SessionID}
	filterKey := rt.appName
	pageSize := rt.summaryPageSize()

	// Pin the active session epoch and inspect the newest page via the shared raw reader.
	tailPage, err := rt.readHistoryEventPageWithOpts(ctx, sessKey, agent.HistoryDirectionBefore, pageSize, nil, "", historyPageReadOptions{})
	if err != nil {
		return res, classifySummaryReadError(ctx, err)
	}
	sessionCreatedNs := tailPage.sessionCreatedNs
	sessionCreatedAt := time.Unix(0, sessionCreatedNs).UTC()

	// Load and validate any existing persisted summary and its exact anchor event.
	prevSum, err := rt.readPersistedSummary(ctx, sessKey, filterKey, sessionCreatedNs)
	if err != nil {
		return res, classifySummaryReadError(ctx, err)
	}
	var prevAnchorRow *historyEventRow
	if prevSum != nil {
		if prevSum.Boundary == nil || prevSum.Boundary.LastEventID == "" {
			return res, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}
		anchorPage, err := rt.readHistoryEventPageWithOpts(
			ctx,
			sessKey,
			agent.HistoryDirectionAfter,
			1,
			nil,
			prevSum.Boundary.LastEventID,
			historyPageReadOptions{expectedCreatedNs: sessionCreatedNs},
		)
		if err != nil {
			return res, classifySummaryReadError(ctx, err)
		}
		if anchorPage.anchorRow == nil {
			return res, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}
		prevAnchorRow = anchorPage.anchorRow
	}

	// Determine the completed upper bound (checkpoint or last completed turn).
	completedUpper, hasCompleted, checkpointID, err := rt.resolveSummaryCompletedUpper(
		ctx,
		sessKey,
		filterKey,
		sessionCreatedNs,
		pageSize,
		tailPage,
		prevAnchorRow,
	)
	if err != nil {
		return res, classifySummaryReadError(ctx, err)
	}
	if !hasCompleted {
		if prevAnchorRow != nil {
			return res, agent.Wrap(agent.ErrSession, "summarize", errStaleSummary)
		}
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}
	if prevAnchorRow != nil {
		cmp := compareHistoryRow(*prevAnchorRow, completedUpper)
		if cmp > 0 {
			return res, agent.Wrap(agent.ErrSession, "summarize", errStaleSummary)
		}
		if cmp == 0 {
			return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
		}
	}

	keepRecent := 1
	if rt.cfg.Context.Summary.KeepRecentTurns != nil {
		keepRecent = *rt.cfg.Context.Summary.KeepRecentTurns
	}
	if req.KeepRecentTurns != nil {
		keepRecent = *req.KeepRecentTurns
	}

	// Exclude the latest keepRecent completed turns from summarization.
	summarizeUpper, hasEligible, err := rt.resolveSummaryEligibleUpper(
		ctx,
		sessKey,
		filterKey,
		sessionCreatedNs,
		pageSize,
		tailPage,
		completedUpper,
		prevAnchorRow,
		keepRecent,
	)
	if err != nil {
		return res, classifySummaryReadError(ctx, err)
	}
	if !hasEligible {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}
	if prevAnchorRow != nil && compareHistoryRow(*prevAnchorRow, summarizeUpper) >= 0 {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}

	secrets := rt.secretSnapshot()
	if key != "" {
		secrets = append(append([]string(nil), secrets...), key)
	}

	curSummary := prevSum
	curAnchor := prevAnchorRow
	var totalUsage *agent.Usage
	var batchesCommitted int
	var lastSum *session.Summary

	for curAnchor == nil || compareHistoryRow(*curAnchor, summarizeUpper) < 0 {
		if err := ctx.Err(); err != nil {
			return res, agent.Wrap(agent.ErrRunCancelled, "summarize", err)
		}
		batchRows, reachedUpper, err := rt.readNextSummaryBatch(
			ctx,
			sessKey,
			filterKey,
			sessionCreatedNs,
			curAnchor,
			summarizeUpper,
			pageSize,
			defaultSummaryBatchBytes,
		)
		if err != nil {
			return res, classifySummaryReadError(ctx, err)
		}
		if !hasAnySummarizableEvents(batchRows) {
			if reachedUpper {
				break
			}
			return res, agent.Wrap(agent.ErrSession, "summarize", errors.New("summary batch contained no summarizable content before upper bound"))
		}

		newSum, newAnchor, batchUsage, err := rt.summarizeBatch(
			ctx,
			sessKey,
			filterKey,
			sessionCreatedNs,
			sessionCreatedAt,
			selected,
			secrets,
			curSummary,
			curAnchor,
			batchRows,
		)
		if err != nil {
			return res, err
		}
		totalUsage = mergeUsage(totalUsage, batchUsage)
		curSummary = newSum
		curAnchor = &newAnchor
		lastSum = newSum
		batchesCommitted++
		if compareHistoryRow(newAnchor, summarizeUpper) >= 0 {
			break
		}
	}

	if batchesCommitted == 0 || lastSum == nil {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}

	var boundaryID string
	var boundaryTime time.Time
	if b := lastSum.CutoffBoundary(); b != nil {
		boundaryID = b.LastEventID
		boundaryTime = b.CutoffTime()
	}
	return agent.SessionSummaryResult{
		Status:          agent.SessionSummaryCreated,
		Summary:         lastSum.Summary,
		Model:           selected.Info().Name,
		ConnectionID:    owner,
		BoundaryEventID: boundaryID,
		BoundaryTime:    boundaryTime,
		Checkpoint:      checkpointID,
		Usage:           totalUsage,
	}, nil
}

func (rt *Runtime) summarizeBatch(
	ctx context.Context,
	sessKey session.Key,
	filterKey string,
	sessionCreatedNs int64,
	sessionCreatedAt time.Time,
	selected model.Model,
	secrets []string,
	prevSum *session.Summary,
	prevAnchor *historyEventRow,
	batchRows []historyEventRow,
) (*session.Summary, historyEventRow, *agent.Usage, error) {
	var emptyRow historyEventRow
	work := session.NewSession(
		sessKey.AppName,
		sessKey.UserID,
		sessKey.SessionID,
		session.WithSessionCreatedAt(sessionCreatedAt),
	)
	prevLastEventID := ""
	if prevSum != nil {
		work.Summaries[filterKey] = prevSum.Clone()
		if prevSum.Boundary != nil {
			prevLastEventID = prevSum.Boundary.LastEventID
		}
	}
	events := make([]event.Event, 0, len(batchRows)+1)
	if prevAnchor != nil {
		// Prepend the exact validated anchor event so tRPC's deltaStartIndex
		// uses exact event-ID positioning rather than timestamp fallback.
		events = append(events, prevAnchor.event)
	}
	for _, row := range batchRows {
		events = append(events, row.event)
	}
	work.Events = events

	var usageMu sync.Mutex
	var batchUsage *agent.Usage
	var generated bool
	var staleErr error

	callbacks := &model.Callbacks{}
	callbacks.RegisterAfterModel(func(_ context.Context, args *model.AfterModelArgs) (*model.AfterModelResult, error) {
		if args != nil && args.Response != nil && !args.Response.IsPartial {
			if u := publicUsage(args.Response.Usage); u != nil {
				usageMu.Lock()
				batchUsage = mergeUsage(batchUsage, u)
				usageMu.Unlock()
			}
		}
		return nil, nil
	})

	sumOpts := []summary.Option{
		// Keep automatic force=false checks off; only explicit SummarizeSession triggers.
		summary.WithChecksAll(func(*session.Session) bool { return false }),
		// Recent turns have already been excluded by summarizeUpper.
		summary.WithSkipRecentContext(func(context.Context, []event.Event) int { return 0 }),
		summary.WithModelCallbacks(callbacks),
		summary.WithSummaryHookAbortOnError(true),
		summary.WithPostSummaryHook(func(hc *summary.PostSummaryHookContext) error {
			if hc == nil {
				return nil
			}
			hc.Summary = strings.TrimSpace(redact.Text(hc.Summary, secrets))
			if hc.Summary == "" {
				return errors.New("summary became empty after redaction")
			}
			if err := rt.verifySummaryWriteFresh(
				hc.Ctx,
				sessKey,
				filterKey,
				prevLastEventID,
				prevAnchor,
				sessionCreatedNs,
				batchRows,
				hc.Session,
			); err != nil {
				staleErr = err
				return err
			}
			generated = true
			return nil
		}),
	}
	if rt.cfg.Context.Summary.MaxWords > 0 {
		sumOpts = append(sumOpts, summary.WithMaxSummaryWords(rt.cfg.Context.Summary.MaxWords))
	}
	if rt.cfg.Context.Summary.Prompt != "" {
		sumOpts = append(sumOpts, summary.WithPrompt(rt.cfg.Context.Summary.Prompt))
	}
	if rt.cfg.Context.Summary.SystemPrompt != "" {
		sumOpts = append(sumOpts, summary.WithSystemPrompt(rt.cfg.Context.Summary.SystemPrompt))
	}

	callCtx := context.WithValue(ctx, summaryCallKey{}, &summaryCall{
		summarizer: summary.NewSummarizer(selected, sumOpts...),
	})
	if err := rt.sessions.CreateSessionSummary(callCtx, work, filterKey, true); err != nil {
		if staleErr != nil || errors.Is(err, errStaleSummary) || strings.Contains(err.Error(), "stale session summary") {
			return nil, emptyRow, nil, agent.Wrap(agent.ErrSession, "summarize", err)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return nil, emptyRow, nil, agent.Wrap(agent.ErrRunCancelled, "summarize", err)
		}
		if strings.Contains(err.Error(), "upsert summary:") {
			return nil, emptyRow, nil, agent.Wrap(agent.ErrSession, "summarize", err)
		}
		return nil, emptyRow, nil, agent.Wrap(agent.ErrModel, "summarize", err)
	}

	// Upstream CreateSessionSummary can return nil without creating an artifact
	// (for example when no summarizer is attached or empty text is skipped).
	// Verify both in-memory production and durable SQLite persistence using an
	// empty shell session so GetSessionSummaryText reads from SQLite, not memory.
	sum := readSessionSummary(work, filterKey)
	if !generated || sum == nil || strings.TrimSpace(sum.Summary) == "" || sum.Boundary == nil || sum.Boundary.LastEventID == "" {
		return nil, emptyRow, nil, agent.Wrap(agent.ErrModel, "summarize", errors.New("summarizer produced no summary"))
	}
	probe := session.NewSession(
		sessKey.AppName,
		sessKey.UserID,
		sessKey.SessionID,
		session.WithSessionCreatedAt(sessionCreatedAt),
	)
	persisted, ok := rt.sessions.GetSessionSummaryText(ctx, probe, session.WithSummaryFilterKey(filterKey))
	if !ok || strings.TrimSpace(persisted) == "" || persisted != sum.Summary {
		return nil, emptyRow, nil, agent.Wrap(agent.ErrSession, "summarize", errors.New("session summary was not persisted"))
	}

	newAnchor, found := findBatchRowByEventID(batchRows, sum.Boundary.LastEventID)
	if !found {
		return nil, emptyRow, nil, agent.Wrap(agent.ErrSession, "summarize", errors.New("summary boundary did not advance within batch"))
	}
	if prevAnchor != nil && compareHistoryRow(newAnchor, *prevAnchor) <= 0 {
		return nil, emptyRow, nil, agent.Wrap(agent.ErrSession, "summarize", errors.New("summary boundary did not advance"))
	}
	usageMu.Lock()
	usage := batchUsage
	usageMu.Unlock()
	return sum, newAnchor, usage, nil
}

func (rt *Runtime) summaryPageSize() int {
	n := defaultSummaryBatchEvents
	if rt.cfg.Session.EventLimit > 0 && rt.cfg.Session.EventLimit < n {
		n = rt.cfg.Session.EventLimit
	}
	if n < 2 {
		n = 2
	}
	if n > agent.MaxHistoryPageLimit {
		n = agent.MaxHistoryPageLimit
	}
	return n
}

func classifySummaryReadError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || (ctx != nil && ctx.Err() != nil) {
		return agent.Wrap(agent.ErrRunCancelled, "summarize", err)
	}
	if agent.AsKind(err, agent.ErrSession) || agent.AsKind(err, agent.ErrSessionNotFound) || agent.AsKind(err, agent.ErrHistoryAnchorNotFound) {
		return err
	}
	return agent.Wrap(agent.ErrSession, "summarize", err)
}

func (rt *Runtime) readPersistedSummary(ctx context.Context, key session.Key, filterKey string, sessionCreatedNs int64) (*session.Summary, error) {
	var raw []byte
	err := rt.nativeDB.QueryRowContext(
		ctx,
		`SELECT summary FROM session_summaries
WHERE app_name = ? AND user_id = ? AND session_id = ? AND filter_key = ?
AND (expires_at IS NULL OR expires_at > ?)
AND updated_at >= ?
AND deleted_at IS NULL
LIMIT 1`,
		key.AppName,
		key.UserID,
		key.SessionID,
		filterKey,
		time.Now().UTC().UnixNano(),
		sessionCreatedNs,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "summarize", err)
	}
	var sum session.Summary
	if err := json.Unmarshal(raw, &sum); err != nil {
		return nil, agent.Wrap(agent.ErrSession, "summarize", err)
	}
	if strings.TrimSpace(sum.Summary) == "" {
		return nil, nil
	}
	return &sum, nil
}

func (rt *Runtime) resolveSummaryCompletedUpper(
	ctx context.Context,
	key session.Key,
	filterKey string,
	sessionCreatedNs int64,
	pageSize int,
	tailPage historyEventPage,
	prevAnchor *historyEventRow,
) (historyEventRow, bool, string, error) {
	var empty historyEventRow
	if rt.turnDB != nil {
		var runID string
		var lastEvent int64
		err := rt.turnDB.QueryRowContext(
			ctx,
			`SELECT t.run_id, t.last_event FROM grape_turns t
JOIN session_states s ON s.id = t.state_id
WHERE s.`+sessionScope+` AND s.created_at = ?
ORDER BY t.last_event DESC LIMIT 1`,
			key.AppName,
			key.UserID,
			key.SessionID,
			sessionCreatedNs,
		).Scan(&runID, &lastEvent)
		if err == nil {
			if lastEvent == 0 {
				return empty, false, runID, nil
			}
			for i := len(tailPage.rows) - 1; i >= 0; i-- {
				if tailPage.rows[i].rowID == lastEvent {
					return tailPage.rows[i], true, runID, nil
				}
			}
			row, err := rt.readEventRowByID(ctx, key, lastEvent, sessionCreatedNs)
			if err != nil {
				return empty, false, runID, err
			}
			return row, true, runID, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return empty, false, "", agent.Wrap(agent.ErrSession, "summarize checkpoint", err)
		}
	}

	page := tailPage
	for {
		for i := len(page.rows) - 1; i >= 0; i-- {
			row := page.rows[i]
			if prevAnchor != nil && compareHistoryRow(row, *prevAnchor) <= 0 {
				return *prevAnchor, true, "", nil
			}
			if row.event.Filter(filterKey) && isCompletedTurnEnd(row.event) {
				return row, true, "", nil
			}
		}
		if !page.hasBefore || len(page.rows) == 0 {
			return empty, false, "", nil
		}
		cur := page.rows[0].cursor()
		next, err := rt.readHistoryEventPageWithOpts(
			ctx,
			key,
			agent.HistoryDirectionBefore,
			pageSize,
			&cur,
			"",
			historyPageReadOptions{expectedCreatedNs: sessionCreatedNs},
		)
		if err != nil {
			return empty, false, "", err
		}
		if len(next.rows) == 0 {
			return empty, false, "", agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}
		if compareHistoryRow(next.rows[len(next.rows)-1], page.rows[0]) >= 0 {
			return empty, false, "", agent.Wrap(agent.ErrSession, "summarize", errors.New("non-monotonic backward history page"))
		}
		page = next
	}
}

func (rt *Runtime) readEventRowByID(ctx context.Context, key session.Key, rowID, sessionCreatedNs int64) (historyEventRow, error) {
	var (
		eventBytes []byte
		createdNs  int64
	)
	err := rt.nativeDB.QueryRowContext(
		ctx,
		`SELECT event, created_at FROM session_events
WHERE id = ?
AND app_name = ? AND user_id = ? AND session_id = ?
AND created_at >= ?
AND deleted_at IS NULL`,
		rowID,
		key.AppName,
		key.UserID,
		key.SessionID,
		sessionCreatedNs,
	).Scan(&eventBytes, &createdNs)
	if errors.Is(err, sql.ErrNoRows) {
		return historyEventRow{}, agent.Wrap(agent.ErrSession, "summarize boundary", agent.ErrHistoryAnchorNotFound)
	}
	if err != nil {
		return historyEventRow{}, agent.Wrap(agent.ErrSession, "summarize boundary", err)
	}
	var evt event.Event
	if err := json.Unmarshal(eventBytes, &evt); err != nil {
		return historyEventRow{}, agent.Wrap(agent.ErrSession, "summarize boundary", err)
	}
	return historyEventRow{rowID: rowID, createdNs: createdNs, event: evt}, nil
}

func (rt *Runtime) resolveSummaryEligibleUpper(
	ctx context.Context,
	key session.Key,
	filterKey string,
	sessionCreatedNs int64,
	pageSize int,
	tailPage historyEventPage,
	completedUpper historyEventRow,
	prevAnchor *historyEventRow,
	keepRecent int,
) (historyEventRow, bool, error) {
	var empty historyEventRow
	if keepRecent <= 0 {
		return completedUpper, true, nil
	}

	turnsSkipped := 0
	activeTurn := false
	activeReqID := ""

	stepRow := func(row historyEventRow) (done bool, eligible bool) {
		if !row.event.Filter(filterKey) {
			return false, false
		}
		if prevAnchor != nil && compareHistoryRow(row, *prevAnchor) <= 0 {
			return true, false
		}
		if !activeTurn {
			if turnsSkipped >= keepRecent {
				return true, true
			}
			turnsSkipped++
			activeReqID = row.event.RequestID
			activeTurn = !(activeReqID == "" && row.event.Author == "user")
			return false, false
		}
		if activeReqID != "" {
			if row.event.RequestID == activeReqID {
				return false, false
			}
			if turnsSkipped >= keepRecent {
				return true, true
			}
			turnsSkipped++
			activeReqID = row.event.RequestID
			activeTurn = !(activeReqID == "" && row.event.Author == "user")
			return false, false
		}
		if row.event.Author == "user" {
			activeTurn = false
		}
		return false, false
	}

	// Start at completedUpper. Reuse already-fetched tailPage rows when completedUpper lies inside it.
	var (
		page    historyEventPage
		hasPage bool
	)
	upperIdx := -1
	for i := len(tailPage.rows) - 1; i >= 0; i-- {
		if compareHistoryRow(tailPage.rows[i], completedUpper) == 0 {
			upperIdx = i
			break
		}
	}
	if upperIdx >= 0 {
		for i := upperIdx; i >= 0; i-- {
			done, ok := stepRow(tailPage.rows[i])
			if done {
				if ok {
					return tailPage.rows[i], true, nil
				}
				return empty, false, nil
			}
		}
		page = tailPage
		hasPage = true
	} else {
		done, ok := stepRow(completedUpper)
		if done {
			if ok {
				return completedUpper, true, nil
			}
			return empty, false, nil
		}
		cur := completedUpper.cursor()
		next, err := rt.readHistoryEventPageWithOpts(
			ctx,
			key,
			agent.HistoryDirectionBefore,
			pageSize,
			&cur,
			"",
			historyPageReadOptions{expectedCreatedNs: sessionCreatedNs},
		)
		if err != nil {
			return empty, false, err
		}
		page = next
		hasPage = true
		for i := len(page.rows) - 1; i >= 0; i-- {
			if compareHistoryRow(page.rows[i], completedUpper) >= 0 {
				return empty, false, agent.Wrap(agent.ErrSession, "summarize", errors.New("non-monotonic backward history page"))
			}
			done, ok := stepRow(page.rows[i])
			if done {
				if ok {
					return page.rows[i], true, nil
				}
				return empty, false, nil
			}
		}
	}

	for hasPage && page.hasBefore && len(page.rows) > 0 {
		cur := page.rows[0].cursor()
		next, err := rt.readHistoryEventPageWithOpts(
			ctx,
			key,
			agent.HistoryDirectionBefore,
			pageSize,
			&cur,
			"",
			historyPageReadOptions{expectedCreatedNs: sessionCreatedNs},
		)
		if err != nil {
			return empty, false, err
		}
		if len(next.rows) == 0 {
			return empty, false, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}
		if compareHistoryRow(next.rows[len(next.rows)-1], page.rows[0]) >= 0 {
			return empty, false, agent.Wrap(agent.ErrSession, "summarize", errors.New("non-monotonic backward history page"))
		}
		page = next
		for i := len(page.rows) - 1; i >= 0; i-- {
			done, ok := stepRow(page.rows[i])
			if done {
				if ok {
					return page.rows[i], true, nil
				}
				return empty, false, nil
			}
		}
	}
	return empty, false, nil
}

func (rt *Runtime) readNextSummaryBatch(
	ctx context.Context,
	key session.Key,
	filterKey string,
	sessionCreatedNs int64,
	curAnchor *historyEventRow,
	summarizeUpper historyEventRow,
	pageSize int,
	maxBatchBytes int,
) ([]historyEventRow, bool, error) {
	var (
		matched     []historyEventRow
		batchBytes  int
		lastScanned *historyEventRow
		readCur     *historyCursor
	)
	if curAnchor != nil {
		c := curAnchor.cursor()
		readCur = &c
	}

	for {
		page, err := rt.readHistoryEventPageWithOpts(
			ctx,
			key,
			agent.HistoryDirectionAfter,
			pageSize,
			readCur,
			"",
			historyPageReadOptions{expectedCreatedNs: sessionCreatedNs},
		)
		if err != nil {
			return nil, false, err
		}
		if len(page.rows) == 0 {
			return nil, false, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}

		reachedUpper := false
		for i, row := range page.rows {
			if curAnchor != nil && compareHistoryRow(row, *curAnchor) <= 0 {
				return nil, false, agent.Wrap(agent.ErrSession, "summarize", errors.New("non-monotonic forward history page"))
			}
			if lastScanned != nil && compareHistoryRow(row, *lastScanned) <= 0 {
				return nil, false, agent.Wrap(agent.ErrSession, "summarize", errors.New("non-monotonic forward history page"))
			}
			cmpUpper := compareHistoryRow(row, summarizeUpper)
			if cmpUpper > 0 {
				// Passed summarizeUpper without observing it -> broken page / missing event.
				return nil, false, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
			}
			copied := row
			lastScanned = &copied

			if row.event.Filter(filterKey) {
				matched = append(matched, row)
				batchBytes += approxSummaryEventBytes(row.event)
			}
			if cmpUpper == 0 {
				reachedUpper = true
				break
			}

			// Allow early byte-bounded cut on a clean turn boundary inside a page.
			if len(matched) > 0 && batchBytes >= maxBatchBytes {
				var peek *historyEventRow
				if i+1 < len(page.rows) {
					nextInPage := page.rows[i+1]
					peek = &nextInPage
				} else if page.nextRow != nil {
					peek = page.nextRow
				}
				if peek != nil && peek.event.Filter(filterKey) && !sameTurnRows(matched[len(matched)-1], *peek) && hasAnySummarizableEvents(matched) {
					return matched, false, nil
				}
			}
		}

		if reachedUpper {
			return matched, true, nil
		}
		if !page.hasAfter {
			return nil, false, agent.Wrap(agent.ErrSession, "summarize", agent.ErrHistoryAnchorNotFound)
		}

		if len(matched) >= pageSize || batchBytes >= maxBatchBytes {
			if len(matched) > 0 && page.nextRow != nil && page.nextRow.event.Filter(filterKey) &&
				!sameTurnRows(matched[len(matched)-1], *page.nextRow) && hasAnySummarizableEvents(matched) {
				return matched, false, nil
			}
			if cut := lastCompleteTurnCut(matched); cut >= 0 && hasAnySummarizableEvents(matched[:cut+1]) {
				return matched[:cut+1], false, nil
			}
			if len(matched) >= maxSingleTurnSummaryEvents {
				return nil, false, agent.Wrap(agent.ErrSession, "summarize", errors.New("single turn exceeds bounded summary batch limit"))
			}
		}

		nextCur := lastScanned.cursor()
		readCur = &nextCur
	}
}

func sameTurnRows(prev, next historyEventRow) bool {
	if prev.event.RequestID != "" || next.event.RequestID != "" {
		return prev.event.RequestID != "" && prev.event.RequestID == next.event.RequestID
	}
	return next.event.Author != "user"
}

func lastCompleteTurnCut(rows []historyEventRow) int {
	for i := len(rows) - 2; i >= 0; i-- {
		if !sameTurnRows(rows[i], rows[i+1]) {
			return i
		}
	}
	return -1
}

func approxSummaryEventBytes(evt event.Event) int {
	if evt.Response == nil {
		return 0
	}
	total := 0
	for _, ch := range evt.Response.Choices {
		msg := ch.Message
		total += len(msg.Content)
		for _, p := range msg.ContentParts {
			if p.Text != nil {
				total += len(*p.Text)
			}
		}
		for _, tc := range msg.ToolCalls {
			total += len(tc.Function.Name) + len(tc.Function.Arguments)
		}
	}
	return total
}

func findBatchRowByEventID(rows []historyEventRow, eventID string) (historyEventRow, bool) {
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].event.ID == eventID {
			return rows[i], true
		}
	}
	return historyEventRow{}, false
}

func (rt *Runtime) selectSummaryModel(ctx context.Context, req agent.SessionSummaryRequest) (model.Model, string, string, error) {
	runReq := agent.RunRequest{UserID: req.UserID, ModelName: req.ModelName}
	if req.ModelRef != nil {
		ref := *req.ModelRef
		runReq.ModelRef = &ref
	}
	if rt.registry != nil && runReq.ModelRef == nil && runReq.ModelName == "" {
		ref, err := rt.registry.Default(ctx, infra.Scope{App: rt.appName, User: req.UserID})
		if err != nil {
			if errors.Is(err, infra.ErrNotConfigured) {
				return nil, "", "", agent.Wrap(agent.ErrInvalidConfig, "summarize", err)
			}
			return nil, "", "", err
		}
		runReq.ModelRef = &ref
	}
	selected, _, key, err := rt.selectModel(ctx, runReq)
	if err != nil {
		if errors.Is(err, infra.ErrNotConfigured) && !agent.AsKind(err, agent.ErrInvalidConfig) {
			return nil, "", "", agent.Wrap(agent.ErrInvalidConfig, "summarize", err)
		}
		return nil, "", "", err
	}
	if selected == nil {
		if rt.fixed != nil && !rt.injectedModel {
			return nil, "", "", agent.Wrap(agent.ErrInvalidConfig, "summarize", agent.ErrSummaryNotConfigured)
		}
		selected = rt.model
	}
	if selected == nil {
		return nil, "", "", agent.Wrap(agent.ErrInvalidConfig, "summarize", agent.ErrSummaryNotConfigured)
	}
	if cm, ok := selected.(*countingModel); ok {
		if _, unbound := cm.inner.(unboundModel); unbound {
			return nil, "", "", agent.Wrap(agent.ErrInvalidConfig, "summarize", agent.ErrSummaryNotConfigured)
		}
	}
	owner := ""
	if runReq.ModelRef != nil {
		owner = runReq.ModelRef.ConnectionID
	}
	return selected, owner, key, nil
}

func isCompletedTurnEnd(evt event.Event) bool {
	if evt.Response == nil || evt.IsPartial || evt.IsError() || evt.Error != nil || !evt.IsFinalResponse() || len(evt.Choices) == 0 {
		return false
	}
	msg := evt.Choices[0].Message
	return msg.Role == model.RoleAssistant && len(msg.ToolCalls) == 0 && msg.ToolID == ""
}

func readSessionSummary(sess *session.Session, filterKey string) *session.Summary {
	if sess == nil {
		return nil
	}
	sess.SummariesMu.RLock()
	defer sess.SummariesMu.RUnlock()
	if sess.Summaries == nil {
		return nil
	}
	return sess.Summaries[filterKey].Clone()
}

func hasAnySummarizableEvents(rows []historyEventRow) bool {
	for _, row := range rows {
		evt := row.event
		if evt.Response == nil || len(evt.Response.Choices) == 0 {
			continue
		}
		for _, ch := range evt.Response.Choices {
			msg := ch.Message
			if len(msg.ToolCalls) > 0 {
				return true
			}
			if msg.ToolID != "" {
				if strings.TrimSpace(msg.Content) != "" {
					return true
				}
				continue
			}
			if messageHasText(msg) {
				return true
			}
		}
	}
	return false
}

func messageHasText(msg model.Message) bool {
	if strings.TrimSpace(msg.Content) != "" {
		return true
	}
	for _, p := range msg.ContentParts {
		if p.Type == model.ContentTypeText && p.Text != nil && strings.TrimSpace(*p.Text) != "" {
			return true
		}
	}
	return false
}

func (rt *Runtime) verifySummaryWriteFresh(
	ctx context.Context,
	key session.Key,
	filterKey string,
	prevLastEventID string,
	prevAnchor *historyEventRow,
	expectedCreatedNs int64,
	batchRows []historyEventRow,
	tmp *session.Session,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var currentCreatedNs int64
	if err := rt.nativeDB.QueryRowContext(
		ctx,
		`SELECT created_at FROM session_states WHERE `+sessionScope+` LIMIT 1`,
		key.AppName,
		key.UserID,
		key.SessionID,
	).Scan(&currentCreatedNs); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errStaleSummary
		}
		return err
	}
	if currentCreatedNs != expectedCreatedNs {
		return errStaleSummary
	}

	var candEventID string
	var candTime time.Time
	if tmp != nil {
		if rawID, ok := tmp.GetState(session.SummaryLastIncludedEventIDStateKey); ok {
			candEventID = string(rawID)
		}
		if rawTs, ok := tmp.GetState(session.SummaryLastIncludedTimestampStateKey); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, string(rawTs)); err == nil {
				candTime = parsed.UTC()
			}
		}
	}
	if candEventID == "" {
		return errStaleSummary
	}
	candRow, ok := findBatchRowByEventID(batchRows, candEventID)
	if !ok {
		return errStaleSummary
	}
	liveCand, err := rt.readEventRowByID(ctx, key, candRow.rowID, expectedCreatedNs)
	if err != nil {
		if errors.Is(err, agent.ErrHistoryAnchorNotFound) {
			return errStaleSummary
		}
		return err
	}
	if liveCand.createdNs != candRow.createdNs || liveCand.event.ID != candRow.event.ID {
		return errStaleSummary
	}
	if prevAnchor != nil {
		livePrev, err := rt.readEventRowByID(ctx, key, prevAnchor.rowID, expectedCreatedNs)
		if err != nil {
			if errors.Is(err, agent.ErrHistoryAnchorNotFound) {
				return errStaleSummary
			}
			return err
		}
		if livePrev.createdNs != prevAnchor.createdNs || livePrev.event.ID != prevAnchor.event.ID {
			return errStaleSummary
		}
	}

	var existingRaw []byte
	var existingUpdatedNs int64
	err = rt.nativeDB.QueryRowContext(
		ctx,
		`SELECT summary, updated_at FROM session_summaries
WHERE app_name = ? AND user_id = ? AND session_id = ? AND filter_key = ? AND deleted_at IS NULL LIMIT 1`,
		key.AppName,
		key.UserID,
		key.SessionID,
		filterKey,
	).Scan(&existingRaw, &existingUpdatedNs)
	if errors.Is(err, sql.ErrNoRows) {
		if prevLastEventID != "" {
			// Prior summary vanished (for example due to concurrent rewind).
			return errStaleSummary
		}
		return nil
	}
	if err != nil {
		return err
	}
	var existing session.Summary
	if err := json.Unmarshal(existingRaw, &existing); err != nil {
		return err
	}
	existingUpdatedAt := time.Unix(0, existingUpdatedNs).UTC()
	if !candTime.IsZero() && existingUpdatedAt.After(candTime) {
		return errStaleSummary
	}
	if existing.Boundary != nil && existing.Boundary.LastEventID != "" {
		if prevAnchor != nil && existing.Boundary.LastEventID == prevAnchor.event.ID {
			if compareHistoryRow(*prevAnchor, candRow) >= 0 {
				return errStaleSummary
			}
			return nil
		}
		// Another writer updated the summary to a different boundary while we were in flight.
		existingPage, err := rt.readHistoryEventPageWithOpts(
			ctx,
			key,
			agent.HistoryDirectionAfter,
			1,
			nil,
			existing.Boundary.LastEventID,
			historyPageReadOptions{expectedCreatedNs: expectedCreatedNs},
		)
		if err != nil {
			return errStaleSummary
		}
		if existingPage.anchorRow == nil || compareHistoryRow(*existingPage.anchorRow, candRow) >= 0 {
			return errStaleSummary
		}
		if existing.Boundary.LastEventID != prevLastEventID {
			return errStaleSummary
		}
	} else if strings.TrimSpace(existing.Summary) != "" {
		return errStaleSummary
	}
	return nil
}

// copyCoveredSummariesTx copies only summaries whose exact boundary event is
// included in the forked prefix (id <= maxEventID). Any summary covering events
// after the fork point (or without a verifiable boundary event ID) is excluded.
func (rt *Runtime) copyCoveredSummariesTx(ctx context.Context, tx *sql.Tx, user, src, dest string, maxEventID int64) error {
	type rowData struct {
		filterKey string
		raw       []byte
		updatedAt int64
		expiresAt sql.NullInt64
	}
	rows, err := tx.QueryContext(ctx, `SELECT filter_key, summary, updated_at, expires_at FROM session_summaries
		WHERE app_name=? AND user_id=? AND session_id=? AND deleted_at IS NULL`, rt.appName, user, src)
	if err != nil {
		return err
	}
	var items []rowData
	for rows.Next() {
		var item rowData
		if err := rows.Scan(&item.filterKey, &item.raw, &item.updatedAt, &item.expiresAt); err != nil {
			rows.Close()
			return err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, item := range items {
		var sum session.Summary
		if err := json.Unmarshal(item.raw, &sum); err != nil {
			continue
		}
		if strings.TrimSpace(sum.Summary) == "" || sum.Boundary == nil || sum.Boundary.LastEventID == "" {
			continue
		}
		var covered bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
			SELECT 1 FROM session_events
			WHERE `+sessionScope+` AND id<=? AND json_extract(CAST(event AS TEXT),'$.id')=?
		)`, rt.appName, user, src, maxEventID, sum.Boundary.LastEventID).Scan(&covered); err != nil {
			return err
		}
		if !covered {
			continue
		}
		var exp any
		if item.expiresAt.Valid {
			exp = item.expiresAt.Int64
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO session_summaries(app_name, user_id, session_id, filter_key, summary, updated_at, expires_at, deleted_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, NULL)`, rt.appName, user, dest, item.filterKey, item.raw, item.updatedAt, exp); err != nil {
			return err
		}
	}
	return nil
}

func mergeUsage(dst, add *agent.Usage) *agent.Usage {
	if add == nil {
		return dst
	}
	if dst == nil {
		cp := *add
		if add.CacheReadTokens != nil {
			v := *add.CacheReadTokens
			cp.CacheReadTokens = &v
		}
		if add.CacheWriteTokens != nil {
			v := *add.CacheWriteTokens
			cp.CacheWriteTokens = &v
		}
		if add.ReasoningTokens != nil {
			v := *add.ReasoningTokens
			cp.ReasoningTokens = &v
		}
		return &cp
	}
	dst.PromptTokens += add.PromptTokens
	dst.CompletionTokens += add.CompletionTokens
	dst.TotalTokens += add.TotalTokens
	dst.CacheReadTokens = addOptInt(dst.CacheReadTokens, add.CacheReadTokens)
	dst.CacheWriteTokens = addOptInt(dst.CacheWriteTokens, add.CacheWriteTokens)
	dst.ReasoningTokens = addOptInt(dst.ReasoningTokens, add.ReasoningTokens)
	return dst
}

func addOptInt(a, b *int) *int {
	if a == nil && b == nil {
		return nil
	}
	sum := 0
	if a != nil {
		sum += *a
	}
	if b != nil {
		sum += *b
	}
	return &sum
}
