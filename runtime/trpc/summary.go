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
// It never rewrites or deletes persisted events, attachments, or checkpoints.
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
	sess, err := rt.sessions.GetSession(ctx, sessKey)
	if err != nil {
		return res, agent.Wrap(agent.ErrSession, "summarize", err)
	}
	if sess == nil {
		return res, agent.Wrap(agent.ErrSession, "summarize", agent.ErrSessionNotFound)
	}

	filterKey := rt.appName
	completedEvents, checkpointID, err := rt.completedEventsForSummary(ctx, req.UserID, req.SessionID, filterKey, sess.GetEvents())
	if err != nil {
		return res, err
	}
	if len(completedEvents) == 0 {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}

	keepRecent := 1
	if rt.cfg.Context.Summary.KeepRecentTurns != nil {
		keepRecent = *rt.cfg.Context.Summary.KeepRecentTurns
	}
	if req.KeepRecentTurns != nil {
		keepRecent = *req.KeepRecentTurns
	}

	prevSum := readSessionSummary(sess, filterKey)
	prevLastEventID := ""
	if prevSum != nil && prevSum.Boundary != nil {
		prevLastEventID = prevSum.Boundary.LastEventID
	}
	delta := deltaEventsAfterSummary(completedEvents, prevSum, filterKey)
	skipCount := countRecentTurnEvents(delta, keepRecent)
	if skipCount >= len(delta) {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}
	candidate := delta[:len(delta)-skipCount]
	if !hasSummarizableEvents(candidate, prevSum != nil && prevSum.Summary != "") {
		return agent.SessionSummaryResult{Status: agent.SessionSummaryNoContent, Checkpoint: checkpointID}, nil
	}

	work := sess.Clone()
	work.Events = completedEvents

	secrets := rt.secretSnapshot()
	if key != "" {
		secrets = append(append([]string(nil), secrets...), key)
	}
	var usageMu sync.Mutex
	var totalUsage *agent.Usage
	var generated bool
	var staleErr error

	callbacks := &model.Callbacks{}
	callbacks.RegisterAfterModel(func(_ context.Context, args *model.AfterModelArgs) (*model.AfterModelResult, error) {
		if args != nil && args.Response != nil && !args.Response.IsPartial {
			if u := publicUsage(args.Response.Usage); u != nil {
				usageMu.Lock()
				totalUsage = mergeUsage(totalUsage, u)
				usageMu.Unlock()
			}
		}
		return nil, nil
	})

	sumOpts := []summary.Option{
		// Keep automatic force=false checks off; only explicit SummarizeSession triggers.
		summary.WithChecksAll(func(*session.Session) bool { return false }),
		summary.WithSkipRecentContext(func(_ context.Context, events []event.Event) int {
			return countRecentTurnEvents(events, keepRecent)
		}),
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
			if err := rt.verifySummaryWriteFresh(hc.Ctx, req.UserID, req.SessionID, filterKey, prevLastEventID, hc.Session); err != nil {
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
			return res, agent.Wrap(agent.ErrSession, "summarize", err)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return res, agent.Wrap(agent.ErrRunCancelled, "summarize", err)
		}
		return res, agent.Wrap(agent.ErrModel, "summarize", err)
	}

	// Upstream CreateSessionSummary can return nil without creating an artifact
	// (for example when no summarizer is attached or empty text is skipped).
	// Verify both in-memory production and durable SQLite persistence.
	sum := readSessionSummary(work, filterKey)
	if !generated || sum == nil || strings.TrimSpace(sum.Summary) == "" {
		return res, agent.Wrap(agent.ErrModel, "summarize", errors.New("summarizer produced no summary"))
	}
	persisted, ok := rt.sessions.GetSessionSummaryText(ctx, work, session.WithSummaryFilterKey(filterKey))
	if !ok || strings.TrimSpace(persisted) == "" {
		return res, agent.Wrap(agent.ErrSession, "summarize", errors.New("session summary was not persisted"))
	}

	var boundaryID string
	var boundaryTime time.Time
	if b := sum.CutoffBoundary(); b != nil {
		boundaryID = b.LastEventID
		boundaryTime = b.CutoffTime()
	}
	usageMu.Lock()
	usage := totalUsage
	usageMu.Unlock()
	return agent.SessionSummaryResult{
		Status:          agent.SessionSummaryCreated,
		Summary:         sum.Summary,
		Model:           selected.Info().Name,
		ConnectionID:    owner,
		BoundaryEventID: boundaryID,
		BoundaryTime:    boundaryTime,
		Checkpoint:      checkpointID,
		Usage:           usage,
	}, nil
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

func (rt *Runtime) completedEventsForSummary(ctx context.Context, user, id, filterKey string, events []event.Event) ([]event.Event, string, error) {
	if len(events) == 0 {
		return nil, "", nil
	}
	if rt.turnDB != nil {
		var runID string
		var lastEvent int64
		err := rt.turnDB.QueryRowContext(ctx, `SELECT t.run_id, t.last_event FROM grape_turns t
			JOIN session_states s ON s.id=t.state_id
			WHERE s.`+sessionScope+` ORDER BY t.last_event DESC LIMIT 1`, rt.appName, user, id).Scan(&runID, &lastEvent)
		if err == nil {
			if lastEvent == 0 {
				return nil, runID, nil
			}
			var boundaryEventID string
			err = rt.turnDB.QueryRowContext(ctx, `SELECT json_extract(CAST(event AS TEXT),'$.id') FROM session_events
				WHERE `+sessionScope+` AND id=?`, rt.appName, user, id, lastEvent).Scan(&boundaryEventID)
			if err != nil {
				return nil, "", agent.Wrap(agent.ErrSession, "summarize boundary", err)
			}
			for i := len(events) - 1; i >= 0; i-- {
				if events[i].ID == boundaryEventID {
					return events[:i+1], runID, nil
				}
			}
			return nil, runID, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, "", agent.Wrap(agent.ErrSession, "summarize checkpoint", err)
		}
	}
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Filter(filterKey) && isCompletedTurnEnd(events[i]) {
			return events[:i+1], "", nil
		}
	}
	return nil, "", nil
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

func deltaEventsAfterSummary(events []event.Event, prev *session.Summary, filterKey string) []event.Event {
	var boundary *session.SummaryBoundary
	if prev != nil {
		boundary = prev.CutoffBoundary()
	}
	startIdx := -1
	if boundary != nil && boundary.LastEventID != "" {
		for i, e := range events {
			if e.ID == boundary.LastEventID {
				startIdx = i + 1
				break
			}
		}
	}
	out := make([]event.Event, 0, len(events))
	for i, e := range events {
		if startIdx >= 0 {
			if i < startIdx {
				continue
			}
		} else if boundary != nil {
			cutoff := boundary.CutoffTime()
			if !cutoff.IsZero() && e.Timestamp.Before(cutoff) {
				continue
			}
		}
		if filterKey != "" && !e.Filter(filterKey) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func isSyntheticPrevSummaryEvent(evt event.Event) bool {
	return evt.Author == "system" && evt.ID == "" && evt.RequestID == "" && evt.InvocationID == "" && evt.FilterKey == ""
}

// countRecentTurnEvents counts the trailing events belonging to the last
// keepRecentTurns turns so multi-event tool rounds are never split mid-turn.
func countRecentTurnEvents(events []event.Event, keepRecentTurns int) int {
	if keepRecentTurns <= 0 || len(events) == 0 {
		return 0
	}
	start := 0
	if isSyntheticPrevSummaryEvent(events[0]) {
		start = 1
	}
	real := events[start:]
	if len(real) == 0 {
		return 0
	}
	turns := 0
	skip := 0
	for i := len(real) - 1; i >= 0; {
		turns++
		reqID := real[i].RequestID
		if reqID != "" {
			for i >= 0 && real[i].RequestID == reqID {
				skip++
				i--
			}
		} else {
			for i >= 0 {
				skip++
				isUser := real[i].Author == "user"
				i--
				if isUser {
					break
				}
			}
		}
		if turns >= keepRecentTurns {
			break
		}
	}
	return skip
}

func hasSummarizableEvents(events []event.Event, hasPrevSummary bool) bool {
	if len(events) == 0 {
		return false
	}
	hasUserText := false
	hasAny := false
	for _, evt := range events {
		if evt.Response == nil || len(evt.Response.Choices) == 0 {
			continue
		}
		for _, ch := range evt.Response.Choices {
			msg := ch.Message
			if len(msg.ToolCalls) > 0 {
				hasAny = true
			}
			if msg.ToolID != "" {
				if strings.TrimSpace(msg.Content) != "" {
					hasAny = true
				}
				continue
			}
			if messageHasText(msg) {
				hasAny = true
				if evt.Author == "user" {
					hasUserText = true
				}
			}
		}
	}
	if hasPrevSummary {
		return hasAny
	}
	return hasUserText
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

func (rt *Runtime) verifySummaryWriteFresh(ctx context.Context, user, id, filterKey, prevLastEventID string, tmp *session.Session) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var alive int
	if err := rt.nativeDB.QueryRowContext(ctx, `SELECT 1 FROM session_states WHERE `+sessionScope+` LIMIT 1`, rt.appName, user, id).Scan(&alive); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errStaleSummary
		}
		return err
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
	var candRowID int64
	if candEventID != "" {
		err := rt.nativeDB.QueryRowContext(ctx, `SELECT id FROM session_events WHERE `+sessionScope+` AND json_extract(CAST(event AS TEXT),'$.id')=? LIMIT 1`,
			rt.appName, user, id, candEventID).Scan(&candRowID)
		if errors.Is(err, sql.ErrNoRows) {
			return errStaleSummary
		}
		if err != nil {
			return err
		}
	}
	var existingRaw []byte
	var existingUpdatedNs int64
	err := rt.nativeDB.QueryRowContext(ctx, `SELECT summary, updated_at FROM session_summaries
		WHERE app_name=? AND user_id=? AND session_id=? AND filter_key=? AND deleted_at IS NULL LIMIT 1`,
		rt.appName, user, id, filterKey).Scan(&existingRaw, &existingUpdatedNs)
	if errors.Is(err, sql.ErrNoRows) {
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
		var existingRowID int64
		err := rt.nativeDB.QueryRowContext(ctx, `SELECT id FROM session_events WHERE `+sessionScope+` AND json_extract(CAST(event AS TEXT),'$.id')=? LIMIT 1`,
			rt.appName, user, id, existing.Boundary.LastEventID).Scan(&existingRowID)
		if err == nil && candRowID > 0 {
			if existingRowID > candRowID {
				return errStaleSummary
			}
			if existingRowID == candRowID && existing.Boundary.LastEventID != prevLastEventID {
				return errStaleSummary
			}
		}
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
