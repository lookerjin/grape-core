package trpcruntime

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/redact"
	"github.com/mattn/go-sqlite3"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

const (
	usageCursorVersion  = "v1"
	usageWriteTimeout   = 5 * time.Second
	initUsageLedgerStmt = `CREATE TABLE IF NOT EXISTS grape_usage_ledger (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	app_name TEXT NOT NULL,
	call_id TEXT NOT NULL,
	user_id TEXT NOT NULL,
	session_id TEXT NOT NULL DEFAULT '',
	run_id TEXT NOT NULL DEFAULT '',
	task_id TEXT NOT NULL DEFAULT '',
	agent_id TEXT NOT NULL DEFAULT '',
	invocation_id TEXT NOT NULL DEFAULT '',
	parent_invocation_id TEXT NOT NULL DEFAULT '',
	origin TEXT NOT NULL,
	recorded_at INTEGER NOT NULL,
	source TEXT NOT NULL,
	response_id TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	model_status TEXT NOT NULL,
	prompt_cache_accounting TEXT NOT NULL,
	prompt_tokens INTEGER NOT NULL DEFAULT 0,
	completion_tokens INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER,
	cache_write_tokens INTEGER,
	reasoning_tokens INTEGER,
	UNIQUE(app_name, call_id)
);
CREATE INDEX IF NOT EXISTS idx_grape_usage_scope ON grape_usage_ledger(app_name, user_id, seq);
CREATE INDEX IF NOT EXISTS idx_grape_usage_session ON grape_usage_ledger(app_name, user_id, session_id, seq);
CREATE INDEX IF NOT EXISTS idx_grape_usage_recorded ON grape_usage_ledger(app_name, recorded_at, seq);
CREATE TABLE IF NOT EXISTS grape_usage_watermarks (
	app_name TEXT NOT NULL,
	user_id TEXT NOT NULL,
	pruned_through_seq INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (app_name, user_id)
);`
)

var _ agent.UsageLedger = (*Runtime)(nil)

// recordModelCallUsage is invoked from hookPlugin.afterModel for every settled
// model response across foreground runs, background TaskHost runs, and nested
// subagents (serial or parallel), independent of whether any UI consumes Events().
func (rt *Runtime) recordModelCallUsage(ctx context.Context, resp *model.Response) {
	if rt == nil || resp == nil || resp.IsPartial {
		return
	}
	meta := modelCallFrom(ctx)
	if meta == nil || meta.callID == "" {
		return
	}
	st := stateFrom(ctx)
	var secrets []string
	if st != nil {
		secrets = st.secrets
	} else {
		secrets = rt.secretSnapshot()
	}
	clean := func(s string) string { return redact.Text(s, secrets) }
	usage := publicUsageForResponse(resp, meta, "", clean)
	if usage == nil {
		return
	}

	var rec agent.UsageRecord
	rec.Usage = *usage
	rec.RecordedAt = time.Now().UTC()
	taskID, _ := ctx.Value(hostedTaskKey{}).(string)
	rec.TaskID = taskID
	if st != nil {
		rec.UserID = st.user
		rec.SessionID = st.session
		rec.RunID = st.runID
	}
	if inv, ok := trpcagent.InvocationFromContext(ctx); ok && inv != nil {
		rec.InvocationID = inv.InvocationID
		rec.AgentID = clean(inv.AgentName)
		if parent := inv.GetParentInvocation(); parent != nil {
			rec.ParentInvocationID = parent.InvocationID
		}
		if rec.UserID == "" && inv.Session != nil {
			rec.UserID = inv.Session.UserID
		}
		if rec.SessionID == "" && inv.Session != nil {
			rec.SessionID = inv.Session.ID
		}
	}
	switch {
	case rec.ParentInvocationID != "" || (st != nil && rec.InvocationID != "" && st.rootInvocation() != "" && rec.InvocationID != st.rootInvocation()):
		rec.Origin = agent.UsageOriginNested
	case rec.TaskID != "":
		rec.Origin = agent.UsageOriginBackground
	default:
		rec.Origin = agent.UsageOriginForeground
	}

	if err := rt.recordUsage(ctx, rec); err != nil && st != nil {
		st.add(agent.Event{
			Kind: agent.EventError,
			Time: time.Now().UTC(),
			Payload: agent.MustPayload(agent.ErrorPayload{
				Type:    "usage_storage",
				Message: clean(err.Error()),
			}),
		})
	}
}

// recordUsage is the single authoritative persistence entry point for settled
// model-call usage records across foreground, background, nested, side-question,
// and future internal model call paths. Duplicate writes for the same
// (app_name, call_id) are ignored atomically via UNIQUE(app_name, call_id).
//
// Bounded in-memory write-health state transitions happen exclusively at this
// boundary. Writes are serialized through a 1-slot semaphore so actual SQLite
// execution order matches in-memory state transitions; unmeasured records and
// duplicate no-ops (RowsAffected() == 0) never mark storage healthy.
func (rt *Runtime) recordUsage(ctx context.Context, rec agent.UsageRecord) error {
	if rt == nil {
		return agent.UsageWriteStatus{
			State:               agent.UsageWriteFailing,
			LastFailureCategory: agent.UsageWriteFailureUnavailable,
		}.Err()
	}
	if !hasMeasurableUsage(rec.Usage) {
		return nil
	}
	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = time.Now().UTC()
	} else {
		rec.RecordedAt = rec.RecordedAt.UTC()
	}
	if rec.Origin == "" {
		rec.Origin = agent.UsageOriginForeground
	}
	if rec.Usage.Source == "" {
		rec.Usage.Source = "provider"
	}
	if rec.Usage.ModelStatus == "" {
		if rec.Usage.Model != "" {
			rec.Usage.ModelStatus = agent.UsageModelReported
		} else {
			rec.Usage.ModelStatus = agent.UsageModelUnknown
		}
	}
	if rec.Usage.PromptCacheAccounting == "" {
		rec.Usage.PromptCacheAccounting = agent.PromptCacheAccountingUnknown
	}

	// Detach from caller/UI cancellation once the model response has settled so
	// closing a run subscription cannot drop already-confirmed usage.
	if ctx == nil {
		ctx = context.Background()
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), usageWriteTimeout)
	defer cancel()

	sem := rt.usageWriteSlot()
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-writeCtx.Done():
		return rt.failUsageWrite(agent.UsageWriteFailureTimeout)
	}

	if rt.nativeDB == nil {
		return rt.failUsageWrite(agent.UsageWriteFailureUnavailable)
	}
	if rec.Usage.CallID == "" {
		return rt.failUsageWrite(agent.UsageWriteFailureInvalid)
	}

	res, err := rt.nativeDB.ExecContext(writeCtx, `INSERT OR IGNORE INTO grape_usage_ledger(
		app_name, call_id, user_id, session_id, run_id, task_id,
		agent_id, invocation_id, parent_invocation_id, origin, recorded_at,
		source, response_id, model, model_status, prompt_cache_accounting,
		prompt_tokens, completion_tokens, total_tokens,
		cache_read_tokens, cache_write_tokens, reasoning_tokens
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rt.appName,
		rec.Usage.CallID,
		rec.UserID,
		rec.SessionID,
		rec.RunID,
		rec.TaskID,
		rec.AgentID,
		rec.InvocationID,
		rec.ParentInvocationID,
		string(rec.Origin),
		rec.RecordedAt.UnixNano(),
		rec.Usage.Source,
		rec.Usage.ResponseID,
		rec.Usage.Model,
		string(rec.Usage.ModelStatus),
		string(rec.Usage.PromptCacheAccounting),
		rec.Usage.PromptTokens,
		rec.Usage.CompletionTokens,
		rec.Usage.TotalTokens,
		nullIntPtr(rec.Usage.CacheReadTokens),
		nullIntPtr(rec.Usage.CacheWriteTokens),
		nullIntPtr(rec.Usage.ReasoningTokens),
	)
	if err != nil {
		return rt.failUsageWrite(classifyUsageWriteErr(err))
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return rt.failUsageWrite(classifyUsageWriteErr(err))
	}
	if rows > 0 {
		rt.noteUsageWriteSuccess()
	}
	return nil
}

func (rt *Runtime) usageWriteSlot() chan struct{} {
	rt.usageWriteInit.Do(func() {
		rt.usageWriteSem = make(chan struct{}, 1)
	})
	return rt.usageWriteSem
}

func (rt *Runtime) failUsageWrite(cat agent.UsageWriteFailureCategory) error {
	if cat == agent.UsageWriteFailureNone {
		cat = agent.UsageWriteFailureStorage
	}
	now := time.Now().UTC()
	rt.usageWriteMu.Lock()
	rt.usageWriteStatus.State = agent.UsageWriteFailing
	if rt.usageWriteStatus.FailedWrites < math.MaxUint64 {
		rt.usageWriteStatus.FailedWrites++
	}
	if rt.usageWriteStatus.ConsecutiveFailures < math.MaxUint64 {
		rt.usageWriteStatus.ConsecutiveFailures++
	}
	rt.usageWriteStatus.LastFailureCategory = cat
	rt.usageWriteStatus.LastFailureAt = now
	status := rt.usageWriteStatus
	rt.usageWriteMu.Unlock()
	return status.Err()
}

func (rt *Runtime) noteUsageWriteSuccess() {
	now := time.Now().UTC()
	rt.usageWriteMu.Lock()
	rt.usageWriteStatus.State = agent.UsageWriteHealthy
	rt.usageWriteStatus.ConsecutiveFailures = 0
	rt.usageWriteStatus.LastSuccessAt = now
	rt.usageWriteMu.Unlock()
}

// UsageWriteStatus reports bounded, concurrency-safe usage-ledger write health
// for this Runtime instance. State is in-memory only and resets on Runtime
// restart.
func (rt *Runtime) UsageWriteStatus() agent.UsageWriteStatus {
	if rt == nil {
		return agent.UsageWriteStatus{State: agent.UsageWriteHealthy}
	}
	rt.usageWriteMu.Lock()
	status := rt.usageWriteStatus
	rt.usageWriteMu.Unlock()
	if status.State == "" {
		status.State = agent.UsageWriteHealthy
	}
	return status
}

func hasMeasurableUsage(u agent.Usage) bool {
	if u.PromptTokens > 0 || u.CompletionTokens > 0 || u.TotalTokens > 0 {
		return true
	}
	if u.CacheReadTokens != nil && *u.CacheReadTokens > 0 {
		return true
	}
	if u.CacheWriteTokens != nil && *u.CacheWriteTokens > 0 {
		return true
	}
	if u.ReasoningTokens != nil && *u.ReasoningTokens > 0 {
		return true
	}
	return false
}

func classifyUsageWriteErr(err error) agent.UsageWriteFailureCategory {
	if err == nil {
		return agent.UsageWriteFailureNone
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return agent.UsageWriteFailureTimeout
	}
	if errors.Is(err, sql.ErrConnDone) {
		return agent.UsageWriteFailureUnavailable
	}
	var se sqlite3.Error
	if errors.As(err, &se) {
		return classifySQLiteErrNo(se.Code)
	}
	var code sqlite3.ErrNo
	if errors.As(err, &code) {
		return classifySQLiteErrNo(code)
	}
	return agent.UsageWriteFailureStorage
}

func classifySQLiteErrNo(code sqlite3.ErrNo) agent.UsageWriteFailureCategory {
	switch code {
	case sqlite3.ErrBusy, sqlite3.ErrLocked:
		return agent.UsageWriteFailureBusy
	case sqlite3.ErrReadonly, sqlite3.ErrPerm:
		return agent.UsageWriteFailureReadOnly
	case sqlite3.ErrFull:
		return agent.UsageWriteFailureFull
	case sqlite3.ErrIoErr:
		return agent.UsageWriteFailureIO
	case sqlite3.ErrCorrupt, sqlite3.ErrNotADB:
		return agent.UsageWriteFailureCorrupt
	case sqlite3.ErrConstraint:
		return agent.UsageWriteFailureConstraint
	case sqlite3.ErrAbort:
		return agent.UsageWriteFailureAborted
	case sqlite3.ErrCantOpen:
		return agent.UsageWriteFailureUnavailable
	default:
		return agent.UsageWriteFailureStorage
	}
}

// ListUsagePage returns one bounded page of persisted usage records scoped to
// the runtime's app and required UserID, ordered strictly by Seq ascending.
// Reads are strictly read-only and never trigger model calls.
func (rt *Runtime) ListUsagePage(ctx context.Context, opts agent.UsageQueryOptions) (agent.UsagePage, error) {
	if strings.TrimSpace(opts.UserID) == "" {
		return agent.UsagePage{}, agent.Invalid("user_id", errors.New("user_id is required"))
	}
	if opts.Limit <= 0 || opts.Limit > agent.MaxUsagePageLimit {
		return agent.UsagePage{}, agent.Invalid("limit", fmt.Errorf("must be between 1 and %d", agent.MaxUsagePageLimit))
	}
	afterSeq, hasCursor, err := decodeUsageCursor(opts.Cursor, rt.appName, opts)
	if err != nil {
		return agent.UsagePage{}, err
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return agent.UsagePage{}, err
	}
	defer done()

	tx, err := rt.nativeDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return agent.UsagePage{}, ctxErr
		}
		return agent.UsagePage{}, agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}
	defer tx.Rollback()

	if hasCursor {
		if err := validateUsageCursorBounds(ctx, tx, rt.appName, opts.UserID, afterSeq); err != nil {
			return agent.UsagePage{}, err
		}
	}

	var b strings.Builder
	b.WriteString(`SELECT seq, app_name, call_id, user_id, session_id, run_id, task_id,
		agent_id, invocation_id, parent_invocation_id, origin, recorded_at,
		source, response_id, model, model_status, prompt_cache_accounting,
		prompt_tokens, completion_tokens, total_tokens,
		cache_read_tokens, cache_write_tokens, reasoning_tokens
	FROM grape_usage_ledger WHERE app_name = ? AND user_id = ? AND seq > ?`)
	args := []any{rt.appName, opts.UserID, afterSeq}
	if opts.SessionID != "" {
		b.WriteString(" AND session_id = ?")
		args = append(args, opts.SessionID)
	}
	if opts.RunID != "" {
		b.WriteString(" AND run_id = ?")
		args = append(args, opts.RunID)
	}
	if opts.TaskID != "" {
		b.WriteString(" AND task_id = ?")
		args = append(args, opts.TaskID)
	}
	b.WriteString(" ORDER BY seq ASC LIMIT ?")
	args = append(args, opts.Limit+1)

	rows, err := tx.QueryContext(ctx, b.String(), args...)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return agent.UsagePage{}, ctxErr
		}
		return agent.UsagePage{}, agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}
	defer rows.Close()

	records := make([]agent.UsageRecord, 0, opts.Limit+1)
	for rows.Next() {
		rec, scanErr := scanUsageRecord(rows)
		if scanErr != nil {
			return agent.UsagePage{}, agent.Wrap(agent.ErrUsageStorage, "list usage", scanErr)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return agent.UsagePage{}, ctxErr
		}
		return agent.UsagePage{}, agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}

	hasMore := len(records) > opts.Limit
	if hasMore {
		records = records[:opts.Limit]
	}
	page := agent.UsagePage{
		Records: records,
		HasMore: hasMore,
	}
	if len(records) > 0 {
		page.NextCursor = encodeUsageCursor(rt.appName, opts, records[len(records)-1].Seq)
	} else if hasCursor {
		page.NextCursor = opts.Cursor
	}
	return page, nil
}

// PruneUsage removes usage records in this runtime's app recorded strictly
// before the given timestamp and advances per-user watermarks atomically so
// lagging cursors fail with agent.ErrUsageCursorExpired.
func (rt *Runtime) PruneUsage(ctx context.Context, before time.Time) (int64, error) {
	if before.IsZero() {
		return 0, agent.Invalid("before", errors.New("before timestamp is required"))
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	return rt.pruneUsageDB(ctx, before)
}

func (rt *Runtime) pruneUsageDB(ctx context.Context, before time.Time) (int64, error) {
	tx, err := rt.nativeDB.BeginTx(ctx, nil)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, agent.Wrap(agent.ErrUsageStorage, "prune usage", err)
	}
	defer tx.Rollback()

	cutoff := before.UTC().UnixNano()
	watermarks, err := queryAffectedWatermarks(ctx, tx, "app_name = ? AND recorded_at < ?", rt.appName, cutoff)
	if err != nil {
		return 0, err
	}
	if len(watermarks) == 0 {
		return 0, nil
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM grape_usage_ledger WHERE app_name = ? AND recorded_at < ?", rt.appName, cutoff)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, agent.Wrap(agent.ErrUsageStorage, "prune usage", err)
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return 0, agent.Wrap(agent.ErrUsageStorage, "prune usage", err)
	}
	if err := advanceWatermarks(ctx, tx, rt.appName, watermarks); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, agent.Wrap(agent.ErrUsageStorage, "prune usage", err)
	}
	return deleted, nil
}

// DeleteUsage removes usage records within this runtime's app and required
// UserID scope (optionally narrowed by SessionID, RunID, TaskID, or Before)
// and advances the user's cursor watermark atomically when rows are removed.
func (rt *Runtime) DeleteUsage(ctx context.Context, opts agent.UsageDeleteOptions) (int64, error) {
	if strings.TrimSpace(opts.UserID) == "" {
		return 0, agent.Invalid("user_id", errors.New("user_id is required"))
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return 0, err
	}
	defer done()

	tx, err := rt.nativeDB.BeginTx(ctx, nil)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, agent.Wrap(agent.ErrUsageStorage, "delete usage", err)
	}
	defer tx.Rollback()

	var where strings.Builder
	where.WriteString("app_name = ? AND user_id = ?")
	args := []any{rt.appName, opts.UserID}
	if opts.SessionID != "" {
		where.WriteString(" AND session_id = ?")
		args = append(args, opts.SessionID)
	}
	if opts.RunID != "" {
		where.WriteString(" AND run_id = ?")
		args = append(args, opts.RunID)
	}
	if opts.TaskID != "" {
		where.WriteString(" AND task_id = ?")
		args = append(args, opts.TaskID)
	}
	if !opts.Before.IsZero() {
		where.WriteString(" AND recorded_at < ?")
		args = append(args, opts.Before.UTC().UnixNano())
	}

	watermarks, err := queryAffectedWatermarks(ctx, tx, where.String(), args...)
	if err != nil {
		return 0, err
	}
	if len(watermarks) == 0 {
		return 0, nil
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM grape_usage_ledger WHERE "+where.String(), args...)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, agent.Wrap(agent.ErrUsageStorage, "delete usage", err)
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return 0, agent.Wrap(agent.ErrUsageStorage, "delete usage", err)
	}
	if err := advanceWatermarks(ctx, tx, rt.appName, watermarks); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, agent.Wrap(agent.ErrUsageStorage, "delete usage", err)
	}
	return deleted, nil
}

type userWatermark struct {
	userID string
	maxSeq int64
}

func queryAffectedWatermarks(ctx context.Context, tx *sql.Tx, where string, args ...any) ([]userWatermark, error) {
	rows, err := tx.QueryContext(ctx, "SELECT user_id, MAX(seq) FROM grape_usage_ledger WHERE "+where+" GROUP BY user_id", args...)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, agent.Wrap(agent.ErrUsageStorage, "usage watermark", err)
	}
	defer rows.Close()
	var out []userWatermark
	for rows.Next() {
		var wm userWatermark
		if err := rows.Scan(&wm.userID, &wm.maxSeq); err != nil {
			return nil, agent.Wrap(agent.ErrUsageStorage, "usage watermark", err)
		}
		if wm.maxSeq > 0 {
			out = append(out, wm)
		}
	}
	if err := rows.Err(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, agent.Wrap(agent.ErrUsageStorage, "usage watermark", err)
	}
	return out, nil
}

func advanceWatermarks(ctx context.Context, tx *sql.Tx, appName string, watermarks []userWatermark) error {
	for _, wm := range watermarks {
		_, err := tx.ExecContext(ctx, `INSERT INTO grape_usage_watermarks(app_name, user_id, pruned_through_seq)
			VALUES(?,?,?)
			ON CONFLICT(app_name, user_id) DO UPDATE SET
				pruned_through_seq = MAX(grape_usage_watermarks.pruned_through_seq, excluded.pruned_through_seq)`,
			appName, wm.userID, wm.maxSeq)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return agent.Wrap(agent.ErrUsageStorage, "usage watermark", err)
		}
	}
	return nil
}

func validateUsageCursorBounds(ctx context.Context, tx *sql.Tx, appName, userID string, afterSeq int64) error {
	var prunedThrough int64
	err := tx.QueryRowContext(ctx, "SELECT pruned_through_seq FROM grape_usage_watermarks WHERE app_name = ? AND user_id = ?", appName, userID).Scan(&prunedThrough)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}
	if afterSeq < prunedThrough {
		return agent.Wrap(agent.ErrUsageCursorExpired, "list usage", errors.New("cursor predates pruned or deleted usage records"))
	}

	var maxLedgerSeq int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM grape_usage_ledger WHERE app_name = ?", appName).Scan(&maxLedgerSeq); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}
	var sqliteSeq int64
	err = tx.QueryRowContext(ctx, "SELECT seq FROM sqlite_sequence WHERE name = 'grape_usage_ledger'").Scan(&sqliteSeq)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return agent.Wrap(agent.ErrUsageStorage, "list usage", err)
	}
	highestKnown := max(prunedThrough, maxLedgerSeq, sqliteSeq)
	if afterSeq > highestKnown {
		return agent.Wrap(agent.ErrUsageCursorExpired, "list usage", errors.New("cursor exceeds current ledger sequence"))
	}
	return nil
}

func scanUsageRecord(rows *sql.Rows) (agent.UsageRecord, error) {
	var (
		rec         agent.UsageRecord
		origin      string
		recordedNs  int64
		modelStatus string
		cacheMode   string
		cacheRead   sql.NullInt64
		cacheWrite  sql.NullInt64
		reasoning   sql.NullInt64
	)
	if err := rows.Scan(
		&rec.Seq,
		&rec.AppName,
		&rec.Usage.CallID,
		&rec.UserID,
		&rec.SessionID,
		&rec.RunID,
		&rec.TaskID,
		&rec.AgentID,
		&rec.InvocationID,
		&rec.ParentInvocationID,
		&origin,
		&recordedNs,
		&rec.Usage.Source,
		&rec.Usage.ResponseID,
		&rec.Usage.Model,
		&modelStatus,
		&cacheMode,
		&rec.Usage.PromptTokens,
		&rec.Usage.CompletionTokens,
		&rec.Usage.TotalTokens,
		&cacheRead,
		&cacheWrite,
		&reasoning,
	); err != nil {
		return agent.UsageRecord{}, err
	}
	rec.Origin = agent.UsageOrigin(origin)
	rec.RecordedAt = time.Unix(0, recordedNs).UTC()
	rec.Usage.ModelStatus = agent.UsageModelStatus(modelStatus)
	rec.Usage.PromptCacheAccounting = agent.PromptCacheAccounting(cacheMode)
	if cacheRead.Valid {
		v := int(cacheRead.Int64)
		rec.Usage.CacheReadTokens = &v
	}
	if cacheWrite.Valid {
		v := int(cacheWrite.Int64)
		rec.Usage.CacheWriteTokens = &v
	}
	if reasoning.Valid {
		v := int(reasoning.Int64)
		rec.Usage.ReasoningTokens = &v
	}
	return rec, nil
}

func nullIntPtr(v *int) sql.NullInt64 {
	if v == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: int64(*v), Valid: true}
}

func usageCursorScope(appName string, opts agent.UsageQueryOptions) string {
	sum := sha256.Sum256([]byte(
		appName + "\x00" + opts.UserID + "\x00" + opts.SessionID + "\x00" + opts.RunID + "\x00" + opts.TaskID,
	))
	return hex.EncodeToString(sum[:8])
}

func encodeUsageCursor(appName string, opts agent.UsageQueryOptions, afterSeq int64) string {
	raw := fmt.Sprintf("%s:%s:%d", usageCursorVersion, usageCursorScope(appName, opts), afterSeq)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeUsageCursor(cursor, appName string, opts agent.UsageQueryOptions) (int64, bool, error) {
	if cursor == "" {
		return 0, false, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, false, agent.Invalid("cursor", errors.New("invalid usage page cursor"))
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 3 || parts[0] != usageCursorVersion || parts[1] != usageCursorScope(appName, opts) {
		return 0, false, agent.Invalid("cursor", errors.New("invalid usage page cursor"))
	}
	seq, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || seq <= 0 || strconv.FormatInt(seq, 10) != parts[2] {
		return 0, false, agent.Invalid("cursor", errors.New("invalid usage page cursor"))
	}
	return seq, true, nil
}
