package agent

import (
	"context"
	"errors"
	"time"
)

// UsageOrigin identifies the execution path that produced a persisted usage record.
type UsageOrigin string

const (
	UsageOriginForeground   UsageOrigin = "foreground"
	UsageOriginBackground   UsageOrigin = "background"
	UsageOriginNested       UsageOrigin = "nested"
	UsageOriginSideQuestion UsageOrigin = "side_question"
)

// UsageWriteState describes whether the most recent actual usage-ledger
// persistence attempt in the current Runtime instance succeeded or failed.
type UsageWriteState string

const (
	// UsageWriteHealthy indicates that no usage-ledger write failure is
	// currently active (either no write has failed yet, or a subsequent newly
	// inserted usage record succeeded after earlier failures). Callers must
	// still check FailedWrites / HasGaps() to detect earlier lost records in
	// this Runtime instance.
	UsageWriteHealthy UsageWriteState = "healthy"
	// UsageWriteFailing indicates that the most recent actual usage-ledger
	// write attempt failed and storage has not yet been confirmed writable by a
	// subsequent newly inserted usage record.
	UsageWriteFailing UsageWriteState = "failing"
)

// UsageWriteFailureCategory is a bounded, sanitized classification of the most
// recent usage-ledger write failure. Raw database error text, file paths, SQL
// fragments, and credentials are never stored here.
type UsageWriteFailureCategory string

const (
	UsageWriteFailureNone        UsageWriteFailureCategory = ""
	UsageWriteFailureUnavailable UsageWriteFailureCategory = "unavailable"
	UsageWriteFailureInvalid     UsageWriteFailureCategory = "invalid"
	UsageWriteFailureTimeout     UsageWriteFailureCategory = "timeout"
	UsageWriteFailureBusy        UsageWriteFailureCategory = "busy"
	UsageWriteFailureReadOnly    UsageWriteFailureCategory = "readonly"
	UsageWriteFailureFull        UsageWriteFailureCategory = "full"
	UsageWriteFailureIO          UsageWriteFailureCategory = "io"
	UsageWriteFailureCorrupt     UsageWriteFailureCategory = "corrupt"
	UsageWriteFailureConstraint  UsageWriteFailureCategory = "constraint"
	UsageWriteFailureAborted     UsageWriteFailureCategory = "aborted"
	UsageWriteFailureStorage     UsageWriteFailureCategory = "storage"
)

var (
	errUsageWriteUnavailable = errors.New(string(UsageWriteFailureUnavailable))
	errUsageWriteInvalid     = errors.New(string(UsageWriteFailureInvalid))
	errUsageWriteTimeout     = errors.New(string(UsageWriteFailureTimeout))
	errUsageWriteBusy        = errors.New(string(UsageWriteFailureBusy))
	errUsageWriteReadOnly    = errors.New(string(UsageWriteFailureReadOnly))
	errUsageWriteFull        = errors.New(string(UsageWriteFailureFull))
	errUsageWriteIO          = errors.New(string(UsageWriteFailureIO))
	errUsageWriteCorrupt     = errors.New(string(UsageWriteFailureCorrupt))
	errUsageWriteConstraint  = errors.New(string(UsageWriteFailureConstraint))
	errUsageWriteAborted     = errors.New(string(UsageWriteFailureAborted))
	errUsageWriteStorage     = errors.New(string(UsageWriteFailureStorage))
)

func usageWriteCategoryErr(cat UsageWriteFailureCategory) error {
	switch cat {
	case UsageWriteFailureUnavailable:
		return errUsageWriteUnavailable
	case UsageWriteFailureInvalid:
		return errUsageWriteInvalid
	case UsageWriteFailureTimeout:
		return errUsageWriteTimeout
	case UsageWriteFailureBusy:
		return errUsageWriteBusy
	case UsageWriteFailureReadOnly:
		return errUsageWriteReadOnly
	case UsageWriteFailureFull:
		return errUsageWriteFull
	case UsageWriteFailureIO:
		return errUsageWriteIO
	case UsageWriteFailureCorrupt:
		return errUsageWriteCorrupt
	case UsageWriteFailureConstraint:
		return errUsageWriteConstraint
	case UsageWriteFailureAborted:
		return errUsageWriteAborted
	default:
		return errUsageWriteStorage
	}
}

// UsageWriteStatus is a bounded, concurrency-safe snapshot of usage-ledger
// persistence health for the current Runtime instance.
//
// Scope and lifecycle: this state is in-memory only and scoped to the owning
// Runtime instance across all settled model-call write paths (foreground,
// background, nested subagents, and side questions). It is not persisted across
// Runtime restarts; a newly created Runtime starts with State ==
// UsageWriteHealthy and FailedWrites == 0 and cannot report write failures that
// occurred in an earlier process.
type UsageWriteStatus struct {
	State               UsageWriteState           `json:"state"`
	FailedWrites        uint64                    `json:"failed_writes"`
	ConsecutiveFailures uint64                    `json:"consecutive_failures"`
	LastFailureCategory UsageWriteFailureCategory `json:"last_failure_category,omitempty"`
	LastFailureAt       time.Time                 `json:"last_failure_at,omitempty"`
	LastSuccessAt       time.Time                 `json:"last_success_at,omitempty"`
}

// Healthy reports whether the latest actual usage write is healthy (no active
// write failure). A healthy status may still have historical gaps when
// HasGaps() is true.
func (s UsageWriteStatus) Healthy() bool {
	return s.State != UsageWriteFailing
}

// HasGaps reports whether one or more settled usage records failed to persist
// during the current Runtime instance's lifetime.
func (s UsageWriteStatus) HasGaps() bool {
	return s.FailedWrites > 0
}

// Err returns a bounded, sanitized error wrapping ErrUsageStorage when the
// latest actual write is currently failing (State == UsageWriteFailing), or nil
// once writes are healthy again. Use HasGaps() or LastFailureErr() to inspect
// earlier lost writes after recovery.
func (s UsageWriteStatus) Err() error {
	if s.State != UsageWriteFailing {
		return nil
	}
	return Wrap(ErrUsageStorage, "record usage", usageWriteCategoryErr(s.LastFailureCategory))
}

// LastFailureErr returns a bounded, sanitized error wrapping ErrUsageStorage
// whenever at least one write failure has been observed in this Runtime
// instance (including after subsequent write recovery), or nil if no write has
// failed.
func (s UsageWriteStatus) LastFailureErr() error {
	if s.FailedWrites == 0 && s.State != UsageWriteFailing {
		return nil
	}
	return Wrap(ErrUsageStorage, "record usage", usageWriteCategoryErr(s.LastFailureCategory))
}

// MaxUsagePageLimit bounds the maximum page size accepted by UsageLedger queries.
const MaxUsagePageLimit = 1000

// UsageRecord is one durably persisted model-call usage entry.
// It stores only metering and correlation metadata; it never stores prompts,
// model replies, tool arguments/results, or credentials.
type UsageRecord struct {
	Seq                int64       `json:"seq"`
	AppName            string      `json:"app_name"`
	UserID             string      `json:"user_id"`
	SessionID          string      `json:"session_id,omitempty"`
	RunID              string      `json:"run_id,omitempty"`
	TaskID             string      `json:"task_id,omitempty"`
	AgentID            string      `json:"agent_id,omitempty"`
	InvocationID       string      `json:"invocation_id,omitempty"`
	ParentInvocationID string      `json:"parent_invocation_id,omitempty"`
	Origin             UsageOrigin `json:"origin"`
	RecordedAt         time.Time   `json:"recorded_at"`
	Usage              Usage       `json:"usage"`
}

// UsageQueryOptions controls scoped incremental replay of persisted usage records.
// UserID is required to enforce tenant isolation within the runtime's AppName.
// Optional SessionID, RunID, and TaskID narrow the replay within that scope.
// Limit must be between 1 and MaxUsagePageLimit. Cursor is an opaque token from
// UsagePage.NextCursor; empty starts from the oldest retained matching record.
type UsageQueryOptions struct {
	UserID    string `json:"user_id"`
	SessionID string `json:"session_id,omitempty"`
	RunID     string `json:"run_id,omitempty"`
	TaskID    string `json:"task_id,omitempty"`
	Limit     int    `json:"limit"`
	Cursor    string `json:"cursor,omitempty"`
}

// UsagePage is one bounded page of UsageRecord values ordered by Seq ascending.
// When Records is non-empty, NextCursor anchors at the last record's Seq even
// when HasMore is false, allowing callers to poll incrementally for newer calls.
// When Records is empty and opts.Cursor was supplied, NextCursor echoes opts.Cursor.
type UsagePage struct {
	Records    []UsageRecord `json:"records"`
	NextCursor string        `json:"next_cursor,omitempty"`
	HasMore    bool          `json:"has_more"`
}

// UsageDeleteOptions selects persisted usage records to delete within a user
// scope in the runtime's AppName. UserID is required. Optional SessionID,
// RunID, TaskID, and Before narrow which records are removed.
type UsageDeleteOptions struct {
	UserID    string    `json:"user_id"`
	SessionID string    `json:"session_id,omitempty"`
	RunID     string    `json:"run_id,omitempty"`
	TaskID    string    `json:"task_id,omitempty"`
	Before    time.Time `json:"before,omitempty"`
}

// UsageLedger is an optional capability of a Runtime for durable model-call
// usage replay, retention pruning, explicit deletion, and bounded write-health
// status reporting. Queries are strictly read-only and never trigger model calls.
type UsageLedger interface {
	ListUsagePage(ctx context.Context, opts UsageQueryOptions) (UsagePage, error)
	PruneUsage(ctx context.Context, before time.Time) (int64, error)
	DeleteUsage(ctx context.Context, opts UsageDeleteOptions) (int64, error)
	UsageWriteStatus() UsageWriteStatus
}
