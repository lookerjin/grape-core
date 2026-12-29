package agent

import (
	"context"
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
// usage replay, retention pruning, explicit deletion, and write-error reporting.
// Queries are strictly read-only and never trigger model calls.
type UsageLedger interface {
	ListUsagePage(ctx context.Context, opts UsageQueryOptions) (UsagePage, error)
	PruneUsage(ctx context.Context, before time.Time) (int64, error)
	DeleteUsage(ctx context.Context, opts UsageDeleteOptions) (int64, error)
	UsageWriteErr() error
}
