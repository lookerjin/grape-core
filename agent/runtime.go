package agent

import (
	"context"
	"errors"
	"time"
)

// Mode selects how a run is assembled. Default is a single agent loop.
type Mode string

const (
	ModeDefault Mode = "default"
	ModePlan    Mode = "plan"
	ModeGoal    Mode = "goal"
)

// Permission is the workspace execution policy requested by the caller.
const (
	PermissionReadOnly         = "read_only"
	PermissionWorkspaceWrite   = "workspace_write"
	PermissionDangerFullAccess = "danger_full_access"
)

// ReasoningOptions selects one provider-native control for this turn. Zero uses provider defaults.
type ReasoningOptions struct {
	Effort       string `json:"effort,omitempty"`
	BudgetTokens int    `json:"budget_tokens,omitempty"`
}

// RunRequest starts one turn. UserID and SessionID identify the session.
// RunID is assigned by the runtime and is not part of the request.
type RunRequest struct {
	Reasoning *ReasoningOptions `json:"reasoning,omitempty"`
	ModelRef  *ModelRef         `json:"model_ref,omitempty"`
	// Permission may narrow the runtime ceiling. RequireApproval adds an approval gate.
	Permission      string        `json:"permission,omitempty"`
	RequireApproval bool          `json:"require_approval,omitempty"`
	ModelName       string        `json:"model_name,omitempty"`
	Attachments     []Attachment  `json:"attachments,omitempty"`
	Output          *OutputSchema `json:"output,omitempty"`
	UserID          string        `json:"user_id"`
	SessionID       string        `json:"session_id"`
	Workspace       string        `json:"workspace,omitempty"`
	Message         string        `json:"message"`
	Mode            Mode          `json:"mode,omitempty"`
	AgentID         string        `json:"agent_id,omitempty"`
}

// RunHandle is the handle for an in-flight run.
//
// A consumer that reads Events until it closes sees exactly one terminal
// event. Close, or the hold and idle deadlines, may close Events without
// that event. Status reports execution and stream delivery separately. Wait
// blocks until execution produces a terminal RunStatus or ctx is done. Cancel
// aborts the run. The context passed to Runtime.Start bounds the run.
// Implementations must not detach the run onto context.Background.
type RunHandle interface {
	ID() string
	Events() <-chan Event
	// Status reports the run result. It is pending until the run stops.
	// Close can leave status pending with delivery abandoned until the runner stops.
	Status() RunStatus
	// Wait blocks until execution produces a terminal RunStatus or ctx is done.
	// Run failure and cancellation are reported in RunStatus with a nil error;
	// a non-nil error comes only from ctx and does not affect the run or other
	// waiters. Already-settled handles return immediately. Wait does not
	// guarantee that Events has delivered the terminal event or that all
	// runtime resources have been released.
	Wait(ctx context.Context) (RunStatus, error)
	Cancel() error
	// Close releases the event pump. It is safe to call more than once.
	Close() error
	// Enqueue inserts a user message at the next tool boundary when the
	// underlying runner supports steering.
	Enqueue(message string) error
}

// Runtime starts runs and releases resources it owns.
type Runtime interface {
	Start(ctx context.Context, req RunRequest) (RunHandle, error)
	Close() error
}

// SessionInfo is a framework-free description of a stored session.
type SessionInfo struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	AppName   string    `json:"app_name,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// MaxSessionPageLimit bounds the maximum page size accepted by
// SessionPageLister methods.
const MaxSessionPageLimit = 1000

// SessionListOptions controls bounded session metadata pagination.
// Limit must be between 1 and MaxSessionPageLimit. Cursor is an opaque token
// returned by a previous SessionPage.NextCursor; empty starts from the first
// page.
type SessionListOptions struct {
	Limit  int    `json:"limit"`
	Cursor string `json:"cursor,omitempty"`
}

// SessionPage is one bounded page of session metadata ordered by updated_at
// descending, then session ID descending.
type SessionPage struct {
	Sessions   []SessionInfo `json:"sessions"`
	NextCursor string        `json:"next_cursor,omitempty"`
	HasMore    bool          `json:"has_more"`
}

// SessionPageLister is an optional read-only capability of a Runtime for
// bounded paginated session metadata listing.
type SessionPageLister interface {
	ListSessionsPage(ctx context.Context, userID string, opts SessionListOptions) (SessionPage, error)
	ListForegroundSessionsPage(ctx context.Context, userID string, opts SessionListOptions) (SessionPage, error)
}

// SessionRelease names the session to unlock and whether a tool may still
// be running. AcceptConcurrentTools is not safe recovery: the next run can
// overlap a tool or child that has not finished.
type SessionRelease struct {
	// RunID, when supplied, must match the owner of the draining session.
	RunID                 string
	UserID                string
	AcceptConcurrentTools bool
}

// ErrTaskNotOwned means the task has no active handle on the requested host.
var ErrTaskNotOwned = errors.New("task is no longer active here or is owned by another process")

// ErrTaskNotFound reports that no task exists in the caller's app and user scope.
var ErrTaskNotFound = errors.New("task not found")

// ErrTaskActive reports that a task is still running and cannot be retried yet.
var ErrTaskActive = errors.New("task is still active")

// ErrTaskRetryConflict reports that a retry request ID was already used for a
// different source task or different retry parameters in the same scope.
var ErrTaskRetryConflict = errors.New("task retry conflict")

// ErrTaskInputUnavailable reports that a task's original input cannot be
// verified or reconstructed (for example, it was not persisted before failure,
// its session or event was deleted or rewound, an attachment is invalid, or
// its owning model connection is no longer in scope).
var ErrTaskInputUnavailable = errors.New("task input unavailable")

// TaskInterrupted is the error stored when a task was still running at
// process restart. Compare this value; do not match the text by hand.
const TaskInterrupted = "interrupted by previous runtime restart"

// Task is a background task whose lifetime is owned by a TaskHost, not by
// the caller context that requested it.
type Task struct {
	AppName      string    `json:"app_name,omitempty"`
	ID           string    `json:"id"`
	SessionID    string    `json:"session_id"`
	UserID       string    `json:"user_id"`
	Status       string    `json:"status"`
	RunID        string    `json:"run_id,omitempty"`
	InputEventID string    `json:"input_event_id,omitempty"`
	RetryOf      string    `json:"retry_of,omitempty"`
	RetryKey     string    `json:"retry_key,omitempty"`
	Error        string    `json:"error,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// TaskRetryRequest requests one explicit, idempotent retry of a non-active
// background task. RequestID deduplicates retry submissions within the same
// app and user scope; reusing RequestID for a different TaskID or different
// retry parameters returns ErrTaskRetryConflict. Submission idempotency does
// not guarantee external side effects execute only once.
type TaskRetryRequest struct {
	UserID          string            `json:"user_id"`
	TaskID          string            `json:"task_id"`
	RequestID       string            `json:"request_id"`
	Permission      string            `json:"permission,omitempty"`
	RequireApproval bool              `json:"require_approval,omitempty"`
	ModelRef        *ModelRef         `json:"model_ref,omitempty"`
	ModelName       string            `json:"model_name,omitempty"`
	Reasoning       *ReasoningOptions `json:"reasoning,omitempty"`
}

// TaskRetryResult reports the outcome of an explicit idempotent retry.
// Deduplicated is true when an earlier submission with the same scope and
// RequestID had already created Task.
type TaskRetryResult struct {
	Task         Task `json:"task"`
	Deduplicated bool `json:"deduplicated"`
}

// TaskInput is the verified original request submitted for a background task.
// Attachments carry scoped references to the original persisted user event
// rather than duplicating bytes; callers read attachment bytes or provider file
// IDs via ReadAttachment. Past tool approvals are never recorded or carried
// forward.
type TaskInput struct {
	AppName         string            `json:"app_name,omitempty"`
	TaskID          string            `json:"task_id"`
	RunID           string            `json:"run_id,omitempty"`
	InputEventID    string            `json:"input_event_id"`
	UserID          string            `json:"user_id"`
	SessionID       string            `json:"session_id"`
	Workspace       string            `json:"workspace,omitempty"`
	Message         string            `json:"message"`
	Attachments     []AttachmentInfo  `json:"attachments,omitempty"`
	Mode            Mode              `json:"mode,omitempty"`
	AgentID         string            `json:"agent_id,omitempty"`
	ModelRef        *ModelRef         `json:"model_ref,omitempty"`
	ModelName       string            `json:"model_name,omitempty"`
	Reasoning       *ReasoningOptions `json:"reasoning,omitempty"`
	Output          *OutputSchema     `json:"output,omitempty"`
	Permission      string            `json:"permission,omitempty"`
	RequireApproval bool              `json:"require_approval,omitempty"`
}

// SessionHistoryReader is an optional read-only capability of a Runtime.
// eventLimit bounds the number of recent persisted events before projection.
// Zero uses the session service's configured limit.
type SessionHistoryReader interface {
	SessionHistory(ctx context.Context, userID, sessionID string, eventLimit int) ([]HistoryMessage, error)
}

// HistoryDirection selects the traversal direction for paginated session history.
type HistoryDirection string

const (
	// HistoryDirectionBefore reads events older than the cursor/anchor, or the
	// newest page when neither Cursor nor AnchorEventID is set.
	HistoryDirectionBefore HistoryDirection = "before"
	// HistoryDirectionAfter reads events newer than the cursor/anchor, or the
	// oldest page when neither Cursor nor AnchorEventID is set.
	HistoryDirectionAfter HistoryDirection = "after"
)

// MaxHistoryPageLimit bounds the maximum persisted-event page size accepted by
// SessionHistoryPager methods.
const MaxHistoryPageLimit = 1000

// HistoryPageOptions controls bounded bidirectional session history reading.
// Limit bounds the number of persisted events read for one page (1 to
// MaxHistoryPageLimit); each persisted event may project to zero, one, or
// multiple HistoryMessage values. Direction defaults to HistoryDirectionBefore
// when empty. Specify at most one of Cursor or AnchorEventID.
type HistoryPageOptions struct {
	Direction     HistoryDirection `json:"direction,omitempty"`
	Limit         int              `json:"limit"`
	Cursor        string           `json:"cursor,omitempty"`
	AnchorEventID string           `json:"anchor_event_id,omitempty"`
}

// HistoryPage is one bounded page of projected session history in chronological
// order (oldest to newest within the page).
type HistoryPage struct {
	Messages     []HistoryMessage `json:"messages"`
	BeforeCursor string           `json:"before_cursor,omitempty"`
	AfterCursor  string           `json:"after_cursor,omitempty"`
	HasBefore    bool             `json:"has_before"`
	HasAfter     bool             `json:"has_after"`
}

// SessionHistoryPager is an optional read-only capability of a Runtime for
// bounded bidirectional session history traversal.
type SessionHistoryPager interface {
	SessionHistoryPage(ctx context.Context, userID, sessionID string, opts HistoryPageOptions) (HistoryPage, error)
}

// MaxSessionSearchLimit bounds the maximum results returned per search page.
const MaxSessionSearchLimit = 100

// MaxSessionSearchQueryBytes bounds the raw search query length in bytes.
const MaxSessionSearchQueryBytes = 1024

// MaxSessionSearchSnippetBytes bounds the redacted match snippet length in bytes.
const MaxSessionSearchSnippetBytes = 256

// SessionSearchOptions controls scoped full-text search across persisted user
// and assistant message text. Limit defaults to 20 when zero and must not
// exceed MaxSessionSearchLimit. SessionID optionally restricts search to one
// session. Cursor continues from a previous SessionSearchPage.NextCursor.
type SessionSearchOptions struct {
	Query     string `json:"query"`
	SessionID string `json:"session_id,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
}

// SessionSearchMatch identifies one matched public user or assistant message
// with its session ID, stable event anchor, and bounded redacted snippet.
type SessionSearchMatch struct {
	SessionID string    `json:"session_id"`
	EventID   string    `json:"event_id"`
	Choice    int       `json:"choice,omitempty"`
	Role      string    `json:"role"`
	Author    string    `json:"author,omitempty"`
	Time      time.Time `json:"time,omitempty"`
	Snippet   string    `json:"snippet"`
}

// SessionSearchPage is one bounded page of session search matches ordered by
// persisted event time descending, then persisted event row ID descending.
type SessionSearchPage struct {
	Matches    []SessionSearchMatch `json:"matches"`
	NextCursor string               `json:"next_cursor,omitempty"`
	HasMore    bool                 `json:"has_more"`
}

// SessionSearcher is an optional read-only capability of a Runtime for scoped
// full-text search over persisted public user and assistant text.
type SessionSearcher interface {
	SearchSessions(ctx context.Context, userID string, opts SessionSearchOptions) (SessionSearchPage, error)
}

// HistoryMessage is a persisted conversation message in chronological order.
type HistoryMessage struct {
	Attachments []AttachmentInfo  `json:"attachments,omitempty"`
	EventID     string            `json:"event_id"`
	Time        time.Time         `json:"time"`
	Author      string            `json:"author,omitempty"`
	Role        string            `json:"role"`
	Text        string            `json:"text,omitempty"`
	ToolID      string            `json:"tool_id,omitempty"`
	ToolName    string            `json:"tool_name,omitempty"`
	ToolStatus  string            `json:"tool_status,omitempty"`
	ToolIsError *bool             `json:"tool_is_error,omitempty"`
	ToolError   string            `json:"tool_error,omitempty"`
	ToolCalls   []HistoryToolCall `json:"tool_calls,omitempty"`
}

type HistoryToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments,omitempty"`
}

// ModelInfo describes a configured model and the request features its adapter exposes.
type ModelInfo struct {
	ReasoningEffortSupport, ThinkingBudgetSupport string
	Name, Provider                                string
	ContextWindow                                 int
	KnownAdapter, Multipart, JSONSchema           bool
}

// ModelRef identifies a model on one specific connection.
type ModelRef struct {
	ConnectionID string `json:"connection_id"`
	ModelID      string `json:"model_id"`
}

// SessionBaselineID identifies the persisted state before a new session's first turn.
// Pass it to the existing fork, preview and rewind APIs like a completed Run ID.
const SessionBaselineID = "baseline"

// TurnCheckpoint identifies a conversation boundary. Baseline is not a completed Run.
// Forks carry their source.
type TurnCheckpoint struct {
	Baseline      bool   `json:"baseline,omitempty"`
	RunID         string `json:"run_id"`
	ParentSession string `json:"parent_session,omitempty"`
	ParentRun     string `json:"parent_run,omitempty"`
}

// SideAnswer is independent of the main Run and its accounting.
type SideAnswer struct {
	Checkpoint string
	Text       string
	Usage      *Usage
}

// FileChangeStatus values report the persisted execution outcome of one
// managed file write recorded in a Run.
const (
	FileChangeStatusApplied  = "applied"
	FileChangeStatusFailed   = "failed"
	FileChangeStatusPending  = "pending"
	FileChangeStatusRestored = "restored"
)

// RunFileChange describes one recorded managed file write (save_file or
// replace_content) within a Run, in execution order. Legacy records written
// before after-image capture have HasAfter false and an empty Source.
type RunFileChange struct {
	Sequence     int64  `json:"sequence"`
	RunID        string `json:"run_id"`
	Root         string `json:"root"`
	Path         string `json:"path"`
	Source       string `json:"source,omitempty"`
	BeforeDigest string `json:"before_digest"`
	AfterDigest  string `json:"after_digest"`
	Status       string `json:"status"`
	HasAfter     bool   `json:"has_after"`
}

// RunFileChanges is the read-only list of managed file writes recorded for one Run.
type RunFileChanges struct {
	RunID         string          `json:"run_id"`
	TrackingScope []string        `json:"tracking_scope"`
	Changes       []RunFileChange `json:"changes,omitempty"`
}

// FileRestorePlan is bound to the session, checkpoint, change history and observed file versions.
type FileRestorePlan struct {
	Digest string
	// TrackingScope names the write sources represented by this plan.
	TrackingScope []string
	Files         []FileRestoreItem
}
type FileRestoreItem struct{ Root, Path, Expected, Actual, Target, Conflict, Action string }

// BackupInfo identifies a durably prepared backup and its last confirmed state.
type BackupInfo struct{ Root, Path, Status string }

// RecoveryRecord stores the independent result of a context or workspace recovery attempt.
type RecoveryRecord struct {
	ID, RunID, Kind, Status, Detail string
	CreatedAt                       time.Time
}

// RecoveryLimits describes fixed storage bounds. Session byte caps count encoded database blobs.
type RecoveryLimits struct{ FileBytes, SessionChangeBytes, SessionBackupBytes int }
