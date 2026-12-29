package agent

import (
	"context"
	"time"
)

// SessionSummaryRequest triggers explicit on-demand summarization for one session.
// ModelName and ModelRef follow the same selection rules as RunRequest.
// KeepRecentTurns overrides the configured number of recent completed turns left
// unsummarized when non-nil; zero summarizes all completed turns.
type SessionSummaryRequest struct {
	UserID          string    `json:"user_id"`
	SessionID       string    `json:"session_id"`
	ModelName       string    `json:"model_name,omitempty"`
	ModelRef        *ModelRef `json:"model_ref,omitempty"`
	KeepRecentTurns *int      `json:"keep_recent_turns,omitempty"`
}

// SessionSummaryStatus classifies the outcome of an explicit summarization call.
type SessionSummaryStatus string

const (
	// SessionSummaryCreated means a new summary was generated and persisted.
	SessionSummaryCreated SessionSummaryStatus = "created"
	// SessionSummaryNoContent means there was no new completed conversation content
	// eligible to summarize after preserving recent turns and any prior boundary.
	SessionSummaryNoContent SessionSummaryStatus = "no_content"
)

// SessionSummaryResult describes the outcome of SummarizeSession.
// Usage carries provider token accounting from the summary model call when available.
type SessionSummaryResult struct {
	Status          SessionSummaryStatus `json:"status"`
	Summary         string               `json:"summary,omitempty"`
	Model           string               `json:"model,omitempty"`
	ConnectionID    string               `json:"connection_id,omitempty"`
	BoundaryEventID string               `json:"boundary_event_id,omitempty"`
	BoundaryTime    time.Time            `json:"boundary_time,omitempty"`
	Checkpoint      string               `json:"checkpoint,omitempty"`
	Usage           *Usage               `json:"usage,omitempty"`
}

// SessionSummarizer is an optional capability of a Runtime for explicit on-demand
// session summarization.
type SessionSummarizer interface {
	SummarizeSession(ctx context.Context, req SessionSummaryRequest) (SessionSummaryResult, error)
}
