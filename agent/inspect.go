package agent

import (
	"errors"
	"time"
)

// ErrSubagentNotFound reports that no child invocation with the requested ID
// exists on this run handle.
var ErrSubagentNotFound = errors.New("subagent invocation not found")

// RunInspector is an optional capability of a live RunHandle.
type RunInspector interface {
	Subagents() []SubagentCall
	CancelSubagent(invocationID string) error
	ObserveSubagent(invocationID string) (SubagentSubscription, error)
	ContextStatus() (ContextStatus, bool)
}

// SubagentCall describes the lifetime of one Core-built child invocation.
type SubagentCall struct {
	InvocationID, ParentInvocationID, ToolCallID, AgentID, Model, Status string
	Events                                                               int
	LastObject                                                           string
}

// SubagentUpdateKind classifies one observation update for a child invocation.
type SubagentUpdateKind string

const (
	SubagentUpdateProgress          SubagentUpdateKind = "progress"
	SubagentUpdateApprovalRequested SubagentUpdateKind = "approval_requested"
	SubagentUpdateApprovalResolved  SubagentUpdateKind = "approval_resolved"
	SubagentUpdateCancelling        SubagentUpdateKind = "cancelling"
	SubagentUpdateCompleted         SubagentUpdateKind = "completed"
	SubagentUpdateFailed            SubagentUpdateKind = "failed"
	SubagentUpdateCancelled         SubagentUpdateKind = "cancelled"
)

// SubagentUpdate is one bounded, redacted progress or terminal observation for
// a single Core-built child invocation.
//
// Progress updates carry structured lifecycle metadata (status, event count,
// last framework object, tool name, or approval metadata) and omit raw
// assistant text deltas, tool arguments, and tool outputs. Terminal updates
// carry the redacted, size-bounded Result (on completed) or Error (on failed
// or cancelled).
type SubagentUpdate struct {
	InvocationID       string             `json:"invocation_id"`
	ParentInvocationID string             `json:"parent_invocation_id,omitempty"`
	ToolCallID         string             `json:"tool_call_id,omitempty"`
	AgentID            string             `json:"agent_id"`
	Model              string             `json:"model,omitempty"`
	Kind               SubagentUpdateKind `json:"kind"`
	Status             string             `json:"status"`
	Sequence           uint64             `json:"sequence"`
	Time               time.Time          `json:"time"`
	Events             int                `json:"events"`
	LastObject         string             `json:"last_object,omitempty"`
	ToolName           string             `json:"tool_name,omitempty"`
	ApprovalID         string             `json:"approval_id,omitempty"`
	ApprovalKind       string             `json:"approval_kind,omitempty"`
	ApprovalDetail     string             `json:"approval_detail,omitempty"`
	ApprovalPath       string             `json:"approval_path,omitempty"`
	ApprovalAllowed    *bool              `json:"approval_allowed,omitempty"`
	Result             string             `json:"result,omitempty"`
	Error              string             `json:"error,omitempty"`
	Truncated          bool               `json:"truncated,omitempty"`
	Dropped            int                `json:"dropped,omitempty"`
}

// Terminal reports whether u is the final update for the child invocation.
func (u SubagentUpdate) Terminal() bool {
	switch u.Kind {
	case SubagentUpdateCompleted, SubagentUpdateFailed, SubagentUpdateCancelled:
		return true
	default:
		return false
	}
}

// SubagentSubscription delivers incremental progress and a single terminal
// update for one child invocation.
//
// Updates closes immediately after the unique terminal update is delivered, or
// when Close is called. Close unsubscribes this observer only and never cancels
// the child invocation or the parent run. Close is safe to call more than once.
type SubagentSubscription interface {
	InvocationID() string
	Updates() <-chan SubagentUpdate
	Close() error
}

// ContextStatus measures the last root request after native history projection.
// Byte counts cover message text and text parts; attachments and tool schemas are excluded.
type ContextStatus struct {
	// EstimatedMessageTokens is a local rune-based estimate, excluding tool schemas and binary payloads.
	EstimatedMessageTokens                                  *int `json:"estimated_message_tokens,omitempty"`
	ConnectionID                                            string
	Model                                                   string
	ContextWindow, Messages, Tools                          int
	SystemBytes, UserBytes, AssistantBytes, ToolResultBytes int
	CompactionEnabled                                       bool
}
