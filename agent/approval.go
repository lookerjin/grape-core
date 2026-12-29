package agent

import "context"

// MaxApprovalPreviewBytes caps each preview text field (Before, After, and
// Diff) delivered in [FileChangePreview]. Full version digests and byte counts
// are still computed from complete file images up to 1 MiB.
const MaxApprovalPreviewBytes = 64 << 10

// FileChangeAction values classify one managed file write preview.
const (
	FileChangeCreate      = "create"
	FileChangeOverwrite   = "overwrite"
	FileChangeReplace     = "replace"
	FileChangeNoop        = "noop"
	FileChangeUnavailable = "unavailable"
)

// FileChangePreview describes one managed file write (save_file or
// replace_content) computed against the observed file version at approval
// time. Execution verifies the same target and before-version before
// modifying the workspace. Preview content is delivered only to the Decider
// and is not emitted in permission events or diagnostic journals.
type FileChangePreview struct {
	Tool         string `json:"tool"`
	Root         string `json:"root,omitempty"`
	Path         string `json:"path,omitempty"`
	TargetPath   string `json:"target_path,omitempty"`
	Action       string `json:"action"`
	Previewable  bool   `json:"previewable"`
	Reason       string `json:"reason,omitempty"`
	BeforeExists bool   `json:"before_exists"`
	BeforeDigest string `json:"before_digest,omitempty"`
	AfterDigest  string `json:"after_digest,omitempty"`
	BeforeBytes  int    `json:"before_bytes,omitempty"`
	AfterBytes   int    `json:"after_bytes,omitempty"`
	Before       string `json:"before,omitempty"`
	After        string `json:"after,omitempty"`
	Diff         string `json:"diff,omitempty"`
	Truncated    bool   `json:"truncated,omitempty"`
}

// ApprovalRequest asks a product to allow or deny one side effect.
// The SDK never reads stdin. The product supplies a Decider.
type ApprovalRequest struct {
	AgentID      string             `json:"agent_id,omitempty"`
	InvocationID string             `json:"invocation_id,omitempty"`
	ToolName     string             `json:"tool_name,omitempty"`
	ToolCallID   string             `json:"tool_call_id,omitempty"`
	ID           string             `json:"id"`
	RunID        string             `json:"run_id"`
	SessionID    string             `json:"session_id"`
	Kind         string             `json:"kind"`
	Detail       string             `json:"detail,omitempty"`
	Path         string             `json:"path,omitempty"`
	FileChange   *FileChangePreview `json:"file_change,omitempty"`
}

// Decision is the product's answer to an ApprovalRequest.
type Decision struct {
	ID     string `json:"id"`
	Allow  bool   `json:"allow"`
	Reason string `json:"reason,omitempty"`
}

// Decider resolves an approval. A nil Decider denies every request that
// requires approval.
type Decider interface {
	Decide(ctx context.Context, req ApprovalRequest) (Decision, error)
}

// DeciderFunc adapts a function to Decider.
type DeciderFunc func(context.Context, ApprovalRequest) (Decision, error)

// Decide implements Decider.
func (f DeciderFunc) Decide(ctx context.Context, req ApprovalRequest) (Decision, error) {
	return f(ctx, req)
}
