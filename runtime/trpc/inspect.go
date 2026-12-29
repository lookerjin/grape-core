package trpcruntime

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/redact"
	native "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

const subagentSubBuffer = 32

type childApproval struct {
	id     string
	kind   string
	detail string
	path   string
}

type childCall struct {
	info            agent.SubagentCall
	cancel          context.CancelFunc
	seq             uint64
	pendingApproval *childApproval
	terminal        *agent.SubagentUpdate
	subs            []*subagentSub
}

type subagentSub struct {
	st    *runState
	call  *childCall
	invID string

	mu      sync.Mutex
	ch      chan agent.SubagentUpdate
	closed  bool
	dropped int
}

func (s *subagentSub) InvocationID() string { return s.invID }

func (s *subagentSub) Updates() <-chan agent.SubagentUpdate { return s.ch }

// Close unsubscribes this observer without cancelling the child invocation or
// parent run. Lock order matches broadcasts: st.mu -> s.mu.
func (s *subagentSub) Close() error {
	if s == nil {
		return nil
	}
	if s.st != nil {
		s.st.mu.Lock()
		if s.call != nil && len(s.call.subs) > 0 {
			s.call.subs = slices.DeleteFunc(s.call.subs, func(item *subagentSub) bool {
				return item == s
			})
			if len(s.call.subs) == 0 {
				s.call.subs = nil
			}
		}
		s.closeLocked()
		s.st.mu.Unlock()
		return nil
	}
	s.closeLocked()
	return nil
}

func (s *subagentSub) closeLocked() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for len(s.ch) > 0 {
		select {
		case <-s.ch:
		default:
			goto done
		}
	}
done:
	close(s.ch)
}

// deliver enqueues u without blocking the child or parent run.
// When the subscriber buffer is full, oldest non-terminal updates are evicted
// and counted in Dropped; the unique terminal update is always delivered and
// closes the channel immediately.
func (s *subagentSub) deliver(u agent.SubagentUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if u.Terminal() {
		if len(s.ch) == cap(s.ch) {
			select {
			case evicted := <-s.ch:
				s.dropped += 1 + evicted.Dropped
			default:
			}
		}
		if s.dropped > 0 {
			u.Dropped = s.dropped
			s.dropped = 0
		}
		s.ch <- u
		s.closed = true
		close(s.ch)
		return
	}
	if s.dropped > 0 {
		u.Dropped = s.dropped
	}
	select {
	case s.ch <- u:
		s.dropped = 0
	default:
		select {
		case evicted := <-s.ch:
			s.dropped += 1 + evicted.Dropped
		default:
		}
		u.Dropped = s.dropped
		select {
		case s.ch <- u:
			s.dropped = 0
		default:
			s.dropped++
		}
	}
}

func (st *runState) sanitize(s string) (string, bool) {
	if s == "" {
		return "", false
	}
	maxField := 8192
	var secrets []string
	if st != nil {
		if st.maxField > 0 {
			maxField = st.maxField
		}
		secrets = st.secrets
	}
	return redact.Truncate(redact.Text(s, secrets), maxField)
}

func (c *childCall) baseUpdateLocked(kind agent.SubagentUpdateKind) agent.SubagentUpdate {
	return agent.SubagentUpdate{
		InvocationID:       c.info.InvocationID,
		ParentInvocationID: c.info.ParentInvocationID,
		ToolCallID:         c.info.ToolCallID,
		AgentID:            c.info.AgentID,
		Model:              c.info.Model,
		Kind:               kind,
		Status:             c.info.Status,
		Sequence:           c.seq,
		Time:               time.Now().UTC(),
		Events:             c.info.Events,
		LastObject:         c.info.LastObject,
	}
}

func (c *childCall) broadcastLocked(u agent.SubagentUpdate) {
	for _, sub := range c.subs {
		sub.deliver(u)
	}
}

func (st *runState) noteChildApprovalRequested(invID, approvalID, kind, detail, path string) {
	if st == nil || invID == "" {
		return
	}
	safeDetail, _ := st.sanitize(detail)
	safePath, _ := st.sanitize(path)
	st.mu.Lock()
	defer st.mu.Unlock()
	call := st.children[invID]
	if call == nil || call.terminal != nil {
		return
	}
	call.pendingApproval = &childApproval{
		id:     approvalID,
		kind:   kind,
		detail: safeDetail,
		path:   safePath,
	}
	call.seq++
	u := call.baseUpdateLocked(agent.SubagentUpdateApprovalRequested)
	u.ApprovalID = approvalID
	u.ApprovalKind = kind
	u.ApprovalDetail = safeDetail
	u.ApprovalPath = safePath
	call.broadcastLocked(u)
}

func (st *runState) noteChildApprovalResolved(invID, approvalID, kind, detail, path string, allowed bool) {
	if st == nil || invID == "" {
		return
	}
	safeDetail, _ := st.sanitize(detail)
	safePath, _ := st.sanitize(path)
	st.mu.Lock()
	defer st.mu.Unlock()
	call := st.children[invID]
	if call == nil || call.terminal != nil {
		return
	}
	if call.pendingApproval != nil && call.pendingApproval.id == approvalID {
		call.pendingApproval = nil
	}
	call.seq++
	u := call.baseUpdateLocked(agent.SubagentUpdateApprovalResolved)
	u.ApprovalID = approvalID
	u.ApprovalKind = kind
	u.ApprovalDetail = safeDetail
	u.ApprovalPath = safePath
	ok := allowed
	u.ApprovalAllowed = &ok
	call.broadcastLocked(u)
}

func observedToolName(evt *event.Event) string {
	if evt == nil || evt.Response == nil || len(evt.Choices) == 0 {
		return ""
	}
	if evt.Object == model.ObjectTypeToolResponse {
		for _, ch := range evt.Choices {
			if ch.Message.ToolName != "" {
				return ch.Message.ToolName
			}
			if ch.Delta.ToolName != "" {
				return ch.Delta.ToolName
			}
		}
		return ""
	}
	for _, ch := range evt.Choices {
		if len(ch.Message.ToolCalls) > 0 && ch.Message.ToolCalls[0].Function.Name != "" {
			return ch.Message.ToolCalls[0].Function.Name
		}
		if len(ch.Delta.ToolCalls) > 0 && ch.Delta.ToolCalls[0].Function.Name != "" {
			return ch.Delta.ToolCalls[0].Function.Name
		}
	}
	return ""
}

type observedChild struct {
	native.Agent
	model string
}

// Observe the native output until closure, including when cancellation makes
// RunWithPlugins skip its AfterAgent callback. The AgentTool still owns execution.
func (a observedChild) Run(ctx context.Context, inv *native.Invocation) (<-chan *event.Event, error) {
	st := stateFrom(ctx)
	if st == nil {
		return a.Agent.Run(ctx, inv)
	}
	child, cancel := context.WithCancel(ctx)
	call := &childCall{cancel: cancel, info: agent.SubagentCall{InvocationID: inv.InvocationID, AgentID: a.Info().Name, Model: a.model, Status: "running"}}
	if m := inv.RunOptions.Model; m != nil {
		call.info.Model = m.Info().Name
	}
	if p := inv.GetParentInvocation(); p != nil {
		call.info.ParentInvocationID = p.InvocationID
	}
	if inv.ParentMetadata != nil {
		call.info.ToolCallID = inv.ParentMetadata.TriggerID
	}
	st.mu.Lock()
	if st.children == nil {
		st.children = map[string]*childCall{}
	}
	st.children[inv.InvocationID] = call
	st.mu.Unlock()
	finish := func(failed bool, resultText, errText string) {
		var kind agent.SubagentUpdateKind
		var safeResult, safeErr string
		var truncated bool
		switch {
		case child.Err() != nil:
			kind = agent.SubagentUpdateCancelled
			safeErr, truncated = st.sanitize(child.Err().Error())
		case failed:
			kind = agent.SubagentUpdateFailed
			safeErr, truncated = st.sanitize(errText)
		default:
			kind = agent.SubagentUpdateCompleted
			safeResult, truncated = st.sanitize(resultText)
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if call.terminal != nil {
			call.cancel = nil
			cancel()
			return
		}
		switch kind {
		case agent.SubagentUpdateCancelled:
			call.info.Status = "cancelled"
		case agent.SubagentUpdateFailed:
			call.info.Status = "failed"
		default:
			call.info.Status = "completed"
		}
		call.cancel = nil
		call.pendingApproval = nil
		call.seq++
		term := call.baseUpdateLocked(kind)
		term.Result = safeResult
		term.Error = safeErr
		term.Truncated = truncated
		call.terminal = &term
		subs := call.subs
		call.subs = nil
		for _, sub := range subs {
			sub.deliver(term)
		}
		cancel()
	}
	src, err := a.Agent.Run(child, inv)
	if err != nil {
		finish(true, "", err.Error())
		return nil, err
	}
	out := make(chan *event.Event)
	go func() {
		defer close(out)
		failed := false
		var errMsg string
		var finalText string
		var fallbackText strings.Builder
		for evt := range src {
			if evt != nil && evt.Response != nil {
				if evt.Done && evt.Error != nil {
					failed = true
					errMsg = evt.Error.Message
				}
				if !evt.IsPartial && evt.Error == nil && len(evt.Choices) > 0 {
					ch := evt.Choices[0]
					if ch.Message.Role == model.RoleAssistant && ch.Message.Content != "" {
						if len(ch.Message.ToolCalls) == 0 {
							finalText = ch.Message.Content
						} else {
							fallbackText.WriteString(ch.Message.Content)
						}
					}
				}
				toolName := observedToolName(evt)
				st.mu.Lock()
				call.info.Events++
				call.info.LastObject = evt.Object
				if call.terminal == nil {
					call.seq++
					u := call.baseUpdateLocked(agent.SubagentUpdateProgress)
					u.ToolName = toolName
					call.broadcastLocked(u)
				}
				st.mu.Unlock()
			}
			select {
			case out <- evt:
			case <-child.Done():
			}
		}
		if finalText == "" {
			finalText = fallbackText.String()
		}
		finish(failed, finalText, errMsg)
	}()
	return out, nil
}

func (h *runHandle) Subagents() []agent.SubagentCall {
	st := h.state
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]agent.SubagentCall, 0, len(st.children))
	for _, c := range st.children {
		out = append(out, c.info)
	}
	slices.SortFunc(out, func(a, b agent.SubagentCall) int { return cmp.Compare(a.InvocationID, b.InvocationID) })
	return out
}

func (h *runHandle) CancelSubagent(id string) error {
	st := h.state
	st.mu.Lock()
	defer st.mu.Unlock()
	c := st.children[id]
	if c == nil || c.cancel == nil {
		return fmt.Errorf("no active child invocation %q", id)
	}
	c.info.Status = "cancelling"
	if c.terminal == nil {
		c.seq++
		c.broadcastLocked(c.baseUpdateLocked(agent.SubagentUpdateCancelling))
	}
	c.cancel()
	return nil
}

// ObserveSubagent subscribes to bounded, redacted progress and the unique
// terminal update for one Core-built child invocation.
func (h *runHandle) ObserveSubagent(id string) (agent.SubagentSubscription, error) {
	if h == nil || h.state == nil || id == "" {
		return nil, agent.Wrap(agent.ErrSubagentNotFound, "observe_subagent", fmt.Errorf("unknown child invocation %q", id))
	}
	st := h.state
	st.mu.Lock()
	defer st.mu.Unlock()
	c := st.children[id]
	if c == nil {
		return nil, agent.Wrap(agent.ErrSubagentNotFound, "observe_subagent", fmt.Errorf("unknown child invocation %q", id))
	}
	if c.terminal != nil {
		ch := make(chan agent.SubagentUpdate, 1)
		ch <- *c.terminal
		close(ch)
		return &subagentSub{invID: id, ch: ch, closed: true}, nil
	}
	sub := &subagentSub{
		st:    st,
		call:  c,
		invID: id,
		ch:    make(chan agent.SubagentUpdate, subagentSubBuffer),
	}
	kind := agent.SubagentUpdateProgress
	if c.info.Status == "cancelling" {
		kind = agent.SubagentUpdateCancelling
	} else if c.pendingApproval != nil {
		kind = agent.SubagentUpdateApprovalRequested
	}
	snap := c.baseUpdateLocked(kind)
	if c.pendingApproval != nil {
		snap.ApprovalID = c.pendingApproval.id
		snap.ApprovalKind = c.pendingApproval.kind
		snap.ApprovalDetail = c.pendingApproval.detail
		snap.ApprovalPath = c.pendingApproval.path
	}
	sub.ch <- snap
	c.subs = append(c.subs, sub)
	return sub, nil
}

func (h *runHandle) ContextStatus() (agent.ContextStatus, bool) {
	st := h.state
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.projection, st.hasProjection
}

func (st *runState) noteProjection(ctx context.Context, m model.Info, req *model.Request) {
	if st == nil || req == nil {
		return
	}
	id, _ := invocationMeta(ctx)
	if id == "" || id != st.rootInvocation() {
		return
	}
	status := agent.ContextStatus{ConnectionID: st.connectionID, Model: m.Name, ContextWindow: m.ContextWindow, Messages: len(req.Messages), Tools: len(req.Tools), CompactionEnabled: st.compaction}
	if n, e := model.NewSimpleTokenCounter().CountTokensRange(ctx, req.Messages, 0, len(req.Messages)); e == nil {
		status.EstimatedMessageTokens = &n
	}
	for _, msg := range req.Messages {
		n := len(msg.Content)
		for _, p := range msg.ContentParts {
			if p.Text != nil {
				n += len(*p.Text)
			}
		}
		switch msg.Role {
		case model.RoleSystem:
			status.SystemBytes += n
		case model.RoleUser:
			status.UserBytes += n
		case model.RoleAssistant:
			status.AssistantBytes += n
		case model.RoleTool:
			status.ToolResultBytes += n
		}
	}
	st.mu.Lock()
	st.projection = status
	st.hasProjection = true
	st.mu.Unlock()
}

var _ agent.RunInspector = (*runHandle)(nil)
