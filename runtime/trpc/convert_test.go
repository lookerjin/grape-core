package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

func TestConvertTextToolAndTerminal(t *testing.T) {
	c := newConverter("run", "sess", 32, []string{"sk-secret"})
	partial := &event.Event{
		Response: &model.Response{
			Object:    model.ObjectTypeChatCompletionChunk,
			IsPartial: true,
			Choices: []model.Choice{{
				Delta: model.Message{Content: "hel"},
			}},
		},
		Author:    "grape",
		RequestID: "run",
		Timestamp: time.Unix(10, 0).UTC(),
	}
	text := c.convert(partial)
	if len(text) != 1 || text[0].Kind != agent.EventTextDelta || text[0].Sequence != 1 {
		t.Fatalf("delta %#v", text)
	}
	final := &event.Event{
		Response: &model.Response{
			Object: model.ObjectTypeChatCompletion,
			Choices: []model.Choice{{
				Message: model.Message{
					Role:    model.RoleAssistant,
					Content: "hello sk-secret",
					ToolCalls: []model.ToolCall{{
						ID:   "c1",
						Type: "function",
						Function: model.FunctionDefinitionParam{
							Name:      "echo",
							Arguments: []byte(`{"text":"sk-secret"}`),
						},
					}},
				},
			}},
			Usage: &model.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7},
		},
		InvocationID: "inv",
		RequestID:    "run",
	}
	got := c.convert(final)
	if len(got) != 1 || got[0].Kind != agent.EventToolStart {
		t.Fatalf("tool %#v", got)
	}
	if got[0].Usage == nil || got[0].Usage.TotalTokens != 7 {
		t.Fatalf("usage %#v", got[0].Usage)
	}
	again := c.convert(final)
	if len(again) != 0 {
		t.Fatalf("duplicate tool call %#v", again)
	}
	toolEvt := &event.Event{
		Response: &model.Response{
			Object: model.ObjectTypeToolResponse,
			Choices: []model.Choice{{
				Message: model.Message{ToolName: "echo", ToolID: "c1", Content: "sk-secret-and-more-than-thirty-two-characters"},
			}},
		},
		RequestID: "run",
	}
	end := c.convert(toolEvt)
	if len(end) != 1 || end[0].Kind != agent.EventToolEnd {
		t.Fatalf("end %#v", end)
	}
	if string(end[0].Payload) == "" || contains(string(end[0].Payload), "sk-secret") {
		t.Fatalf("payload %s", end[0].Payload)
	}
	done := &event.Event{
		Response: &model.Response{
			Object: model.ObjectTypeRunnerCompletion,
			Done:   true,
		},
		RequestID: "run",
	}
	term := c.convert(done)
	if len(term) != 1 || !term[0].Terminal() || term[0].Kind != agent.EventCompleted {
		t.Fatalf("term %#v", term)
	}
	cancelled := &event.Event{
		Response:   &model.Response{Object: model.ObjectTypeRunnerCompletion, Done: true},
		RunOutcome: &event.RunOutcome{Status: event.RunOutcomeStatusCancelled},
		RequestID:  "run",
	}
	cancelEvt := c.convert(cancelled)
	if cancelEvt[0].Kind != agent.EventCancelled {
		t.Fatalf("cancel %#v", cancelEvt)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || (len(s) > 0 && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()))
}

func TestUsageDetailsPreserveUnknown(t *testing.T) {
	u := publicUsage(&model.Usage{TotalTokens: 111, PromptTokensDetails: model.PromptTokensDetails{CachedTokens: 12}, CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 3}})
	if u.Source != "provider" || *u.CacheReadTokens != 12 || *u.ReasoningTokens != 3 || u.CacheWriteTokens != nil {
		t.Fatal(u)
	}
}

func TestConvertToolOutcomesPreserveContentTruncationAndRedaction(t *testing.T) {
	c := newConverter("run", "sess", 24, []string{"sk-secret-token"})
	okFalse := false
	errTrue := true
	toolEvt := &event.Event{
		Response: &model.Response{
			Object: model.ObjectTypeToolResponse,
			Choices: []model.Choice{
				{Message: model.Message{Role: model.RoleTool, ToolName: "echo", ToolID: "c-ok", Content: "same"}},
				{Message: model.Message{Role: model.RoleTool, ToolName: "echo", ToolID: "c-empty", Content: ""}},
				{Message: model.Message{Role: model.RoleTool, ToolName: "echo", ToolID: "c-trunc", Content: "sk-secret-token-and-very-long-failure-payload"}},
				{Message: model.Message{Role: model.RoleTool, ToolName: "echo", ToolID: "c-trans", Content: "tool execution error: dial sk-secret-token failed"}},
				{Message: model.Message{Role: model.RoleTool, ToolName: "local", ToolID: "c-plain", Content: "same"}},
			},
		},
		RequestID: "run",
	}
	if err := event.SetExtension(toolEvt, toolOutcomesExtensionKey, map[string]toolOutcome{
		"c-ok":    {Status: agent.ToolStatusOK, IsError: &okFalse},
		"c-empty": {Status: agent.ToolStatusResultError, IsError: &errTrue, Error: mcpResultErrorMessage},
		"c-trunc": {Status: agent.ToolStatusResultError, IsError: &errTrue, Error: mcpResultErrorMessage},
		"c-trans": {Status: agent.ToolStatusTransportError, Error: "dial sk-secret-token failed"},
	}); err != nil {
		t.Fatal(err)
	}
	got := c.convert(toolEvt)
	if len(got) != 5 {
		t.Fatalf("expected 5 tool_end events, got %d", len(got))
	}
	byID := map[string]agent.ToolPayload{}
	for _, ev := range got {
		if ev.Kind != agent.EventToolEnd {
			t.Fatalf("unexpected kind %s", ev.Kind)
		}
		var body agent.ToolPayload
		if err := json.Unmarshal(ev.Payload, &body); err != nil {
			t.Fatal(err)
		}
		if ev.ToolCallID != body.CallID {
			t.Fatalf("tool_call_id mismatch: %q vs %q", ev.ToolCallID, body.CallID)
		}
		byID[body.CallID] = body
	}
	if p := byID["c-ok"]; p.Status != agent.ToolStatusOK || p.IsError == nil || *p.IsError || p.Error != "" || string(p.Result) != `"same"` {
		t.Fatalf("c-ok: %+v", p)
	}
	if p := byID["c-empty"]; p.Status != agent.ToolStatusResultError || p.IsError == nil || !*p.IsError || p.Error == "" || string(p.Result) != `""` {
		t.Fatalf("c-empty: %+v", p)
	}
	if p := byID["c-trunc"]; p.Status != agent.ToolStatusResultError || p.IsError == nil || !*p.IsError || p.Error == "" || !p.Truncated || contains(string(p.Result), "sk-secret-token") {
		t.Fatalf("c-trunc: %+v", p)
	}
	if p := byID["c-trans"]; p.Status != agent.ToolStatusTransportError || p.IsError != nil || p.Error == "" || contains(p.Error, "sk-secret-token") || contains(string(p.Result), "sk-secret-token") {
		t.Fatalf("c-trans: %+v", p)
	}
	if p := byID["c-plain"]; p.Status != "" || p.IsError != nil || p.Error != "" || string(p.Result) != `"same"` {
		t.Fatalf("c-plain: %+v", p)
	}
}

type usageSum struct {
	count      int
	prompt     int
	completion int
	total      int
	cacheRead  int
	cacheWrite int
	reasoning  int
}

func sumUsage(events []agent.Event) usageSum {
	var s usageSum
	for _, evt := range events {
		if evt.Usage == nil {
			continue
		}
		s.count++
		s.prompt += evt.Usage.PromptTokens
		s.completion += evt.Usage.CompletionTokens
		s.total += evt.Usage.TotalTokens
		if evt.Usage.CacheReadTokens != nil {
			s.cacheRead += *evt.Usage.CacheReadTokens
		}
		if evt.Usage.CacheWriteTokens != nil {
			s.cacheWrite += *evt.Usage.CacheWriteTokens
		}
		if evt.Usage.ReasoningTokens != nil {
			s.reasoning += *evt.Usage.ReasoningTokens
		}
	}
	return s
}

func assertEventStreamInvariants(t *testing.T, events []agent.Event, wantTools int, wantTerminal agent.EventKind) {
	t.Helper()
	if len(events) == 0 {
		t.Fatal("empty event stream")
	}
	var prevSeq uint64
	terminals := 0
	starts := map[string]int{}
	ends := map[string]int{}
	for i, evt := range events {
		if evt.Sequence <= prevSeq {
			t.Fatalf("event %d sequence %d not strictly greater than %d", i, evt.Sequence, prevSeq)
		}
		prevSeq = evt.Sequence
		if evt.Terminal() {
			terminals++
		}
		switch evt.Kind {
		case agent.EventToolStart:
			var body agent.ToolPayload
			if err := json.Unmarshal(evt.Payload, &body); err != nil {
				t.Fatalf("tool_start payload: %v", err)
			}
			if evt.ToolCallID == "" || body.CallID != evt.ToolCallID {
				t.Fatalf("tool_start call id mismatch: evt=%q payload=%q", evt.ToolCallID, body.CallID)
			}
			starts[evt.ToolCallID]++
		case agent.EventToolEnd:
			var body agent.ToolPayload
			if err := json.Unmarshal(evt.Payload, &body); err != nil {
				t.Fatalf("tool_end payload: %v", err)
			}
			if evt.ToolCallID == "" || body.CallID != evt.ToolCallID {
				t.Fatalf("tool_end call id mismatch: evt=%q payload=%q", evt.ToolCallID, body.CallID)
			}
			if starts[evt.ToolCallID] == 0 {
				t.Fatalf("tool_end for %q arrived before tool_start", evt.ToolCallID)
			}
			ends[evt.ToolCallID]++
		}
	}
	if terminals != 1 || events[len(events)-1].Kind != wantTerminal {
		t.Fatalf("terminals=%d last=%s want=%s", terminals, events[len(events)-1].Kind, wantTerminal)
	}
	if len(starts) != wantTools || len(ends) != wantTools {
		t.Fatalf("tool pairs starts=%v ends=%v want=%d", starts, ends, wantTools)
	}
	for id, n := range starts {
		if n != 1 || ends[id] != 1 {
			t.Fatalf("tool id %q starts=%d ends=%d", id, n, ends[id])
		}
	}
}

func makeListFileCalls(n int) []model.ToolCall {
	calls := make([]model.ToolCall, 0, n)
	for i := 1; i <= n; i++ {
		calls = append(calls, model.ToolCall{
			ID:   fmt.Sprintf("call-%d", i),
			Type: "function",
			Function: model.FunctionDefinitionParam{
				Name:      "list_file",
				Arguments: []byte(`{}`),
			},
		})
	}
	return calls
}

func makeToolResponseEvents(n int) []*event.Event {
	out := make([]*event.Event, 0, n)
	for i := 1; i <= n; i++ {
		out = append(out, &event.Event{
			Response: &model.Response{
				Object: model.ObjectTypeToolResponse,
				Choices: []model.Choice{{
					Message: model.Message{
						Role:     model.RoleTool,
						ToolID:   fmt.Sprintf("call-%d", i),
						ToolName: "list_file",
						Content:  `["a.txt"]`,
					},
				}},
			},
			Author:    "grape",
			RequestID: "run",
		})
	}
	return out
}

func TestConvertUsageAttributionTable(t *testing.T) {
	runnerDone := &event.Event{
		Response:  &model.Response{Object: model.ObjectTypeRunnerCompletion, Done: true},
		Author:    "grape",
		RequestID: "run",
	}

	cases := []struct {
		name      string
		events    []*event.Event
		wantTools int
		wantTexts int
		wantRaws  int
		want      usageSum
	}{
		{
			name: "one_tool_77_then_77",
			events: append(append([]*event.Event{{
				Response: &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(1)},
					}},
					Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
				},
				Author: "grape", RequestID: "run",
			}}, makeToolResponseEvents(1)...), &event.Event{
				Response: &model.Response{
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}},
					Usage:   &model.Usage{PromptTokens: 60, CompletionTokens: 17, TotalTokens: 77},
				},
				Author: "grape", RequestID: "run",
			}, runnerDone),
			wantTools: 1,
			wantTexts: 1,
			want:      usageSum{count: 2, prompt: 110, completion: 44, total: 154},
		},
		{
			name: "two_tools_77_then_77",
			events: append(append([]*event.Event{{
				Response: &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
					}},
					Usage: &model.Usage{
						PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
						PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 10, CacheCreationTokens: 5},
						CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 4},
					},
				},
				Author: "grape", RequestID: "run",
			}}, makeToolResponseEvents(2)...), &event.Event{
				Response: &model.Response{
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}},
					Usage: &model.Usage{
						PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
						PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 10, CacheCreationTokens: 5},
						CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 4},
					},
				},
				Author: "grape", RequestID: "run",
			}, runnerDone),
			wantTools: 2,
			wantTexts: 1,
			want:      usageSum{count: 2, prompt: 100, completion: 54, total: 154, cacheRead: 20, cacheWrite: 10, reasoning: 8},
		},
		{
			name: "three_tools_77_then_41",
			events: append(append([]*event.Event{{
				Response: &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(3)},
					}},
					Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
				},
				Author: "grape", RequestID: "run",
			}}, makeToolResponseEvents(3)...), &event.Event{
				Response: &model.Response{
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}},
					Usage:   &model.Usage{PromptTokens: 30, CompletionTokens: 11, TotalTokens: 41},
				},
				Author: "grape", RequestID: "run",
			}, runnerDone),
			wantTools: 3,
			wantTexts: 1,
			want:      usageSum{count: 2, prompt: 80, completion: 38, total: 118},
		},
		{
			name: "mixed_text_and_tools_same_choice",
			events: append(append([]*event.Event{{
				Response: &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{
							Role:      model.RoleAssistant,
							Content:   "checking workspace files",
							ToolCalls: makeListFileCalls(2),
						},
					}},
					Usage: &model.Usage{PromptTokens: 40, CompletionTokens: 20, TotalTokens: 60},
				},
				Author: "grape", RequestID: "run",
			}}, makeToolResponseEvents(2)...), runnerDone),
			wantTools: 2,
			want:      usageSum{count: 1, prompt: 40, completion: 20, total: 60},
		},
		{
			name: "mixed_text_and_tools_emits_both_kinds_usage_once",
			events: append(append([]*event.Event{{
				Response: &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{
						{Message: model.Message{Role: model.RoleAssistant, Content: "checking workspace files"}},
						{Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)}},
					},
					Usage: &model.Usage{PromptTokens: 40, CompletionTokens: 20, TotalTokens: 60},
				},
				Author: "grape", RequestID: "run",
			}}, makeToolResponseEvents(2)...), runnerDone),
			wantTools: 2,
			wantTexts: 1,
			want:      usageSum{count: 1, prompt: 40, completion: 20, total: 60},
		},
		{
			name: "pure_usage_response_no_visible_text",
			events: []*event.Event{
				{
					Response: &model.Response{
						Object: model.ObjectTypeChatCompletion,
						Usage:  &model.Usage{PromptTokens: 12, CompletionTokens: 8, TotalTokens: 20},
					},
					Author: "grape", RequestID: "run",
				},
				{
					Response: &model.Response{
						Object: model.ObjectTypeChatCompletion,
						Choices: []model.Choice{{
							Message: model.Message{Role: model.RoleAssistant, ReasoningContent: "silent thought"},
						}},
						Usage: &model.Usage{PromptTokens: 12, CompletionTokens: 8, TotalTokens: 20},
					},
					Author: "grape", RequestID: "run",
				},
				runnerDone,
			},
			wantTools: 0,
			wantRaws:  2,
			want:      usageSum{count: 2, prompt: 24, completion: 16, total: 40},
		},
		{
			name: "streaming_partial_usage_ignored_final_counted_once",
			events: []*event.Event{
				{
					Response: &model.Response{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Content: "he"}}},
						Usage:     &model.Usage{PromptTokens: 10, CompletionTokens: 2, TotalTokens: 12},
					},
					Author: "grape", RequestID: "run",
				},
				{
					Response: &model.Response{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Content: "llo"}}},
						Usage:     &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
					},
					Author: "grape", RequestID: "run",
				},
				{
					Response: &model.Response{
						Object:  model.ObjectTypeChatCompletion,
						Choices: []model.Choice{{Message: model.NewAssistantMessage("hello")}},
						Usage:   &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
					},
					Author: "grape", RequestID: "run",
				},
				runnerDone,
			},
			wantTools: 0,
			wantTexts: 1,
			want:      usageSum{count: 1, prompt: 10, completion: 5, total: 15},
		},
		{
			name: "streaming_tool_calls_then_final_usage_only_once",
			events: append(append([]*event.Event{
				{
					Response: &model.Response{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices: []model.Choice{{
							Delta: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
						}},
					},
					Author: "grape", RequestID: "run",
				},
				{
					Response: &model.Response{
						Object: model.ObjectTypeChatCompletion,
						Choices: []model.Choice{{
							Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
						}},
						Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
					},
					Author: "grape", RequestID: "run",
				},
			}, makeToolResponseEvents(2)...), runnerDone),
			wantTools: 2,
			wantRaws:  1,
			want:      usageSum{count: 1, prompt: 50, completion: 27, total: 77},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newConverter("run", "sess", 4096, nil)
			var out []agent.Event
			for _, evt := range tc.events {
				out = append(out, c.convert(evt)...)
			}
			assertEventStreamInvariants(t, out, tc.wantTools, agent.EventCompleted)
			texts, raws := 0, 0
			for _, evt := range out {
				if evt.Kind == agent.EventText {
					texts++
				}
				if evt.Kind == agent.EventRaw {
					raws++
				}
			}
			if texts != tc.wantTexts || raws != tc.wantRaws {
				t.Fatalf("texts=%d want=%d raws=%d want=%d", texts, tc.wantTexts, raws, tc.wantRaws)
			}
			got := sumUsage(out)
			if got != tc.want {
				t.Fatalf("usage got %+v want %+v", got, tc.want)
			}
		})
	}
}

func TestRuntimeStartUsageNonStreamingMultiToolTable(t *testing.T) {
	cases := []struct {
		name       string
		firstUsage *model.Usage
		finalUsage *model.Usage
		toolCount  int
		want       usageSum
	}{
		{
			name:       "1_tool_77_and_77",
			firstUsage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
			finalUsage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
			toolCount:  1,
			want:       usageSum{count: 2, prompt: 100, completion: 54, total: 154},
		},
		{
			name: "2_tools_77_and_77_with_details",
			firstUsage: &model.Usage{
				PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
				PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 12, CacheCreationTokens: 6},
				CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 5},
			},
			finalUsage: &model.Usage{
				PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
				PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 12, CacheCreationTokens: 6},
				CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 5},
			},
			toolCount: 2,
			want:      usageSum{count: 2, prompt: 100, completion: 54, total: 154, cacheRead: 24, cacheWrite: 12, reasoning: 10},
		},
		{
			name:       "3_tools_77_and_41",
			firstUsage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
			finalUsage: &model.Usage{PromptTokens: 30, CompletionTokens: 11, TotalTokens: 41},
			toolCount:  3,
			want:       usageSum{count: 2, prompt: 80, completion: 38, total: 118},
		},
		{
			name:       "unknown_usage_stays_nil",
			firstUsage: nil,
			finalUsage: &model.Usage{},
			toolCount:  2,
			want:       usageSum{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := quietConfig(t)
			cfg.Model.Generation.Stream = boolPtr(false)
			ws := t.TempDir()
			cfg.Workspace.Root = ws
			var call atomic.Int32
			mdl := mockmodel.New("usage-nonstream", func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if call.Add(1) == 1 {
					return &model.Response{
						Object: model.ObjectTypeChatCompletion,
						Choices: []model.Choice{{
							Message: model.Message{
								Role:      model.RoleAssistant,
								ToolCalls: makeListFileCalls(tc.toolCount),
							},
						}},
						Usage: tc.firstUsage,
					}, nil
				}
				return &model.Response{
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("listed")}},
					Usage:   tc.finalUsage,
				}, nil
			})
			rt := newTestRuntime(t, mdl, cfg)
			defer rt.Close()
			h, err := rt.Start(context.Background(), agent.RunRequest{
				UserID:    "u",
				SessionID: tc.name,
				Workspace: ws,
				Message:   "list files",
			})
			if err != nil {
				t.Fatal(err)
			}
			events := collect(t, h)
			assertEventStreamInvariants(t, events, tc.toolCount, agent.EventCompleted)
			got := sumUsage(events)
			if got != tc.want {
				t.Fatalf("usage got %+v want %+v", got, tc.want)
			}
			if tc.want.cacheRead == 0 && tc.want.cacheWrite == 0 && tc.want.reasoning == 0 {
				for _, evt := range events {
					if evt.Usage == nil {
						continue
					}
					if evt.Usage.CacheReadTokens != nil || evt.Usage.CacheWriteTokens != nil || evt.Usage.ReasoningTokens != nil {
						t.Fatalf("unknown usage detail became known: %+v", evt.Usage)
					}
				}
			}
		})
	}
}

type scriptedStreamModel struct {
	name   string
	rounds [][]*model.Response
	idx    atomic.Int32
}

func (m *scriptedStreamModel) Info() model.Info { return model.Info{Name: m.name} }

func (m *scriptedStreamModel) GenerateContent(ctx context.Context, req *model.Request) (<-chan *model.Response, error) {
	i := int(m.idx.Add(1)) - 1
	ch := make(chan *model.Response, 8)
	go func() {
		defer close(ch)
		if i >= len(m.rounds) {
			return
		}
		for _, r := range m.rounds[i] {
			cp := *r
			ch <- &cp
		}
	}()
	return ch, nil
}

func TestRuntimeStartUsageStreamingStructuredAndToolError(t *testing.T) {
	t.Run("streaming_final_usage_and_adjacent_identical", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(true)
		ws := t.TempDir()
		cfg.Workspace.Root = ws
		mdl := &scriptedStreamModel{
			name: "stream-usage",
			rounds: [][]*model.Response{
				{
					{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "checking"}}},
						Usage:     &model.Usage{PromptTokens: 10, CompletionTokens: 3, TotalTokens: 13},
					},
					{
						Object: model.ObjectTypeChatCompletion,
						Done:   false,
						Choices: []model.Choice{{
							Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
						}},
						Usage: &model.Usage{
							PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
							PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 11, CacheCreationTokens: 7},
							CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 3},
						},
					},
				},
				{
					{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "al"}}},
						Usage:     &model.Usage{PromptTokens: 50, CompletionTokens: 10, TotalTokens: 60},
					},
					{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "l done"}}},
					},
					{
						Object:  model.ObjectTypeChatCompletion,
						Done:    true,
						Choices: []model.Choice{{Message: model.NewAssistantMessage("all done")}},
						Usage: &model.Usage{
							PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
							PromptTokensDetails:     model.PromptTokensDetails{CacheReadTokens: 11, CacheCreationTokens: 7},
							CompletionTokensDetails: model.CompletionTokensDetails{ReasoningTokens: 3},
						},
					},
				},
			},
		}
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "stream-same", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 2, agent.EventCompleted)
		want := usageSum{count: 2, prompt: 100, completion: 54, total: 154, cacheRead: 22, cacheWrite: 14, reasoning: 6}
		if got := sumUsage(events); got != want {
			t.Fatalf("usage got %+v want %+v", got, want)
		}
	})

	t.Run("structured_output_with_multi_tool", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(false)
		ws := t.TempDir()
		cfg.Workspace.Root = ws
		var call atomic.Int32
		mdl := mockmodel.New("structured-usage", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if call.Add(1) == 1 {
				return &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
					}},
					Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
				}, nil
			}
			return &model.Response{
				Object:  model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{Message: model.NewAssistantMessage(`{"ok":true}`)}},
				Usage:   &model.Usage{PromptTokens: 30, CompletionTokens: 11, TotalTokens: 41},
			}, nil
		})
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "structured-usage", Workspace: ws, Message: "report",
			Output: &agent.OutputSchema{
				Name:   "status",
				Strict: true,
				Schema: json.RawMessage(`{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}},"additionalProperties":false}`),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 2, agent.EventCompleted)
		structured := 0
		for _, evt := range events {
			if evt.Kind == agent.EventStructured {
				structured++
			}
		}
		if structured != 1 {
			t.Fatalf("structured events = %d, want 1", structured)
		}
		want := usageSum{count: 2, prompt: 80, completion: 38, total: 118}
		if got := sumUsage(events); got != want {
			t.Fatalf("usage got %+v want %+v", got, want)
		}
	})

	t.Run("tool_error_path_with_multi_tool", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(false)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = false
		failTool := function.NewFunctionTool(func(ctx context.Context, in struct{}) (string, error) {
			return "", errors.New("boom")
		}, function.WithName("fail_tool"), function.WithDescription("fails"))
		var call atomic.Int32
		mdl := mockmodel.New("tool-err-usage", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if call.Add(1) == 1 {
				return &model.Response{
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{
							Role: model.RoleAssistant,
							ToolCalls: []model.ToolCall{
								{ID: "err-1", Type: "function", Function: model.FunctionDefinitionParam{Name: "fail_tool", Arguments: []byte(`{}`)}},
								{ID: "err-2", Type: "function", Function: model.FunctionDefinitionParam{Name: "fail_tool", Arguments: []byte(`{}`)}},
							},
						},
					}},
					Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
				}, nil
			}
			return &model.Response{
				Object:  model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{Message: model.NewAssistantMessage("recovered")}},
				Usage:   &model.Usage{PromptTokens: 30, CompletionTokens: 11, TotalTokens: 41},
			}, nil
		})
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir(), Tools: []tool.Tool{failTool}})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "tool-err-usage", Message: "try",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 2, agent.EventCompleted)
		want := usageSum{count: 2, prompt: 80, completion: 38, total: 118}
		if got := sumUsage(events); got != want {
			t.Fatalf("usage got %+v want %+v", got, want)
		}
	})

	t.Run("plain_text_non_streaming", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(false)
		mdl := mockmodel.New("plain-text", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			return &model.Response{
				Object:  model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{Message: model.NewAssistantMessage("hello")}},
				Usage:   &model.Usage{PromptTokens: 15, CompletionTokens: 5, TotalTokens: 20},
			}, nil
		})
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "plain-text", Message: "hi",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 0, agent.EventCompleted)
		want := usageSum{count: 1, prompt: 15, completion: 5, total: 20}
		if got := sumUsage(events); got != want {
			t.Fatalf("usage got %+v want %+v", got, want)
		}
	})

	t.Run("streaming_pure_usage_final_response", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(true)
		mdl := &scriptedStreamModel{
			name: "stream-pure-usage",
			rounds: [][]*model.Response{
				{
					{
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "hi"}}},
					},
					{
						Object:    model.ObjectTypeChatCompletion,
						IsPartial: false,
						Done:      true,
						Usage:     &model.Usage{PromptTokens: 12, CompletionTokens: 8, TotalTokens: 20},
					},
				},
			},
		}
		rt, err := New(Options{Config: &cfg, Model: mdl, DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "stream-pure-usage", Message: "hi",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 0, agent.EventCompleted)
		want := usageSum{count: 1, prompt: 12, completion: 8, total: 20}
		if got := sumUsage(events); got != want {
			t.Fatalf("usage got %+v want %+v", got, want)
		}
	})
}
