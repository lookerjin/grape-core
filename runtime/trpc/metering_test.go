package trpcruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/agent/llmagent"
	"trpc.group/trpc-go/trpc-agent-go/model"
	agenttool "trpc.group/trpc-go/trpc-agent-go/tool/agent"
)

func collectUsageEvents(events []agent.Event) []agent.Event {
	var out []agent.Event
	for _, ev := range events {
		if ev.Usage != nil {
			out = append(out, ev)
		}
	}
	return out
}

func TestMeteringIdentityStreamingAndProviderIDEdgeCases(t *testing.T) {
	t.Run("same_tokens_omitted_provider_id_distinct_call_ids", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(false)
		ws := t.TempDir()
		cfg.Workspace.Root = ws
		var call atomic.Int32
		mdl := mockmodel.New("selected-route", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if call.Add(1) == 1 {
				return &model.Response{
					ID:     "",
					Model:  "",
					Object: model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{
						Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
					}},
					Usage: &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
				}, nil
			}
			return &model.Response{
				ID:      "",
				Model:   "",
				Object:  model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}},
				Usage:   &model.Usage{PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77},
			}, nil
		})
		rt := newTestRuntime(t, mdl, cfg)
		defer rt.Close()
		h, err := rt.Start(context.Background(), agent.RunRequest{
			UserID: "u", SessionID: "omitted-id", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 2, agent.EventCompleted)
		usages := collectUsageEvents(events)
		if len(usages) != 2 {
			t.Fatalf("usage events = %d, want 2", len(usages))
		}
		c1, c2 := usages[0].Usage, usages[1].Usage
		if c1.CallID == "" || c2.CallID == "" || c1.CallID == c2.CallID {
			t.Fatalf("expected distinct non-empty call IDs: %q vs %q", c1.CallID, c2.CallID)
		}
		if c1.ResponseID != "" || c2.ResponseID != "" {
			t.Fatalf("synthetic response ID leaked: %q, %q", c1.ResponseID, c2.ResponseID)
		}
		if c1.Model != "" || c1.ModelStatus != agent.UsageModelUnknown || c2.Model != "" || c2.ModelStatus != agent.UsageModelUnknown {
			t.Fatalf("expected unknown model, got %+v and %+v", c1, c2)
		}
		if c1.PromptCacheAccounting != agent.PromptCacheAccountingUnknown || c2.PromptCacheAccounting != agent.PromptCacheAccountingUnknown {
			t.Fatalf("expected unknown cache accounting, got %+v and %+v", c1, c2)
		}
		// Both tool_start events from call 1 share c1.CallID; tool_end and completed have no ModelCallID.
		for _, ev := range events {
			switch ev.Kind {
			case agent.EventToolStart:
				if ev.ModelCallID != c1.CallID {
					t.Fatalf("tool_start ModelCallID=%q want %q", ev.ModelCallID, c1.CallID)
				}
			case agent.EventText:
				if ev.ModelCallID != c2.CallID {
					t.Fatalf("text ModelCallID=%q want %q", ev.ModelCallID, c2.CallID)
				}
			case agent.EventToolEnd, agent.EventCompleted:
				if ev.ModelCallID != "" {
					t.Fatalf("non-model event %s got ModelCallID=%q", ev.Kind, ev.ModelCallID)
				}
			}
		}
	})

	t.Run("reused_provider_id_and_streaming_chunks_correlation", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Model.Generation.Stream = boolPtr(true)
		ws := t.TempDir()
		cfg.Workspace.Root = ws
		mdl := &scriptedStreamModel{
			name: "selected-alias",
			rounds: [][]*model.Response{
				{
					{
						ID:        "reused-provider-id",
						Model:     "resolved-v1",
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "step 1"}}},
					},
					{
						// Simulates Gemini Accumulator.BuildResponse omitting ID on final response
						// after chunks reported it.
						ID:     "",
						Model:  "resolved-v1",
						Object: model.ObjectTypeChatCompletion,
						Done:   false,
						Choices: []model.Choice{{
							Message: model.Message{Role: model.RoleAssistant, ToolCalls: makeListFileCalls(2)},
						}},
						Usage: &model.Usage{
							PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
							PromptTokensDetails:   model.PromptTokensDetails{CachedTokens: 10},
							PromptCacheAccounting: model.PromptCacheAccountingInclusive,
						},
					},
				},
				{
					{
						ID:        "reused-provider-id",
						Model:     "resolved-v2",
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "al"}}},
					},
					{
						ID:        "reused-provider-id",
						Model:     "resolved-v2",
						Object:    model.ObjectTypeChatCompletionChunk,
						IsPartial: true,
						Choices:   []model.Choice{{Delta: model.Message{Role: model.RoleAssistant, Content: "l done"}}},
					},
					{
						ID:      "reused-provider-id",
						Model:   "resolved-v2",
						Object:  model.ObjectTypeChatCompletion,
						Done:    true,
						Choices: []model.Choice{{Message: model.NewAssistantMessage("all done")}},
						Usage: &model.Usage{
							PromptTokens: 50, CompletionTokens: 27, TotalTokens: 77,
							PromptTokensDetails:   model.PromptTokensDetails{CacheReadTokens: 10},
							PromptCacheAccounting: model.PromptCacheAccountingExclusive,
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
			UserID: "u", SessionID: "stream-reused-id", Workspace: ws, Message: "go",
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		assertEventStreamInvariants(t, events, 2, agent.EventCompleted)
		usages := collectUsageEvents(events)
		if len(usages) != 2 {
			t.Fatalf("usage events = %d, want 2", len(usages))
		}
		u1, u2 := usages[0].Usage, usages[1].Usage
		if u1.CallID == "" || u2.CallID == "" || u1.CallID == u2.CallID {
			t.Fatalf("expected distinct call IDs: %q vs %q", u1.CallID, u2.CallID)
		}
		if u1.ResponseID != "reused-provider-id" || u2.ResponseID != "reused-provider-id" {
			t.Fatalf("response IDs = %q, %q", u1.ResponseID, u2.ResponseID)
		}
		if u1.Model != "resolved-v1" || u1.ModelStatus != agent.UsageModelReported || u1.PromptCacheAccounting != agent.PromptCacheAccountingInclusive {
			t.Fatalf("u1 = %+v", u1)
		}
		if u2.Model != "resolved-v2" || u2.ModelStatus != agent.UsageModelReported || u2.PromptCacheAccounting != agent.PromptCacheAccountingExclusive {
			t.Fatalf("u2 = %+v", u2)
		}
		// Verify streaming deltas share the same ModelCallID as their settled response.
		var call1Deltas, call2Deltas int
		for _, ev := range events {
			if ev.Kind == agent.EventTextDelta {
				if ev.Usage != nil {
					t.Fatalf("partial delta should not carry settled usage: %+v", ev.Usage)
				}
				switch ev.ModelCallID {
				case u1.CallID:
					call1Deltas++
				case u2.CallID:
					call2Deltas++
				default:
					t.Fatalf("delta ModelCallID=%q did not match call1=%q or call2=%q", ev.ModelCallID, u1.CallID, u2.CallID)
				}
			}
		}
		if call1Deltas == 0 || call2Deltas != 2 {
			t.Fatalf("expected deltas per call (call1=%d, call2=%d)", call1Deltas, call2Deltas)
		}
	})
}

func TestMeteringReturnedModelAndCacheAccountingAcrossProviders(t *testing.T) {
	ctx := context.Background()

	t.Run("chat_completions_reported_and_unknown_model", func(t *testing.T) {
		for _, stream := range []bool{false, true} {
			name := "non_stream"
			if stream {
				name = "stream"
			}
			t.Run(name, func(t *testing.T) {
				var reqNum atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := reqNum.Add(1)
					if n == 1 {
						// Returned model differs from selected "gpt-4o-alias"; inclusive cache details present.
						usageJSON := `{"prompt_tokens":65,"completion_tokens":12,"total_tokens":77,"prompt_tokens_details":{"cached_tokens":7,"cache_write_tokens":11}}`
						if stream {
							w.Header().Set("Content-Type", "text/event-stream")
							fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"gpt-4o-2024-08-06\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n")
							fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"gpt-4o-2024-08-06\",\"choices\":[],\"usage\":%s}\n\n", usageJSON)
							fmt.Fprint(w, "data: [DONE]\n\n")
							return
						}
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprintf(w, `{"id":"chatcmpl-1","object":"chat.completion","created":1700000000,"model":"gpt-4o-2024-08-06","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":%s}`, usageJSON)
						return
					}
					// Provider omits model & cache details -> ModelStatus=unknown, PromptCacheAccounting=unknown, details=nil.
					usageJSON := `{"prompt_tokens":20,"completion_tokens":5,"total_tokens":25}`
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(w, "data: {\"id\":\"\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n")
						fmt.Fprintf(w, "data: {\"id\":\"\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"choices\":[],\"usage\":%s}\n\n", usageJSON)
						fmt.Fprint(w, "data: [DONE]\n\n")
						return
					}
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprintf(w, `{"id":"","object":"chat.completion","created":1700000000,"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":%s}`, usageJSON)
				}))
				defer server.Close()

				dir := t.TempDir()
				reg, err := infra.Open(infra.Options{
					Scope:             infra.Scope{App: "meter-chat", User: "user"},
					Database:          filepath.Join(dir, "models.db"),
					Store:             &infra.MemoryStore{},
					AllowLoopbackHTTP: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer reg.Close()

				cfg := config.Default()
				cfg.Model.Generation.Stream = boolPtr(stream)
				rt, err := New(Options{AppName: "meter-chat", Config: &cfg, DataDir: dir, ModelRegistry: reg})
				if err != nil {
					t.Fatal(err)
				}
				defer rt.Close()

				conn, err := reg.AddKey(ctx, infra.Provider{ID: "fixture", Protocol: infra.Chat, Endpoint: server.URL}, "chat", "sk-secret-chat-1234")
				if err != nil {
					t.Fatal(err)
				}
				ref := &agent.ModelRef{ConnectionID: conn.ID, ModelID: "gpt-4o-alias"}

				h1, err := rt.Start(ctx, agent.RunRequest{UserID: "user", SessionID: "s1", Message: "first", ModelRef: ref})
				if err != nil {
					t.Fatal(err)
				}
				u1 := collectUsageEvents(collect(t, h1))
				if len(u1) != 1 {
					t.Fatalf("turn 1 usages = %d", len(u1))
				}
				got1 := u1[0].Usage
				if got1.CallID == "" || got1.ResponseID != "chatcmpl-1" || got1.Model != "gpt-4o-2024-08-06" || got1.ModelStatus != agent.UsageModelReported {
					t.Fatalf("turn 1 identity/model = %+v", got1)
				}
				if got1.PromptCacheAccounting != agent.PromptCacheAccountingInclusive {
					t.Fatalf("turn 1 accounting = %q, want inclusive", got1.PromptCacheAccounting)
				}
				if got1.CacheReadTokens == nil || *got1.CacheReadTokens != 7 || got1.CacheWriteTokens == nil || *got1.CacheWriteTokens != 11 || got1.ReasoningTokens != nil {
					t.Fatalf("turn 1 details = %+v", got1)
				}

				h2, err := rt.Start(ctx, agent.RunRequest{UserID: "user", SessionID: "s2", Message: "second", ModelRef: ref})
				if err != nil {
					t.Fatal(err)
				}
				u2 := collectUsageEvents(collect(t, h2))
				if len(u2) != 1 {
					t.Fatalf("turn 2 usages = %d", len(u2))
				}
				got2 := u2[0].Usage
				if got2.CallID == "" || got2.CallID == got1.CallID || got2.ResponseID != "" {
					t.Fatalf("turn 2 IDs = %+v", got2)
				}
				if got2.Model != "" || got2.ModelStatus != agent.UsageModelUnknown {
					t.Fatalf("turn 2 model must be unknown, not selected route: %+v", got2)
				}
				if got2.PromptCacheAccounting != agent.PromptCacheAccountingUnknown {
					t.Fatalf("turn 2 accounting = %q, want unknown", got2.PromptCacheAccounting)
				}
				if got2.CacheReadTokens != nil || got2.CacheWriteTokens != nil || got2.ReasoningTokens != nil {
					t.Fatalf("unreported details fabricated as non-nil: %+v", got2)
				}
			})
		}
	})

	t.Run("anthropic_messages_exclusive_cache_and_returned_model", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id":"msg_01abc",
				"type":"message",
				"role":"assistant",
				"model":"claude-sonnet-4-20250514",
				"content":[{"type":"text","text":"hello from claude"}],
				"stop_reason":"end_turn",
				"usage":{
					"input_tokens":50,
					"output_tokens":20,
					"cache_read_input_tokens":40,
					"cache_creation_input_tokens":15
				}
			}`))
		}))
		defer server.Close()

		dir := t.TempDir()
		reg, err := infra.Open(infra.Options{
			Scope:             infra.Scope{App: "meter-anth", User: "user"},
			Database:          filepath.Join(dir, "models.db"),
			Store:             &infra.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reg.Close()

		cfg := config.Default()
		cfg.Model.Generation.Stream = boolPtr(false)
		rt, err := New(Options{AppName: "meter-anth", Config: &cfg, DataDir: dir, ModelRegistry: reg})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		conn, err := reg.AddKey(ctx, infra.Provider{ID: "anth", Protocol: infra.Messages, Endpoint: server.URL}, "anth", "sk-ant-secret-1234")
		if err != nil {
			t.Fatal(err)
		}
		h, err := rt.Start(ctx, agent.RunRequest{
			UserID:    "user",
			SessionID: "s-anth",
			Message:   "hi",
			ModelRef:  &agent.ModelRef{ConnectionID: conn.ID, ModelID: "claude-sonnet-alias"},
		})
		if err != nil {
			t.Fatal(err)
		}
		usages := collectUsageEvents(collect(t, h))
		if len(usages) != 1 {
			t.Fatalf("usages = %d, want 1", len(usages))
		}
		got := usages[0].Usage
		if got.CallID == "" || got.ResponseID != "msg_01abc" {
			t.Fatalf("identity = %+v", got)
		}
		if got.Model != "claude-sonnet-4-20250514" || got.ModelStatus != agent.UsageModelReported {
			t.Fatalf("model = %+v", got)
		}
		if got.PromptCacheAccounting != agent.PromptCacheAccountingExclusive {
			t.Fatalf("accounting = %q, want exclusive", got.PromptCacheAccounting)
		}
		if got.CacheReadTokens == nil || *got.CacheReadTokens != 40 || got.CacheWriteTokens == nil || *got.CacheWriteTokens != 15 || got.ReasoningTokens != nil {
			t.Fatalf("details = %+v", got)
		}
	})

	t.Run("responses_api_uses_verifiable_wire_model_not_selected_route", func(t *testing.T) {
		for _, stream := range []bool{false, true} {
			name := "non_stream"
			if stream {
				name = "stream"
			}
			t.Run(name, func(t *testing.T) {
				var reqNum atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := reqNum.Add(1)
					if n == 1 {
						body := `{"id":"resp_real_1","object":"response","created_at":1700000000,"status":"completed","model":"gpt-5-2026-01-01","output":[{"type":"message","id":"msg_1","status":"completed","role":"assistant","content":[{"type":"output_text","text":"resolved","annotations":[]}]}],"usage":{"input_tokens":60,"output_tokens":15,"total_tokens":75,"input_tokens_details":{"cached_tokens":12},"output_tokens_details":{"reasoning_tokens":5}}}`
						if stream {
							w.Header().Set("Content-Type", "text/event-stream")
							fmt.Fprintf(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_real_1\",\"model\":\"gpt-5-2026-01-01\",\"status\":\"in_progress\"}}\n\n")
							fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"resolved\"}\n\n")
							fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", body)
							return
						}
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(body))
						return
					}
					// Omit model and cache details completely: must report ModelStatus=unknown, NOT "gpt-5-selected".
					body := `{"id":"resp_real_2","object":"response","created_at":1700000000,"status":"completed","output":[{"type":"message","id":"msg_2","status":"completed","role":"assistant","content":[{"type":"output_text","text":"unknown model","annotations":[]}]}],"usage":{"input_tokens":30,"output_tokens":10,"total_tokens":40}}`
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"unknown model\"}\n\n")
						fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", body)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(body))
				}))
				defer server.Close()

				dir := t.TempDir()
				reg, err := infra.Open(infra.Options{
					Scope:             infra.Scope{App: "meter-resp", User: "user"},
					Database:          filepath.Join(dir, "models.db"),
					Store:             &infra.MemoryStore{},
					AllowLoopbackHTTP: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer reg.Close()

				cfg := config.Default()
				cfg.Model.Generation.Stream = boolPtr(stream)
				rt, err := New(Options{AppName: "meter-resp", Config: &cfg, DataDir: dir, ModelRegistry: reg})
				if err != nil {
					t.Fatal(err)
				}
				defer rt.Close()

				conn, err := reg.AddKey(ctx, infra.Provider{ID: "resp", Protocol: infra.Responses, Endpoint: server.URL + "/v1"}, "resp", "sk-resp-secret-1234")
				if err != nil {
					t.Fatal(err)
				}
				ref := &agent.ModelRef{ConnectionID: conn.ID, ModelID: "gpt-5-selected"}

				h1, err := rt.Start(ctx, agent.RunRequest{UserID: "user", SessionID: "rs1", Message: "one", ModelRef: ref})
				if err != nil {
					t.Fatal(err)
				}
				ev1 := collect(t, h1)
				u1 := collectUsageEvents(ev1)
				if len(u1) != 1 {
					t.Fatalf("responses turn 1 usages=%d events=%s", len(u1), eventBlob(ev1))
				}
				got1 := u1[0].Usage
				if got1.CallID == "" || got1.ResponseID != "resp_real_1" {
					t.Fatalf("turn 1 identity = %+v", got1)
				}
				if got1.Model != "gpt-5-2026-01-01" || got1.ModelStatus != agent.UsageModelReported {
					t.Fatalf("turn 1 model = %+v (must be wire model, not selected route)", got1)
				}
				if got1.PromptCacheAccounting != agent.PromptCacheAccountingInclusive {
					t.Fatalf("turn 1 accounting = %q, want inclusive", got1.PromptCacheAccounting)
				}
				if got1.CacheReadTokens == nil || *got1.CacheReadTokens != 12 || got1.CacheWriteTokens != nil || got1.ReasoningTokens == nil || *got1.ReasoningTokens != 5 {
					t.Fatalf("turn 1 details = %+v", got1)
				}

				h2, err := rt.Start(ctx, agent.RunRequest{UserID: "user", SessionID: "rs2", Message: "two", ModelRef: ref})
				if err != nil {
					t.Fatal(err)
				}
				u2 := collectUsageEvents(collect(t, h2))
				if len(u2) != 1 {
					t.Fatalf("responses turn 2 usages=%d", len(u2))
				}
				got2 := u2[0].Usage
				if got2.CallID == "" || got2.CallID == got1.CallID || got2.ResponseID != "resp_real_2" {
					t.Fatalf("turn 2 identity = %+v", got2)
				}
				if got2.Model != "" || got2.ModelStatus != agent.UsageModelUnknown {
					t.Fatalf("turn 2 omitted wire model must be unknown, got %+v", got2)
				}
				if got2.PromptCacheAccounting != agent.PromptCacheAccountingUnknown {
					t.Fatalf("turn 2 accounting = %q, want unknown", got2.PromptCacheAccounting)
				}
				if got2.CacheReadTokens != nil || got2.CacheWriteTokens != nil || got2.ReasoningTokens != nil {
					t.Fatalf("turn 2 details fabricated: %+v", got2)
				}
			})
		}
	})
}

func TestMeteringNestedSideQuestionAndBackgroundTaskPaths(t *testing.T) {
	ctx := context.Background()

	t.Run("nested_streamed_agent_tool_distinct_call_ids", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = false
		mdl := mockmodel.New("nested-route", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if strings.Contains(messagesText(req), "child-prompt") {
				return &model.Response{
					ID:      "child-resp-1",
					Model:   "child-actual-model",
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("child-out")}},
					Usage: &model.Usage{
						PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30,
						PromptTokensDetails:   model.PromptTokensDetails{CacheReadTokens: 5},
						PromptCacheAccounting: model.PromptCacheAccountingExclusive,
					},
				}, nil
			}
			if hasToolMessage(req) {
				return &model.Response{
					ID:      "parent-resp-2",
					Model:   "parent-actual-model",
					Object:  model.ObjectTypeChatCompletion,
					Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-done")}},
					Usage:   &model.Usage{PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30},
				}, nil
			}
			return &model.Response{
				ID:     "parent-resp-1",
				Model:  "",
				Object: model.ObjectTypeChatCompletion,
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{{
							ID:       "call-helper",
							Type:     "function",
							Function: model.FunctionDefinitionParam{Name: "helper", Arguments: []byte(`{"request":"go"}`)},
						}},
					},
				}},
				Usage: &model.Usage{
					PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30,
					PromptTokensDetails:   model.PromptTokensDetails{CachedTokens: 8},
					PromptCacheAccounting: model.PromptCacheAccountingInclusive,
				},
			}, nil
		})
		child := llmagent.New("helper",
			llmagent.WithModel(mdl),
			llmagent.WithInstruction("child-prompt"),
			llmagent.WithEnableCodeExecutionResponseProcessor(false),
			llmagent.WithGenerationConfig(model.GenerationConfig{Stream: false}),
		)
		at := agenttool.NewTool(child, agenttool.WithStreamInner(true))
		rt, err := New(Options{
			Config:    &cfg,
			Model:     mdl,
			DataDir:   t.TempDir(),
			ToolSpecs: []ToolSpec{{Tool: at, Trusted: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "nested-stream", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		usages := collectUsageEvents(events)
		if len(usages) != 3 {
			t.Fatalf("expected 3 usage events (parent1, child, parent2), got %d: %s", len(usages), eventBlob(events))
		}
		seenCallIDs := map[string]struct{}{}
		var sawChild bool
		for _, ev := range usages {
			if ev.Usage.CallID == "" || ev.ModelCallID != ev.Usage.CallID {
				t.Fatalf("call ID mismatch: ev=%q usage=%+v", ev.ModelCallID, ev.Usage)
			}
			if _, dup := seenCallIDs[ev.Usage.CallID]; dup {
				t.Fatalf("duplicate CallID across nested calls: %q", ev.Usage.CallID)
			}
			seenCallIDs[ev.Usage.CallID] = struct{}{}
			if ev.AgentID == "helper" {
				sawChild = true
				if ev.Usage.Model != "child-actual-model" || ev.Usage.ModelStatus != agent.UsageModelReported ||
					ev.Usage.ResponseID != "child-resp-1" || ev.Usage.PromptCacheAccounting != agent.PromptCacheAccountingExclusive {
					t.Fatalf("child usage = %+v", ev.Usage)
				}
			}
		}
		if !sawChild {
			t.Fatal("missing nested helper usage event")
		}
	})

	t.Run("nested_subagent_spec_pinned_model_gets_own_call_meta", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = false
		var mu sync.Mutex
		var observed []*modelCallMeta
		recordMeta := func(ctx context.Context) {
			mu.Lock()
			observed = append(observed, modelCallFrom(ctx))
			mu.Unlock()
		}
		parent := mockmodel.New("parent-selected", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			recordMeta(ctx)
			if hasToolMessage(req) {
				return &model.Response{
					ID:      "p-2",
					Model:   "parent-real",
					Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-final")}},
					Usage:   &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
				}, nil
			}
			return &model.Response{
				ID: "p-1",
				Choices: []model.Choice{{
					Message: model.Message{
						Role: model.RoleAssistant,
						ToolCalls: []model.ToolCall{{
							ID:       "call-sub",
							Type:     "function",
							Function: model.FunctionDefinitionParam{Name: "sub", Arguments: []byte(`{"request":"work"}`)},
						}},
					},
				}},
				Usage: &model.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
			}, nil
		})
		child := mockmodel.New("child-selected", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			recordMeta(ctx)
			return &model.Response{
				ID:      "",
				Model:   "child-real",
				Choices: []model.Choice{{Message: model.NewAssistantMessage("sub-done")}},
				Usage: &model.Usage{
					PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15,
					PromptTokensDetails:   model.PromptTokensDetails{CacheReadTokens: 3},
					PromptCacheAccounting: model.PromptCacheAccountingExclusive,
				},
			}, nil
		})
		rt, err := New(Options{
			Config:    &cfg,
			Model:     parent,
			DataDir:   t.TempDir(),
			Subagents: []SubagentSpec{{Name: "sub", Instruction: "do work", Model: child}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "sub-pinned", Message: "delegate"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if events[len(events)-1].Kind != agent.EventCompleted {
			t.Fatalf("unexpected terminal: %s", eventBlob(events))
		}
		mu.Lock()
		defer mu.Unlock()
		if len(observed) != 3 {
			t.Fatalf("expected 3 model calls (parent, subagent, parent), got %d", len(observed))
		}
		ids := map[string]struct{}{}
		for i, meta := range observed {
			if meta == nil || meta.callID == "" {
				t.Fatalf("call %d missing modelCallMeta", i)
			}
			if _, dup := ids[meta.callID]; dup {
				t.Fatalf("duplicate callID across parent/subagent: %q", meta.callID)
			}
			ids[meta.callID] = struct{}{}
		}
		// Child (call index 1) had empty provider ID and returned model "child-real".
		childCallID, childRespID, childModel := observed[1].resolve(nil)
		if childCallID == "" || childRespID != "" || childModel != "child-real" {
			t.Fatalf("child meta resolved call=%q resp=%q model=%q", childCallID, childRespID, childModel)
		}
	})

	t.Run("side_question_distinct_call_ids_and_verifiable_model", func(t *testing.T) {
		var reqNum atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqNum.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch n {
			case 1:
				_, _ = w.Write([]byte(`{"id":"chat-main","object":"chat.completion","created":1700000000,"model":"main-real","choices":[{"index":0,"message":{"role":"assistant","content":"main answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}`))
			case 2:
				_, _ = w.Write([]byte(`{"id":"chat-side-dup","object":"chat.completion","created":1700000000,"model":"side-real-v1","choices":[{"index":0,"message":{"role":"assistant","content":"side one"},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30,"prompt_tokens_details":{"cached_tokens":4}}}`))
			default:
				// Same response ID & same token count, omitted model.
				_, _ = w.Write([]byte(`{"id":"chat-side-dup","object":"chat.completion","created":1700000000,"choices":[{"index":0,"message":{"role":"assistant","content":"side two"},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}`))
			}
		}))
		defer server.Close()

		dir := t.TempDir()
		reg, err := infra.Open(infra.Options{
			Scope:             infra.Scope{App: "meter-side", User: "user"},
			Database:          filepath.Join(dir, "models.db"),
			Store:             &infra.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reg.Close()

		cfg := config.Default()
		cfg.Model.Generation.Stream = boolPtr(false)
		rt, err := New(Options{AppName: "meter-side", Config: &cfg, DataDir: dir, ModelRegistry: reg, TurnCheckpoints: true})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		conn, err := reg.AddKey(ctx, infra.Provider{ID: "fixture", Protocol: infra.Chat, Endpoint: server.URL}, "chat", "sk-side-secret-9999")
		if err != nil {
			t.Fatal(err)
		}
		ref := &agent.ModelRef{ConnectionID: conn.ID, ModelID: "selected-side-alias"}

		h, err := rt.Start(ctx, agent.RunRequest{UserID: "user", SessionID: "s-side", Message: "hello", ModelRef: ref})
		if err != nil {
			t.Fatal(err)
		}
		mainEvents := collect(t, h)
		if mainEvents[len(mainEvents)-1].Kind != agent.EventCompleted {
			t.Fatalf("main turn failed: %s", eventBlob(mainEvents))
		}

		ans1, err := rt.AskSide(ctx, "user", "s-side", "side q1", ref)
		if err != nil {
			t.Fatal(err)
		}
		ans2, err := rt.AskSide(ctx, "user", "s-side", "side q2", ref)
		if err != nil {
			t.Fatal(err)
		}
		if ans1.Usage == nil || ans2.Usage == nil {
			t.Fatalf("missing side usage: ans1=%+v ans2=%+v", ans1.Usage, ans2.Usage)
		}
		if ans1.Usage.CallID == "" || ans2.Usage.CallID == "" || ans1.Usage.CallID == ans2.Usage.CallID {
			t.Fatalf("side calls must have distinct CallIDs: %q vs %q", ans1.Usage.CallID, ans2.Usage.CallID)
		}
		if ans1.Usage.ResponseID != "chat-side-dup" || ans1.Usage.Model != "side-real-v1" ||
			ans1.Usage.ModelStatus != agent.UsageModelReported || ans1.Usage.PromptCacheAccounting != agent.PromptCacheAccountingInclusive {
			t.Fatalf("ans1 usage = %+v", ans1.Usage)
		}
		if ans2.Usage.ResponseID != "chat-side-dup" || ans2.Usage.Model != "" ||
			ans2.Usage.ModelStatus != agent.UsageModelUnknown || ans2.Usage.PromptCacheAccounting != agent.PromptCacheAccountingUnknown {
			t.Fatalf("ans2 usage = %+v", ans2.Usage)
		}
	})

	t.Run("background_task_path_and_no_secret_or_content_in_usage", func(t *testing.T) {
		const secretKey = "sk-bg-secret-9999"
		const promptSecret = "TOP_SECRET_REQUEST_BODY"
		const replyBody = "FULL_RESPONSE_CONTENT_BODY"
		var reqNum atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqNum.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				// Return 2 list_file calls with a secret echoed in response id to ensure redaction.
				fmt.Fprintf(w, `{"id":"bg-resp-1","object":"chat.completion","created":1700000000,"model":"bg-resolved-model","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"bg-c1","type":"function","function":{"name":"list_file","arguments":"{}"}},{"id":"bg-c2","type":"function","function":{"name":"list_file","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":50,"completion_tokens":27,"total_tokens":77,"prompt_tokens_details":{"cached_tokens":9}}}`)
				return
			}
			fmt.Fprintf(w, `{"id":"bg-resp-2-%s","object":"chat.completion","created":1700000000,"model":"bg-resolved-model","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],"usage":{"prompt_tokens":50,"completion_tokens":27,"total_tokens":77,"prompt_tokens_details":{"cached_tokens":9}}}`, secretKey, replyBody)
		}))
		defer server.Close()

		dir := t.TempDir()
		ws := t.TempDir()
		reg, err := infra.Open(infra.Options{
			Scope:             infra.Scope{App: "meter-bg", User: "user"},
			Database:          filepath.Join(dir, "models.db"),
			Store:             &infra.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reg.Close()

		cfg := config.Default()
		cfg.Workspace.Root = ws
		cfg.Model.Generation.Stream = boolPtr(false)
		cfg.Journal.Enabled = true
		cfg.Journal.Path = filepath.Join(dir, "journal.ndjson")
		rt, err := New(Options{AppName: "meter-bg", Config: &cfg, DataDir: dir, ModelRegistry: reg})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		conn, err := reg.AddKey(ctx, infra.Provider{ID: "fixture", Protocol: infra.Chat, Endpoint: server.URL}, "bg", secretKey)
		if err != nil {
			t.Fatal(err)
		}
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}
		defer host.Close()

		task, err := host.Start(agent.RunRequest{
			UserID:    "user",
			SessionID: "bg-sess",
			Workspace: ws,
			Message:   promptSecret,
			ModelRef:  &agent.ModelRef{ConnectionID: conn.ID, ModelID: "bg-selected-alias"},
		})
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			cur, ok, err := host.LookupForUser("user", task.ID)
			if err != nil {
				t.Fatal(err)
			}
			if ok && cur.Status == "completed" {
				break
			}
			if ok && (cur.Status == "failed" || cur.Status == "cancelled") {
				t.Fatalf("background task ended with %+v", cur)
			}
			time.Sleep(20 * time.Millisecond)
		}
		cur, ok, err := host.LookupForUser("user", task.ID)
		if err != nil || !ok || cur.Status != "completed" {
			t.Fatalf("task not completed: ok=%v err=%v task=%+v", ok, err, cur)
		}

		f, err := os.Open(cfg.Journal.Path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var events []agent.Event
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, secretKey) {
				t.Fatalf("journal leaked secret key: %s", line)
			}
			var ev agent.Event
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("unmarshal journal line: %v", err)
			}
			events = append(events, ev)
		}
		if err := scanner.Err(); err != nil {
			t.Fatal(err)
		}
		usages := collectUsageEvents(events)
		if len(usages) != 2 {
			t.Fatalf("background task usage events = %d, want 2", len(usages))
		}
		if usages[0].Usage.CallID == "" || usages[1].Usage.CallID == "" || usages[0].Usage.CallID == usages[1].Usage.CallID {
			t.Fatalf("background call IDs not distinct: %+v vs %+v", usages[0].Usage, usages[1].Usage)
		}
		for i, ev := range usages {
			if ev.ModelCallID != ev.Usage.CallID {
				t.Fatalf("bg event %d ModelCallID=%q != Usage.CallID=%q", i, ev.ModelCallID, ev.Usage.CallID)
			}
			if ev.Usage.Model != "bg-resolved-model" || ev.Usage.ModelStatus != agent.UsageModelReported {
				t.Fatalf("bg event %d model = %+v", i, ev.Usage)
			}
			if ev.Usage.PromptCacheAccounting != agent.PromptCacheAccountingInclusive {
				t.Fatalf("bg event %d accounting = %q", i, ev.Usage.PromptCacheAccounting)
			}
			rawUsage, err := json.Marshal(ev.Usage)
			if err != nil {
				t.Fatal(err)
			}
			s := string(rawUsage)
			if strings.Contains(s, secretKey) || strings.Contains(s, promptSecret) || strings.Contains(s, replyBody) {
				t.Fatalf("usage leaked secret or content: %s", s)
			}
		}
	})
}

type chunkedReader struct {
	data  []byte
	step  int
	index int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.index >= len(c.data) {
		return 0, io.EOF
	}
	limit := c.step
	if limit <= 0 || limit > len(p) {
		limit = len(p)
	}
	rem := len(c.data) - c.index
	if limit > rem {
		limit = rem
	}
	n := copy(p, c.data[c.index:c.index+limit])
	c.index += n
	return n, nil
}

func (c *chunkedReader) Close() error { return nil }

func TestResponsesSSEReaderMultilineAndReadBoundaries(t *testing.T) {
	cases := []struct {
		name      string
		payload   string
		chunkSize int
		wantID    string
		wantModel string
	}{
		{
			name: "multiline_data_lf_1byte_reads",
			payload: "event: response.completed\n" +
				": keepalive comment\n" +
				"data: {\"type\":\"response.completed\",\n" +
				"data: \"response\":{\n" +
				"data: \"id\":\"resp_ml_lf\",\n" +
				"data: \"model\":\"gpt-5-ml-lf\"\n" +
				"data: }}\n\n",
			chunkSize: 1,
			wantID:    "resp_ml_lf",
			wantModel: "gpt-5-ml-lf",
		},
		{
			name: "multiline_data_crlf_split_across_reads",
			payload: "event: response.output_text.delta\r\n" +
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\r\n" +
				"\r\n" +
				"event: response.completed\r\n" +
				"data:{\"type\":\"response.completed\",\r\n" +
				": comment inside event\r\n" +
				"data: \"response\":{\"id\":\"resp_ml_crlf\",\r\n" +
				"data: \"model\":\"gpt-5-ml-crlf\"}}\r\n" +
				"\r\n",
			chunkSize: 3,
			wantID:    "resp_ml_crlf",
			wantModel: "gpt-5-ml-crlf",
		},
		{
			name: "oversized_event_skipped_then_subsequent_event_captured",
			payload: "event: response.output_text.delta\n" +
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"" + strings.Repeat("x", maxResponsesMetaScanBytes+128) + "\"}\n\n" +
				"event: response.completed\n" +
				"data: {\"type\":\"response.completed\",\n" +
				"data: \"response\":{\"id\":\"resp_after_big\",\"model\":\"gpt-5-after-big\"}}\n\n",
			chunkSize: 4096,
			wantID:    "resp_after_big",
			wantModel: "gpt-5-after-big",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := newModelCallMeta()
			meta.setResponsesProtocol()
			src := &chunkedReader{data: []byte(tc.payload), step: tc.chunkSize}
			rc := wrapResponsesMetaReader(src, "text/event-stream; charset=utf-8", meta)
			gotBytes, err := io.ReadAll(rc)
			if err != nil {
				t.Fatal(err)
			}
			if err := rc.Close(); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotBytes, []byte(tc.payload)) {
				t.Fatalf("passthrough bytes altered: len got=%d want=%d", len(gotBytes), len(tc.payload))
			}
			_, gotID, gotModel := meta.resolve(nil)
			if gotID != tc.wantID || gotModel != tc.wantModel {
				t.Fatalf("got id=%q model=%q, want id=%q model=%q", gotID, gotModel, tc.wantID, tc.wantModel)
			}
		})
	}

	t.Run("e2e_responses_stream_multiline_data_crlf", func(t *testing.T) {
		ctx := context.Background()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(
				"event: response.output_text.delta\r\n" +
					"data: {\"type\":\"response.output_text.delta\",\"delta\":\"multi\"}\r\n" +
					"\r\n" +
					"event: response.completed\r\n" +
					"data: {\"type\":\"response.completed\",\r\n" +
					"data: \"response\":{\"id\":\"resp_e2e_ml\",\"object\":\"response\",\"created_at\":1700000000,\"status\":\"completed\",\r\n" +
					"data: \"model\":\"gpt-5-multiline-2026\",\r\n" +
					"data: \"output\":[{\"type\":\"message\",\"id\":\"msg_1\",\"status\":\"completed\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"multi\",\"annotations\":[]}]}],\r\n" +
					"data: \"usage\":{\"input_tokens\":40,\"output_tokens\":10,\"total_tokens\":50,\"input_tokens_details\":{\"cached_tokens\":6}}}}\r\n" +
					"\r\n",
			))
		}))
		defer server.Close()

		dir := t.TempDir()
		reg, err := infra.Open(infra.Options{
			Scope:             infra.Scope{App: "meter-ml", User: "user"},
			Database:          filepath.Join(dir, "models.db"),
			Store:             &infra.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reg.Close()

		cfg := config.Default()
		cfg.Model.Generation.Stream = boolPtr(true)
		rt, err := New(Options{AppName: "meter-ml", Config: &cfg, DataDir: dir, ModelRegistry: reg})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		conn, err := reg.AddKey(ctx, infra.Provider{ID: "resp", Protocol: infra.Responses, Endpoint: server.URL + "/v1"}, "resp", "sk-ml-secret-1234")
		if err != nil {
			t.Fatal(err)
		}
		h, err := rt.Start(ctx, agent.RunRequest{
			UserID:    "user",
			SessionID: "ml-sess",
			Message:   "hi",
			ModelRef:  &agent.ModelRef{ConnectionID: conn.ID, ModelID: "gpt-5-selected"},
		})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		usages := collectUsageEvents(events)
		if len(usages) != 1 {
			t.Fatalf("usages=%d events=%s", len(usages), eventBlob(events))
		}
		got := usages[0].Usage
		if got.ResponseID != "resp_e2e_ml" || got.Model != "gpt-5-multiline-2026" || got.ModelStatus != agent.UsageModelReported {
			t.Fatalf("unexpected usage: %+v", got)
		}
		if got.PromptCacheAccounting != agent.PromptCacheAccountingInclusive || got.CacheReadTokens == nil || *got.CacheReadTokens != 6 {
			t.Fatalf("unexpected cache accounting/details: %+v", got)
		}
	})
}
