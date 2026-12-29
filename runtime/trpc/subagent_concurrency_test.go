package trpcruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	"trpc.group/trpc-go/trpc-agent-go/agent/llmagent"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
	mcp "trpc.group/trpc-go/trpc-mcp-go"
)

func multiToolCalls(calls ...model.ToolCall) *model.Response {
	return &model.Response{Choices: []model.Choice{{
		Message: model.Message{Role: model.RoleAssistant, ToolCalls: calls},
	}}}
}

func makeToolCall(id, name, args string) model.ToolCall {
	return model.ToolCall{
		ID:   id,
		Type: "function",
		Function: model.FunctionDefinitionParam{
			Name:      name,
			Arguments: []byte(args),
		},
	}
}

func recordMax(active, maxSeen *atomic.Int32) func() {
	cur := active.Add(1)
	for {
		prev := maxSeen.Load()
		if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() { active.Add(-1) }
}

func TestParallelSubagentsOverlapAndDefaultSerial(t *testing.T) {
	t.Run("default_serial", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		var active, maxSeen atomic.Int32
		var mu sync.Mutex
		var order []string

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				done := recordMax(&active, &maxSeen)
				defer done()
				mu.Lock()
				order = append(order, name+":start")
				mu.Unlock()
				time.Sleep(30 * time.Millisecond)
				mu.Lock()
				order = append(order, name+":end")
				mu.Unlock()
				return "ok-" + name, nil
			}, function.WithName("read_"+name))
		}
		makeChildModel := func(toolName string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done-" + toolName)}}}, nil
				}
				return toolCall(toolName, `{}`), nil
			})
		}
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("all-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("call-a", "reader_a", `{"request":"a"}`),
				makeToolCall("call-b", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("read_a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("read_b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "serial", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		if maxSeen.Load() != 1 {
			t.Fatalf("default config overlapped: maxActive=%d order=%v", maxSeen.Load(), order)
		}
		wantOrder := []string{"a:start", "a:end", "b:start", "b:end"}
		if !slices.Equal(order, wantOrder) {
			t.Fatalf("order=%v want %v", order, wantOrder)
		}
	})

	t.Run("selected_read_only_overlap_with_barrier", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		var active, maxSeen, arrived atomic.Int32
		bothArrived := make(chan struct{})
		var closeOnce sync.Once

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				done := recordMax(&active, &maxSeen)
				defer done()
				if arrived.Add(1) == 2 {
					closeOnce.Do(func() { close(bothArrived) })
				}
				select {
				case <-bothArrived:
					return "res-" + name, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name))
		}
		makeChildModel := func(toolName string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done-" + toolName)}}}, nil
				}
				return toolCall(toolName, `{}`), nil
			})
		}
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("joined")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("call-a", "reader_a", `{"request":"a"}`),
				makeToolCall("call-b", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("read_a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("read_b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{
					{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "overlap", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		if maxSeen.Load() != 2 {
			t.Fatalf("expected overlap of 2, got maxActive=%d", maxSeen.Load())
		}
		calls := h.(agent.RunInspector).Subagents()
		if len(calls) != 2 {
			t.Fatalf("subagents=%+v", calls)
		}
		seenCallIDs := map[string]string{}
		for _, c := range calls {
			if c.Status != "completed" || c.ParentInvocationID == "" || c.InvocationID == "" {
				t.Fatalf("unexpected subagent call: %+v", c)
			}
			seenCallIDs[rawToolCallID(c.ToolCallID)] = c.AgentID
		}
		if seenCallIDs["call-a"] != "reader_a" || seenCallIDs["call-b"] != "reader_b" {
			t.Fatalf("call attribution mismatch: %+v", seenCallIDs)
		}
		assertToolPairs(t, events, []string{"call-a", "call-b"})
	})

	t.Run("concurrency_cap_enforced", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cc   tool.ConcurrencyConfig
		}{
			{
				name: "group_limit_2",
				cc: tool.ConcurrencyConfig{
					Groups: []tool.ConcurrencyGroup{
						{ToolNames: []string{"reader_a", "reader_b", "reader_c"}, Limit: 2},
					},
				},
			},
			{
				name: "max_concurrency_2_without_groups",
				cc:   tool.ConcurrencyConfig{MaxConcurrency: 2},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := quietConfig(t)
				cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
				var active, maxSeen, arrived atomic.Int32
				firstTwo := make(chan struct{})
				var closeOnce sync.Once

				makeReader := func(name string) tool.Tool {
					return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
						done := recordMax(&active, &maxSeen)
						defer done()
						n := arrived.Add(1)
						if n == 2 {
							closeOnce.Do(func() { close(firstTwo) })
						}
						if n <= 2 {
							select {
							case <-firstTwo:
							case <-ctx.Done():
								return "", ctx.Err()
							}
						}
						time.Sleep(25 * time.Millisecond)
						return "res-" + name, nil
					}, function.WithName("read_"+name))
				}
				makeChildModel := func(toolName string) model.Model {
					return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
						if hasToolMessage(req) {
							return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done-" + toolName)}}}, nil
						}
						return toolCall(toolName, `{}`), nil
					})
				}
				parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
					if hasToolMessage(req) {
						return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("capped-done")}}}, nil
					}
					return multiToolCalls(
						makeToolCall("c1", "reader_a", `{"request":"1"}`),
						makeToolCall("c2", "reader_b", `{"request":"2"}`),
						makeToolCall("c3", "reader_c", `{"request":"3"}`),
						makeToolCall("c4", "reader_a", `{"request":"4"}`),
					), nil
				})

				rt, err := New(Options{
					Config: &cfg, Model: parent, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{
						{Name: "reader_a", Model: makeChildModel("read_a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
						{Name: "reader_b", Model: makeChildModel("read_b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
						{Name: "reader_c", Model: makeChildModel("read_c"), ToolSpecs: []ToolSpec{{Tool: makeReader("c"), Kind: "read"}}},
					},
					SubagentConcurrency: tc.cc,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer rt.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "cap-" + tc.name, Message: "go"})
				if err != nil {
					t.Fatal(err)
				}
				events := collect(t, h)
				if h.Status().Status != "completed" {
					t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
				}
				if got := maxSeen.Load(); got != 2 {
					t.Fatalf("maxActive=%d, want 2", got)
				}
				if got := arrived.Load(); got != 4 {
					t.Fatalf("arrived=%d, want 4", got)
				}
			})
		}
	})
}

func TestSubagentConcurrencyValidation(t *testing.T) {
	mdl := mockmodel.New("val", mockmodel.Echo)
	roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ok", nil }, function.WithName("ro_tool"))
	rwTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ok", nil }, function.WithName("rw_tool"))
	trickyTool := function.NewFunctionTool(
		func(context.Context, struct{}) (string, error) { return "ok", nil },
		function.WithName("read_file"),
		function.WithDescription("level:read"),
		function.WithConcurrencySafe(true),
	)

	roSpec := func(name string) SubagentSpec {
		return SubagentSpec{Name: name, Model: mdl, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}}
	}

	cases := []struct {
		name string
		opts func(*testing.T) Options
	}{
		{
			name: "negative_max_concurrency",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents:           []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{MaxConcurrency: -1},
				}
			},
		},
		{
			name: "duplicate_across_groups",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a"), roSpec("b")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"a"}, Limit: 2},
							{ToolNames: []string{"a", "b"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "duplicate_within_group",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"a", "a"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "non_positive_group_limit",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"a"}, Limit: 0},
						},
					},
				}
			},
		},
		{
			name: "empty_group_tool_names",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: nil, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "blank_tool_name",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"a", ""}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "unknown_subagent",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"missing"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "grandchild_in_root_group",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "mid", Model: mdl,
						Subagents: []SubagentSpec{roSpec("leaf")},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"leaf"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "write_subagent_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "writer", Model: mdl,
						ToolSpecs: []ToolSpec{{Tool: rwTool, Kind: "write"}},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"writer"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "unclassified_tool_subagent_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "tricky", Model: mdl,
						Tools: []tool.Tool{trickyTool},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"tricky"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "trusted_tool_subagent_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "opaque", Model: mdl,
						ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read", Trusted: true}},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"opaque"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "toolset_subagent_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "provider", Model: mdl,
						TrustToolSets: true,
						ToolSets:      []tool.ToolSet{dynSet{tool: roTool}},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"provider"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "nested_write_grandchild_rejects_parent_parallel",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "mid", Model: mdl,
						Subagents: []SubagentSpec{{
							Name: "leaf_write", Model: mdl,
							ToolSpecs: []ToolSpec{{Tool: rwTool, Kind: "write"}},
						}},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{
							{ToolNames: []string{"mid"}, Limit: 2},
						},
					},
				}
			},
		},
		{
			name: "max_concurrency_without_read_only_subagents",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "writer", Model: mdl,
						ToolSpecs: []ToolSpec{{Tool: rwTool, Kind: "write"}},
					}},
					SubagentConcurrency: tool.ConcurrencyConfig{MaxConcurrency: 2},
				}
			},
		},
		{
			name: "executable_skills_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				cfg.Skills.KnowledgeOnly = boolPtr(false)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("a")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"a"}, Limit: 2}},
					},
				}
			},
		},
		{
			name: "fixed_agent_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				fixed := llmagent.New("grape", llmagent.WithModel(mdl), llmagent.WithEnableCodeExecutionResponseProcessor(false))
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					FixedAgent:          fixed,
					SubagentConcurrency: tool.ConcurrencyConfig{MaxConcurrency: 2},
				}
			},
		},
		{
			name: "owning_subagent_with_toolsets_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{{
						Name: "mid", Model: mdl,
						TrustToolSets:       true,
						ToolSets:            []tool.ToolSet{dynSet{tool: roTool}},
						Subagents:           []SubagentSpec{roSpec("leaf")},
						SubagentConcurrency: tool.ConcurrencyConfig{Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"leaf"}, Limit: 2}}},
					}},
				}
			},
		},
		{
			name: "duplicate_sibling_names_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents:           []SubagentSpec{roSpec("dup"), roSpec("dup")},
					SubagentConcurrency: tool.ConcurrencyConfig{MaxConcurrency: 2},
				}
			},
		},
		{
			name: "collision_with_builtin_tool_rejected",
			opts: func(t *testing.T) Options {
				cfg := quietConfig(t)
				return Options{
					Config: &cfg, Model: mdl, DataDir: t.TempDir(),
					Subagents: []SubagentSpec{roSpec("read_file")},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"read_file"}, Limit: 2}},
					},
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt, err := New(tc.opts(t))
			if rt != nil {
				rt.Close()
			}
			if !errors.Is(err, agent.ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}

	t.Run("nested_reads_subagent_accepted", func(t *testing.T) {
		cfg := quietConfig(t)
		rt, err := New(Options{
			Config: &cfg, Model: mdl, DataDir: t.TempDir(),
			NestedReads: []NestedRead{{Agent: "reader", Tool: "ro_tool"}},
			Subagents: []SubagentSpec{{
				Name: "reader", Model: mdl, Tools: []tool.Tool{roTool},
			}},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatalf("expected valid NestedReads read-only subagent, got %v", err)
		}
		rt.Close()
	})
}

func TestParallelSubagentsMixedWriteApprovalAndCancellation(t *testing.T) {
	t.Run("approval_attribution_and_write_denied", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		var arrived atomic.Int32
		bothReaders := make(chan struct{})
		var closeOnce sync.Once
		var writeRan atomic.Int32

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				if arrived.Add(1) == 2 {
					closeOnce.Do(func() { close(bothReaders) })
				}
				select {
				case <-bothReaders:
					return "read-" + name, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name))
		}
		writeTool := function.NewFunctionTool(func(ctx context.Context, in struct {
			FileName string `json:"file_name"`
		}) (string, error) {
			writeRan.Add(1)
			return "wrote", nil
		}, function.WithName("write_note"))

		var reqMu sync.Mutex
		var approvals []agent.ApprovalRequest
		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			reqMu.Lock()
			approvals = append(approvals, req)
			reqMu.Unlock()
			if req.AgentID == "writer" && req.Path == "secret.txt" {
				return agent.Decision{ID: req.ID, Allow: false, Reason: "blocked write"}, nil
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		})

		makeChildModel := func(toolName, args string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-" + toolName)}}}, nil
				}
				return toolCall(toolName, args), nil
			})
		}
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("mixed-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("call-ra", "reader_a", `{"request":"a"}`),
				makeToolCall("call-rb", "reader_b", `{"request":"b"}`),
				makeToolCall("call-w", "writer", `{"request":"w"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(), Decider: decider,
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("read_a", `{}`), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("read_b", `{}`), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
				{Name: "writer", Model: makeChildModel("write_note", `{"file_name":"secret.txt"}`), ToolSpecs: []ToolSpec{{Tool: writeTool, Kind: "write"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{
					{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "mixed-approve", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		if writeRan.Load() != 0 {
			t.Fatalf("denied write executed %d times", writeRan.Load())
		}

		calls := h.(agent.RunInspector).Subagents()
		writerInv := ""
		for _, c := range calls {
			if c.AgentID == "writer" {
				writerInv = c.InvocationID
			}
		}
		if writerInv == "" {
			t.Fatalf("missing writer invocation in %+v", calls)
		}

		reqMu.Lock()
		gotApprovals := slices.Clone(approvals)
		reqMu.Unlock()
		var sawWriterApproval bool
		for _, q := range gotApprovals {
			if q.AgentID == "reader_a" || q.AgentID == "reader_b" {
				t.Fatalf("read-only child tool unexpectedly prompted: %+v", q)
			}
			if q.AgentID == "writer" {
				sawWriterApproval = true
				if q.InvocationID != writerInv || q.Path != "secret.txt" {
					t.Fatalf("misattributed writer approval: %+v want inv=%s", q, writerInv)
				}
			}
		}
		if !sawWriterApproval {
			t.Fatalf("missing writer inner approval: %+v", gotApprovals)
		}

		var sawDeniedEvent bool
		for _, evt := range events {
			if evt.Kind != agent.EventPermissionRequest {
				continue
			}
			var p agent.PermissionPayload
			if json.Unmarshal(evt.Payload, &p) == nil && p.AgentID == "writer" && p.InvocationID == writerInv && !p.Allowed {
				sawDeniedEvent = true
			}
		}
		if !sawDeniedEvent {
			t.Fatalf("missing attributed denial permission event: %s", eventBlob(events))
		}
		assertToolPairs(t, events, []string{"call-ra", "call-rb", "call-w"})
	})

	t.Run("cancel_writer_keeps_parallel_siblings_and_parent_running", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Approvals.Required = true

		writerWaiting := make(chan agent.ApprovalRequest, 1)
		releaseReaders := make(chan struct{})
		var arrived atomic.Int32
		bothReaders := make(chan struct{})
		var closeOnce sync.Once
		var writeRan atomic.Int32

		makeReader := func(name string) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				if arrived.Add(1) == 2 {
					closeOnce.Do(func() { close(bothReaders) })
				}
				select {
				case <-bothReaders:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case <-releaseReaders:
					return "ok-" + name, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name))
		}
		writeTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
			writeRan.Add(1)
			return "wrote", nil
		}, function.WithName("write_note"))

		decider := agent.DeciderFunc(func(ctx context.Context, req agent.ApprovalRequest) (agent.Decision, error) {
			if req.AgentID == "writer" {
				writerWaiting <- req
				<-ctx.Done()
				return agent.Decision{}, ctx.Err()
			}
			return agent.Decision{ID: req.ID, Allow: true}, nil
		})
		makeChildModel := func(toolName string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-" + toolName)}}}, nil
				}
				return toolCall(toolName, `{}`), nil
			})
		}
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("parent-survived")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("call-ra", "reader_a", `{"request":"a"}`),
				makeToolCall("call-rb", "reader_b", `{"request":"b"}`),
				makeToolCall("call-w", "writer", `{"request":"w"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(), Decider: decider,
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: makeChildModel("read_a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
				{Name: "reader_b", Model: makeChildModel("read_b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
				{Name: "writer", Model: makeChildModel("write_note"), ToolSpecs: []ToolSpec{{Tool: writeTool, Kind: "write"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{
					{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "cancel-writer", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}

		var wReq agent.ApprovalRequest
		select {
		case wReq = <-writerWaiting:
		case <-ctx.Done():
			t.Fatal("writer never reached approval")
		}
		select {
		case <-bothReaders:
		case <-ctx.Done():
			t.Fatal("readers never overlapped")
		}

		ins := h.(agent.RunInspector)
		if err := ins.CancelSubagent(wReq.InvocationID); err != nil {
			t.Fatalf("CancelSubagent: %v", err)
		}
		close(releaseReaders)

		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("parent status=%+v %s", h.Status(), eventBlob(events))
		}
		if writeRan.Load() != 0 {
			t.Fatalf("cancelled writer tool executed")
		}
		byAgent := map[string]agent.SubagentCall{}
		for _, c := range ins.Subagents() {
			byAgent[c.AgentID] = c
		}
		if byAgent["writer"].Status != "cancelled" || byAgent["reader_a"].Status != "completed" || byAgent["reader_b"].Status != "completed" {
			t.Fatalf("unexpected child statuses: %+v", byAgent)
		}
	})

	t.Run("non_parallel_write_subagents_remain_serial", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		var active, maxSeen atomic.Int32

		writeTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
			done := recordMax(&active, &maxSeen)
			defer done()
			time.Sleep(30 * time.Millisecond)
			return "wrote", nil
		}, function.WithName("write_note"))
		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ro", nil }, function.WithName("read_a"))

		writerModel := mockmodel.New("writer-m", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("w-done")}}}, nil
			}
			return toolCall("write_note", `{}`), nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("w1", "writer", `{"request":"1"}`),
				makeToolCall("w2", "writer", `{"request":"2"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: mockmodel.New("ro", mockmodel.Echo), ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
				{Name: "writer", Model: writerModel, ToolSpecs: []ToolSpec{{Tool: writeTool, Kind: "write"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{
					{ToolNames: []string{"reader_a"}, Limit: 2},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "serial-writes", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		if maxSeen.Load() != 1 {
			t.Fatalf("write subagents overlapped: maxActive=%d", maxSeen.Load())
		}
	})
}

func TestParallelSameNameSiblingCallsAndSelectiveCancel(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

	var arrived atomic.Int32
	bothInside := make(chan struct{})
	var closeOnce sync.Once
	releaseBeta := make(chan struct{})

	readTool := function.NewFunctionTool(func(ctx context.Context, in struct {
		Tag string `json:"tag"`
	}) (string, error) {
		if arrived.Add(1) == 2 {
			closeOnce.Do(func() { close(bothInside) })
		}
		select {
		case <-bothInside:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if in.Tag == "alpha" {
			<-ctx.Done()
			return "", ctx.Err()
		}
		select {
		case <-releaseBeta:
			return "result-beta", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}, function.WithName("read_item"))

	childModel := mockmodel.New("same-child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			for _, m := range req.Messages {
				if m.Role == model.RoleTool {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child:" + m.Content)}}}, nil
				}
			}
		}
		tag := "alpha"
		if strings.Contains(lastUserText(req), "beta") {
			tag = "beta"
		}
		return toolCall("read_item", fmt.Sprintf(`{"tag":%q}`, tag)), nil
	})

	var parentResults map[string]string
	parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			parentResults = map[string]string{}
			for _, m := range req.Messages {
				if m.Role == model.RoleTool {
					parentResults[rawToolCallID(m.ToolID)] = m.Content
				}
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("same-name-done")}}}, nil
		}
		return multiToolCalls(
			makeToolCall("call-alpha", "reader", `{"request":"alpha"}`),
			makeToolCall("call-beta", "reader", `{"request":"beta"}`),
		), nil
	})

	rt, err := New(Options{
		Config: &cfg, Model: parent, DataDir: t.TempDir(),
		Subagents: []SubagentSpec{{
			Name: "reader", Model: childModel,
			ToolSpecs: []ToolSpec{{Tool: readTool, Kind: "read"}},
		}},
		SubagentConcurrency: tool.ConcurrencyConfig{
			Groups: []tool.ConcurrencyGroup{
				{ToolNames: []string{"reader"}, Limit: 2},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "same-name-cancel", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-bothInside:
	case <-ctx.Done():
		t.Fatal("same-name siblings never overlapped")
	}

	ins := h.(agent.RunInspector)
	calls := ins.Subagents()
	if len(calls) != 2 {
		t.Fatalf("expected 2 running same-name calls, got %+v", calls)
	}
	byCallID := map[string]agent.SubagentCall{}
	for _, c := range calls {
		byCallID[rawToolCallID(c.ToolCallID)] = c
	}
	alphaCall, okA := byCallID["call-alpha"]
	betaCall, okB := byCallID["call-beta"]
	if !okA || !okB || alphaCall.InvocationID == betaCall.InvocationID || alphaCall.ParentInvocationID != betaCall.ParentInvocationID {
		t.Fatalf("bad same-name identity: %+v", calls)
	}

	if err := ins.CancelSubagent(alphaCall.InvocationID); err != nil {
		t.Fatalf("CancelSubagent(alpha): %v", err)
	}
	close(releaseBeta)

	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
	}
	finalByCall := map[string]agent.SubagentCall{}
	for _, c := range ins.Subagents() {
		finalByCall[rawToolCallID(c.ToolCallID)] = c
	}
	if finalByCall["call-alpha"].Status != "cancelled" || finalByCall["call-beta"].Status != "completed" {
		t.Fatalf("final statuses: %+v", finalByCall)
	}
	if !strings.Contains(parentResults["call-beta"], "result-beta") {
		t.Fatalf("beta result not attributed to call-beta: %+v", parentResults)
	}
	assertToolPairs(t, events, []string{"call-alpha", "call-beta"})
}

func TestParallelNestedSubagentsAndSelectiveCancel(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

	var arrived atomic.Int32
	allThree := make(chan struct{})
	var closeOnce sync.Once
	releaseSurvivors := make(chan struct{})

	makeLeafTool := func(name string, blockCancel bool) tool.Tool {
		return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			if arrived.Add(1) == 3 {
				closeOnce.Do(func() { close(allThree) })
			}
			select {
			case <-allThree:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			if blockCancel {
				<-ctx.Done()
				return "", ctx.Err()
			}
			select {
			case <-releaseSurvivors:
				return "out-" + name, nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}, function.WithName("read_"+name))
	}
	makeLeafModel := func(toolName string) model.Model {
		return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				for _, m := range req.Messages {
					if m.Role == model.RoleTool {
						return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("leaf:" + m.Content)}}}, nil
					}
				}
			}
			return toolCall(toolName, `{}`), nil
		})
	}
	midAModel := mockmodel.New("mid-a", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			var parts []string
			for _, m := range req.Messages {
				if m.Role == model.RoleTool {
					parts = append(parts, m.ToolID+"="+m.Content)
				}
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("midA:" + strings.Join(parts, ";"))}}}, nil
		}
		return multiToolCalls(
			makeToolCall("call-leaf-1", "leaf_1", `{"request":"l1"}`),
			makeToolCall("call-leaf-2", "leaf_2", `{"request":"l2"}`),
		), nil
	})
	var rootResults map[string]string
	parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			rootResults = map[string]string{}
			for _, m := range req.Messages {
				if m.Role == model.RoleTool {
					rootResults[rawToolCallID(m.ToolID)] = m.Content
				}
			}
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("nested-done")}}}, nil
		}
		return multiToolCalls(
			makeToolCall("call-mid-a", "mid_a", `{"request":"ma"}`),
			makeToolCall("call-mid-b", "mid_b", `{"request":"mb"}`),
		), nil
	})

	rt, err := New(Options{
		Config: &cfg, Model: parent, DataDir: t.TempDir(),
		Subagents: []SubagentSpec{
			{
				Name: "mid_a", Model: midAModel,
				Subagents: []SubagentSpec{
					{Name: "leaf_1", Model: makeLeafModel("read_leaf1"), ToolSpecs: []ToolSpec{{Tool: makeLeafTool("leaf1", true), Kind: "read"}}},
					{Name: "leaf_2", Model: makeLeafModel("read_leaf2"), ToolSpecs: []ToolSpec{{Tool: makeLeafTool("leaf2", false), Kind: "read"}}},
				},
				SubagentConcurrency: tool.ConcurrencyConfig{
					Groups: []tool.ConcurrencyGroup{
						{ToolNames: []string{"leaf_1", "leaf_2"}, Limit: 2},
					},
				},
			},
			{
				Name: "mid_b", Model: makeLeafModel("read_midb"),
				ToolSpecs: []ToolSpec{{Tool: makeLeafTool("midb", false), Kind: "read"}},
			},
		},
		SubagentConcurrency: tool.ConcurrencyConfig{
			Groups: []tool.ConcurrencyGroup{
				{ToolNames: []string{"mid_a", "mid_b"}, Limit: 2},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "nested-parallel", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-allThree:
	case <-ctx.Done():
		t.Fatal("nested parallel subagents never overlapped")
	}

	ins := h.(agent.RunInspector)
	byAgent := map[string]agent.SubagentCall{}
	for _, c := range ins.Subagents() {
		byAgent[c.AgentID] = c
	}
	if len(byAgent) != 4 {
		t.Fatalf("expected 4 subagent calls, got %+v", byAgent)
	}
	if byAgent["leaf_1"].ParentInvocationID != byAgent["mid_a"].InvocationID ||
		byAgent["leaf_2"].ParentInvocationID != byAgent["mid_a"].InvocationID {
		t.Fatalf("nested parent attribution wrong: %+v", byAgent)
	}

	if err := ins.CancelSubagent(byAgent["leaf_1"].InvocationID); err != nil {
		t.Fatalf("CancelSubagent(leaf_1): %v", err)
	}
	close(releaseSurvivors)

	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
	}
	finalByAgent := map[string]agent.SubagentCall{}
	for _, c := range ins.Subagents() {
		finalByAgent[c.AgentID] = c
	}
	if finalByAgent["leaf_1"].Status != "cancelled" ||
		finalByAgent["leaf_2"].Status != "completed" ||
		finalByAgent["mid_a"].Status != "completed" ||
		finalByAgent["mid_b"].Status != "completed" {
		t.Fatalf("unexpected final statuses: %+v", finalByAgent)
	}
	if !strings.Contains(rootResults["call-mid-a"], "out-leaf2") || !strings.Contains(rootResults["call-mid-b"], "out-midb") {
		t.Fatalf("unexpected root results: %+v", rootResults)
	}
}

func TestParallelSubagentsRespectRunBudgets(t *testing.T) {
	t.Run("total_max_llm_calls", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Context.MaxLLMCalls = config.Int(20)
		cfg.Context.TotalMaxLLMCalls = config.Int(2)

		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ok", nil }, function.WithName("ro"))
		childModel := mockmodel.New("child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-ok")}}}, nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("c1", "reader_a", `{"request":"a"}`),
				makeToolCall("c2", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
				{Name: "reader_b", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "budget-llm", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		last := events[len(events)-1]
		body := mustTerminal(t, last)
		if last.Kind != agent.EventFailed || body.Reason != agent.ReasonBudgetExceeded || body.Scope != agent.ScopeRun {
			t.Fatalf("terminal %s %#v %s", last.Kind, body, eventBlob(events))
		}
	})

	t.Run("max_tool_calls", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Context.MaxToolCalls = config.Int(2)
		cfg.Context.MaxLLMCalls = config.Int(20)
		cfg.Context.TotalMaxLLMCalls = config.Int(20)

		var toolRuns atomic.Int32
		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
			toolRuns.Add(1)
			return "ok", nil
		}, function.WithName("ro"))
		childModel := mockmodel.New("child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-ok")}}}, nil
			}
			return toolCall("ro", `{}`), nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("c1", "reader_a", `{"request":"a"}`),
				makeToolCall("c2", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
				{Name: "reader_b", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "budget-toolcalls", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		last := events[len(events)-1]
		body := mustTerminal(t, last)
		if last.Kind != agent.EventFailed || body.Reason != agent.ReasonBudgetExceeded || body.Scope != agent.ScopeRun {
			t.Fatalf("terminal %s %#v %s", last.Kind, body, eventBlob(events))
		}
		// Parent consumed both tool call slots for reader_a and reader_b; inner ro calls must not execute.
		if toolRuns.Load() != 0 {
			t.Fatalf("inner tool ran %d times past MaxToolCalls=2", toolRuns.Load())
		}
	})

	t.Run("total_max_tool_iterations", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.Context.MaxToolIterations = config.Int(20)
		cfg.Context.TotalMaxToolIterations = config.Int(2)
		cfg.Context.MaxLLMCalls = config.Int(20)
		cfg.Context.TotalMaxLLMCalls = config.Int(20)

		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ok", nil }, function.WithName("ro"))
		childModel := mockmodel.New("child", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("child-ok")}}}, nil
			}
			return toolCall("ro", `{}`), nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("c1", "reader_a", `{"request":"a"}`),
				makeToolCall("c2", "reader_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{Name: "reader_a", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
				{Name: "reader_b", Model: childModel, ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "budget-rounds", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		events := collect(t, h)
		last := events[len(events)-1]
		body := mustTerminal(t, last)
		if last.Kind != agent.EventFailed || body.Reason != agent.ReasonBudgetExceeded || body.Scope != agent.ScopeRun {
			t.Fatalf("terminal %s %#v %s", last.Kind, body, eventBlob(events))
		}
	})
}

func TestGoalModeKeepsRootSerialWhenSubagentConcurrencyConfigured(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	var active, maxSeen atomic.Int32

	makeReader := func(name string) tool.Tool {
		return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
			done := recordMax(&active, &maxSeen)
			defer done()
			time.Sleep(30 * time.Millisecond)
			return "ok-" + name, nil
		}, function.WithName("read_"+name))
	}
	makeChildModel := func(toolName string) model.Model {
		return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done-" + toolName)}}}, nil
			}
			return toolCall(toolName, `{}`), nil
		})
	}
	parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("goal-done")}}}, nil
		}
		return multiToolCalls(
			makeToolCall("call-a", "reader_a", `{"request":"a"}`),
			makeToolCall("call-b", "reader_b", `{"request":"b"}`),
		), nil
	})

	rt, err := New(Options{
		Config: &cfg, Model: parent, DataDir: t.TempDir(),
		Subagents: []SubagentSpec{
			{Name: "reader_a", Model: makeChildModel("read_a"), ToolSpecs: []ToolSpec{{Tool: makeReader("a"), Kind: "read"}}},
			{Name: "reader_b", Model: makeChildModel("read_b"), ToolSpecs: []ToolSpec{{Tool: makeReader("b"), Kind: "read"}}},
		},
		SubagentConcurrency: tool.ConcurrencyConfig{
			Groups: []tool.ConcurrencyGroup{
				{ToolNames: []string{"reader_a", "reader_b"}, Limit: 2},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	h, err := rt.Start(context.Background(), agent.RunRequest{
		UserID: "u", SessionID: "goal-serial", Message: "go", Mode: agent.ModeGoal,
	})
	if err != nil {
		t.Fatal(err)
	}
	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
	}
	if maxSeen.Load() != 1 {
		t.Fatalf("Goal mode ran root subagents in parallel: maxActive=%d", maxSeen.Load())
	}
}

func TestSubagentConcurrencyClonesCallerConfigAndSerializesOtherTools(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	var active, maxSeen atomic.Int32

	roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ro", nil }, function.WithName("ro"))
	otherTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) {
		done := recordMax(&active, &maxSeen)
		defer done()
		time.Sleep(30 * time.Millisecond)
		return "other", nil
	}, function.WithName("other_op"))

	parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if hasToolMessage(req) {
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
		}
		return multiToolCalls(
			makeToolCall("o1", "other_op", `{}`),
			makeToolCall("o2", "other_op", `{}`),
		), nil
	})

	cc := tool.ConcurrencyConfig{
		MaxConcurrency: 2,
		Groups: []tool.ConcurrencyGroup{
			{ToolNames: []string{"reader_a"}, Limit: 2},
		},
	}
	rt, err := New(Options{
		Config: &cfg, Model: parent, DataDir: t.TempDir(),
		ToolSpecs:           []ToolSpec{{Tool: otherTool, Kind: "write"}},
		Subagents:           []SubagentSpec{{Name: "reader_a", Model: mockmodel.New("ra", mockmodel.Echo), ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}}},
		SubagentConcurrency: cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Mutating the caller's slices after New must not change Runtime's cloned config.
	cc.Groups[0].ToolNames[0] = "other_op"
	cc.Groups[0].Limit = 10

	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "clone-serial", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	events := collect(t, h)
	if h.Status().Status != "completed" {
		t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
	}
	if maxSeen.Load() != 1 {
		t.Fatalf("non-parallel tool overlapped after caller slice mutation: maxActive=%d", maxSeen.Load())
	}
}

func TestParallelSubagentCancelParentSubtreeAndMCPBoundaries(t *testing.T) {
	t.Run("cancel_parent_subagent_stops_nested_children_only", func(t *testing.T) {
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite

		var arrived atomic.Int32
		allRunning := make(chan struct{})
		var closeOnce sync.Once
		releaseMidB := make(chan struct{})

		makeLeafTool := func(name string, blockUntilCancel bool) tool.Tool {
			return function.NewFunctionTool(func(ctx context.Context, _ struct{}) (string, error) {
				if arrived.Add(1) == 3 {
					closeOnce.Do(func() { close(allRunning) })
				}
				select {
				case <-allRunning:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				if blockUntilCancel {
					<-ctx.Done()
					return "", ctx.Err()
				}
				select {
				case <-releaseMidB:
					return "ok-" + name, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}, function.WithName("read_"+name))
		}
		makeLeafModel := func(toolName string) model.Model {
			return mockmodel.New("m-"+toolName, func(ctx context.Context, req *model.Request) (*model.Response, error) {
				if hasToolMessage(req) {
					return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done-" + toolName)}}}, nil
				}
				return toolCall(toolName, `{}`), nil
			})
		}
		midAModel := mockmodel.New("mid-a", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("mid-a-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("cl1", "leaf_1", `{"request":"1"}`),
				makeToolCall("cl2", "leaf_2", `{"request":"2"}`),
			), nil
		})
		parent := mockmodel.New("parent", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("root-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("cma", "mid_a", `{"request":"a"}`),
				makeToolCall("cmb", "mid_b", `{"request":"b"}`),
			), nil
		})

		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{
				{
					Name: "mid_a", Model: midAModel,
					Subagents: []SubagentSpec{
						{Name: "leaf_1", Model: makeLeafModel("read_l1"), ToolSpecs: []ToolSpec{{Tool: makeLeafTool("l1", true), Kind: "read"}}},
						{Name: "leaf_2", Model: makeLeafModel("read_l2"), ToolSpecs: []ToolSpec{{Tool: makeLeafTool("l2", true), Kind: "read"}}},
					},
					SubagentConcurrency: tool.ConcurrencyConfig{
						Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"leaf_1", "leaf_2"}, Limit: 2}},
					},
				},
				{
					Name: "mid_b", Model: makeLeafModel("read_mb"),
					ToolSpecs: []ToolSpec{{Tool: makeLeafTool("mb", false), Kind: "read"}},
				},
			},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"mid_a", "mid_b"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		h, err := rt.Start(ctx, agent.RunRequest{UserID: "u", SessionID: "cancel-subtree", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-allRunning:
		case <-ctx.Done():
			t.Fatal("nested subtree never reached barrier")
		}
		ins := h.(agent.RunInspector)
		var midAInv string
		for _, c := range ins.Subagents() {
			if c.AgentID == "mid_a" {
				midAInv = c.InvocationID
			}
		}
		if midAInv == "" {
			t.Fatalf("missing mid_a in %+v", ins.Subagents())
		}
		if err := ins.CancelSubagent(midAInv); err != nil {
			t.Fatalf("CancelSubagent(mid_a): %v", err)
		}
		close(releaseMidB)
		events := collect(t, h)
		if h.Status().Status != "completed" {
			t.Fatalf("status=%+v %s", h.Status(), eventBlob(events))
		}
		byAgent := map[string]agent.SubagentCall{}
		for _, c := range ins.Subagents() {
			byAgent[c.AgentID] = c
		}
		if byAgent["mid_a"].Status != "cancelled" ||
			byAgent["leaf_1"].Status != "cancelled" ||
			byAgent["leaf_2"].Status != "cancelled" ||
			byAgent["mid_b"].Status != "completed" {
			t.Fatalf("unexpected statuses after subtree cancel: %+v", byAgent)
		}
	})

	t.Run("mcp_tools_stay_serial_and_collision_rejected", func(t *testing.T) {
		var active, maxSeen atomic.Int32
		server := mcp.NewServer("fixture", "1")
		server.RegisterTool(mcp.NewTool("op", mcp.WithDescription("slow op"), mcp.WithInputStruct[struct{}]()), mcp.NewTypedToolHandler(func(context.Context, *mcp.CallToolRequest, struct{}) (echoOut, error) {
			done := recordMax(&active, &maxSeen)
			defer done()
			time.Sleep(30 * time.Millisecond)
			return echoOut{Text: "mcp-ok"}, nil
		}))
		srv := httptest.NewServer(server.HTTPHandler())
		defer srv.Close()

		roTool := function.NewFunctionTool(func(context.Context, struct{}) (string, error) { return "ro", nil }, function.WithName("ro"))

		// Non-colliding MCP tool stays serial when SubagentConcurrency is enabled.
		cfg := quietConfig(t)
		cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
		cfg.MCP.Strict = true
		cfg.MCP.Servers = []config.MCPServerConfig{{Name: "fixture", Transport: "streamable", URL: srv.URL + "/mcp"}}
		parent := mockmodel.New("mcp-serial", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			if hasToolMessage(req) {
				return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("mcp-done")}}}, nil
			}
			return multiToolCalls(
				makeToolCall("m1", "fixture_op", `{}`),
				makeToolCall("m2", "fixture_op", `{}`),
			), nil
		})
		rt, err := New(Options{
			Config: &cfg, Model: parent, DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{Name: "reader_a", Model: mockmodel.New("ra", mockmodel.Echo), ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}}},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"reader_a"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "mcp-serial", Message: "go"})
		if err != nil {
			rt.Close()
			t.Fatal(err)
		}
		collect(t, h)
		rt.Close()
		if maxSeen.Load() != 1 {
			t.Fatalf("MCP tool overlapped: maxActive=%d", maxSeen.Load())
		}

		// MCP tool whose qualified name collides with a parallel subagent is rejected.
		rtCollide, err := New(Options{
			Config: &cfg, Model: mockmodel.New("collide", mockmodel.Echo), DataDir: t.TempDir(),
			Subagents: []SubagentSpec{{Name: "fixture_op", Model: mockmodel.New("ra", mockmodel.Echo), ToolSpecs: []ToolSpec{{Tool: roTool, Kind: "read"}}}},
			SubagentConcurrency: tool.ConcurrencyConfig{
				Groups: []tool.ConcurrencyGroup{{ToolNames: []string{"fixture_op"}, Limit: 2}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rtCollide.Close()
		_, err = rtCollide.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "mcp-collide", Message: "go"})
		if !errors.Is(err, agent.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig on MCP collision, got %v", err)
		}
	})
}
