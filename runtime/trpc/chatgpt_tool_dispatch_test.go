package trpcruntime

import (
	"bytes"
	"context"
	"testing"

	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/model/openai/sdkv3/responses"
	"trpc.group/trpc-go/trpc-agent-go/tool"
)

type stubDeclTool struct {
	decl *tool.Declaration
}

func (s *stubDeclTool) Declaration() *tool.Declaration { return s.decl }

func TestChatGPTNamespaceResolutionAndProjection(t *testing.T) {
	inner := responses.New("fixture-model")
	chatGPTModel := &countingModel{inner: inner, chatGPT: true, nativeOwner: "owner"}
	plainModel := &countingModel{inner: inner, chatGPT: false, nativeOwner: "owner"}

	providerData := func(payload string) *model.ProviderData {
		return &model.ProviderData{
			Protocol: "openai.responses",
			Model:    "fixture-model",
			Payload:  []byte(payload),
		}
	}

	t.Run("resolves grape_tools call and preserves native payload", func(t *testing.T) {
		payload := `[{"type":"function_call","id":"fc_1","name":"list_file","namespace":"grape_tools","call_id":"call_1","arguments":"{}","status":"completed"}]`
		data := providerData(payload)
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"list_file": &stubDeclTool{decl: &tool.Declaration{Name: "list_file"}},
			},
		}
		msg, err := chatGPTModel.ProjectProviderDataWithRequest(req, data)
		if err != nil {
			t.Fatalf("ProjectProviderDataWithRequest failed: %v", err)
		}
		if len(msg.ToolCalls) != 1 || msg.ToolCalls[0].ID != "call_1" || msg.ToolCalls[0].Function.Name != "list_file" {
			t.Fatalf("unexpected projected tool calls: %+v", msg.ToolCalls)
		}
		if !bytes.Equal(data.Payload, []byte(payload)) || !bytes.Equal(msg.ProviderData.Payload, []byte(payload)) {
			t.Fatalf("native ProviderData payload was mutated: %s", msg.ProviderData.Payload)
		}
	})

	t.Run("maps wire name to distinct registered key", func(t *testing.T) {
		payload := `[{"type":"function_call","id":"fc_alias","name":"wire_probe","namespace":"grape_tools","call_id":"call_alias","arguments":"{}","status":"completed"}]`
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"reg_alias": &stubDeclTool{decl: &tool.Declaration{Name: "wire_probe"}},
			},
		}
		msg, err := chatGPTModel.ProjectProviderDataWithRequest(req, providerData(payload))
		if err != nil {
			t.Fatalf("ProjectProviderDataWithRequest failed: %v", err)
		}
		if len(msg.ToolCalls) != 1 || msg.ToolCalls[0].Function.Name != "reg_alias" {
			t.Fatalf("expected registered key reg_alias, got %+v", msg.ToolCalls)
		}
	})

	t.Run("rejects duplicate wire names across keys", func(t *testing.T) {
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"first":  &stubDeclTool{decl: &tool.Declaration{Name: "dup_tool"}},
				"second": &stubDeclTool{decl: &tool.Declaration{Name: "dup_tool"}},
			},
		}
		if _, err := chatGPTToolBindings(req); err == nil {
			t.Fatal("chatGPTToolBindings accepted duplicate wire names")
		}
		if _, err := chatGPTModel.generateResponses(context.Background(), req); err == nil {
			t.Fatal("generateResponses accepted duplicate wire names")
		}
		payload := `[{"type":"function_call","id":"fc_dup","name":"dup_tool","namespace":"grape_tools","call_id":"call_dup","arguments":"{}","status":"completed"}]`
		if _, err := chatGPTModel.ProjectProviderDataWithRequest(req, providerData(payload)); err == nil {
			t.Fatal("ProjectProviderDataWithRequest accepted duplicate wire names")
		}
	})

	t.Run("avoids collision with literal qualified tool name", func(t *testing.T) {
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"list_file": &stubDeclTool{decl: &tool.Declaration{Name: "list_file"}},
				infra.ChatGPTToolNamespace + ".list_file": &stubDeclTool{decl: &tool.Declaration{Name: infra.ChatGPTToolNamespace + ".list_file"}},
			},
		}
		bindings, err := chatGPTToolBindings(req)
		if err != nil {
			t.Fatalf("chatGPTToolBindings failed: %v", err)
		}
		// Simulate plainToolPlan response for {"namespace":"grape_tools","name":"list_file"}:
		// upstream projected it as "grape_tools.list_file", but native payload identifies "list_file".
		shortPayload := `[{"type":"function_call","id":"fc_short","name":"list_file","namespace":"grape_tools","call_id":"call_short","arguments":"{}","status":"completed"}]`
		resolved, err := resolveChatGPTToolCalls(providerData(shortPayload), []model.ToolCall{{
			Type:     "function",
			ID:       "call_short",
			Function: model.FunctionDefinitionParam{Name: infra.ChatGPTToolNamespace + ".list_file", Arguments: []byte("{}")},
		}}, bindings, true)
		if err != nil {
			t.Fatalf("resolveChatGPTToolCalls failed for short name: %v", err)
		}
		if len(resolved) != 1 || resolved[0].Function.Name != "list_file" {
			t.Fatalf("expected list_file, got %+v", resolved)
		}

		// Calling the literal qualified name inside grape_tools resolves to that literal tool.
		qualPayload := `[{"type":"function_call","id":"fc_qual","name":"grape_tools.list_file","namespace":"grape_tools","call_id":"call_qual","arguments":"{}","status":"completed"}]`
		resolved, err = resolveChatGPTToolCalls(providerData(qualPayload), []model.ToolCall{{
			Type:     "function",
			ID:       "call_qual",
			Function: model.FunctionDefinitionParam{Name: "grape_tools.grape_tools.list_file", Arguments: []byte("{}")},
		}}, bindings, true)
		if err != nil {
			t.Fatalf("resolveChatGPTToolCalls failed for literal qualified name: %v", err)
		}
		if len(resolved) != 1 || resolved[0].Function.Name != "grape_tools.list_file" {
			t.Fatalf("expected grape_tools.list_file, got %+v", resolved)
		}

		// Calling the literal qualified name WITHOUT namespace must be rejected.
		barePayload := `[{"type":"function_call","id":"fc_bare","name":"grape_tools.list_file","call_id":"call_bare","arguments":"{}","status":"completed"}]`
		if _, err := resolveChatGPTToolCalls(providerData(barePayload), []model.ToolCall{{
			Type:     "function",
			ID:       "call_bare",
			Function: model.FunctionDefinitionParam{Name: "grape_tools.list_file", Arguments: []byte("{}")},
		}}, bindings, true); err == nil {
			t.Fatal("empty namespace call to literal qualified name was accepted")
		}

		// Upstream ProjectProviderDataWithRequest fails closed on the unresolved ambiguity.
		if _, err := chatGPTModel.ProjectProviderDataWithRequest(req, providerData(shortPayload)); err == nil {
			t.Fatal("ProjectProviderDataWithRequest did not fail closed on ambiguous qualified key")
		}
	})

	t.Run("rejects unknown namespace, empty namespace, unknown tool, nil request, and call_id mismatch", func(t *testing.T) {
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"list_file": &stubDeclTool{decl: &tool.Declaration{Name: "list_file"}},
				"typed_nil": (*stubDeclTool)(nil),
				"nil_decl":  &stubDeclTool{decl: nil},
			},
		}
		badPayloads := []struct {
			name    string
			payload string
		}{
			{"wrong_namespace", `[{"type":"function_call","id":"fc_1","name":"list_file","namespace":"other_ns","call_id":"call_1","arguments":"{}","status":"completed"}]`},
			{"empty_namespace", `[{"type":"function_call","id":"fc_1","name":"list_file","call_id":"call_1","arguments":"{}","status":"completed"}]`},
			{"unknown_tool", `[{"type":"function_call","id":"fc_1","name":"unknown_tool","namespace":"grape_tools","call_id":"call_1","arguments":"{}","status":"completed"}]`},
			{"qualified_name_not_registered", `[{"type":"function_call","id":"fc_1","name":"grape_tools.list_file","namespace":"grape_tools","call_id":"call_1","arguments":"{}","status":"completed"}]`},
		}
		for _, tc := range badPayloads {
			if _, err := chatGPTModel.ProjectProviderDataWithRequest(req, providerData(tc.payload)); err == nil {
				t.Errorf("%s: expected error from ProjectProviderDataWithRequest", tc.name)
			}
		}
		validPayload := `[{"type":"function_call","id":"fc_1","name":"list_file","namespace":"grape_tools","call_id":"call_1","arguments":"{}","status":"completed"}]`
		if _, err := chatGPTModel.ProjectProviderData(providerData(validPayload)); err == nil {
			t.Error("ProjectProviderData without request accepted namespaced ChatGPT call")
		}
		bindings, err := chatGPTToolBindings(req)
		if err != nil {
			t.Fatalf("chatGPTToolBindings failed with nil entries: %v", err)
		}
		if _, err := resolveChatGPTToolCalls(providerData(validPayload), []model.ToolCall{{
			Type:     "function",
			ID:       "different_call_id",
			Function: model.FunctionDefinitionParam{Name: "grape_tools.list_file"},
		}}, bindings, true); err == nil {
			t.Error("mismatched call_id was accepted")
		}
		if _, err := resolveChatGPTToolCalls(providerData(validPayload), nil, bindings, true); err == nil {
			t.Error("missing projected tool call was accepted")
		}
	})

	t.Run("text-only projection without request succeeds", func(t *testing.T) {
		textPayload := `[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello","annotations":[]}]}]`
		msg, err := chatGPTModel.ProjectProviderData(providerData(textPayload))
		if err != nil || msg.Content != "hello" || len(msg.ToolCalls) != 0 {
			t.Fatalf("text-only ProjectProviderData failed: msg=%+v err=%v", msg, err)
		}
	})

	t.Run("non-ChatGPT Responses model remains unchanged", func(t *testing.T) {
		req := &model.Request{
			Tools: map[string]tool.Tool{
				"list_file": &stubDeclTool{decl: &tool.Declaration{Name: "list_file"}},
			},
		}
		plainPayload := `[{"type":"function_call","id":"fc_plain","name":"list_file","call_id":"call_plain","arguments":"{}","status":"completed"}]`
		msg, err := plainModel.ProjectProviderDataWithRequest(req, providerData(plainPayload))
		if err != nil || len(msg.ToolCalls) != 1 || msg.ToolCalls[0].Function.Name != "list_file" {
			t.Fatalf("non-ChatGPT bare call failed: msg=%+v err=%v", msg, err)
		}
		nsPayload := `[{"type":"function_call","id":"fc_ns","name":"list_file","namespace":"grape_tools","call_id":"call_ns","arguments":"{}","status":"completed"}]`
		msg, err = plainModel.ProjectProviderDataWithRequest(req, providerData(nsPayload))
		if err != nil || len(msg.ToolCalls) != 1 || msg.ToolCalls[0].Function.Name != "grape_tools.list_file" {
			t.Fatalf("non-ChatGPT namespaced call should retain upstream behavior, got msg=%+v err=%v", msg, err)
		}
	})
}
