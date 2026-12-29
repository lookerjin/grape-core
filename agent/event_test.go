package agent

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestTerminalAndJSONRoundTrip(t *testing.T) {
	evt := Event{
		RunID:       "run",
		SessionID:   "sess",
		AgentID:     "grape",
		ModelCallID: "call-1",
		Kind:        EventCompleted,
		Sequence:    4,
		Time:        time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC),
		Payload:     MustPayload(TerminalPayload{Status: "completed"}),
		Usage: &Usage{
			Source:                "provider",
			CallID:                "call-1",
			ResponseID:            "resp-1",
			Model:                 "gpt-4o-2024-08-06",
			ModelStatus:           UsageModelReported,
			PromptCacheAccounting: PromptCacheAccountingInclusive,
			PromptTokens:          2,
			CompletionTokens:      3,
			TotalTokens:           5,
		},
	}
	if !evt.Terminal() {
		t.Fatal("completed is not terminal")
	}
	raw, err := json.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.RunID != evt.RunID || back.SessionID != evt.SessionID || back.ModelCallID != "call-1" || back.Sequence != 4 || !back.Terminal() {
		t.Fatalf("%#v", back)
	}
	if back.Usage == nil || back.Usage.TotalTokens != 5 ||
		back.Usage.CallID != "call-1" || back.Usage.ResponseID != "resp-1" ||
		back.Usage.Model != "gpt-4o-2024-08-06" || back.Usage.ModelStatus != UsageModelReported ||
		back.Usage.PromptCacheAccounting != PromptCacheAccountingInclusive {
		t.Fatalf("usage %#v", back.Usage)
	}
	var body TerminalPayload
	if err := json.Unmarshal(back.Payload, &body); err != nil || body.Status != "completed" {
		t.Fatalf("payload %s err %v", back.Payload, err)
	}
	text := Event{Kind: EventText, Payload: MustPayload(TextPayload{Text: "hi"})}
	if text.Terminal() {
		t.Fatal("text is terminal")
	}
	failed := Event{Kind: EventFailed}
	cancelled := Event{Kind: EventCancelled}
	if !failed.Terminal() || !cancelled.Terminal() {
		t.Fatal("failure states are not terminal")
	}
}

func TestErrorUnwrap(t *testing.T) {
	err := Wrap(ErrPermissionDenied, "write", errors.New("no"))
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatal(err)
	}
	var pub *Error
	if !errors.As(err, &pub) || pub.Op != "write" {
		t.Fatalf("%#v", err)
	}
	if !AsKind(Invalid("model", errors.New("missing")), ErrInvalidConfig) {
		t.Fatal("invalid config kind")
	}
	if !AsKind(Wrap(ErrUsageStorage, "usage", errors.New("disk full")), ErrUsageStorage) {
		t.Fatal("usage storage kind")
	}
	if !AsKind(Wrap(ErrUsageCursorExpired, "usage", errors.New("pruned")), ErrUsageCursorExpired) {
		t.Fatal("usage cursor expired kind")
	}
}

func TestToolOutcomeJSONRoundTrip(t *testing.T) {
	boolPtr := func(v bool) *bool { return &v }
	cases := []struct {
		name        string
		payload     ToolPayload
		history     HistoryMessage
		wantJSONHas []string
		wantJSONNot []string
	}{
		{
			name:        "stateless",
			payload:     ToolPayload{Name: "read_file", CallID: "c0", Result: json.RawMessage(`"ok"`)},
			history:     HistoryMessage{EventID: "e0", Role: "tool", ToolID: "c0", ToolName: "read_file", Text: "ok"},
			wantJSONNot: []string{`"status"`, `"is_error"`, `"error"`, `"tool_status"`, `"tool_is_error"`, `"tool_error"`},
		},
		{
			name:        "ok",
			payload:     ToolPayload{Name: "echo", CallID: "c1", Result: json.RawMessage(`"same"`), Status: ToolStatusOK, IsError: boolPtr(false)},
			history:     HistoryMessage{EventID: "e1", Role: "tool", ToolID: "c1", ToolName: "echo", Text: "same", ToolStatus: ToolStatusOK, ToolIsError: boolPtr(false)},
			wantJSONHas: []string{`"status":"ok"`, `"is_error":false`, `"tool_status":"ok"`, `"tool_is_error":false`},
			wantJSONNot: []string{`"error"`, `"tool_error"`},
		},
		{
			name:        "result_error",
			payload:     ToolPayload{Name: "echo", CallID: "c2", Result: json.RawMessage(`"same"`), Status: ToolStatusResultError, IsError: boolPtr(true), Error: "MCP tool returned an error result"},
			history:     HistoryMessage{EventID: "e2", Role: "tool", ToolID: "c2", ToolName: "echo", Text: "same", ToolStatus: ToolStatusResultError, ToolIsError: boolPtr(true), ToolError: "MCP tool returned an error result"},
			wantJSONHas: []string{`"status":"result_error"`, `"is_error":true`, `"error":"MCP tool returned an error result"`, `"tool_status":"result_error"`, `"tool_is_error":true`, `"tool_error":"MCP tool returned an error result"`},
		},
		{
			name:        "transport_error",
			payload:     ToolPayload{Name: "echo", CallID: "c3", Result: json.RawMessage(`"tool execution error"`), Status: ToolStatusTransportError, Error: "eof"},
			history:     HistoryMessage{EventID: "e3", Role: "tool", ToolID: "c3", ToolName: "echo", Text: "tool execution error", ToolStatus: ToolStatusTransportError, ToolError: "eof"},
			wantJSONHas: []string{`"status":"transport_error"`, `"error":"eof"`, `"tool_status":"transport_error"`, `"tool_error":"eof"`},
			wantJSONNot: []string{`"is_error"`, `"tool_is_error"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pRaw, err := json.Marshal(tc.payload)
			if err != nil {
				t.Fatal(err)
			}
			hRaw, err := json.Marshal(tc.history)
			if err != nil {
				t.Fatal(err)
			}
			combined := string(pRaw) + "\n" + string(hRaw)
			for _, sub := range tc.wantJSONHas {
				if !jsonContains(combined, sub) {
					t.Fatalf("missing %s in %s", sub, combined)
				}
			}
			for _, sub := range tc.wantJSONNot {
				if jsonContains(combined, sub) {
					t.Fatalf("unexpected %s in %s", sub, combined)
				}
			}
			var gotP ToolPayload
			if err := json.Unmarshal(pRaw, &gotP); err != nil {
				t.Fatal(err)
			}
			if gotP.Status != tc.payload.Status || gotP.Error != tc.payload.Error || !sameBoolPtr(gotP.IsError, tc.payload.IsError) {
				t.Fatalf("payload roundtrip mismatch: got %+v want %+v", gotP, tc.payload)
			}
			var gotH HistoryMessage
			if err := json.Unmarshal(hRaw, &gotH); err != nil {
				t.Fatal(err)
			}
			if gotH.ToolStatus != tc.history.ToolStatus || gotH.ToolError != tc.history.ToolError || !sameBoolPtr(gotH.ToolIsError, tc.history.ToolIsError) {
				t.Fatalf("history roundtrip mismatch: got %+v want %+v", gotH, tc.history)
			}
		})
	}
}

func sameBoolPtr(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func jsonContains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
