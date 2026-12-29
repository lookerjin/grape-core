package trpcruntime_test

import (
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	infra "github.com/lookerjin/grape-core/model"
	grape "github.com/lookerjin/grape-core/runtime/trpc"
)

func TestExplicitSummaryResponsesNativeHistoryAndCheckpoints(t *testing.T) {
	const apiKey = "fixture-responses-summary-key"
	const reasoning1 = `{"type":"reasoning","id":"rs_turn1","summary":[],"encrypted_content":"cipher-turn-1","extension":{"keep":true}}`
	const call1 = `{"type":"function_call","id":"fc_1","name":"read_file","call_id":"call_1","arguments":"{\"file_name\":\"notes.txt\"}","status":"completed"}`
	const reasoning2 = `{"type":"reasoning","id":"rs_turn2","summary":[],"encrypted_content":"cipher-turn-2","extension":{"keep":true}}`
	const call2 = `{"type":"function_call","id":"fc_2","name":"list_file","call_id":"call_2","arguments":"{}","status":"completed"}`

	var failSummary atomic.Bool
	var summaryRequests atomic.Int32
	var turn3RawInput atomic.Value

	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+apiKey {
			t.Errorf("unexpected route/auth: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req wireResponsesRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Errorf("invalid responses JSON: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body := string(raw)

		// Detect explicit summarization request.
		if strings.Contains(body, "<conversation>") {
			summaryRequests.Add(1)
			if failSummary.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":{"message":"summary backend failed","type":"server_error"}}`))
				return
			}
			out := `[{"type":"message","id":"msg_sum","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"RESPONSES_SUMMARY_TURN1","annotations":[]}]}]`
			writeResponsesCompletion(w, req.Stream, 100, out)
			return
		}

		// Turn 1: trigger read_file call_1, then answer.
		if strings.Contains(body, "first-responses-turn") && !strings.Contains(body, "second-responses-turn") {
			if strings.Contains(body, `"call_id":"call_1"`) && strings.Contains(body, `"type":"function_call_output"`) {
				out := `[{"type":"message","id":"msg_t1","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"turn1-answer","annotations":[]}]}]`
				writeResponsesCompletion(w, req.Stream, 2, out)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			writeResponsesItem(w, 0, reasoning1)
			writeResponsesItem(w, 1, call1)
			writeResponsesCompletion(w, true, 1, "["+reasoning1+","+call1+"]")
			return
		}

		// Turn 2: trigger list_file call_2, then answer.
		if strings.Contains(body, "second-responses-turn") && !strings.Contains(body, "third-responses-turn") {
			if strings.Contains(body, `"call_id":"call_2"`) && strings.Contains(body, `"type":"function_call_output"`) {
				out := `[{"type":"message","id":"msg_t2","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"turn2-answer","annotations":[]}]}]`
				writeResponsesCompletion(w, req.Stream, 4, out)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			writeResponsesItem(w, 0, reasoning2)
			writeResponsesItem(w, 1, call2)
			writeResponsesCompletion(w, true, 3, "["+reasoning2+","+call2+"]")
			return
		}

		// Turn 3 (after summary): capture wire body for assertions.
		if strings.Contains(body, "third-responses-turn") {
			turn3RawInput.Store(body)
		}
		out := `[{"type":"message","id":"msg_next","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"next-answer","annotations":[]}]}]`
		writeResponsesCompletion(w, req.Stream, 5, out)
	}))
	defer remote.Close()

	dir := t.TempDir()
	scope := infra.Scope{App: "responses-summary", User: "owner"}
	reg, err := infra.Open(infra.Options{Scope: scope, Database: filepath.Join(dir, "models.db"), Store: &infra.MemoryStore{}, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()

	t.Setenv("GRAPE_RESP_SUMMARY_KEY", apiKey)
	conn, err := reg.AddEnv(t.Context(), infra.Provider{ID: "fixture", Protocol: infra.Responses, Endpoint: remote.URL + "/v1"}, "fixture", "GRAPE_RESP_SUMMARY_KEY")
	if err != nil {
		t.Fatal(err)
	}
	ref := agent.ModelRef{ConnectionID: conn.ID, ModelID: "fixture-model"}
	if err := reg.SetDefault(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	otherConn, err := reg.AddKey(t.Context(), infra.Provider{ID: "other", Protocol: infra.Chat, Endpoint: remote.URL + "/v1"}, "other", "other-key")
	if err != nil {
		t.Fatal(err)
	}
	otherRef := agent.ModelRef{ConnectionID: otherConn.ID, ModelID: "other-model"}

	cfg := config.Default()
	cfg.Model.Generation.Stream = new(true)
	cfg.Context.Summary.Enabled = true
	cfg.Workspace.Root = t.TempDir()
	if err := os.WriteFile(filepath.Join(cfg.Workspace.Root, "notes.txt"), []byte("responses fixture notes"), 0o600); err != nil {
		t.Fatal(err)
	}

	rt, err := grape.New(grape.Options{Config: &cfg, DataDir: dir, ModelRegistry: reg, TurnCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	// Run Turn 1 and Turn 2 on Responses session.
	st, _, tools := runResponsesTurn(t, rt, agent.RunRequest{UserID: scope.User, SessionID: "native", Message: "first-responses-turn", ModelRef: &ref})
	if st.Status != "completed" || tools != 1 {
		t.Fatalf("turn 1: status=%+v tools=%d", st, tools)
	}
	st, _, tools = runResponsesTurn(t, rt, agent.RunRequest{UserID: scope.User, SessionID: "native", Message: "second-responses-turn", ModelRef: &ref})
	if st.Status != "completed" || tools != 1 {
		t.Fatalf("turn 2: status=%+v tools=%d", st, tools)
	}
	if summaryRequests.Load() != 0 {
		t.Fatalf("auto summary triggered on Responses session: %d", summaryRequests.Load())
	}

	// Permission and connection-ownership boundaries.
	if _, err := rt.SummarizeSession(t.Context(), agent.SessionSummaryRequest{UserID: "wrong-user", SessionID: "native"}); !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatalf("wrong user: %v", err)
	}
	if _, err := rt.SummarizeSession(t.Context(), agent.SessionSummaryRequest{UserID: scope.User, SessionID: "native", ModelRef: &otherRef}); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("cross-connection summary on Responses session: %v", err)
	}

	// Summary failure must NOT poison grape_native_sessions; session keeps working.
	failSummary.Store(true)
	if _, err := rt.SummarizeSession(t.Context(), agent.SessionSummaryRequest{UserID: scope.User, SessionID: "native"}); !errors.Is(err, agent.ErrModel) {
		t.Fatalf("expected ErrModel on summary failure, got %v", err)
	}
	failSummary.Store(false)

	// Explicit summarization using registry default ModelRef.
	res, err := rt.SummarizeSession(t.Context(), agent.SessionSummaryRequest{UserID: scope.User, SessionID: "native"})
	if err != nil {
		t.Fatalf("SummarizeSession on Responses: %v", err)
	}
	if res.Status != agent.SessionSummaryCreated || res.Summary != "RESPONSES_SUMMARY_TURN1" || res.ConnectionID != conn.ID || res.Model != "fixture-model" {
		t.Fatalf("unexpected summary result: %+v", res)
	}
	if res.Usage == nil || res.Usage.TotalTokens != 5 {
		t.Fatalf("expected usage from Responses summary call, got %+v", res.Usage)
	}

	// Turn 3 must inject RESPONSES_SUMMARY_TURN1, exclude Turn 1's native items,
	// and preserve Turn 2's native reasoning + function_call + output + msg phase verbatim!
	st, _, _ = runResponsesTurn(t, rt, agent.RunRequest{UserID: scope.User, SessionID: "native", Message: "third-responses-turn", ModelRef: &ref})
	if st.Status != "completed" {
		t.Fatalf("turn 3 after summary: %+v", st)
	}
	wireBody, _ := turn3RawInput.Load().(string)
	if !strings.Contains(wireBody, "RESPONSES_SUMMARY_TURN1") {
		t.Fatalf("turn 3 wire request missing summary: %s", wireBody)
	}
	if strings.Contains(wireBody, "cipher-turn-1") || strings.Contains(wireBody, `"call_id":"call_1"`) {
		t.Fatalf("turn 3 replayed summarized Turn 1 native items: %s", wireBody)
	}
	if !strings.Contains(wireBody, "cipher-turn-2") || !strings.Contains(wireBody, `"call_id":"call_2"`) || !strings.Contains(wireBody, `"phase":"final_answer"`) {
		t.Fatalf("turn 3 lost Turn 2 native items: %s", wireBody)
	}

	// Checkpoints, fork before summary boundary, and rewind regression on Responses session.
	marks, err := rt.Checkpoints(t.Context(), scope.User, "native")
	if err != nil || len(marks) != 4 { // baseline + 3 turns
		t.Fatalf("checkpoints: %+v err=%v", marks, err)
	}
	turn1Checkpoint := marks[1].RunID
	forkID, err := rt.ForkSession(t.Context(), scope.User, "native", turn1Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ = runResponsesTurn(t, rt, agent.RunRequest{UserID: scope.User, SessionID: forkID, Message: "fork-responses-turn", ModelRef: &ref})
	if st.Status != "completed" {
		t.Fatalf("fork turn: %+v", st)
	}
	if err := rt.RewindSession(t.Context(), scope.User, "native", turn1Checkpoint); err != nil {
		t.Fatal(err)
	}
	st, _, _ = runResponsesTurn(t, rt, agent.RunRequest{UserID: scope.User, SessionID: "native", Message: "after-rewind-turn", ModelRef: &ref})
	if st.Status != "completed" {
		t.Fatalf("after rewind turn: %+v", st)
	}
}
