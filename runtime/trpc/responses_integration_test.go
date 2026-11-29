package trpcruntime_test

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	infra "github.com/lookerjin/grape-core/model"
	grape "github.com/lookerjin/grape-core/runtime/trpc"
)

type wireResponsesRequest struct {
	Model   string           `json:"model"`
	Stream  bool             `json:"stream"`
	Store   *bool            `json:"store"`
	Input   []jsontext.Value `json:"input"`
	Tools   []jsontext.Value `json:"tools"`
	Include []string         `json:"include"`
}

const fixtureReasoning = `{"type":"reasoning","id":"rs_fixture","summary":[],"encrypted_content":"fixture-done-cipher","extension":{"keep":true}}`

func writeResponsesCompletion(w http.ResponseWriter, stream bool, id int32, output string) {
	response := fmt.Sprintf(`{"id":"resp_%d","model":"fixture-model","status":"completed","output":%s,"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}`, id, output)
	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":%s}\n\n", response)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, response)
}

func writeResponsesItem(w http.ResponseWriter, i int, item string) {
	fmt.Fprintf(w, "data: {\"type\":\"response.output_item.done\",\"output_index\":%d,\"item\":%s}\n\n", i, item)
}

func runResponsesTurn(t *testing.T, rt *grape.Runtime, q agent.RunRequest) (agent.RunStatus, string, int) {
	t.Helper()
	h, err := rt.Start(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	var events strings.Builder
	var toolEnds int
	for e := range h.Events() {
		events.Write(e.Payload)
		if e.Kind == agent.EventToolEnd {
			toolEnds++
		}
	}
	return h.Status(), events.String(), toolEnds
}

func TestResponsesNativeHistoryThroughSQLite(t *testing.T) {
	const toolKey = "fixture-api-key-registered"
	const callA = `{"type":"function_call","id":"fc_a","name":"list_file","call_id":"call_a","arguments":"{}","status":"completed"}`
	const callB = `{"type":"function_call","id":"fc_b","name":"read_file","call_id":"call_b","arguments":"{\"file_name\":\"notes.txt\"}","status":"completed"}`
	const interruptedCall = `{"type":"function_call","id":"fc_interrupted","name":"read_file","call_id":"call_interrupted","arguments":"{\"file_name\":\"notes.txt\"}","status":"completed"}`
	var calls atomic.Int32
	var interrupted atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+toolKey ||
			r.Header.Get("X-Untrusted") != "" {
			t.Error("wrong API key route or injected headers")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := io.ReadAll(r.Body)
		var req wireResponsesRequest
		if err != nil || json.Unmarshal(raw, &req) != nil || req.Store == nil || *req.Store || len(req.Include) == 0 ||
			req.Include[0] != "reasoning.encrypted_content" {
			t.Error("invalid Responses request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		call := calls.Add(1)
		if interrupted.CompareAndSwap(1, 2) {
			w.Header().Set("Content-Type", "text/event-stream")
			writeResponsesItem(w, 0, interruptedCall)
			writeResponsesCompletion(w, true, call, "["+interruptedCall+"]")
			return
		}
		if interrupted.CompareAndSwap(2, 0) {
			if !slices.ContainsFunc(req.Input, func(item jsontext.Value) bool {
				return strings.Contains(string(item), `"type":"function_call_output"`) &&
					strings.Contains(string(item), `"call_id":"call_interrupted"`) && strings.Contains(string(item), "fixture notes")
			}) {
				t.Error("interrupted request did not include the executed tool's result")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial only\"}\n\n")
			return
		}
		if call == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			writeResponsesItem(w, 0, fixtureReasoning)
			writeResponsesItem(w, 1, callA)
			writeResponsesItem(w, 2, callB)
			terminal := strings.Replace(fixtureReasoning, "fixture-done-cipher", "terminal-cipher", 1)
			writeResponsesCompletion(w, true, call, "["+terminal+","+callA+","+callB+"]")
			return
		}
		var native []string
		for _, raw := range req.Input {
			var item struct {
				ID        string `json:"id"`
				Type      string `json:"type"`
				CallID    string `json:"call_id"`
				Encrypted string `json:"encrypted_content"`
				Phase     string `json:"phase"`
				Output    string `json:"output"`
				Extension struct {
					Keep bool `json:"keep"`
				} `json:"extension"`
			}
			if json.Unmarshal(raw, &item) != nil {
				t.Error("invalid replay item")
			}
			switch {
			case item.ID == "rs_fixture":
				if item.Encrypted != "fixture-done-cipher" || !item.Extension.Keep {
					t.Error("reasoning item was altered before replay")
				}
				native = append(native, "reasoning")
			case item.Type == "function_call":
				native = append(native, item.CallID)
			case item.Type == "function_call_output":
				if item.CallID == "call_b" && !strings.Contains(item.Output, "fixture notes") {
					t.Errorf("read tool output missing for %s", item.CallID)
				}
				native = append(native, "output_"+item.CallID)
			case strings.HasPrefix(item.ID, "msg_"):
				if item.Phase != "final_answer" {
					t.Error("native phase lost")
				}
			}
		}
		if len(native) < 5 || strings.Join(native[:3], ",") != "reasoning,call_a,call_b" ||
			!strings.Contains(strings.Join(native[3:5], ","), "output_call_a") ||
			!strings.Contains(strings.Join(native[3:5], ","), "output_call_b") {
			t.Errorf("native call/result replay order: %v", native)
		}
		out := fmt.Sprintf(`[{"type":"message","id":"msg_%d","role":"assistant","status":"completed","phase":"final_answer","content":[{"type":"output_text","text":"fixture finished","annotations":[]}]}]`, call)
		writeResponsesCompletion(w, req.Stream, call, out)
	}))
	defer remote.Close()
	dir := t.TempDir()
	scope := infra.Scope{App: "responses-fixture", User: "owner"}
	reg, err := infra.Open(infra.Options{Scope: scope, Database: filepath.Join(dir, "models.db"), Store: &infra.MemoryStore{}, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	add := func(key string) agent.ModelRef {
		t.Helper()
		c, err := reg.AddKey(t.Context(), infra.Provider{ID: "fixture", Protocol: infra.Responses, Endpoint: remote.URL + "/v1"}, "fixture", key)
		if err != nil {
			t.Fatal(err)
		}
		return agent.ModelRef{ConnectionID: c.ID, ModelID: "fixture-model"}
	}
	t.Setenv("GRAPE_TEST_RESPONSES_KEY", toolKey)
	conn, err := reg.AddEnv(t.Context(), infra.Provider{ID: "fixture", Protocol: infra.Responses, Endpoint: remote.URL + "/v1"}, "fixture", "GRAPE_TEST_RESPONSES_KEY")
	if err != nil {
		t.Fatal(err)
	}
	ref, other := agent.ModelRef{ConnectionID: conn.ID, ModelID: "fixture-model"}, add("fixture-other-key")
	cfg := config.Default()
	cfg.Model.Generation.Stream = new(true)
	cfg.Workspace.Root = t.TempDir()
	if err := os.WriteFile(filepath.Join(cfg.Workspace.Root, "notes.txt"), []byte("fixture notes"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENAI_API_KEY", "fixture-environment-key")
	t.Setenv("OPENAI_CUSTOM_HEADERS", "X-Untrusted: fixture-header")
	checkpointsEnabled := true
	open := func() *grape.Runtime {
		t.Helper()
		rt, err := grape.New(grape.Options{Config: &cfg, DataDir: dir, ModelRegistry: reg, TurnCheckpoints: checkpointsEnabled})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}
	rt := open()
	defer func() { _ = rt.Close() }()
	q := agent.RunRequest{UserID: scope.User, SessionID: "native", Message: "use the local tools", ModelRef: &ref}
	status, events, tools := runResponsesTurn(t, rt, q)
	if status.Status != "completed" || tools != 2 || calls.Load() != 2 || strings.Contains(events, "fixture-done-cipher") {
		t.Fatalf("first turn status=%+v, tool ends=%d, requests=%d", status, tools, calls.Load())
	}
	checkpoints, err := rt.Checkpoints(t.Context(), q.UserID, q.SessionID)
	if err != nil || len(checkpoints) != 2 {
		t.Fatalf("initial checkpoints: %+v %v", checkpoints, err)
	}
	var checkpoint string
	for _, c := range checkpoints {
		if !c.Baseline {
			checkpoint = c.RunID
		}
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt = open()
	q.Message = "after reopen"
	status, _, _ = runResponsesTurn(t, rt, q)
	if status.Status != "completed" {
		t.Fatal(status)
	}

	otherRequest := q
	otherRequest.ModelRef = &other
	before := calls.Load()
	if _, err := rt.Start(t.Context(), otherRequest); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("cross-connection turn: %v", err)
	}
	if _, err := rt.AskSide(t.Context(), q.UserID, q.SessionID, "cross-connection side question", &other); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("cross-connection side question: %v", err)
	}
	if calls.Load() != before {
		t.Fatal("cross-connection request reached inference")
	}
	t.Setenv("GRAPE_TEST_RESPONSES_KEY", "different-environment-account")
	if _, err := rt.Start(t.Context(), q); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("changed credential on the same connection replayed native history: %v", err)
	}
	t.Setenv("GRAPE_TEST_RESPONSES_KEY", toolKey)

	before = calls.Load()
	interrupted.Store(1)
	status, _, tools = runResponsesTurn(t, rt, q)
	if status.Status != "failed" || tools != 1 || calls.Load() != before+2 {
		t.Fatalf("expected an interruption after one tool: status=%+v tools=%d requests=%d", status, tools, calls.Load()-before)
	}
	if _, err := rt.Start(t.Context(), q); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("interrupted native turn treated as committed: %v", err)
	}
	if calls.Load() != before+2 {
		t.Fatal("rejected retry reached the provider")
	}
	fork, err := rt.ForkSession(t.Context(), q.UserID, q.SessionID, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	forkRequest := q
	forkRequest.SessionID = fork
	forkRequest.ModelRef = &other
	if _, err := rt.Start(t.Context(), forkRequest); !errors.Is(err, agent.ErrSession) {
		t.Fatalf("fork lost connection ownership: %v", err)
	}
	forkRequest.ModelRef = &ref
	status, _, tools = runResponsesTurn(t, rt, forkRequest)
	if status.Status != "completed" || tools != 0 {
		t.Fatalf("fork replayed a tool or failed: status=%+v tools=%d", status, tools)
	}
	if err := rt.RewindSession(t.Context(), q.UserID, q.SessionID, checkpoint); err != nil {
		t.Fatal(err)
	}
	status, _, tools = runResponsesTurn(t, rt, q)
	if status.Status != "completed" || tools != 0 {
		t.Fatalf("rewind replayed a tool or failed: status=%+v tools=%d", status, tools)
	}

	answer, err := rt.AskSide(t.Context(), q.UserID, q.SessionID, "what happened?", &ref)
	if err != nil || answer.Text != "fixture finished" {
		t.Fatalf("side question: %+v %v", answer, err)
	}
	history, err := rt.SessionHistory(t.Context(), q.UserID, q.SessionID, 0)
	visible, _ := json.Marshal(history)
	if err != nil || strings.Contains(string(visible), "fixture-done-cipher") || strings.Contains(string(visible), "provider_data") {
		t.Fatalf("invalid public history: %v", err)
	}

	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Session.EventLimit = 2
	checkpointsEnabled = false
	rt = open()
	before = calls.Load()
	if _, err := rt.Start(t.Context(), q); !errors.Is(err, agent.ErrSession) ||
		!strings.Contains(err.Error(), "native history exceeds the session event limit") {
		t.Fatalf("expected history-limit error before the run starts: %v", err)
	}
	if calls.Load() != before {
		t.Fatal("cropped native history reached the wire")
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Session.EventLimit = 100
	rt = open()
	status, _, tools = runResponsesTurn(t, rt, q)
	if status.Status != "completed" || calls.Load() != before+1 || tools != 0 {
		t.Fatalf("raising the event limit did not allow a clean retry: status=%+v requests=%d tools=%d", status, calls.Load()-before, tools)
	}

	// The Runner can reject the request synchronously without writing any
	// conversation input. Checkpoints are disabled, so only a retry can recover.
	history, err = rt.SessionHistory(t.Context(), q.UserID, q.SessionID, 0)
	if err != nil {
		t.Fatal(err)
	}
	before = calls.Load()
	bad := q
	bad.AgentID = "missing-agent-fixture"
	bad.Message = "must not be persisted"
	if _, err := rt.Start(t.Context(), bad); !errors.Is(err, agent.ErrModel) ||
		!strings.Contains(err.Error(), bad.AgentID) {
		t.Fatalf("expected synchronous agent selection failure: %v", err)
	}
	unchanged, err := rt.SessionHistory(t.Context(), q.UserID, q.SessionID, 0)
	if err != nil || len(unchanged) != len(history) || calls.Load() != before {
		t.Fatalf("rejected start changed history or reached the provider: %v", err)
	}
	status, _, tools = runResponsesTurn(t, rt, q)
	if status.Status != "completed" || calls.Load() != before+1 || tools != 0 {
		t.Fatalf("agent selection failure prevented a clean retry: status=%+v requests=%d tools=%d", status, calls.Load()-before, tools)
	}

	// A pre-start failure on an empty session must not claim that session for
	// a connection. A second connection should reach the same Runner check.
	bad.SessionID = "empty-native"
	for _, ref := range []*agent.ModelRef{&ref, &other} {
		bad.ModelRef = ref
		if _, err := rt.Start(t.Context(), bad); !errors.Is(err, agent.ErrModel) ||
			!strings.Contains(err.Error(), bad.AgentID) {
			t.Fatalf("empty session was bound by a rejected start: %v", err)
		}
	}
}
