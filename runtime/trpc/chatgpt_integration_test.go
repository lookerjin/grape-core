package trpcruntime_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	infra "github.com/lookerjin/grape-core/model"
	grape "github.com/lookerjin/grape-core/runtime/trpc"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

type fixtureTransport func(*http.Request) (*http.Response, error)

func (f fixtureTransport) RoundTrip(q *http.Request) (*http.Response, error) { return f(q) }

func TestChatGPTRegistryAndRuntime(t *testing.T) {
	const issuer = "https://auth.openai.com"
	const resource = "https://api.openai.com/v1"
	const clientID = "oaiapp_fixture"
	const activeKey = "rotated-fixture-access"
	const refreshKey = "rotated-fixture-refresh"
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
	const toolCall = `{"type":"function_call","id":"fc_paid","name":"list_file","namespace":"grape_tools","call_id":"plan_call","arguments":"{}","status":"completed"}`
	const markerFile = "chatgpt-namespace-marker-52.txt"
	const unsupported = "subscription_sharing_unsupported_capability"
	diagnosticCases := []struct {
		trigger, code, param, wantCode, wantParam, wantClass string
		http                                                 bool
	}{
		{"diagnostic-http", unsupported, "tools", unsupported, "tools", "unsupported_capability", true},
		{"diagnostic-sse", unsupported, "service_tier", unsupported, "service_tier", "unsupported_capability", false},
		{"diagnostic-unsafe-param", unsupported, activeKey, unsupported, "", "unsupported_capability", false},
		{"diagnostic-unsafe-code", activeKey, "input", "", "", "invalid_request", true},
	}

	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: private}, (&jose.SignerOptions{}).WithHeader("kid", "test-key"))
	if err != nil {
		t.Fatal(err)
	}
	mintID := func(nonce string) string {
		raw, _ := json.Marshal(map[string]any{
			"iss": issuer, "sub": "chatgpt-user-fixture", "aud": clientID, "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "nonce": nonce,
		})
		signed, err := signer.Sign(raw)
		if err != nil {
			t.Error(err)
			return ""
		}
		token, err := signed.CompactSerialize()
		if err != nil {
			t.Error(err)
		}
		return token
	}
	var auth sync.Map
	var refreshes, requests, revoked atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		writeJSON := func(v any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.MarshalWrite(w, v); err != nil {
				t.Error(err)
			}
		}
		switch q.URL.Path {
		case "/.well-known/jwks.json":
			writeJSON(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &private.PublicKey, KeyID: "test-key", Algorithm: "RS256", Use: "sig"}}})
		case "/api/accounts/oauth/token":
			if q.Method != http.MethodPost || q.ParseForm() != nil ||
				q.Form.Get("client_id") != clientID || q.Form.Get("resource") != resource ||
				q.Form.Has("client_secret") || q.Header.Get("Authorization") != "" {
				t.Error("incorrect token exchange envelope")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch q.Form.Get("grant_type") {
			case "authorization_code":
				code := q.Form.Get("code")
				got, ok := auth.Load(code)
				if !ok {
					t.Error("unexpected authorization code")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				start := got.(url.Values)
				hash := sha256.Sum256([]byte(q.Form.Get("code_verifier")))
				if q.Form.Get("redirect_uri") != start.Get("redirect_uri") ||
					base64.RawURLEncoding.EncodeToString(hash[:]) != start.Get("code_challenge") {
					t.Error("PKCE or redirect URI mismatch")
				}
				nonce := start.Get("nonce")
				if code == "invalid-identity" {
					nonce = "wrong-nonce"
				}
				token := map[string]any{"id_token": mintID(nonce), "scope": "openid profile email"}
				if code != "identity-only" {
					token["scope"], token["token_type"], token["expires_in"] = planScope, "Bearer", 1
					token["access_token"], token["refresh_token"] = "initial-fixture-access", "initial-fixture-refresh"
				}
				writeJSON(token)
			case "refresh_token":
				if refreshes.Add(1) != 1 || q.Form.Get("refresh_token") != "initial-fixture-refresh" || q.Form.Has("scope") {
					t.Error("refresh was duplicated or changed grant")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				writeJSON(map[string]any{"id_token": mintID(""), "token_type": "Bearer", "expires_in": 3600, "access_token": activeKey, "refresh_token": refreshKey})
			default:
				t.Error("unexpected grant")
				w.WriteHeader(http.StatusBadRequest)
			}
		case "/.well-known/openid-configuration":
			writeJSON(map[string]string{"issuer": issuer, "revocation_endpoint": issuer + "/api/accounts/oauth/revoke"})
		case "/api/accounts/oauth/revoke":
			if q.Method != http.MethodPost || q.ParseForm() != nil ||
				q.Form.Get("client_id") != clientID || q.Form.Get("token") != refreshKey || q.Form.Get("token_type_hint") != "refresh_token" {
				t.Error("revocation did not use the rotated grant")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			revoked.Add(1)
		case "/v1/models":
			if q.Method != http.MethodGet || q.Header.Get("Authorization") != "Bearer "+activeKey {
				t.Error("discovery used wrong connection")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprint(w, `{"models":[{"slug":"zeta","display_name":"Zeta","visibility":"list"},{"slug":"hidden","visibility":"hide"},{"slug":"fixture-model","display_name":"Fixture","visibility":"list"}]}`)
		case "/v1/responses":
			if q.Method != http.MethodPost || q.Header.Get("Authorization") != "Bearer "+activeKey ||
				q.Header.Get("X-Untrusted") != "" || q.Header.Get("OpenAI-Organization") != "" {
				t.Error("unsafe SIWC inference request headers")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			raw, err := io.ReadAll(q.Body)
			var req wireResponsesRequest
			if err != nil || json.Unmarshal(raw, &req) != nil || !req.Stream || req.Store == nil || *req.Store ||
				strings.Contains(string(raw), `"role":"system"`) || !strings.Contains(string(raw), `"role":"developer"`) ||
				len(req.Tools) != 1 || !strings.Contains(string(req.Tools[0]), `"type":"namespace"`) ||
				!strings.Contains(string(req.Tools[0]), `"name":"grape_tools"`) ||
				strings.Contains(string(raw), `"tool_search"`) || strings.Contains(string(raw), `"defer_loading"`) ||
				len(req.Include) == 0 || req.Include[0] != "reasoning.encrypted_content" {
				t.Error("SIWC request missed streaming, scope, instruction or namespace policy")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			call := requests.Add(1)
			for _, d := range diagnosticCases {
				if !strings.Contains(string(raw), d.trigger) {
					continue
				}
				detail := map[string]string{"code": d.code, "param": d.param, "message": "private-error-marker"}
				if d.http {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					writeJSON(map[string]any{"error": detail})
					return
				}
				detail["type"] = "error"
				w.Header().Set("Content-Type", "text/event-stream")
				data, _ := json.Marshal(detail)
				fmt.Fprintf(w, "data: %s\n\n", data)
				return
			}
			if strings.Contains(string(raw), "trigger-admission-error") {
				w.Header().Set("X-Request-Id", "req_fixture_admission")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"error":{"code":"subscription_sharing_user_not_eligible","message":"private-error-marker"}}`)
				return
			}
			if strings.Contains(string(raw), "trigger-wrong-namespace") {
				writeResponsesCompletion(w, true, call, "["+strings.Replace(toolCall, "grape_tools", "wrong_namespace", 1)+"]")
				return
			}
			if strings.Contains(string(raw), "trigger-empty-namespace") {
				writeResponsesCompletion(w, true, call, `[{"type":"function_call","id":"fc_empty_ns","name":"list_file","call_id":"plan_empty_ns","arguments":"{}","status":"completed"}]`)
				return
			}
			if strings.Contains(string(raw), "trigger-unknown-tool") {
				writeResponsesCompletion(w, true, call, `[{"type":"function_call","id":"fc_unknown","name":"no_such_tool","namespace":"grape_tools","call_id":"plan_unknown","arguments":"{}","status":"completed"}]`)
				return
			}
			if strings.Contains(string(raw), "trigger-qualified-name-in-namespace") {
				writeResponsesCompletion(w, true, call, `[{"type":"function_call","id":"fc_qual","name":"grape_tools.list_file","namespace":"grape_tools","call_id":"plan_qual","arguments":"{}","status":"completed"}]`)
				return
			}
			if strings.Contains(string(raw), "trigger-plan-limit") {
				w.Header().Set("X-Request-Id", "req_fixture_limit")
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"type\":\"error\",\"code\":\"subscription_sharing_usage_limit_exceeded\",\"message\":\"private-error-marker\"}\n\n")
				return
			}
			if call == 1 {
				writeResponsesCompletion(w, true, call, "["+fixtureReasoning+","+toolCall+"]")
				return
			}
			var replayedCall, replayedOutput bool
			for _, input := range req.Input {
				var item struct {
					Type      string `json:"type"`
					CallID    string `json:"call_id"`
					Name      string `json:"name"`
					Namespace string `json:"namespace"`
					Output    string `json:"output"`
				}
				if json.Unmarshal(input, &item) == nil && item.CallID == "plan_call" {
					if item.Type == "function_call" && item.Namespace == "grape_tools" && item.Name == "list_file" {
						replayedCall = true
					}
					if item.Type == "function_call_output" {
						var decoded struct {
							Entries []string `json:"entries"`
						}
						if strings.Contains(item.Output, "not found") {
							t.Errorf("plan_call failed with tool not found: %s", item.Output)
						} else if err := json.Unmarshal([]byte(item.Output), &decoded); err != nil {
							t.Errorf("plan_call output is not valid JSON (%v): %s", err, item.Output)
						} else if !slices.Contains(decoded.Entries, markerFile) {
							t.Errorf("plan_call entries %v missing %q (raw=%s)", decoded.Entries, markerFile, item.Output)
						} else {
							replayedOutput = true
						}
					}
				}
			}
			if !replayedCall || !replayedOutput {
				t.Error("namespaced call and real tool result did not replay")
			}
			writeResponsesCompletion(w, true, call, `[{"type":"message","id":"msg_plan","role":"assistant","status":"completed","content":[{"type":"output_text","text":"paid fixture finished","annotations":[]}]}]`)
		default:
			t.Errorf("unexpected public route in fixture: %s", q.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer remote.Close()

	// Route the two fixed official origins to the fixture. Any other non-loopback
	// destination fails locally, so this test cannot contact a real service.
	fixture, err := url.Parse(remote.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = fixtureTransport(func(q *http.Request) (*http.Response, error) {
		switch q.URL.Hostname() {
		case "127.0.0.1":
			return previous.RoundTrip(q)
		case "auth.openai.com", "api.openai.com":
			if q.URL.Scheme != "https" {
				return nil, errors.New("fixture requires official HTTPS origin")
			}
			req := q.Clone(q.Context())
			req.URL.Scheme, req.URL.Host = fixture.Scheme, fixture.Host
			req.Host = fixture.Host
			return previous.RoundTrip(req)
		default:
			return nil, errors.New("unexpected outbound fixture origin")
		}
	})
	defer func() { http.DefaultTransport = previous }()
	ctx := t.Context()
	dir := t.TempDir()
	options := infra.Options{
		Scope:    infra.Scope{App: "siwc-fixture", User: "local-user"},
		Database: filepath.Join(dir, "registry.db"), Store: &infra.MemoryStore{},
		ChatGPT: &infra.ChatGPTOptions{AppName: "Grape Fixture"},
	}
	reg, err := infra.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()

	var host string
	begin := func(id string, reconsent bool) (*infra.Login, url.Values) {
		t.Helper()
		login, err := reg.BeginChatGPTLogin(ctx, infra.ChatGPTLoginOptions{ConnectionID: id, Reconsent: reconsent})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(login.Cancel)
		u, err := url.Parse(login.Challenge.URL)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		if u.Scheme != "https" || u.Host != "auth.openai.com" || u.Path != "/api/accounts/authorize" ||
			q.Get("scope") != planScope || q.Get("resource") != resource || q.Get("code_challenge_method") != "S256" ||
			q.Get("nonce") == "" || q.Get("state") == "" || !strings.HasPrefix(q.Get("ext_agent_host_id"), "urn:uuid:") {
			t.Fatal("unexpected authorization challenge")
		}
		if host == "" {
			host = q.Get("ext_agent_host_id")
		}
		if q.Get("ext_agent_host_id") != host {
			t.Fatal("host ID changed")
		}
		if id == "" && (q.Get("client_id") != "dynamic_agent_client" || q.Get("agent_name_hint") != "Grape Fixture") ||
			id != "" && (q.Get("client_id") != clientID || q.Has("agent_name_hint")) ||
			q.Has("id_token_hint") || (q.Get("prompt") == "consent") != reconsent {
			t.Fatal("registration or reconsent challenge mismatch")
		}
		return login, q
	}
	callback := func(start url.Values, values url.Values) int {
		t.Helper()
		u, err := url.Parse(start.Get("redirect_uri"))
		if err != nil || u.Hostname() != "127.0.0.1" || u.Path != "/auth/callback" {
			t.Fatal("wrong loopback callback")
		}
		u.RawQuery = values.Encode()
		client := &http.Client{Timeout: 5 * time.Second}
		res, err := client.Get(u.String())
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}
	exchange := func(id, code string, reconsent bool) (infra.Connection, error) {
		t.Helper()
		login, start := begin(id, reconsent)
		auth.Store(code, start)
		values := url.Values{"state": {"bad-state"}, "code": {code}}
		if id == "" {
			values.Set("client_id", clientID)
		}
		if got := callback(start, values); got != http.StatusBadRequest {
			t.Fatalf("bad state accepted: %d", got)
		}
		values.Set("state", start.Get("state"))
		if got := callback(start, values); got != http.StatusOK {
			t.Fatalf("callback status: %d", got)
		}
		return login.Complete("ChatGPT fixture")
	}
	denied, start := begin("", false)
	if got := callback(start, url.Values{"state": {start.Get("state")}, "error": {"access_denied"}}); got != http.StatusOK {
		t.Fatal(got)
	}
	if refused, err := denied.Complete("refused"); !errors.Is(err, infra.ErrReauth) || refused.ID != "" {
		t.Fatal(refused, err)
	}
	conn, err := exchange("", "identity-only", false)
	if err != nil {
		t.Fatal(err)
	}
	status, err := reg.CredentialStatus(ctx, conn.ID)
	if err != nil || status != "sharing_disabled" {
		t.Fatal(status, err)
	}
	if _, err := reg.Discover(ctx, conn.ID); !errors.Is(err, infra.ErrPlanNotAuthorized) {
		t.Fatal(err)
	}
	approved, err := exchange(conn.ID, "enable", true)
	if err != nil || approved.ID != conn.ID {
		t.Fatal(approved, err)
	}
	if _, err := exchange(conn.ID, "invalid-identity", false); !errors.Is(err, infra.ErrReauth) {
		t.Fatal(err)
	}

	second, err := infra.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	var wg sync.WaitGroup
	for _, registry := range []*infra.Registry{reg, second} {
		wg.Go(func() {
			models, err := registry.Discover(ctx, conn.ID)
			if err != nil || len(models) != 2 || models[0].ID != "zeta" || models[1].DisplayName != "Fixture" {
				t.Errorf("discovery: %+v %v", models, err)
			}
		})
	}
	wg.Wait()
	if refreshes.Load() != 1 {
		t.Fatal("registry handles raced the refresh token")
	}

	ref := agent.ModelRef{ConnectionID: conn.ID, ModelID: "fixture-model"}
	if _, err := reg.ResolveBackground(ctx, options.Scope, ref); !errors.Is(err, agent.ErrPermissionDenied) {
		t.Fatal(err)
	}
	if _, err := reg.Resolve(ctx, infra.Scope{App: options.Scope.App, User: "another-user"}, ref); !errors.Is(err, infra.ErrNotConfigured) {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Workspace.Root = t.TempDir()
	if err := os.WriteFile(filepath.Join(cfg.Workspace.Root, markerFile), []byte("issue-52"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Model.Generation.Stream = new(false)
	t.Setenv("OPENAI_API_KEY", "fixture-environment-key")
	t.Setenv("OPENAI_BASE_URL", "https://untrusted.invalid/v1")
	t.Setenv("OPENAI_CUSTOM_HEADERS", "X-Untrusted: fixture-header\nOpenAI-Organization: fixture-tenant")
	rt, err := grape.New(grape.Options{ModelRegistry: reg, Config: &cfg, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	q := agent.RunRequest{UserID: options.Scope.User, SessionID: "test", Message: "use local tools", ModelRef: &ref}
	runStatus, events, tools := runResponsesTurn(t, rt, q)
	if runStatus.Status != "completed" || requests.Load() != 2 || tools != 1 ||
		!strings.Contains(events, markerFile) || strings.Contains(events, "tool not found") ||
		strings.Contains(events, "fixture-done-cipher") || strings.Contains(events, activeKey) {
		t.Fatalf("SIWC tool run: %+v, requests=%d tools=%d events=%s", runStatus, requests.Load(), tools, events)
	}
	q.Message = "follow up without re-executing tool"
	runStatus, events, tools = runResponsesTurn(t, rt, q)
	if runStatus.Status != "completed" || requests.Load() != 3 || tools != 0 ||
		strings.Contains(events, "fixture-done-cipher") || strings.Contains(events, activeKey) {
		t.Fatalf("SIWC follow-up replay run: %+v, requests=%d tools=%d", runStatus, requests.Load(), tools)
	}
	q.Message = "trigger-plan-limit"
	runStatus, events, _ = runResponsesTurn(t, rt, q)
	if runStatus.Status != "failed" || runStatus.ModelError != "plan_usage_limit" || runStatus.ModelHTTPStatus != 200 ||
		runStatus.ModelRequestID != "req_fixture_limit" || strings.Contains(events, "private-error-marker") {
		t.Fatalf("SIWC stream error: %+v", runStatus)
	}
	q.SessionID, q.Message = "pre-stream", "trigger-admission-error"
	runStatus, events, _ = runResponsesTurn(t, rt, q)
	if runStatus.Status != "failed" || runStatus.ModelError != "plan_not_eligible" || runStatus.ModelHTTPStatus != 403 ||
		runStatus.ModelRequestID != "req_fixture_admission" || strings.Contains(events, "private-error-marker") {
		t.Fatalf("SIWC admission error: %+v", runStatus)
	}
	for _, bad := range []struct {
		session, message string
	}{
		{"bad-tool", "trigger-wrong-namespace"},
		{"empty-ns", "trigger-empty-namespace"},
		{"unknown-tool", "trigger-unknown-tool"},
		{"qualified-name", "trigger-qualified-name-in-namespace"},
	} {
		q.SessionID, q.Message = bad.session, bad.message
		runStatus, _, tools = runResponsesTurn(t, rt, q)
		if runStatus.Status != "failed" || tools != 0 {
			t.Fatalf("%s unexpectedly succeeded or ran tools: %+v, tools=%d", bad.message, runStatus, tools)
		}
	}
	for _, d := range diagnosticCases {
		q.SessionID, q.Message = d.trigger, d.trigger
		status, events, _ := runResponsesTurn(t, rt, q)
		if status.Status != "failed" || status.ModelError != d.wantClass ||
			status.ModelErrorCode != d.wantCode || status.ModelErrorParam != d.wantParam {
			t.Errorf("%s did not preserve safe diagnostics: %+v", d.trigger, status)
		}
		if strings.Contains(events, activeKey) || strings.Contains(events, "private-error-marker") {
			t.Errorf("%s exposed upstream private content", d.trigger)
		}
		if d.wantCode != "" && !strings.Contains(events, `"model_error_code":"`+d.wantCode+`"`) ||
			d.wantParam != "" && !strings.Contains(events, `"model_error_param":"`+d.wantParam+`"`) {
			t.Errorf("%s omitted terminal event diagnostics", d.trigger)
		}
	}
	if err := second.SignOutChatGPT(ctx, conn.ID); err != nil || revoked.Load() != 1 {
		t.Fatal(err, revoked.Load())
	}
	if status, err := reg.CredentialStatus(ctx, conn.ID); err != nil || status != "signed_out" {
		t.Fatalf("signed-out status: %q %v", status, err)
	}
	if _, err := reg.Discover(ctx, conn.ID); !errors.Is(err, infra.ErrReauth) {
		t.Fatal(err)
	}
	reg = second
	begin(conn.ID, false)
}

func TestChatGPTToolReplayAcrossRestart(t *testing.T) {
	const issuer = "https://auth.openai.com"
	const resource = "https://api.openai.com/v1"
	const clientID = "oaiapp_replay"
	const accessKey = "synthetic-replay-access"
	const refreshKey = "synthetic-replay-refresh"
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
	const toolName = "probe_counter"
	const callID = "call_probe_once"
	const toolCall = `{"type":"function_call","id":"fc_probe","name":"probe_counter","namespace":"grape_tools","call_id":"call_probe_once","arguments":"{}","status":"completed"}`

	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: private}, (&jose.SignerOptions{}).WithHeader("kid", "replay-key"))
	if err != nil {
		t.Fatal(err)
	}
	mintID := func(nonce string) string {
		raw, _ := json.Marshal(map[string]any{
			"iss": issuer, "sub": "chatgpt-replay-user", "aud": clientID,
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "nonce": nonce,
		})
		signed, err := signer.Sign(raw)
		if err != nil {
			t.Error(err)
			return ""
		}
		compact, err := signed.CompactSerialize()
		if err != nil {
			t.Error(err)
		}
		return compact
	}

	var auth sync.Map
	var requests atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		writeJSON := func(v any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.MarshalWrite(w, v); err != nil {
				t.Error(err)
			}
		}
		switch q.URL.Path {
		case "/.well-known/jwks.json":
			writeJSON(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &private.PublicKey, KeyID: "replay-key", Algorithm: "RS256", Use: "sig"}}})
		case "/api/accounts/oauth/token":
			if err := q.ParseForm(); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			got, ok := auth.Load(q.Form.Get("code"))
			if !ok {
				t.Error("unexpected authorization code")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			start := got.(url.Values)
			writeJSON(map[string]any{
				"id_token":      mintID(start.Get("nonce")),
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  accessKey,
				"refresh_token": refreshKey,
			})
		case "/v1/responses":
			raw, err := io.ReadAll(q.Body)
			var req wireResponsesRequest
			if err != nil || json.Unmarshal(raw, &req) != nil || !req.Stream || req.Store == nil || *req.Store ||
				len(req.Tools) != 1 || !strings.Contains(string(req.Tools[0]), `"type":"namespace"`) ||
				!strings.Contains(string(req.Tools[0]), `"name":"grape_tools"`) ||
				strings.Contains(string(raw), `"tool_search"`) || strings.Contains(string(raw), `"defer_loading"`) {
				t.Error("unexpected ChatGPT request envelope")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			call := requests.Add(1)
			if call == 1 {
				writeResponsesCompletion(w, true, call, "["+fixtureReasoning+","+toolCall+"]")
				return
			}
			var replayedCall, replayedOutput int
			for _, input := range req.Input {
				var item struct {
					Type      string `json:"type"`
					CallID    string `json:"call_id"`
					Name      string `json:"name"`
					Namespace string `json:"namespace"`
					Output    string `json:"output"`
				}
				if json.Unmarshal(input, &item) != nil || item.CallID != callID {
					continue
				}
				switch item.Type {
				case "function_call":
					if item.Namespace != infra.ChatGPTToolNamespace || item.Name != toolName {
						t.Errorf("replayed call lost native identity: %+v", item)
					}
					replayedCall++
				case "function_call_output":
					var decoded struct {
						Marker string `json:"marker"`
						Count  int32  `json:"count"`
					}
					if err := json.Unmarshal([]byte(item.Output), &decoded); err != nil {
						t.Errorf("call %d output is not valid JSON (%v): %s", call, err, item.Output)
					} else if decoded.Marker != "executed-once-52" || decoded.Count != 1 {
						t.Errorf("call %d unexpected tool output: %+v", call, decoded)
					}
					replayedOutput++
				}
			}
			if replayedCall != 1 || replayedOutput != 1 {
				t.Errorf("call %d expected 1 replayed call and 1 output, got call=%d output=%d", call, replayedCall, replayedOutput)
			}
			writeResponsesCompletion(w, true, call, fmt.Sprintf(`[{"type":"message","id":"msg_replay_%d","role":"assistant","status":"completed","content":[{"type":"output_text","text":"turn %d complete","annotations":[]}]}]`, call, call))
		default:
			t.Errorf("unexpected route: %s", q.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer remote.Close()

	fixture, err := url.Parse(remote.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = fixtureTransport(func(q *http.Request) (*http.Response, error) {
		switch q.URL.Hostname() {
		case "127.0.0.1":
			return previous.RoundTrip(q)
		case "auth.openai.com", "api.openai.com":
			req := q.Clone(q.Context())
			req.URL.Scheme, req.URL.Host, req.Host = fixture.Scheme, fixture.Host, fixture.Host
			return previous.RoundTrip(req)
		default:
			return nil, errors.New("unexpected outbound fixture origin")
		}
	})
	defer func() { http.DefaultTransport = previous }()

	ctx := t.Context()
	dir := t.TempDir()
	scope := infra.Scope{App: "siwc-replay", User: "local-user"}
	reg, err := infra.Open(infra.Options{
		Scope:    scope,
		Database: filepath.Join(dir, "registry.db"),
		Store:    &infra.MemoryStore{},
		ChatGPT:  &infra.ChatGPTOptions{AppName: "Grape Replay Fixture"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()

	login, err := reg.BeginChatGPTLogin(ctx, infra.ChatGPTLoginOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(login.Cancel)
	u, err := url.Parse(login.Challenge.URL)
	if err != nil {
		t.Fatal(err)
	}
	start := u.Query()
	auth.Store("replay-code", start)
	cb, err := url.Parse(start.Get("redirect_uri"))
	if err != nil {
		t.Fatal(err)
	}
	cb.RawQuery = url.Values{"state": {start.Get("state")}, "code": {"replay-code"}, "client_id": {clientID}}.Encode()
	res, err := (&http.Client{Timeout: 5 * time.Second}).Get(cb.String())
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.StatusCode)
	}
	conn, err := login.Complete("Replay fixture")
	if err != nil {
		t.Fatal(err)
	}

	var executions atomic.Int32
	probeTool := function.NewFunctionTool(
		func(ctx context.Context, _ struct{}) (map[string]any, error) {
			n := executions.Add(1)
			return map[string]any{"marker": "executed-once-52", "count": n}, nil
		},
		function.WithName(toolName),
		function.WithDescription("Synthetic read-only probe for issue 52 replay verification."),
	)
	cfg := config.Default()
	cfg.Workspace.Root = t.TempDir()
	openRuntime := func() *grape.Runtime {
		t.Helper()
		rt, err := grape.New(grape.Options{
			ModelRegistry: reg,
			Config:        &cfg,
			DataDir:       dir,
			ToolSpecs:     []grape.ToolSpec{{Tool: probeTool, Kind: "read"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}

	ref := agent.ModelRef{ConnectionID: conn.ID, ModelID: "fixture-model"}
	q := agent.RunRequest{UserID: scope.User, SessionID: "replay-session", Message: "first turn", ModelRef: &ref}

	rt := openRuntime()
	status, events, tools := runResponsesTurn(t, rt, q)
	if status.Status != "completed" || requests.Load() != 2 || tools != 1 || executions.Load() != 1 ||
		!strings.Contains(events, "executed-once-52") {
		t.Fatalf("first turn failed: status=%+v requests=%d tools=%d executions=%d events=%s", status, requests.Load(), tools, executions.Load(), events)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	rt = openRuntime()
	defer rt.Close()
	q.Message = "second turn after reopen"
	status, _, tools = runResponsesTurn(t, rt, q)
	if status.Status != "completed" || requests.Load() != 3 || tools != 0 || executions.Load() != 1 {
		t.Fatalf("reopened replay turn failed: status=%+v requests=%d tools=%d executions=%d", status, requests.Load(), tools, executions.Load())
	}
}
