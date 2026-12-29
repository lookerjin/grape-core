package model_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/lookerjin/grape-core/model"
)

type lifecycleRoundTrip func(*http.Request) (*http.Response, error)

func (f lifecycleRoundTrip) RoundTrip(q *http.Request) (*http.Response, error) { return f(q) }

type trackingStore struct {
	model.MemoryStore
	mu   sync.Mutex
	keys map[string]string
	sets atomic.Int32
}

func newTrackingStore() *trackingStore {
	return &trackingStore{keys: map[string]string{}}
}

func (s *trackingStore) Get(k string) (string, error) {
	return s.MemoryStore.Get(k)
}

func (s *trackingStore) Set(k, v string) error {
	s.sets.Add(1)
	s.mu.Lock()
	s.keys[k] = v
	s.mu.Unlock()
	return s.MemoryStore.Set(k, v)
}

func (s *trackingStore) Delete(k string) error {
	s.mu.Lock()
	delete(s.keys, k)
	s.mu.Unlock()
	return s.MemoryStore.Delete(k)
}

func (s *trackingStore) clearAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.keys {
		_ = s.MemoryStore.Delete(k)
		delete(s.keys, k)
	}
}

func (s *trackingStore) containsValue(needle string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range s.keys {
		if strings.Contains(v, needle) {
			return true
		}
	}
	return false
}

type chatGPTFixture struct {
	t                *testing.T
	signer           jose.Signer
	pubKey           *rsa.PublicKey
	auth             sync.Map
	blockNetwork     atomic.Bool
	outboundCalls    atomic.Int32
	refreshCalls     atomic.Int32
	revokeCalls      atomic.Int32
	activeAccess     sync.Map // access_token -> bool
	onAuthCode       func(w http.ResponseWriter, q *http.Request, start url.Values) bool
	onRefresh        func(w http.ResponseWriter, q *http.Request) bool
	onDiscovery      func(w http.ResponseWriter, q *http.Request) bool
	onRevoke         func(w http.ResponseWriter, q *http.Request) bool
	onModels         func(w http.ResponseWriter, q *http.Request) bool
	lastRevokedToken atomic.Value
}

func newChatGPTFixture(t *testing.T) *chatGPTFixture {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(
		jose.SigningKey{Algorithm: jose.RS256, Key: private},
		(&jose.SignerOptions{}).WithHeader("kid", "lifecycle-key"),
	)
	if err != nil {
		t.Fatal(err)
	}
	f := &chatGPTFixture{t: t, signer: signer, pubKey: &private.PublicKey}
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)

	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = lifecycleRoundTrip(func(q *http.Request) (*http.Response, error) {
		switch q.URL.Hostname() {
		case "127.0.0.1":
			return previous.RoundTrip(q)
		case "auth.openai.com", "api.openai.com":
			if f.blockNetwork.Load() {
				t.Errorf("unexpected outbound network request during offline check: %s %s", q.Method, q.URL.String())
				return nil, errors.New("network blocked by fixture")
			}
			f.outboundCalls.Add(1)
			if q.URL.Scheme != "https" {
				return nil, errors.New("fixture requires HTTPS official origin")
			}
			req := q.Clone(q.Context())
			req.URL.Scheme, req.URL.Host = target.Scheme, target.Host
			req.Host = target.Host
			return previous.RoundTrip(req)
		default:
			t.Errorf("unexpected outbound host: %s", q.URL.String())
			return nil, errors.New("unexpected outbound host")
		}
	})
	t.Cleanup(func() { http.DefaultTransport = previous })
	return f
}

func (f *chatGPTFixture) mintID(clientID, subject, nonce string) string {
	f.t.Helper()
	raw, err := json.Marshal(map[string]any{
		"iss":   "https://auth.openai.com",
		"sub":   subject,
		"aud":   clientID,
		"iat":   time.Now().Unix(),
		"exp":   time.Now().Add(time.Hour).Unix(),
		"nonce": nonce,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	signed, err := f.signer.Sign(raw)
	if err != nil {
		f.t.Fatal(err)
	}
	tok, err := signed.CompactSerialize()
	if err != nil {
		f.t.Fatal(err)
	}
	return tok
}

func (f *chatGPTFixture) serve(w http.ResponseWriter, q *http.Request) {
	writeJSON := func(v any) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.MarshalWrite(w, v); err != nil {
			f.t.Error(err)
		}
	}
	switch q.URL.Path {
	case "/.well-known/jwks.json":
		writeJSON(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{
			Key: f.pubKey, KeyID: "lifecycle-key", Algorithm: "RS256", Use: "sig",
		}}})
	case "/.well-known/openid-configuration":
		if f.onDiscovery != nil && f.onDiscovery(w, q) {
			return
		}
		writeJSON(map[string]string{
			"issuer":              "https://auth.openai.com",
			"revocation_endpoint": "https://auth.openai.com/api/accounts/oauth/revoke",
		})
	case "/api/accounts/oauth/revoke":
		f.revokeCalls.Add(1)
		if err := q.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.lastRevokedToken.Store(q.Form.Get("token"))
		if f.onRevoke != nil && f.onRevoke(w, q) {
			return
		}
		w.WriteHeader(http.StatusOK)
	case "/api/accounts/oauth/token":
		if q.Method != http.MethodPost || q.ParseForm() != nil || q.Form.Get("resource") != "https://api.openai.com/v1" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch q.Form.Get("grant_type") {
		case "authorization_code":
			code := q.Form.Get("code")
			rawStart, ok := f.auth.Load(code)
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(map[string]string{"error": "invalid_grant", "error_description": "secret-unknown-code-marker"})
				return
			}
			start := rawStart.(url.Values)
			hash := sha256.Sum256([]byte(q.Form.Get("code_verifier")))
			if q.Form.Get("redirect_uri") != start.Get("redirect_uri") ||
				base64.RawURLEncoding.EncodeToString(hash[:]) != start.Get("code_challenge") {
				f.t.Error("PKCE or redirect_uri mismatch")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if f.onAuthCode != nil && f.onAuthCode(w, q, start) {
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(map[string]string{"error": "invalid_grant"})
		case "refresh_token":
			f.refreshCalls.Add(1)
			if f.onRefresh != nil && f.onRefresh(w, q) {
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(map[string]string{"error": "invalid_grant", "error_description": "secret-refresh-error-marker"})
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	case "/v1/models":
		authz := q.Header.Get("Authorization")
		token := strings.TrimPrefix(authz, "Bearer ")
		if !strings.HasPrefix(authz, "Bearer ") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if _, ok := f.activeAccess.Load(token); !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if f.onModels != nil && f.onModels(w, q) {
			return
		}
		fmt.Fprint(w, `{"models":[{"slug":"fixture-model","display_name":"Fixture Model","visibility":"list"}]}`)
	default:
		f.t.Errorf("unexpected fixture route: %s", q.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *chatGPTFixture) completeLogin(ctx context.Context, reg *model.Registry, opts model.ChatGPTLoginOptions, label, issuedClientID, code string) (model.Connection, *model.Login, error) {
	f.t.Helper()
	login, err := reg.BeginChatGPTLogin(ctx, opts)
	if err != nil {
		return model.Connection{}, nil, err
	}
	f.t.Cleanup(login.Cancel)
	u, err := url.Parse(login.Challenge.URL)
	if err != nil {
		f.t.Fatal(err)
	}
	start := u.Query()
	f.auth.Store(code, start)

	cb, err := url.Parse(start.Get("redirect_uri"))
	if err != nil {
		f.t.Fatal(err)
	}
	values := url.Values{"state": {start.Get("state")}, "code": {code}}
	if opts.ConnectionID == "" && issuedClientID != "" {
		values.Set("client_id", issuedClientID)
	}
	cb.RawQuery = values.Encode()
	res, err := (&http.Client{Timeout: 5 * time.Second}).Get(cb.String())
	if err != nil {
		f.t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		f.t.Fatalf("callback HTTP status = %d", res.StatusCode)
	}
	conn, err := login.Complete(label)
	return conn, login, err
}

func assertNoSecretLeak(t *testing.T, label string, text string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if secret != "" && strings.Contains(text, secret) {
			t.Fatalf("%s leaked sensitive value %q in %q", label, secret, text)
		}
	}
}

func TestChatGPTLifecycleStatesAndReopen(t *testing.T) {
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
	const secretErrDesc = "secret-upstream-description-991"

	f := newChatGPTFixture(t)
	store := newTrackingStore()
	opts := model.Options{
		Scope:    model.Scope{App: "lifecycle-app", User: "alice"},
		Database: filepath.Join(t.TempDir(), "registry.db"),
		Store:    store,
		ChatGPT:  &model.ChatGPTOptions{AppName: "Lifecycle Fixture"},
	}
	openReg := func() *model.Registry {
		t.Helper()
		r, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}

	// Token responses keyed by authorization code.
	type codeSpec struct {
		status       int
		errCode      string
		subject      string
		accessToken  string
		refreshToken string
		expiresIn    int64
		scope        string
	}
	specs := map[string]codeSpec{
		"code-pending-interrupted": {
			status:  http.StatusServiceUnavailable,
			errCode: "temporarily_unavailable",
		},
		"code-pending-finish": {
			status:       http.StatusOK,
			subject:      "secret-sub-pending-001",
			accessToken:  "secret-access-pending-001",
			refreshToken: "secret-refresh-pending-001",
			expiresIn:    3600,
			scope:        planScope,
		},
		"code-signout-initial": {
			status:       http.StatusOK,
			subject:      "secret-sub-signout-002",
			accessToken:  "secret-access-signout-002",
			refreshToken: "secret-refresh-signout-002",
			expiresIn:    3600,
			scope:        planScope,
		},
		"code-signout-wrong-sub": {
			status:       http.StatusOK,
			subject:      "secret-sub-other-999",
			accessToken:  "secret-access-wrong-999",
			refreshToken: "secret-refresh-wrong-999",
			expiresIn:    3600,
			scope:        planScope,
		},
		"code-signout-relogin": {
			status:       http.StatusOK,
			subject:      "secret-sub-signout-002",
			accessToken:  "secret-access-signout-relogin-002",
			refreshToken: "secret-refresh-signout-relogin-002",
			expiresIn:    3600,
			scope:        planScope,
		},
		"code-reauth-initial": {
			status:       http.StatusOK,
			subject:      "secret-sub-reauth-003",
			accessToken:  "secret-access-reauth-003",
			refreshToken: "secret-refresh-reauth-003",
			expiresIn:    1, // within 30s refresh threshold -> refresh_required
			scope:        planScope,
		},
		"code-reauth-relogin": {
			status:       http.StatusOK,
			subject:      "secret-sub-reauth-003",
			accessToken:  "secret-access-reauth-relogin-003",
			refreshToken: "secret-refresh-reauth-relogin-003",
			expiresIn:    3600,
			scope:        planScope,
		},
	}
	var issuedIDTokens []string
	f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
		spec, ok := specs[q.Form.Get("code")]
		if !ok {
			return false
		}
		w.Header().Set("Content-Type", "application/json")
		if spec.status != http.StatusOK {
			w.WriteHeader(spec.status)
			_ = json.MarshalWrite(w, map[string]string{
				"error":             spec.errCode,
				"error_description": secretErrDesc,
			})
			return true
		}
		idTok := f.mintID(q.Form.Get("client_id"), spec.subject, start.Get("nonce"))
		issuedIDTokens = append(issuedIDTokens, idTok)
		if spec.accessToken != "" {
			f.activeAccess.Store(spec.accessToken, true)
		}
		_ = json.MarshalWrite(w, map[string]any{
			"id_token":      idTok,
			"scope":         spec.scope,
			"token_type":    "Bearer",
			"expires_in":    spec.expiresIn,
			"access_token":  spec.accessToken,
			"refresh_token": spec.refreshToken,
		})
		return true
	}
	f.onRefresh = func(w http.ResponseWriter, q *http.Request) bool {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.MarshalWrite(w, map[string]string{
			"error":             "invalid_grant",
			"error_description": secretErrDesc,
		})
		return true
	}

	ctx := t.Context()
	reg := openReg()

	// 1. Initial registration issued, code exchange interrupted.
	pendingConn, pendingLogin, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Pending", "oaiapp_pending", "code-pending-interrupted")
	if !errors.Is(err, model.ErrCredentialUnavailable) || pendingConn.ID == "" {
		t.Fatalf("interrupted initial login = (%+v, %v), want pending connection with ErrCredentialUnavailable", pendingConn, err)
	}
	assertNoSecretLeak(t, "interrupted login error", err.Error(), "code-pending-interrupted", secretErrDesc)
	assertNoSecretLeak(t, "login formatting", fmt.Sprintf("%s %#v", pendingLogin, pendingLogin), "code-pending-interrupted")

	// 2. Successful login, then explicit SignOutChatGPT.
	signedOutConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "SignedOut", "oaiapp_signout", "code-signout-initial")
	if err != nil {
		t.Fatalf("signout initial login: %v", err)
	}
	if status, err := reg.CredentialStatus(ctx, signedOutConn.ID); err != nil || status != "ready" {
		t.Fatalf("initial status = (%q, %v), want ready", status, err)
	}
	if err := reg.SignOutChatGPT(ctx, signedOutConn.ID); err != nil {
		t.Fatalf("SignOutChatGPT: %v", err)
	}
	if got := f.lastRevokedToken.Load(); got != "secret-refresh-signout-002" {
		t.Fatalf("revoked token = %v, want secret-refresh-signout-002", got)
	}

	// 3. Successful login (short-lived -> refresh_required), then permanent refresh failure -> reauth_required.
	reauthConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Reauth", "oaiapp_reauth", "code-reauth-initial")
	if err != nil {
		t.Fatalf("reauth initial login: %v", err)
	}
	f.blockNetwork.Store(true)
	if status, err := reg.CredentialStatus(ctx, reauthConn.ID); err != nil || status != "refresh_required" {
		t.Fatalf("short-lived status = (%q, %v), want refresh_required", status, err)
	}
	f.blockNetwork.Store(false)

	_, err = reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: reauthConn.ID, ModelID: "fixture-model"})
	if !errors.Is(err, model.ErrReauth) {
		t.Fatalf("invalidated refresh Resolve = %v, want ErrReauth", err)
	}
	assertNoSecretLeak(t, "refresh ErrReauth", err.Error(),
		"secret-access-reauth-003", "secret-refresh-reauth-003", "secret-sub-reauth-003", secretErrDesc)
	if f.refreshCalls.Load() != 1 {
		t.Fatalf("refresh calls = %d, want 1", f.refreshCalls.Load())
	}

	// Reopen Registry and verify all three states are strictly distinguished locally with zero network calls
	// and none can perform inference or discovery until reauthorized.
	if err := reg.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openReg()

	secrets := append([]string{
		"code-pending-interrupted", "code-signout-initial", "code-reauth-initial",
		"secret-access-signout-002", "secret-refresh-signout-002", "secret-sub-signout-002",
		"secret-access-reauth-003", "secret-refresh-reauth-003", "secret-sub-reauth-003",
		secretErrDesc,
	}, issuedIDTokens...)

	cases := []struct {
		name   string
		connID string
		want   string
	}{
		{name: "initial authorization incomplete", connID: pendingConn.ID, want: "authorization_pending"},
		{name: "explicit sign-out", connID: signedOutConn.ID, want: "signed_out"},
		{name: "permanent refresh invalidation", connID: reauthConn.ID, want: "reauth_required"},
	}

	setsBefore := store.sets.Load()
	f.blockNetwork.Store(true)
	for _, tc := range cases {
		status, err := reopened.CredentialStatus(ctx, tc.connID)
		if err != nil || status != tc.want {
			t.Fatalf("%s: reopened CredentialStatus = (%q, %v), want (%q, nil)", tc.name, status, err, tc.want)
		}
		assertNoSecretLeak(t, tc.name+" status", status, secrets...)

		_, err = reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: tc.connID, ModelID: "fixture-model"})
		if !errors.Is(err, model.ErrReauth) {
			t.Fatalf("%s: Resolve = %v, want ErrReauth", tc.name, err)
		}
		assertNoSecretLeak(t, tc.name+" Resolve error", err.Error(), secrets...)

		_, err = reopened.Discover(ctx, tc.connID)
		if !errors.Is(err, model.ErrReauth) {
			t.Fatalf("%s: Discover = %v, want ErrReauth", tc.name, err)
		}
		assertNoSecretLeak(t, tc.name+" Discover error", err.Error(), secrets...)
	}
	f.blockNetwork.Store(false)
	if store.sets.Load() != setsBefore {
		t.Fatalf("offline status/resolve checks mutated store: %d -> %d", setsBefore, store.sets.Load())
	}

	// Re-login with a mismatched subject on the signed-out connection must fail and preserve signed_out.
	if _, _, err := f.completeLogin(ctx, reopened, model.ChatGPTLoginOptions{ConnectionID: signedOutConn.ID}, "SignedOut", "", "code-signout-wrong-sub"); !errors.Is(err, model.ErrReauth) {
		t.Fatalf("subject mismatch relogin = %v, want ErrReauth", err)
	}
	f.blockNetwork.Store(true)
	if status, err := reopened.CredentialStatus(ctx, signedOutConn.ID); err != nil || status != "signed_out" {
		t.Fatalf("after mismatched relogin status = (%q, %v), want signed_out", status, err)
	}
	f.blockNetwork.Store(false)

	// Complete valid login for all three connections and verify status becomes ready and inference/discovery succeed.
	relogins := []struct {
		name   string
		connID string
		code   string
	}{
		{name: "pending", connID: pendingConn.ID, code: "code-pending-finish"},
		{name: "signed_out", connID: signedOutConn.ID, code: "code-signout-relogin"},
		{name: "reauth_required", connID: reauthConn.ID, code: "code-reauth-relogin"},
	}
	for _, tc := range relogins {
		conn, _, err := f.completeLogin(ctx, reopened, model.ChatGPTLoginOptions{ConnectionID: tc.connID}, tc.name, "", tc.code)
		if err != nil || conn.ID != tc.connID {
			t.Fatalf("%s relogin = (%+v, %v), want ID %s", tc.name, conn, err, tc.connID)
		}
		f.blockNetwork.Store(true)
		status, err := reopened.CredentialStatus(ctx, tc.connID)
		f.blockNetwork.Store(false)
		if err != nil || status != "ready" {
			t.Fatalf("%s after relogin status = (%q, %v), want ready", tc.name, status, err)
		}
		binding, err := reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: tc.connID, ModelID: "fixture-model"})
		if err != nil {
			t.Fatalf("%s Resolve after relogin: %v", tc.name, err)
		}
		assertNoSecretLeak(t, tc.name+" binding", fmt.Sprintf("%s %#v", binding, binding),
			"secret-access-pending-001", "secret-access-signout-relogin-002", "secret-access-reauth-relogin-003")
		models, err := reopened.Discover(ctx, tc.connID)
		if err != nil || len(models) != 1 || models[0].ID != "fixture-model" {
			t.Fatalf("%s Discover after relogin = (%+v, %v)", tc.name, models, err)
		}
	}
}

func TestChatGPTExistingStatusesAndUnconfirmedRevocation(t *testing.T) {
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"

	f := newChatGPTFixture(t)
	store := newTrackingStore()
	opts := model.Options{
		Scope:    model.Scope{App: "status-app", User: "alice"},
		Database: filepath.Join(t.TempDir(), "registry.db"),
		Store:    store,
		ChatGPT:  &model.ChatGPTOptions{AppName: "Status Fixture"},
	}
	reg, err := model.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
		w.Header().Set("Content-Type", "application/json")
		code := q.Form.Get("code")
		idTok := f.mintID(q.Form.Get("client_id"), "sub-"+code, start.Get("nonce"))
		switch code {
		case "identity-only":
			_ = json.MarshalWrite(w, map[string]any{
				"id_token": idTok,
				"scope":    "openid profile email",
			})
		case "full-plan", "full-plan-untrusted-discovery":
			access := "secret-access-" + code
			f.activeAccess.Store(access, true)
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      idTok,
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  access,
				"refresh_token": "secret-refresh-" + code,
			})
		default:
			return false
		}
		return true
	}

	ctx := t.Context()

	// 1. sharing_disabled preserved, and signing out from sharing_disabled yields signed_out.
	sharingConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "IdentityOnly", "oaiapp_identity", "identity-only")
	if err != nil {
		t.Fatalf("identity-only login: %v", err)
	}
	f.blockNetwork.Store(true)
	if status, err := reg.CredentialStatus(ctx, sharingConn.ID); err != nil || status != "sharing_disabled" {
		t.Fatalf("sharing_disabled status = (%q, %v)", status, err)
	}
	if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: sharingConn.ID, ModelID: "m"}); !errors.Is(err, model.ErrPlanNotAuthorized) {
		t.Fatalf("sharing_disabled Resolve = %v, want ErrPlanNotAuthorized", err)
	}
	if _, err := reg.Discover(ctx, sharingConn.ID); !errors.Is(err, model.ErrPlanNotAuthorized) {
		t.Fatalf("sharing_disabled Discover = %v, want ErrPlanNotAuthorized", err)
	}
	f.blockNetwork.Store(false)

	// Disabled overrides lifecycle state; re-enabling restores it.
	if err := reg.SetEnabled(ctx, sharingConn.ID, false); err != nil {
		t.Fatal(err)
	}
	f.blockNetwork.Store(true)
	if status, err := reg.CredentialStatus(ctx, sharingConn.ID); err != nil || status != "disabled" {
		t.Fatalf("disabled status = (%q, %v)", status, err)
	}
	if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: sharingConn.ID, ModelID: "m"}); !errors.Is(err, model.ErrNotConfigured) {
		t.Fatalf("disabled Resolve = %v, want ErrNotConfigured", err)
	}
	if err := reg.SetEnabled(ctx, sharingConn.ID, true); err != nil {
		t.Fatal(err)
	}
	if status, err := reg.CredentialStatus(ctx, sharingConn.ID); err != nil || status != "sharing_disabled" {
		t.Fatalf("re-enabled status = (%q, %v), want sharing_disabled", status, err)
	}
	if err := reg.SignOutChatGPT(ctx, sharingConn.ID); err != nil {
		t.Fatalf("SignOutChatGPT on sharing_disabled: %v", err)
	}
	if status, err := reg.CredentialStatus(ctx, sharingConn.ID); err != nil || status != "signed_out" {
		t.Fatalf("signed-out sharing_disabled status = (%q, %v), want signed_out", status, err)
	}
	f.blockNetwork.Store(false)

	// 2. Scope isolation preserved across users.
	otherOpts := opts
	otherOpts.Scope = model.Scope{App: opts.Scope.App, User: "bob"}
	otherReg, err := model.Open(otherOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = otherReg.Close() })
	if _, err := otherReg.CredentialStatus(ctx, sharingConn.ID); !errors.Is(err, model.ErrNotConfigured) {
		t.Fatalf("cross-scope CredentialStatus = %v, want ErrNotConfigured", err)
	}
	if err := otherReg.SignOutChatGPT(ctx, sharingConn.ID); !errors.Is(err, model.ErrNotConfigured) {
		t.Fatalf("cross-scope SignOutChatGPT = %v, want ErrNotConfigured", err)
	}

	// 3. Unconfirmed remote revocation (HTTP 500) returns ErrRevocationUnconfirmed and clears local tokens.
	unconfirmedConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Unconfirmed", "oaiapp_unconfirmed", "full-plan")
	if err != nil {
		t.Fatalf("full-plan login: %v", err)
	}
	f.onRevoke = func(w http.ResponseWriter, q *http.Request) bool {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	}
	err = reg.SignOutChatGPT(ctx, unconfirmedConn.ID)
	if !errors.Is(err, model.ErrRevocationUnconfirmed) {
		t.Fatalf("unconfirmed SignOutChatGPT = %v, want ErrRevocationUnconfirmed", err)
	}
	assertNoSecretLeak(t, "unconfirmed signout error", err.Error(),
		"secret-access-full-plan", "secret-refresh-full-plan")
	if store.containsValue("secret-access-full-plan") || store.containsValue("secret-refresh-full-plan") {
		t.Fatal("local tokens were not cleared after unconfirmed sign-out")
	}

	// Reopen and verify local state is signed_out and unusable.
	reopened, err := model.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	f.blockNetwork.Store(true)
	if status, err := reopened.CredentialStatus(ctx, unconfirmedConn.ID); err != nil || status != "signed_out" {
		t.Fatalf("after unconfirmed sign-out status = (%q, %v), want signed_out", status, err)
	}
	if _, err := reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: unconfirmedConn.ID, ModelID: "m"}); !errors.Is(err, model.ErrReauth) {
		t.Fatalf("Resolve after unconfirmed sign-out = %v, want ErrReauth", err)
	}
	f.blockNetwork.Store(false)

	// 4. Untrusted revocation endpoint in discovery must not be called and must return ErrRevocationUnconfirmed.
	untrustedConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "UntrustedDiscovery", "oaiapp_untrusted", "full-plan-untrusted-discovery")
	if err != nil {
		t.Fatal(err)
	}
	revokesBefore := f.revokeCalls.Load()
	f.onDiscovery = func(w http.ResponseWriter, q *http.Request) bool {
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, map[string]string{
			"issuer":              "https://auth.openai.com",
			"revocation_endpoint": "https://untrusted.example/revoke",
		})
		return true
	}
	if err := reg.SignOutChatGPT(ctx, untrustedConn.ID); !errors.Is(err, model.ErrRevocationUnconfirmed) {
		t.Fatalf("untrusted discovery SignOutChatGPT = %v, want ErrRevocationUnconfirmed", err)
	}
	if f.revokeCalls.Load() != revokesBefore {
		t.Fatal("revocation request should not be sent when discovery endpoint is untrusted")
	}
	f.onDiscovery = nil

	// 5. Missing secret in store still reports missing.
	store.clearAll()
	f.blockNetwork.Store(true)
	if status, err := reopened.CredentialStatus(ctx, unconfirmedConn.ID); err != nil || status != "missing" {
		t.Fatalf("missing secret status = (%q, %v), want missing", status, err)
	}
	if _, err := reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: unconfirmedConn.ID, ModelID: "m"}); !errors.Is(err, model.ErrCredentialUnavailable) {
		t.Fatalf("missing secret Resolve = %v, want ErrCredentialUnavailable", err)
	}
	f.blockNetwork.Store(false)
}

func TestChatGPTLateLoginDoesNotResurrectSignedOutAccount(t *testing.T) {
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"

	t.Run("reauth login completes after sign out", func(t *testing.T) {
		f := newChatGPTFixture(t)
		store := newTrackingStore()
		opts := model.Options{
			Scope:    model.Scope{App: "late-login", User: "alice"},
			Database: filepath.Join(t.TempDir(), "registry.db"),
			Store:    store,
			ChatGPT:  &model.ChatGPTOptions{AppName: "Late Login Fixture"},
		}
		owner, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		peer, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.Close() })

		exchangeStarted := make(chan struct{})
		releaseExchange := make(chan struct{})
		f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
			w.Header().Set("Content-Type", "application/json")
			code := q.Form.Get("code")
			idTok := f.mintID(q.Form.Get("client_id"), "sub-late-reauth", start.Get("nonce"))
			if code == "late-reauth-code" {
				close(exchangeStarted)
				<-releaseExchange
				_ = json.MarshalWrite(w, map[string]any{
					"id_token":      idTok,
					"scope":         planScope,
					"token_type":    "Bearer",
					"expires_in":    3600,
					"access_token":  "secret-late-access-token",
					"refresh_token": "secret-late-refresh-token",
				})
				return true
			}
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      idTok,
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  "secret-initial-access",
				"refresh_token": "secret-initial-refresh",
			})
			return true
		}

		ctx := t.Context()
		conn, _, err := f.completeLogin(ctx, owner, model.ChatGPTLoginOptions{}, "Primary", "oaiapp_late_reauth", "initial-code")
		if err != nil {
			t.Fatal(err)
		}

		// Start a reconsent login BEFORE sign-out, pause its token exchange.
		result := make(chan error, 1)
		finished := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseExchange) })
		defer func() {
			release()
			<-finished
		}()
		go func() {
			defer close(finished)
			_, _, err := f.completeLogin(ctx, owner, model.ChatGPTLoginOptions{ConnectionID: conn.ID, Reconsent: true}, "Primary", "", "late-reauth-code")
			result <- err
		}()

		select {
		case <-exchangeStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("late reauth exchange did not start")
		}

		// Peer signs out while the login exchange is in flight.
		if err := peer.SignOutChatGPT(ctx, conn.ID); err != nil {
			t.Fatalf("peer SignOutChatGPT: %v", err)
		}
		if status, err := peer.CredentialStatus(ctx, conn.ID); err != nil || status != "signed_out" {
			t.Fatalf("status after sign-out = (%q, %v), want signed_out", status, err)
		}

		// Release the late exchange; it MUST fail with ErrReauth and NOT resurrect the account.
		release()
		if err := <-result; !errors.Is(err, model.ErrReauth) {
			t.Fatalf("late login returned %v, want ErrReauth", err)
		}

		reopened, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })

		f.blockNetwork.Store(true)
		if status, err := reopened.CredentialStatus(ctx, conn.ID); err != nil || status != "signed_out" {
			t.Fatalf("reopened status after late login = (%q, %v), want signed_out", status, err)
		}
		if _, err := reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: conn.ID, ModelID: "m"}); !errors.Is(err, model.ErrReauth) {
			t.Fatalf("Resolve after late login = %v, want ErrReauth", err)
		}
		f.blockNetwork.Store(false)
		if store.containsValue("secret-late-access-token") || store.containsValue("secret-late-refresh-token") {
			t.Fatal("late login persisted tokens onto signed-out account")
		}
	})

	t.Run("initial login completes after sign out of pending registration", func(t *testing.T) {
		f := newChatGPTFixture(t)
		store := newTrackingStore()
		opts := model.Options{
			Scope:    model.Scope{App: "late-initial", User: "alice"},
			Database: filepath.Join(t.TempDir(), "registry.db"),
			Store:    store,
			ChatGPT:  &model.ChatGPTOptions{AppName: "Late Initial Fixture"},
		}
		owner, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		peer, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.Close() })

		exchangeStarted := make(chan struct{})
		releaseExchange := make(chan struct{})
		f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
			close(exchangeStarted)
			<-releaseExchange
			w.Header().Set("Content-Type", "application/json")
			idTok := f.mintID(q.Form.Get("client_id"), "sub-late-initial", start.Get("nonce"))
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      idTok,
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  "secret-late-initial-access",
				"refresh_token": "secret-late-initial-refresh",
			})
			return true
		}

		ctx := t.Context()
		result := make(chan error, 1)
		finished := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseExchange) })
		defer func() {
			release()
			<-finished
		}()
		go func() {
			defer close(finished)
			_, _, err := f.completeLogin(ctx, owner, model.ChatGPTLoginOptions{}, "Pending", "oaiapp_late_initial", "late-initial-code")
			result <- err
		}()

		select {
		case <-exchangeStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("initial login exchange did not start")
		}

		// Peer sees the registered pending connection and explicitly signs it out before exchange completes.
		conns, err := peer.List(ctx)
		if err != nil || len(conns) != 1 {
			t.Fatalf("peer List = (%+v, %v), want 1 pending connection", conns, err)
		}
		pendingID := conns[0].ID
		if status, err := peer.CredentialStatus(ctx, pendingID); err != nil || status != "authorization_pending" {
			t.Fatalf("in-flight pending status = (%q, %v), want authorization_pending", status, err)
		}
		if err := peer.SignOutChatGPT(ctx, pendingID); err != nil {
			t.Fatalf("peer SignOutChatGPT on pending connection: %v", err)
		}
		if status, err := peer.CredentialStatus(ctx, pendingID); err != nil || status != "signed_out" {
			t.Fatalf("status after signing out pending connection = (%q, %v), want signed_out", status, err)
		}

		// Release the late initial exchange; it MUST fail with ErrReauth and keep signed_out.
		release()
		if err := <-result; !errors.Is(err, model.ErrReauth) {
			t.Fatalf("late initial login returned %v, want ErrReauth", err)
		}

		reopened, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })

		f.blockNetwork.Store(true)
		if status, err := reopened.CredentialStatus(ctx, pendingID); err != nil || status != "signed_out" {
			t.Fatalf("reopened status = (%q, %v), want signed_out", status, err)
		}
		if _, err := reopened.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: pendingID, ModelID: "m"}); !errors.Is(err, model.ErrReauth) {
			t.Fatalf("Resolve = %v, want ErrReauth", err)
		}
		f.blockNetwork.Store(false)
		if store.containsValue("secret-late-initial-access") || store.containsValue("secret-late-initial-refresh") {
			t.Fatal("late initial login persisted tokens onto signed-out account")
		}
	})
}
