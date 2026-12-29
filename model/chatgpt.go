package model

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	ChatGPTProviderID = "chatgpt"
	ChatGPTUsageURL   = "https://chatgpt.com/settings/usage"
	chatGPTIssuer     = "https://auth.openai.com"
	chatGPTResource   = "https://api.openai.com/v1"
	chatGPTDynamic    = "dynamic_agent_client"
	chatGPTScope      = "chatgpt.tokens.use.direct"
	chatGPTMethod     = "chatgpt"
)

var (
	ErrPlanNotAuthorized     = errors.New("ChatGPT plan use has not been authorized")
	ErrRevocationUnconfirmed = errors.New("ChatGPT signed out locally; remote revocation was not confirmed")
	issuedChatGPTClient      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,200}$`)
)

// ChatGPTOptions opts a trusted, eligible embedding application into the official
// Sign in with ChatGPT integration. AppName is the actual, stable product name.
type ChatGPTOptions struct {
	AppName string
}

// ChatGPTLoginOptions starts a new registration when ConnectionID is empty.
// Reconsent is for an explicit request to enable plan usage on a saved connection.
type ChatGPTLoginOptions struct {
	ConnectionID string
	Port         uint16
	Reconsent    bool
}

// UsesChatGPTPlan reports whether this connection uses a ChatGPT plan grant.
func (c Connection) UsesChatGPTPlan() bool { return c.Method == chatGPTMethod }

type chatGPTProvider struct {
	appName  string
	provider OAuthProvider
	keys     oidc.KeySet
}

func newChatGPTProvider(opts ChatGPTOptions) (*chatGPTProvider, error) {
	if strings.TrimSpace(opts.AppName) != opts.AppName || opts.AppName == "" || len(opts.AppName) > 120 ||
		strings.ContainsFunc(opts.AppName, func(r rune) bool { return r < 32 || r == 127 }) {
		return nil, errors.New("ChatGPT requires a valid application name")
	}
	p := OAuthProvider{
		provider: Provider{ID: ChatGPTProviderID, Endpoint: chatGPTResource, Protocol: Responses},
		config: oauth2.Config{
			ClientID: chatGPTDynamic,
			Scopes:   []string{"openid", "profile", "email", "offline_access", "resource.invoke", chatGPTScope},
			Endpoint: oauth2.Endpoint{
				AuthURL:  chatGPTIssuer + "/api/accounts/authorize",
				TokenURL: chatGPTIssuer + "/api/accounts/oauth/token",
			},
		},
	}
	keys := oidc.NewRemoteKeySet(authContext(context.Background()), chatGPTIssuer+"/.well-known/jwks.json")
	return &chatGPTProvider{appName: opts.AppName, provider: p, keys: keys}, nil
}

type chatGPTLogin struct {
	connectionID, clientID, revision, hostID, appName string
	reconsent                                         bool
}

func (l *chatGPTLogin) authorizeOptions() []oauth2.AuthCodeOption {
	opts := []oauth2.AuthCodeOption{
		oauth2.SetAuthURLParam("resource", chatGPTResource),
		oauth2.SetAuthURLParam("ext_agent_host_id", l.hostID),
	}
	if l.clientID == chatGPTDynamic {
		opts = append(opts, oauth2.SetAuthURLParam("agent_name_hint", l.appName))
	}
	if l.reconsent {
		opts = append(opts, oauth2.SetAuthURLParam("prompt", "consent"))
	}
	return opts
}

type chatGPTToken struct {
	AccessToken     string         `json:"access_token"`
	RefreshToken    string         `json:"refresh_token"`
	IDToken         string         `json:"id_token"`
	Type            string         `json:"token_type"`
	ExpiresIn       int64          `json:"expires_in"`
	Scope           *string        `json:"scope"`
	EarliestRefresh jsontext.Value `json:"earliest_refresh_at"`
	Error           string         `json:"error"`
}

type chatGPTSession struct {
	ClientID, Subject, Revision               string
	AccessToken, RefreshToken, IDToken, Scope string
	Expires, EarliestRefresh                  time.Time
	VerifyAt                                  time.Time
	Revoking                                  bool
	SignedOut                                 bool
}

// BeginChatGPTLogin binds the loopback listener before returning its browser URL.
// A saved connection can be selected explicitly for reauthorization.
func (r *Registry) BeginChatGPTLogin(ctx context.Context, opts ChatGPTLoginOptions) (*Login, error) {
	if r.chatGPT == nil {
		return nil, ErrNotConfigured
	}
	l := &chatGPTLogin{clientID: chatGPTDynamic, appName: r.chatGPT.appName, reconsent: opts.Reconsent}
	if opts.ConnectionID != "" {
		c, _, err := r.connection(ctx, r.db, opts.ConnectionID)
		if err != nil || c.Method != chatGPTMethod || c.Provider != r.chatGPT.provider.provider {
			return nil, ErrNotConfigured
		}
		saved, err := r.readChatGPT(c.ID)
		if err != nil {
			return nil, err
		}
		l.connectionID, l.clientID, l.revision = c.ID, saved.ClientID, saved.Revision
	}
	if _, err := r.db.ExecContext(ctx, "INSERT OR IGNORE INTO model_chatgpt_hosts(app,host) VALUES(?,?)", r.scope.App, "urn:uuid:"+uuid.New().String()); err != nil {
		return nil, err
	}
	if err := r.db.QueryRowContext(ctx, "SELECT host FROM model_chatgpt_hosts WHERE app=?", r.scope.App).Scan(&l.hostID); err != nil {
		return nil, err
	}
	p := r.chatGPT.provider
	p.config.ClientID = l.clientID
	callback := "http://127.0.0.1:" + strconv.Itoa(int(opts.Port)) + "/auth/callback"
	return r.beginBrowserLogin(ctx, p, callback, l)
}

func (r *Registry) readChatGPT(id string) (chatGPTSession, error) {
	raw, err := r.store.Get(r.secretID(id))
	if err != nil {
		return chatGPTSession{}, ErrCredentialUnavailable
	}
	var saved chatGPTSession
	if json.Unmarshal([]byte(raw), &saved) != nil || saved.ClientID == chatGPTDynamic ||
		!issuedChatGPTClient.MatchString(saved.ClientID) || saved.Revision == "" {
		return chatGPTSession{}, ErrReauth
	}
	return saved, nil
}

func (r *Registry) writeChatGPT(id string, saved chatGPTSession) error {
	raw, err := json.Marshal(saved)
	if err != nil || r.store.Set(r.secretID(id), string(raw)) != nil {
		return ErrCredentialUnavailable
	}
	return nil
}

func (r *Registry) lockChatGPT(ctx context.Context) (*sql.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The caller owns release of the SQLite write lock. A context rollback
	// must not release it during a Store operation, which cannot be cancelled.
	tx, err := r.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// replaceChatGPT is called with the SQLite writer lock held.
func (r *Registry) replaceChatGPT(id string, expected, next chatGPTSession) error {
	current, err := r.readChatGPT(id)
	if err != nil {
		return err
	}
	if current.ClientID != expected.ClientID || current.Subject != expected.Subject ||
		current.Revision != expected.Revision || current.Revoking != expected.Revoking ||
		current.SignedOut != expected.SignedOut {
		return ErrReauth
	}
	return r.writeChatGPT(id, next)
}

func (l *Login) completeChatGPT(ctx context.Context, label string, callback loginCallback) (Connection, error) {
	r := l.registry
	pending := *l.chatGPT
	var c Connection
	if pending.clientID == chatGPTDynamic {
		if callback.clientID == chatGPTDynamic || !issuedChatGPTClient.MatchString(callback.clientID) {
			return c, ErrReauth
		}
		pending.clientID = callback.clientID
		// Retain the issued registration even when exchanging the one-time code fails.
		var err error
		c, pending.revision, err = r.registerChatGPT(ctx, label, pending.clientID)
		if err != nil {
			return Connection{}, err
		}
		pending.connectionID = c.ID
	} else if callback.clientID != "" && callback.clientID != pending.clientID {
		return c, ErrReauth
	}

	token, err := r.chatGPT.exchange(ctx, pending.clientID, url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {callback.code},
		"code_verifier": {l.verifier},
		"redirect_uri":  {l.cfg.RedirectURL},
	})
	if err != nil {
		return c, err
	}
	now := time.Now()
	sub, err := r.chatGPT.identity(ctx, token.IDToken, pending.clientID, l.nonce, now)
	if err != nil {
		return c, ErrReauth
	}
	tx, err := r.lockChatGPT(ctx)
	if err != nil {
		return c, err
	}
	defer tx.Rollback()
	c, _, err = r.connection(ctx, tx, pending.connectionID)
	if err != nil || c.Method != chatGPTMethod {
		return Connection{}, ErrReauth
	}
	saved, err := r.readChatGPT(c.ID)
	if err != nil {
		return c, err
	}
	if saved.Revision != pending.revision || saved.ClientID != pending.clientID ||
		(saved.Subject != "" && saved.Subject != sub) || saved.Revoking {
		return c, ErrReauth
	}
	saved = chatGPTSession{ClientID: pending.clientID, Subject: sub, Revision: uuid.New().String()}
	if err := saved.apply(token, now); err != nil {
		return c, err
	}
	if err := r.writeChatGPT(c.ID, saved); err != nil {
		return c, err
	}
	if _, err := tx.ExecContext(context.WithoutCancel(ctx), "DELETE FROM model_catalog_snapshots WHERE connection=?", c.ID); err != nil {
		return c, err
	}
	return c, tx.Commit()
}

func (r *Registry) registerChatGPT(ctx context.Context, label, clientID string) (Connection, string, error) {
	c := Connection{ID: uuid.New().String(), Label: label, Provider: r.chatGPT.provider.provider, Method: chatGPTMethod}
	saved := chatGPTSession{ClientID: clientID, Revision: uuid.New().String()}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Connection{}, "", err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO model_connections(app,user,id,label,provider,endpoint,protocol,method,env)
		VALUES(?,?,?,?,?,?,?,?,'')`, r.scope.App, r.scope.User, c.ID, c.Label, c.Provider.ID, c.Provider.Endpoint, c.Provider.Protocol, c.Method)
	if err != nil {
		return Connection{}, "", err
	}
	if err := r.writeChatGPT(c.ID, saved); err != nil {
		return Connection{}, "", err
	}
	if err := tx.Commit(); err != nil {
		_ = r.store.Delete(r.secretID(c.ID))
		return Connection{}, "", err
	}
	return c, saved.Revision, nil
}

func (p *chatGPTProvider) identity(ctx context.Context, raw, clientID, nonce string, at time.Time) (string, error) {
	verify := oidc.NewVerifier(chatGPTIssuer, p.keys, &oidc.Config{
		ClientID: clientID, SupportedSigningAlgs: []string{oidc.RS256},
		Now: func() time.Time { return at },
	})
	id, err := verify.Verify(ctx, raw)
	if err != nil || id.Subject == "" || (nonce != "" && subtle.ConstantTimeCompare([]byte(nonce), []byte(id.Nonce)) != 1) {
		return "", ErrReauth
	}
	var claims struct {
		AuthorizedParty string `json:"azp"`
	}
	if id.Claims(&claims) != nil || ((len(id.Audience) > 1 || claims.AuthorizedParty != "") && claims.AuthorizedParty != clientID) {
		return "", ErrReauth
	}
	return id.Subject, nil
}

func (p *chatGPTProvider) exchange(ctx context.Context, clientID string, form url.Values) (chatGPTToken, error) {
	form.Set("client_id", clientID)
	form.Set("resource", chatGPTResource)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.provider.config.Endpoint.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return chatGPTToken{}, ErrCredentialUnavailable
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var token chatGPTToken
	status, err := readChatGPTJSON(req, &token)
	if err != nil {
		return chatGPTToken{}, err
	}
	if status != http.StatusOK {
		if status >= 500 || status == http.StatusTooManyRequests {
			return chatGPTToken{}, ErrCredentialUnavailable
		}
		switch token.Error {
		case "invalid_grant", "access_denied", "invalid_refresh_token", "token_expired", "refresh_token_expired", "refresh_token_invalidated", "refresh_token_reused":
			return chatGPTToken{}, ErrReauth
		default:
			return chatGPTToken{}, ErrCredentialUnavailable
		}
	}
	return token, nil
}

func readChatGPTJSON(req *http.Request, dst any) (int, error) {
	res, err := (&http.Client{Timeout: 12 * time.Second, CheckRedirect: rejectRedirect}).Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return 0, req.Context().Err()
		}
		return 0, ErrCredentialUnavailable
	}
	defer res.Body.Close()
	const max = 64 << 10
	data, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if err != nil || len(data) > max || json.Unmarshal(data, dst) != nil {
		return res.StatusCode, ErrCredentialUnavailable
	}
	return res.StatusCode, nil
}

func (s *chatGPTSession) apply(token chatGPTToken, now time.Time) error {
	if token.Scope != nil {
		s.Scope = *token.Scope
	}
	if token.IDToken != "" {
		s.IDToken = token.IDToken
	}
	if hasScope(s.Scope, chatGPTScope) && (!strings.EqualFold(token.Type, "Bearer") ||
		token.AccessToken == "" || token.RefreshToken == "" || token.ExpiresIn <= 0 || token.ExpiresIn > 86400) {
		return ErrReauth
	}
	s.AccessToken, s.RefreshToken = token.AccessToken, token.RefreshToken
	s.Expires = now.Add(time.Duration(token.ExpiresIn) * time.Second)
	s.EarliestRefresh = time.Time{}
	var earliest int64
	if json.Unmarshal(token.EarliestRefresh, &earliest) == nil && earliest > 0 {
		s.EarliestRefresh = time.Unix(earliest, 0)
	} else {
		var stamp string
		if json.Unmarshal(token.EarliestRefresh, &stamp) == nil {
			s.EarliestRefresh, _ = time.Parse(time.RFC3339, stamp)
		}
	}
	return nil
}

func (s chatGPTSession) hasGrantMaterial() bool {
	return s.AccessToken != "" || s.RefreshToken != "" || s.IDToken != "" || s.Scope != "" || !s.VerifyAt.IsZero()
}

func (s chatGPTSession) status() string {
	switch {
	case s.Revoking:
		return "reauth_required"
	case s.SignedOut:
		if !s.hasGrantMaterial() {
			return "signed_out"
		}
		return "reauth_required"
	case s.Subject == "":
		if !s.hasGrantMaterial() {
			return "authorization_pending"
		}
		return "reauth_required"
	case !hasScope(s.Scope, chatGPTScope):
		if s.IDToken != "" {
			return "sharing_disabled"
		}
		return "reauth_required"
	case !s.VerifyAt.IsZero() || time.Until(s.Expires) <= 30*time.Second:
		return "refresh_required"
	default:
		return "ready"
	}
}

// An empty token with no error means access requires a refresh or identity verification.
func (s chatGPTSession) accessWithoutRefresh() (string, error) {
	switch s.status() {
	case "sharing_disabled":
		return "", ErrPlanNotAuthorized
	case "ready":
		if s.AccessToken == "" {
			return "", ErrCredentialUnavailable
		}
		return s.AccessToken, nil
	case "refresh_required":
	default:
		return "", ErrReauth
	}
	if s.VerifyAt.IsZero() {
		if s.RefreshToken == "" {
			return "", ErrReauth
		}
		if now := time.Now(); now.Before(s.EarliestRefresh) {
			if now.Before(s.Expires) && s.AccessToken != "" {
				return s.AccessToken, nil
			}
			return "", ErrCredentialUnavailable
		}
	}
	return "", nil
}

func (r *Registry) readEnabledChatGPT(ctx context.Context, db connectionReader, c Connection) (chatGPTSession, error) {
	if err := ctx.Err(); err != nil {
		return chatGPTSession{}, err
	}
	saved, readErr := r.readChatGPT(c.ID)
	if err := ctx.Err(); err != nil {
		return chatGPTSession{}, err
	}
	current, _, err := r.connection(ctx, db, c.ID)
	if err := ctx.Err(); err != nil {
		return chatGPTSession{}, err
	}
	if err != nil || current.Disabled || current.Method != chatGPTMethod || current.Provider != c.Provider {
		return chatGPTSession{}, ErrReauth
	}
	return saved, readErr
}

func (r *Registry) chatGPTAccess(ctx context.Context, c Connection) (string, error) {
	token, _, err := r.chatGPTAccessWithOwner(ctx, c)
	return token, err
}

func (r *Registry) chatGPTAccessWithOwner(ctx context.Context, c Connection) (string, string, error) {
	if r.chatGPT == nil || c.Provider != r.chatGPT.provider.provider {
		return "", "", ErrReauth
	}
	// Keychain may wait for the user to unlock it. Read outside the SQLite
	// writer transaction, and take the lock only if this grant needs work.
	saved, err := r.readEnabledChatGPT(ctx, r.db, c)
	if err != nil {
		return "", "", err
	}
	if token, err := saved.accessWithoutRefresh(); token != "" || err != nil {
		if err != nil {
			return "", "", err
		}
		return token, r.chatGPTOwner(c, saved), nil
	}
	tx, err := r.lockChatGPT(ctx)
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback()
	// The unlocked snapshot may have been rotated or signed out. Never
	// exchange or write it back. Reload the grant under the writer lock.
	saved, err = r.readEnabledChatGPT(ctx, tx, c)
	if err != nil {
		return "", "", err
	}
	if token, err := saved.accessWithoutRefresh(); token != "" || err != nil {
		if err != nil {
			return "", "", err
		}
		return token, r.chatGPTOwner(c, saved), nil
	}
	// Finish any exchange and verification within a bounded lifecycle even
	// when the inference caller leaves. Persist a rotated grant before unlock.
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if saved.VerifyAt.IsZero() {
		if err := r.refreshChatGPT(refreshCtx, tx, c.ID, &saved); err != nil {
			return "", "", err
		}
	}
	if !saved.VerifyAt.IsZero() {
		sub, err := r.chatGPT.identity(refreshCtx, saved.IDToken, saved.ClientID, "", saved.VerifyAt)
		if err != nil {
			// Keep the rotated grant protected while identity verification is unavailable.
			return "", "", ErrCredentialUnavailable
		}
		if sub != saved.Subject {
			return "", "", r.clearChatGPT(tx, c.ID, saved, false, ErrReauth)
		}
		saved.VerifyAt = time.Time{}
		if err := r.replaceChatGPT(c.ID, saved, saved); err != nil {
			return "", "", err
		}
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if !hasScope(saved.Scope, chatGPTScope) {
		return "", "", ErrPlanNotAuthorized
	}
	if !time.Now().Before(saved.Expires) {
		return "", "", ErrCredentialUnavailable
	}
	return saved.AccessToken, r.chatGPTOwner(c, saved), nil
}

func (r *Registry) refreshChatGPT(ctx context.Context, tx *sql.Tx, id string, saved *chatGPTSession) error {
	token, err := r.chatGPT.exchange(ctx, saved.ClientID, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {saved.RefreshToken},
	})
	if errors.Is(err, ErrReauth) {
		return r.clearChatGPT(tx, id, *saved, false, err)
	}
	if err != nil {
		return err
	}
	now := time.Now()
	if err := saved.apply(token, now); err != nil {
		return r.clearChatGPT(tx, id, *saved, false, err)
	}
	if token.IDToken != "" {
		saved.VerifyAt = now
	}
	return r.replaceChatGPT(id, *saved, *saved)
}

func (r *Registry) clearChatGPT(tx *sql.Tx, id string, saved chatGPTSession, signedOut bool, result error) error {
	err := r.replaceChatGPT(id, saved, chatGPTSession{
		ClientID: saved.ClientID, Subject: saved.Subject, Revision: uuid.New().String(), SignedOut: signedOut,
	})
	if err == nil && tx != nil {
		if _, delErr := tx.ExecContext(context.Background(), "DELETE FROM model_catalog_snapshots WHERE connection=?", id); delErr == nil {
			_ = tx.Commit()
		}
	}
	return errors.Join(err, result)
}

// SignOutChatGPT stops use of this registration, attempts remote revocation,
// and removes local tokens while retaining the issued client for a later login.
func (r *Registry) SignOutChatGPT(ctx context.Context, id string) error {
	if r.chatGPT == nil {
		return ErrNotConfigured
	}
	tx, err := r.lockChatGPT(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	c, _, err := r.connection(ctx, tx, id)
	if err != nil || c.Method != chatGPTMethod || c.Provider != r.chatGPT.provider.provider {
		return ErrNotConfigured
	}
	saved, err := r.readChatGPT(id)
	if err != nil {
		return err
	}
	var remote error
	if saved.RefreshToken != "" {
		saved.Revoking, saved.Revision = true, uuid.New().String()
		if err := r.writeChatGPT(id, saved); err != nil {
			return err
		}
		if !revokeChatGPT(ctx, saved) {
			remote = ErrRevocationUnconfirmed
		}
	} else if saved.AccessToken != "" {
		remote = ErrRevocationUnconfirmed
	}
	return r.clearChatGPT(tx, id, saved, true, remote)
}

func revokeChatGPT(ctx context.Context, saved chatGPTSession) bool {
	discovery, err := http.NewRequestWithContext(ctx, http.MethodGet, chatGPTIssuer+"/.well-known/openid-configuration", nil)
	if err != nil {
		return false
	}
	var info struct {
		Issuer     string `json:"issuer"`
		Revocation string `json:"revocation_endpoint"`
	}
	status, err := readChatGPTJSON(discovery, &info)
	if err != nil || status != http.StatusOK || info.Issuer != chatGPTIssuer {
		return false
	}
	endpoint, err := url.Parse(info.Revocation)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host != "auth.openai.com" ||
		!validEndpoint(info.Revocation, false) || endpoint.Path == "" {
		return false
	}
	form := url.Values{"token": {saved.RefreshToken}, "token_type_hint": {"refresh_token"}, "client_id": {saved.ClientID}}
	client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: rejectRedirect}
	for range 2 {
		q, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), strings.NewReader(form.Encode()))
		if err != nil {
			return false
		}
		q.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		res, err := client.Do(q)
		if err == nil {
			res.Body.Close()
			if res.StatusCode < 500 {
				return res.StatusCode == http.StatusOK
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(200 * time.Millisecond):
		}
	}
	return false
}
