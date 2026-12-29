// Package model manages trusted product model connections independently of the agent engine.
package model

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/modelaccess"
	_ "github.com/mattn/go-sqlite3"
	"github.com/zalando/go-keyring"
)

var (
	ErrNotConfigured         = errors.New("model not configured")
	ErrCredentialUnavailable = errors.New("credential unavailable")
	ErrReauth                = errors.New("account authorization required")
	ErrAttachmentScope       = errors.New("file belongs to another model connection")
)

type Ref = agent.ModelRef

// Scope identifies a principal already authenticated by the embedding application.
type Scope struct{ App, User string }
type Protocol string

const (
	Chat      Protocol = "chat_completions"
	Responses Protocol = "openai_responses"
	Messages  Protocol = "anthropic_messages"
	Gemini    Protocol = "gemini_native"
)

// Provider is a trusted inference destination and wire protocol.
type Provider struct {
	ID, Endpoint string
	Protocol     Protocol
}
type Connection struct {
	ID, Label, Method string
	Provider          Provider
	Disabled          bool
	AllowBackground   bool
}

// Store holds opaque secrets. Set must replace one entry atomically.
type Store interface {
	Get(string) (string, error)
	Set(string, string) error
	Delete(string) error
}

// Keychain uses the operating system's credential service. Errors never trigger plaintext fallback.
type Keychain struct{}

func (Keychain) Get(k string) (string, error) { return keyring.Get("grape-core", k) }
func (Keychain) Set(k, v string) error        { return keyring.Set("grape-core", k, v) }
func (Keychain) Delete(k string) error {
	e := keyring.Delete("grape-core", k)
	if errors.Is(e, keyring.ErrNotFound) {
		return nil
	}
	return e
}

// MemoryStore keeps secrets only for the lifetime of this instance.
type MemoryStore struct{ values sync.Map }

func (m *MemoryStore) Get(k string) (string, error) {
	v, ok := m.values.Load(k)
	if !ok {
		return "", ErrCredentialUnavailable
	}
	return v.(string), nil
}
func (m *MemoryStore) Set(k, v string) error { m.values.Store(k, v); return nil }
func (m *MemoryStore) Delete(k string) error { m.values.Delete(k); return nil }

type Registry struct {
	scope   Scope
	db      *sql.DB
	store   Store
	local   bool
	oauth   map[string]OAuthProvider
	chatGPT *chatGPTProvider
}
type Options struct {
	Scope             Scope
	Database          string
	Store             Store
	AllowLoopbackHTTP bool
	OAuth             []OAuthProvider
	ChatGPT           *ChatGPTOptions
}

// Open binds a registry to the already authenticated principal and application.
// Database, providers and credential references come exclusively from trusted host configuration.
func Open(o Options) (*Registry, error) {
	if o.Scope.User == "" || o.Scope.App == "" || !filepath.IsAbs(o.Database) {
		return nil, errors.New("registry requires app, user and absolute database path")
	}
	if e := os.MkdirAll(filepath.Dir(o.Database), 0700); e != nil {
		return nil, e
	}
	file, e := os.OpenFile(o.Database, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	if e = file.Close(); e != nil {
		return nil, e
	}
	u := url.URL{Scheme: "file", Path: o.Database, RawQuery: "_busy_timeout=5000&_txlock=immediate"}
	db, e := sql.Open("sqlite3", u.String())
	if e != nil {
		return nil, e
	}
	_, e = db.Exec(`
 CREATE TABLE IF NOT EXISTS model_connections (
   id TEXT PRIMARY KEY, app TEXT NOT NULL, user TEXT NOT NULL,
   label TEXT, provider TEXT, endpoint TEXT, protocol TEXT, method TEXT, env TEXT,
   disabled INTEGER NOT NULL DEFAULT 0, background INTEGER NOT NULL DEFAULT 0,
   registration TEXT NOT NULL DEFAULT '', subject TEXT NOT NULL DEFAULT ''
 );
 CREATE TABLE IF NOT EXISTS model_defaults (
   app TEXT, user TEXT, connection TEXT, model TEXT, PRIMARY KEY(app,user)
 );
 CREATE TABLE IF NOT EXISTS model_observations (
   connection TEXT NOT NULL, owner TEXT NOT NULL, model TEXT NOT NULL,
   observed TEXT NOT NULL, status TEXT NOT NULL,
   PRIMARY KEY(connection,owner,model)
 );
 CREATE TABLE IF NOT EXISTS model_catalog_snapshots (
   connection TEXT PRIMARY KEY, generation TEXT NOT NULL,
   next_seq INTEGER NOT NULL, committed_seq INTEGER NOT NULL,
   source TEXT NOT NULL, discovered_at TEXT NOT NULL,
   models_json TEXT NOT NULL, owner TEXT NOT NULL
 );
 CREATE TABLE IF NOT EXISTS model_chatgpt_hosts (
   app TEXT PRIMARY KEY, host TEXT NOT NULL
 );`)
	if e != nil {
		db.Close()
		return nil, e
	}
	if e = ensureDefaultRevision(db); e != nil {
		db.Close()
		return nil, e
	}
	if e = ensureObservationOwner(db); e != nil {
		db.Close()
		return nil, e
	}
	if o.Store == nil {
		o.Store = Keychain{}
	}
	r := &Registry{scope: o.Scope, db: db, store: o.Store, local: o.AllowLoopbackHTTP}
	if o.ChatGPT != nil {
		r.chatGPT, e = newChatGPTProvider(*o.ChatGPT)
		if e != nil {
			db.Close()
			return nil, e
		}
	}
	r.oauth = map[string]OAuthProvider{}
	for _, p := range o.OAuth {
		if err := p.validate(r.local); err != nil {
			db.Close()
			return nil, err
		}
		if _, ok := r.oauth[p.provider.ID]; ok {
			db.Close()
			return nil, errors.New("duplicate OAuth provider")
		}
		p.config.Scopes = append([]string(nil), p.config.Scopes...)
		p.prepareVerifier()
		r.oauth[p.provider.ID] = p
	}

	return r, nil
}

// Run schema upgrades with the same SQLite writer serialization as defaults.
func ensureDefaultRevision(db *sql.DB) error {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pragma_table_info('model_defaults') WHERE name='revision')").Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, "ALTER TABLE model_defaults ADD COLUMN revision INTEGER NOT NULL DEFAULT 0"); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Upgrade legacy (connection, model) observations non-destructively to (connection, owner, model).
// Existing rows without an owner receive owner='' so they are never treated as verified for any active identity.
func ensureObservationOwner(db *sql.DB) error {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pragma_table_info('model_observations') WHERE name='owner')").Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, `
			CREATE TABLE model_observations_v2 (
				connection TEXT NOT NULL, owner TEXT NOT NULL, model TEXT NOT NULL,
				observed TEXT NOT NULL, status TEXT NOT NULL,
				PRIMARY KEY(connection,owner,model)
			);
			INSERT INTO model_observations_v2(connection,owner,model,observed,status)
			SELECT COALESCE(connection,''), '', COALESCE(model,''), COALESCE(observed,''), COALESCE(status,'')
			FROM model_observations;
			DROP TABLE model_observations;
			ALTER TABLE model_observations_v2 RENAME TO model_observations;`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r *Registry) Scope() Scope { return r.scope }
func (r *Registry) Close() error { return r.db.Close() }
func validEndpoint(raw string, local bool) bool {
	u, e := url.Parse(raw)
	if e != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return false
	}
	return u.Scheme == "https" || local && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()
}
func (r *Registry) secretID(id string) string {
	b, _ := json.Marshal([]string{r.scope.App, r.scope.User, id})
	return string(b)
}
func (r *Registry) add(ctx context.Context, p Provider, label, method, env, secret string) (Connection, error) {
	var c Connection
	if p.ID == "" || !validEndpoint(p.Endpoint, r.local) || (p.Protocol != Chat && p.Protocol != Messages && p.Protocol != Gemini && p.Protocol != Responses) {
		return c, errors.New("invalid inference provider")
	}
	c = Connection{ID: uuid.NewString(), Provider: p, Label: label, Method: method}
	if secret != "" {
		if e := r.store.Set(r.secretID(c.ID), secret); e != nil {
			return Connection{}, ErrCredentialUnavailable
		}
	}
	_, e := r.db.ExecContext(ctx, "INSERT INTO model_connections(app,user,id,label,provider,endpoint,protocol,method,env) VALUES(?,?,?,?,?,?,?,?,?)", r.scope.App, r.scope.User, c.ID, label, p.ID, p.Endpoint, p.Protocol, method, env)
	if e != nil && secret != "" {
		_ = r.store.Delete(r.secretID(c.ID))
	}
	return c, e
}
func (r *Registry) AddKey(ctx context.Context, p Provider, label, key string) (Connection, error) {
	if strings.TrimSpace(key) == "" {
		return Connection{}, ErrCredentialUnavailable
	}
	return r.add(ctx, p, label, "api_key", "", key)
}
func (r *Registry) AddEnv(ctx context.Context, p Provider, label, env string) (Connection, error) {
	if env == "" || strings.ContainsAny(env, "=\x00") {
		return Connection{}, ErrCredentialUnavailable
	}
	return r.add(ctx, p, label, "environment", env, "")
}

const columns = "id,label,provider,endpoint,protocol,method,disabled,background,env"

type scanner interface{ Scan(...any) error }

func scan(s scanner) (Connection, string, error) {
	var c Connection
	var env string
	e := s.Scan(&c.ID, &c.Label, &c.Provider.ID, &c.Provider.Endpoint, &c.Provider.Protocol, &c.Method, &c.Disabled, &c.AllowBackground, &env)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotConfigured
	}
	return c, env, e
}
func (r *Registry) List(ctx context.Context) ([]Connection, error) {
	rows, e := r.db.QueryContext(ctx, "SELECT "+columns+" FROM model_connections WHERE app=? AND user=? ORDER BY label,id", r.scope.App, r.scope.User)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []Connection
	for rows.Next() {
		c, _, e := scan(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
func (r *Registry) SetEnabled(ctx context.Context, id string, enabled bool) error {
	tx, e := r.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	res, e := tx.ExecContext(ctx, "UPDATE model_connections SET disabled=? WHERE app=? AND user=? AND id=?", !enabled, r.scope.App, r.scope.User, id)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n == 0 {
		return ErrNotConfigured
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM model_catalog_snapshots WHERE connection=?", id); e != nil {
		return e
	}
	return tx.Commit()
}

type connectionReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (r *Registry) connection(ctx context.Context, db connectionReader, id string) (Connection, string, error) {
	return scan(db.QueryRowContext(ctx, "SELECT "+columns+" FROM model_connections WHERE app=? AND user=? AND id=?", r.scope.App, r.scope.User, id))
}

func (r *Registry) Remove(ctx context.Context, id string) error {
	tx, e := r.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	c, _, e := r.connection(ctx, tx, id)
	if e != nil {
		return e
	}
	if c.Method != "environment" {
		if e = r.store.Delete(r.secretID(id)); e != nil {
			return ErrCredentialUnavailable
		}
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM model_catalog_snapshots WHERE connection=?", id); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM model_observations WHERE connection=?", id); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "UPDATE model_defaults SET connection=NULL, model=NULL WHERE connection=?", id); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM model_connections WHERE id=?", id); e != nil {
		return e
	}
	return tx.Commit()
}

// Binding holds the selected immutable connection. Secrets are omitted from formatting and serialization.
type Binding struct {
	Ref       Ref
	Provider  Provider
	key       string
	owner     string
	wireOwner *atomic.Pointer[string]
	transport http.RoundTripper
	chatGPT   bool
}

func (b Binding) String() string   { return b.Provider.ID + "/" + b.Ref.ModelID }
func (b Binding) GoString() string { return b.String() }

// APIKey is for a trusted native model constructor only.
func (b Binding) NativeAPIKey(modelaccess.Native) string { return b.key }

// ObservationOwner returns the opaque identity fingerprint of the credential
// actually used by this binding. It never exposes credential material.
func (b Binding) ObservationOwner(modelaccess.Native) string {
	if b.wireOwner != nil {
		if v := b.wireOwner.Load(); v != nil && *v != "" {
			return *v
		}
	}
	return b.owner
}

// IsChatGPT identifies the subscription policy associated with this binding.
func (b Binding) IsChatGPT(modelaccess.Native) bool { return b.chatGPT }
func (b Binding) Client(modelaccess.Native) *http.Client {
	return &http.Client{Transport: b.transport, CheckRedirect: rejectRedirect}
}
func rejectRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(q *http.Request) (*http.Response, error) { return f(q) }
func (r *Registry) Resolve(ctx context.Context, scope Scope, ref Ref) (Binding, error) {
	if ref.ModelID == "" {
		return Binding{}, ErrNotConfigured
	}
	return r.resolve(ctx, scope, ref, false)
}
func (r *Registry) ResolveBackground(ctx context.Context, scope Scope, ref Ref) (Binding, error) {
	if ref.ModelID == "" {
		return Binding{}, ErrNotConfigured
	}
	return r.resolve(ctx, scope, ref, true)
}
func (r *Registry) resolve(ctx context.Context, scope Scope, ref Ref, background bool) (Binding, error) {
	b, _, err := r.resolveWithOwner(ctx, scope, ref, background)
	return b, err
}
func (r *Registry) resolveWithOwner(ctx context.Context, scope Scope, ref Ref, background bool) (Binding, string, error) {
	var b Binding
	if scope != r.scope || ref.ConnectionID == "" {
		return b, "", ErrNotConfigured
	}
	c, env, e := r.connection(ctx, r.db, ref.ConnectionID)
	if e != nil {
		return b, "", e
	}
	if background && (c.Method == chatGPTMethod || c.Method == "oauth" && !c.AllowBackground) {
		return b, "", agent.ErrPermissionDenied
	}
	if c.Disabled {
		return b, "", ErrNotConfigured
	}
	var key, owner string
	switch c.Method {
	case "environment":
		key = os.Getenv(env)
		if key != "" {
			owner = r.hashCatalogIdentity(key, "environment", c, env)
		}
	case "api_key":
		key, e = r.store.Get(r.secretID(c.ID))
		if e == nil && key != "" {
			owner = r.hashCatalogIdentity(key, "api_key", c)
		}
	case "oauth":
		key, owner, e = r.accessTokenWithOwner(ctx, c)
	case chatGPTMethod:
		key, owner, e = r.chatGPTAccessWithOwner(ctx, c)
	default:
		return b, "", ErrNotConfigured
	}
	if e != nil {
		if errors.Is(e, ErrReauth) || errors.Is(e, ErrPlanNotAuthorized) || ctx.Err() != nil {
			return b, "", e
		}
		return b, "", ErrCredentialUnavailable
	}
	if key == "" {
		return b, "", ErrCredentialUnavailable
	}
	u, parseErr := url.Parse(c.Provider.Endpoint)
	if parseErr != nil || !validEndpoint(c.Provider.Endpoint, r.local) {
		return b, "", errors.New("invalid stored provider endpoint")
	}
	nativeKey := key
	if c.Method == "oauth" || c.Method == chatGPTMethod {
		nativeKey = ""
		key = ""
	}
	lastOwner := new(atomic.Pointer[string])
	if owner != "" {
		o := owner
		lastOwner.Store(&o)
	}
	return Binding{Ref: ref, Provider: c.Provider, key: nativeKey, owner: owner, wireOwner: lastOwner, chatGPT: c.Method == chatGPTMethod, transport: roundTrip(func(q *http.Request) (*http.Response, error) {
		if q.URL.Scheme != u.Scheme || !strings.EqualFold(q.URL.Host, u.Host) || q.URL.User != nil {
			return nil, errors.New("credential target mismatch")
		}
		q = q.Clone(q.Context())
		if c.Provider.Protocol == Responses {
			base := strings.TrimRight(u.EscapedPath(), "/")
			isInvoke := q.Method == http.MethodPost && q.URL.EscapedPath() == base+"/responses"
			isCatalog := q.Method == http.MethodGet && q.URL.EscapedPath() == base+"/models"
			if (!isInvoke && !isCatalog) || q.URL.RawQuery != "" || q.URL.ForceQuery ||
				(q.Host != "" && !strings.EqualFold(q.Host, u.Host)) {
				return nil, errors.New("request outside Responses inference scope")
			}
			// Discard SDK environment defaults, including arbitrary custom headers.
			q.Header = make(http.Header)
			if isInvoke {
				q.Header.Set("Content-Type", "application/json")
				if c.Method == chatGPTMethod {
					q.Header.Set("Accept", "text/event-stream")
					if err := prepareChatGPTRequest(q); err != nil {
						return nil, err
					}
				}
			}
		}
		if c.Method == "oauth" {
			base := strings.TrimRight(u.EscapedPath(), "/")
			p := q.URL.EscapedPath()
			adapter := r.oauth[c.Provider.ID]
			routes := adapter.inferenceRoutes()
			switch {
			case q.Method == "POST" && p == base+adapter.nativeGeneratePath():
				q.URL.Path = strings.TrimRight(u.Path, "/") + routes.Generate
				q.URL.RawPath = ""
			case q.Method == "GET" && p == base+routes.Models:
			default:
				return nil, errors.New("request outside OAuth inference scope")
			}
		}
		for _, name := range []string{"Authorization", "X-Api-Key", "X-Goog-Api-Key", "Cookie", "OpenAI-Project", "OpenAI-Organization"} {
			q.Header.Del(name)
		}
		switch c.Provider.Protocol {
		case Chat, Responses:
			if c.Method != chatGPTMethod {
				q.Header.Set("Authorization", "Bearer "+key)
			}
		case Messages:
			if c.Method != "oauth" {
				q.Header.Set("X-Api-Key", key)
			}
		case Gemini:
			q.Header.Set("X-Goog-Api-Key", key)
		}
		if c.Method == "api_key" || c.Method == "environment" {
			o := owner
			lastOwner.Store(&o)
			recordDiscoveryOwner(q.Context(), owner)
		}
		if c.Method == "oauth" {
			fresh, freshOwner, e := r.accessTokenWithOwner(q.Context(), c)
			if e != nil {
				return nil, e
			}
			o := freshOwner
			lastOwner.Store(&o)
			recordDiscoveryOwner(q.Context(), freshOwner)
			q.Header.Set("Authorization", "Bearer "+fresh)
		}
		if c.Method == chatGPTMethod {
			fresh, freshOwner, e := r.chatGPTAccessWithOwner(q.Context(), c)
			if e != nil {
				return nil, e
			}
			o := freshOwner
			lastOwner.Store(&o)
			recordDiscoveryOwner(q.Context(), freshOwner)
			q.Header.Set("Authorization", "Bearer "+fresh)
		}
		res, e := http.DefaultTransport.RoundTrip(q)
		if e != nil {
			if q.Context().Err() != nil {
				return nil, q.Context().Err()
			}
			return nil, errors.New("model transport unavailable")
		}
		// The upstream SDK can include remote errors in session events.
		// Discard the original body and reconstruct only safe SIWC diagnostics.
		res.Header.Del("X-Grape-Model-Error")
		if c.Provider.Protocol == Responses && !safeRequestID(res.Header.Get("X-Request-Id")) {
			res.Header.Del("X-Request-Id")
		}
		if res.StatusCode >= 300 {
			const maxErrorBytes = 8192
			raw, readErr := io.ReadAll(io.LimitReader(res.Body, maxErrorBytes))
			res.Body.Close()
			var reason struct{ Error struct{ Code, Param string } }
			decodeErr := json.Unmarshal(raw, &reason)
			if c.Method == chatGPTMethod && (readErr != nil || len(raw) == maxErrorBytes || decodeErr != nil) {
				reason.Error.Code, reason.Error.Param = "", ""
			}
			class := httpErrorClass(res.StatusCode, reason.Error.Code)
			requestID := res.Header.Get("X-Request-Id")
			res.Body = http.NoBody
			res.ContentLength = 0
			res.Header = make(http.Header)
			if c.Method == chatGPTMethod {
				specific, code, param := ChatGPTErrorDetails(modelaccess.Native{}, reason.Error.Code, reason.Error.Param)
				if specific != "" {
					class = specific
					data := chatGPTErrorBody(code, param)
					res.Body = io.NopCloser(bytes.NewReader(data))
					res.ContentLength = int64(len(data))
					res.Header.Set("Content-Type", "application/json")
				}
			}
			res.Header.Set("X-Grape-Model-Error", class)
			if c.Provider.Protocol == Responses && safeRequestID(requestID) {
				res.Header.Set("X-Request-Id", requestID)
			}
			res.Status = fmt.Sprintf("%d %s", res.StatusCode, http.StatusText(res.StatusCode))
			if c.Method == "oauth" && res.StatusCode == 401 {
				r.expireToken(q.Context(), c, strings.TrimPrefix(q.Header.Get("Authorization"), "Bearer "))
			}
		}
		return res, nil
	})}, owner, nil
}

// SetDefault selects the connection for later runs of this principal.
func (r *Registry) SetDefault(ctx context.Context, ref Ref) error {
	if ref.ModelID == "" {
		return ErrNotConfigured
	}
	res, e := r.db.ExecContext(ctx, `INSERT INTO model_defaults (app,user,connection,model,revision)
		SELECT app,user,id,?,1 FROM model_connections WHERE app=? AND user=? AND id=? AND disabled=0
		ON CONFLICT(app,user) DO UPDATE SET connection=excluded.connection,model=excluded.model,revision=model_defaults.revision+1`,
		ref.ModelID, r.scope.App, r.scope.User, ref.ConnectionID)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if n == 0 {
		return ErrNotConfigured
	}
	return e
}

// AdoptDefault imports a legacy ordinary selection only for a scope with no
// Registry default history. An existing default wins over the imported value.
func (r *Registry) AdoptDefault(ctx context.Context, ref Ref) error {
	if ref.ModelID == "" {
		return ErrNotConfigured
	}
	_, err := r.db.ExecContext(ctx, `INSERT INTO model_defaults (app,user,connection,model,revision)
		SELECT app,user,id,?,1 FROM model_connections WHERE app=? AND user=? AND id=? AND method<>?
		ON CONFLICT(app,user) DO UPDATE SET revision=1 WHERE model_defaults.revision=0`,
		ref.ModelID, r.scope.App, r.scope.User, ref.ConnectionID, chatGPTMethod)
	return err
}

func (r *Registry) Default(ctx context.Context, scope Scope) (Ref, error) {
	ref, _, err := r.DefaultSnapshot(ctx, scope)
	if err == nil && ref.ConnectionID == "" {
		err = ErrNotConfigured
	}
	return ref, err
}

// DefaultSnapshot reads the current usable default and the revision of the
// last explicit default selection together. The revision survives removal
// or disabling, so a product can detect when a default superseded an override.
func (r *Registry) DefaultSnapshot(ctx context.Context, scope Scope) (Ref, int64, error) {
	var ref Ref
	var revision int64
	if scope != r.scope {
		return ref, revision, ErrNotConfigured
	}
	err := r.db.QueryRowContext(ctx, `SELECT COALESCE(c.id,''), CASE WHEN c.id IS NULL THEN '' ELSE d.model END, d.revision
		FROM model_defaults d LEFT JOIN model_connections c ON c.id=d.connection AND c.app=d.app AND c.user=d.user AND c.disabled=0
		WHERE d.app=? AND d.user=?`, scope.App, scope.User).Scan(&ref.ConnectionID, &ref.ModelID, &revision)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return ref, revision, err
}

// AllowBackground records the user's explicit grant for hosted OAuth tasks.
func (r *Registry) AllowBackground(ctx context.Context, id string, allow bool) error {
	if allow {
		c, _, err := r.connection(ctx, r.db, id)
		if err != nil {
			return err
		}
		if c.Method == chatGPTMethod {
			return agent.ErrPermissionDenied
		}
	}
	res, e := r.db.ExecContext(ctx, "UPDATE model_connections SET background=? WHERE id=? AND app=? AND user=?", allow, id, r.scope.App, r.scope.User)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if n == 0 {
		return ErrNotConfigured
	}
	return e
}

func httpErrorClass(status int, code string) string {
	if status == 429 && code == "insufficient_quota" {
		return "quota"
	}
	if status == 404 && code == "model_not_found" {
		return "model_not_found"
	}
	switch status {
	case 401:
		return "authentication"
	case 403:
		return "forbidden"
	case 404:
		return "not_found"
	case 402:
		return "quota"
	case 429:
		return "rate_limited"
	case 400, 415, 422:
		return "invalid_request"
	}
	if status >= 500 {
		return "upstream"
	}
	return ""
}
