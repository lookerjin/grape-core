package model_test

import (
	"context"
	"database/sql"
	stdjson "encoding/json"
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

	"github.com/lookerjin/grape-core/internal/modelaccess"
	"github.com/lookerjin/grape-core/model"
	_ "github.com/mattn/go-sqlite3"
	"golang.org/x/oauth2"
)

func TestAccountCatalogOfflineReopenAndObservations(t *testing.T) {
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"

	f := newChatGPTFixture(t)
	f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
		w.Header().Set("Content-Type", "application/json")
		code := q.Form.Get("code")
		expires := int64(3600)
		if code == "chatgpt-short" {
			expires = 1 // refresh_required immediately
		}
		access := "secret-cgpt-access-" + code
		f.activeAccess.Store(access, true)
		_ = json.MarshalWrite(w, map[string]any{
			"id_token":      f.mintID(q.Form.Get("client_id"), "sub-"+code, start.Get("nonce")),
			"scope":         planScope,
			"token_type":    "Bearer",
			"expires_in":    expires,
			"access_token":  access,
			"refresh_token": "secret-cgpt-refresh-" + code,
		})
		return true
	}
	f.onModels = func(w http.ResponseWriter, q *http.Request) bool {
		fmt.Fprint(w, `{"models":[
			{"slug":"zeta","display_name":"Zeta Model","visibility":"list"},
			{"slug":"secret-hidden","display_name":"Hidden","visibility":"hide"},
			{"slug":"zeta","display_name":"Duplicate","visibility":"list"},
			{"slug":"alpha","display_name":"Alpha Model","visibility":"list"}
		]}`)
		return true
	}

	// Local HTTP server for API Key, Environment, and OAuth discovery.
	var apiModelsCalls atomic.Int32
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/models":
			apiModelsCalls.Add(1)
			auth := r.Header.Get("Authorization")
			switch auth {
			case "Bearer secret-api-key-1":
				fmt.Fprint(w, `{"data":[{"id":"gpt-b"},{"id":"gpt-a"},{"id":"gpt-a"},{"id":""}]}`)
			case "Bearer secret-env-key-1":
				fmt.Fprint(w, `{"data":[{"id":"resp-2"},{"id":"resp-1"}]}`)
			default:
				w.WriteHeader(http.StatusUnauthorized)
			}
		case "/oauth/token":
			_ = json.MarshalWrite(w, map[string]any{
				"access_token":  "secret-oauth-access",
				"refresh_token": "secret-oauth-refresh",
				"token_type":    "Bearer",
				"expires_in":    3600,
				"scope":         "inference",
			})
		case "/oauth/userinfo":
			fmt.Fprint(w, `{"sub":"oauth-user-1"}`)
		case "/oauth/custom-models":
			if r.Header.Get("Authorization") != "Bearer secret-oauth-access" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprint(w, `{"items":["oa-2","oa-1"]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(apiServer.Close)

	oauthProvider := model.NewOAuthProvider(
		model.Provider{ID: "oauth-fixture", Endpoint: apiServer.URL, Protocol: model.Chat},
		oauth2.Config{
			ClientID: "oauth-client",
			Scopes:   []string{"inference"},
			Endpoint: oauth2.Endpoint{
				AuthURL:   apiServer.URL + "/oauth/authorize",
				TokenURL:  apiServer.URL + "/oauth/token",
				AuthStyle: oauth2.AuthStyleInParams,
			},
		},
		apiServer.URL+"/oauth/userinfo",
		"inference",
	).WithInferenceRoutes(model.InferenceRoutes{
		Generate: "/v1/chat/completions",
		Models:   "/oauth/custom-models",
		DecodeModels: func(raw stdjson.RawMessage) ([]string, error) {
			var body struct {
				Items []string `json:"items"`
			}
			if err := json.Unmarshal(raw, &body); err != nil {
				return nil, err
			}
			return body.Items, nil
		},
	})

	dbPath := filepath.Join(t.TempDir(), "registry.db")
	store := newTrackingStore()
	opts := model.Options{
		Scope:             model.Scope{App: "catalog-app", User: "alice"},
		Database:          dbPath,
		Store:             store,
		AllowLoopbackHTTP: true,
		OAuth:             []model.OAuthProvider{oauthProvider},
		ChatGPT:           &model.ChatGPTOptions{AppName: "Catalog Fixture"},
	}
	reg, err := model.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	ctx := t.Context()

	recordObs := func(connID, modelID string, available bool) {
		t.Helper()
		b, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: connID, ModelID: modelID})
		if err != nil {
			t.Fatalf("Resolve for observation (%s/%s): %v", connID, modelID, err)
		}
		if err := reg.RecordResult(ctx, modelaccess.Native{}, b, available); err != nil {
			t.Fatalf("RecordResult (%s/%s): %v", connID, modelID, err)
		}
	}

	// 1. ChatGPT connection + observation on one listed model and one unlisted model.
	cgptConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "ChatGPT", "oaiapp_cat1", "chatgpt-ready")
	if err != nil {
		t.Fatal(err)
	}
	recordObs(cgptConn.ID, "alpha", true)
	recordObs(cgptConn.ID, "delisted-observed", true)
	gotCGPT, err := reg.Discover(ctx, cgptConn.ID)
	if err != nil || len(gotCGPT) != 2 || gotCGPT[0].ID != "zeta" || gotCGPT[0].DisplayName != "Zeta Model" ||
		gotCGPT[0].Availability != "unknown" || gotCGPT[1].ID != "alpha" || gotCGPT[1].Availability != "available" {
		t.Fatalf("ChatGPT Discover = (%+v, %v)", gotCGPT, err)
	}

	// 2. ChatGPT short-lived (refresh_required) connection: discover while valid, then check offline snapshot stays readable.
	cgptShort, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "ChatGPTShort", "oaiapp_cat2", "chatgpt-short")
	if err != nil {
		t.Fatal(err)
	}
	f.onRefresh = func(w http.ResponseWriter, q *http.Request) bool {
		w.Header().Set("Content-Type", "application/json")
		access := "secret-cgpt-rotated-short"
		f.activeAccess.Store(access, true)
		_ = json.MarshalWrite(w, map[string]any{
			"token_type":    "Bearer",
			"expires_in":    1, // remains within 30s -> refresh_required after Discover
			"access_token":  access,
			"refresh_token": "secret-cgpt-rotated-refresh-short",
		})
		return true
	}
	if _, err := reg.Discover(ctx, cgptShort.ID); err != nil {
		t.Fatalf("short-lived ChatGPT Discover: %v", err)
	}

	// 3. API Key connection + observations.
	apiConn, err := reg.AddKey(ctx, model.Provider{ID: "openai-local", Endpoint: apiServer.URL + "/v1", Protocol: model.Chat}, "API", "secret-api-key-1")
	if err != nil {
		t.Fatal(err)
	}
	recordObs(apiConn.ID, "gpt-b", true)
	recordObs(apiConn.ID, "old-removed", true)
	gotAPI, err := reg.Discover(ctx, apiConn.ID)
	if err != nil || len(gotAPI) != 2 || gotAPI[0].ID != "gpt-a" || gotAPI[0].Availability != "unknown" ||
		gotAPI[1].ID != "gpt-b" || gotAPI[1].Availability != "available" {
		t.Fatalf("API Discover = (%+v, %v)", gotAPI, err)
	}

	// 4. Environment variable connection.
	t.Setenv("TEST_CATALOG_ENV_KEY", "secret-env-key-1")
	envConn, err := reg.AddEnv(ctx, model.Provider{ID: "resp-local", Endpoint: apiServer.URL + "/v1", Protocol: model.Responses}, "Env", "TEST_CATALOG_ENV_KEY")
	if err != nil {
		t.Fatal(err)
	}
	if gotEnv, err := reg.Discover(ctx, envConn.ID); err != nil || len(gotEnv) != 2 || gotEnv[0].ID != "resp-1" || gotEnv[1].ID != "resp-2" {
		t.Fatalf("Env Discover = (%+v, %v)", gotEnv, err)
	}

	// 5. OAuth connection via BeginLogin + Complete.
	login, err := reg.BeginLogin(ctx, "oauth-fixture", "http://127.0.0.1:0/cb")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(login.Cancel)
	authURL, err := url.Parse(login.Challenge.URL)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := url.Parse(authURL.Query().Get("redirect_uri"))
	if err != nil {
		t.Fatal(err)
	}
	cb.RawQuery = url.Values{"state": {authURL.Query().Get("state")}, "code": {"oauth-code-1"}}.Encode()
	res, err := (&http.Client{Timeout: 5 * time.Second}).Get(cb.String())
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	oauthConn, err := login.Complete("OAuth")
	if err != nil {
		t.Fatal(err)
	}
	if gotOAuth, err := reg.Discover(ctx, oauthConn.ID); err != nil || len(gotOAuth) != 2 || gotOAuth[0].ID != "oa-1" || gotOAuth[1].ID != "oa-2" {
		t.Fatalf("OAuth Discover = (%+v, %v)", gotOAuth, err)
	}

	// Reopen Registry with network blocked and API server closed; verify offline AccountCatalog + Models separation.
	if err := reg.Close(); err != nil {
		t.Fatal(err)
	}
	apiServer.Close()
	reopened, err := model.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })

	setsBefore := store.sets.Load()
	f.blockNetwork.Store(true)

	catCGPT, err := reopened.AccountCatalog(ctx, cgptConn.ID)
	if err != nil || catCGPT.Status != "ready" || catCGPT.Source != "provider" || catCGPT.DiscoveredAt.IsZero() ||
		len(catCGPT.Models) != 2 || catCGPT.Models[0].ID != "zeta" || catCGPT.Models[0].DisplayName != "Zeta Model" ||
		catCGPT.Models[0].Availability != "unknown" || catCGPT.Models[0].Source != "provider" ||
		catCGPT.Models[1].ID != "alpha" || catCGPT.Models[1].DisplayName != "Alpha Model" ||
		catCGPT.Models[1].Availability != "available" || catCGPT.Models[1].ObservedAt.IsZero() {
		t.Fatalf("reopened ChatGPT AccountCatalog = (%+v, %v)", catCGPT, err)
	}
	// Observations remain independent: discovery did not write "zeta" into model_observations.
	obsCGPT, err := reopened.Models(ctx, cgptConn.ID)
	if err != nil || len(obsCGPT) != 2 || obsCGPT[0].ID != "alpha" || obsCGPT[1].ID != "delisted-observed" {
		t.Fatalf("ChatGPT Models() observations = (%+v, %v)", obsCGPT, err)
	}

	// refresh_required connection still exposes its same-identity local snapshot offline without rotating tokens.
	if st, err := reopened.CredentialStatus(ctx, cgptShort.ID); err != nil || st != "refresh_required" {
		t.Fatalf("short-lived CredentialStatus = (%q, %v), want refresh_required", st, err)
	}
	if catShort, err := reopened.AccountCatalog(ctx, cgptShort.ID); err != nil || catShort.Status != "ready" || len(catShort.Models) != 2 {
		t.Fatalf("refresh_required AccountCatalog = (%+v, %v)", catShort, err)
	}

	catAPI, err := reopened.AccountCatalog(ctx, apiConn.ID)
	if err != nil || catAPI.Status != "ready" || catAPI.Source != "provider" || catAPI.DiscoveredAt.IsZero() ||
		len(catAPI.Models) != 2 || catAPI.Models[0].ID != "gpt-a" || catAPI.Models[0].Availability != "unknown" ||
		catAPI.Models[1].ID != "gpt-b" || catAPI.Models[1].Availability != "available" {
		t.Fatalf("reopened API AccountCatalog = (%+v, %v)", catAPI, err)
	}
	obsAPI, err := reopened.Models(ctx, apiConn.ID)
	if err != nil || len(obsAPI) != 2 || obsAPI[0].ID != "gpt-b" || obsAPI[1].ID != "old-removed" {
		t.Fatalf("API Models() observations = (%+v, %v)", obsAPI, err)
	}

	catEnv, err := reopened.AccountCatalog(ctx, envConn.ID)
	if err != nil || catEnv.Status != "ready" || len(catEnv.Models) != 2 || catEnv.Models[0].ID != "resp-1" || catEnv.Models[1].ID != "resp-2" {
		t.Fatalf("reopened Env AccountCatalog = (%+v, %v)", catEnv, err)
	}

	catOAuth, err := reopened.AccountCatalog(ctx, oauthConn.ID)
	if err != nil || catOAuth.Status != "ready" || len(catOAuth.Models) != 2 || catOAuth.Models[0].ID != "oa-1" || catOAuth.Models[1].ID != "oa-2" {
		t.Fatalf("reopened OAuth AccountCatalog = (%+v, %v)", catOAuth, err)
	}

	f.blockNetwork.Store(false)
	if store.sets.Load() != setsBefore {
		t.Fatalf("offline AccountCatalog mutated store: %d -> %d", setsBefore, store.sets.Load())
	}

	// Scope isolation: another user cannot read or discover alice's connections.
	otherOpts := opts
	otherOpts.Scope = model.Scope{App: opts.Scope.App, User: "bob"}
	otherReg, err := model.Open(otherOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = otherReg.Close() })
	if _, err := otherReg.AccountCatalog(ctx, cgptConn.ID); !errors.Is(err, model.ErrNotConfigured) {
		t.Fatalf("cross-scope AccountCatalog = %v, want ErrNotConfigured", err)
	}
	if _, err := otherReg.Discover(ctx, cgptConn.ID); !errors.Is(err, model.ErrNotConfigured) {
		t.Fatalf("cross-scope Discover = %v, want ErrNotConfigured", err)
	}

	// Verify SQLite snapshot table stores neither credentials nor raw upstream payloads.
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rows, err := db.Query("SELECT models_json, owner FROM model_catalog_snapshots")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var modelsJSON, owner string
		if err := rows.Scan(&modelsJSON, &owner); err != nil {
			t.Fatal(err)
		}
		assertNoSecretLeak(t, "sqlite snapshot", modelsJSON+" "+owner,
			"secret-cgpt-access", "secret-cgpt-refresh", "secret-api-key-1", "secret-env-key-1",
			"secret-oauth-access", "secret-oauth-refresh", "secret-hidden", "visibility")
	}
}

func TestAccountCatalogAtomicReplaceEmptyFailureAndUnsupported(t *testing.T) {
	var mode atomic.Value
	mode.Store("two")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch mode.Load().(string) {
		case "two":
			fmt.Fprint(w, `{"data":[{"id":"m1"},{"id":"m2"}]}`)
		case "one":
			fmt.Fprint(w, `{"data":[{"id":"m2"}]}`)
		case "empty":
			fmt.Fprint(w, `{"data":[]}`)
		case "http500":
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"error":"secret-upstream-500"}`)
		case "invalid":
			fmt.Fprint(w, `{"data":null}`)
		}
	}))
	t.Cleanup(srv.Close)

	dbPath := filepath.Join(t.TempDir(), "registry.db")
	opts := model.Options{
		Scope:             model.Scope{App: "replace-app", User: "alice"},
		Database:          dbPath,
		Store:             &model.MemoryStore{},
		AllowLoopbackHTTP: true,
	}
	reg, err := model.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	ctx := t.Context()
	conn, err := reg.AddKey(ctx, model.Provider{ID: "p", Endpoint: srv.URL + "/v1", Protocol: model.Chat}, "API", "k1")
	if err != nil {
		t.Fatal(err)
	}

	// Never discovered -> status "none".
	if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || !cat.DiscoveredAt.IsZero() || cat.Models != nil {
		t.Fatalf("never discovered AccountCatalog = (%+v, %v)", cat, err)
	}

	// First discover: 2 models; observe m1 as available.
	if _, err := reg.Discover(ctx, conn.ID); err != nil {
		t.Fatal(err)
	}
	bM1, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: conn.ID, ModelID: "m1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.RecordResult(ctx, modelaccess.Native{}, bM1, true); err != nil {
		t.Fatal(err)
	}

	// Second discover removes m1 (even though observed available).
	mode.Store("one")
	got, err := reg.Discover(ctx, conn.ID)
	if err != nil || len(got) != 1 || got[0].ID != "m2" {
		t.Fatalf("after delisting Discover = (%+v, %v), want [m2]", got, err)
	}
	cat1, err := reg.AccountCatalog(ctx, conn.ID)
	if err != nil || cat1.Status != "ready" || len(cat1.Models) != 1 || cat1.Models[0].ID != "m2" {
		t.Fatalf("after delisting AccountCatalog = (%+v, %v)", cat1, err)
	}

	// HTTP 500 and invalid JSON fail without overwriting previous snapshot or bumping DiscoveredAt.
	for _, failMode := range []string{"http500", "invalid"} {
		mode.Store(failMode)
		if _, err := reg.Discover(ctx, conn.ID); err == nil {
			t.Fatalf("%s unexpectedly succeeded", failMode)
		}
		catAfter, err := reg.AccountCatalog(ctx, conn.ID)
		if err != nil || catAfter.Status != "ready" || !catAfter.DiscoveredAt.Equal(cat1.DiscoveredAt) || len(catAfter.Models) != 1 || catAfter.Models[0].ID != "m2" {
			t.Fatalf("after %s snapshot changed: %+v (want DiscoveredAt %v)", failMode, catAfter, cat1.DiscoveredAt)
		}
		if st, err := reg.CredentialStatus(ctx, conn.ID); err != nil || st != "ready" {
			t.Fatalf("after %s CredentialStatus = (%q, %v), want ready", failMode, st, err)
		}
	}

	// Successful empty catalog is distinct from "none".
	mode.Store("empty")
	if got, err := reg.Discover(ctx, conn.ID); err != nil || len(got) != 0 {
		t.Fatalf("empty Discover = (%+v, %v)", got, err)
	}
	catEmpty, err := reg.AccountCatalog(ctx, conn.ID)
	if err != nil || catEmpty.Status != "ready" || catEmpty.DiscoveredAt.IsZero() || len(catEmpty.Models) != 0 {
		t.Fatalf("empty AccountCatalog = (%+v, %v), want ready with DiscoveredAt and 0 models", catEmpty, err)
	}

	// Storage failure (locked DB write failure) preserves previous snapshot and timestamp.
	mode.Store("two")
	lockDB, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lockDB.Close() })
	if _, err := lockDB.ExecContext(ctx, "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, err = reg.Discover(shortCtx, conn.ID)
	cancel()
	if _, rbErr := lockDB.ExecContext(ctx, "ROLLBACK"); rbErr != nil {
		t.Fatal(rbErr)
	}
	if err == nil {
		t.Fatal("Discover on locked DB unexpectedly succeeded")
	}
	catStillEmpty, err := reg.AccountCatalog(ctx, conn.ID)
	if err != nil || catStillEmpty.Status != "ready" || !catStillEmpty.DiscoveredAt.Equal(catEmpty.DiscoveredAt) || len(catStillEmpty.Models) != 0 {
		t.Fatalf("after write failure snapshot changed: %+v", catStillEmpty)
	}

	// Unsupported protocols (Messages / Gemini) report unsupported cleanly without breaking Resolve.
	for _, proto := range []model.Protocol{model.Messages, model.Gemini} {
		uConn, err := reg.AddKey(ctx, model.Provider{ID: string(proto), Endpoint: srv.URL, Protocol: proto}, string(proto), "k-proto")
		if err != nil {
			t.Fatal(err)
		}
		if cat, err := reg.AccountCatalog(ctx, uConn.ID); err != nil || cat.Status != "unsupported" || cat.Models != nil {
			t.Fatalf("%s AccountCatalog = (%+v, %v), want unsupported", proto, cat, err)
		}
		if _, err := reg.Discover(ctx, uConn.ID); !errors.Is(err, model.ErrDiscoveryUnsupported) {
			t.Fatalf("%s Discover = %v, want ErrDiscoveryUnsupported", proto, err)
		}
		if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: uConn.ID, ModelID: "explicit-model"}); err != nil {
			t.Fatalf("%s explicit Resolve failed: %v", proto, err)
		}
	}
}

func TestAccountCatalogConcurrencyOrderingAndLifecycleGuards(t *testing.T) {
	const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"

	t.Run("out of order refreshes keep newer snapshot", func(t *testing.T) {
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			n := calls.Add(1)
			if n == 1 {
				close(firstStarted)
				<-releaseFirst
				fmt.Fprint(w, `{"data":[{"id":"older-model"}]}`)
				return
			}
			fmt.Fprint(w, `{"data":[{"id":"newer-a"},{"id":"newer-b"}]}`)
		}))
		t.Cleanup(srv.Close)

		reg, err := model.Open(model.Options{
			Scope:             model.Scope{App: "order-app", User: "alice"},
			Database:          filepath.Join(t.TempDir(), "registry.db"),
			Store:             &model.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		conn, err := reg.AddKey(ctx, model.Provider{ID: "p", Endpoint: srv.URL, Protocol: model.Chat}, "API", "k1")
		if err != nil {
			t.Fatal(err)
		}

		res1 := make(chan []model.AccountModel, 1)
		err1 := make(chan error, 1)
		done1 := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseFirst) })
		defer func() {
			release()
			<-done1
		}()
		go func() {
			defer close(done1)
			m, err := reg.Discover(ctx, conn.ID)
			res1 <- m
			err1 <- err
		}()

		<-firstStarted
		// Request #2 starts after #1 and completes first.
		m2, err := reg.Discover(ctx, conn.ID)
		if err != nil || len(m2) != 2 || m2[0].ID != "newer-a" {
			t.Fatalf("second Discover = (%+v, %v)", m2, err)
		}
		release()
		if err := <-err1; err != nil {
			t.Fatalf("first Discover err = %v", err)
		}
		if m1 := <-res1; len(m1) != 2 || m1[0].ID != "newer-a" {
			t.Fatalf("late Discover returned stale models: %+v", m1)
		}
		cat, err := reg.AccountCatalog(ctx, conn.ID)
		if err != nil || cat.Status != "ready" || len(cat.Models) != 2 || cat.Models[0].ID != "newer-a" || cat.Models[1].ID != "newer-b" {
			t.Fatalf("persisted snapshot overwritten by older request: %+v, %v", cat, err)
		}
	})

	t.Run("disable re-enable and remove reject late discovery", func(t *testing.T) {
		for _, action := range []string{"disable-reenable", "remove"} {
			t.Run(action, func(t *testing.T) {
				started := make(chan struct{})
				releaseCh := make(chan struct{})
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(started)
					<-releaseCh
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, `{"data":[{"id":"stale-model"}]}`)
				}))
				t.Cleanup(srv.Close)

				reg, err := model.Open(model.Options{
					Scope:             model.Scope{App: "aba-app", User: "alice"},
					Database:          filepath.Join(t.TempDir(), "registry.db"),
					Store:             &model.MemoryStore{},
					AllowLoopbackHTTP: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reg.Close() })

				ctx := t.Context()
				conn, err := reg.AddKey(ctx, model.Provider{ID: "p", Endpoint: srv.URL, Protocol: model.Chat}, "API", "k1")
				if err != nil {
					t.Fatal(err)
				}

				errCh := make(chan error, 1)
				done := make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseCh) })
				defer func() {
					release()
					<-done
				}()
				go func() {
					defer close(done)
					_, err := reg.Discover(ctx, conn.ID)
					errCh <- err
				}()
				<-started

				if action == "disable-reenable" {
					if err := reg.SetEnabled(ctx, conn.ID, false); err != nil {
						t.Fatal(err)
					}
					if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
						t.Fatalf("disabled AccountCatalog = (%+v, %v)", cat, err)
					}
					if err := reg.SetEnabled(ctx, conn.ID, true); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := reg.Remove(ctx, conn.ID); err != nil {
						t.Fatal(err)
					}
				}

				release()
				err = <-errCh
				if action == "disable-reenable" {
					if !errors.Is(err, model.ErrReauth) {
						t.Fatalf("late Discover after disable->enable = %v, want ErrReauth", err)
					}
					if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
						t.Fatalf("after disable->enable AccountCatalog = (%+v, %v), want none", cat, err)
					}
				} else {
					if !errors.Is(err, model.ErrNotConfigured) {
						t.Fatalf("late Discover after remove = %v, want ErrNotConfigured", err)
					}
					if _, err := reg.AccountCatalog(ctx, conn.ID); !errors.Is(err, model.ErrNotConfigured) {
						t.Fatalf("after remove AccountCatalog = %v, want ErrNotConfigured", err)
					}
				}
			})
		}
	})

	t.Run("env and api key identity switch fail closed without returning old models", func(t *testing.T) {
		started := make(chan struct{})
		releaseCh := make(chan struct{})
		var blockOnce atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if blockOnce.Swap(false) {
				close(started)
				<-releaseCh
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"acct-a-model"}]}`)
		}))
		t.Cleanup(srv.Close)

		store := newTrackingStore()
		reg, err := model.Open(model.Options{
			Scope:             model.Scope{App: "env-switch", User: "alice"},
			Database:          filepath.Join(t.TempDir(), "registry.db"),
			Store:             store,
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		t.Setenv("TEST_SWITCH_ENV", "key-account-A")
		envConn, err := reg.AddEnv(ctx, model.Provider{ID: "p", Endpoint: srv.URL, Protocol: model.Chat}, "Env", "TEST_SWITCH_ENV")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, envConn.ID); err != nil {
			t.Fatal(err)
		}
		if cat, err := reg.AccountCatalog(ctx, envConn.ID); err != nil || cat.Status != "ready" || len(cat.Models) != 1 {
			t.Fatalf("account A catalog = (%+v, %v)", cat, err)
		}

		// Switch env var to account B: offline read MUST fail closed (no account A models).
		t.Setenv("TEST_SWITCH_ENV", "key-account-B")
		if cat, err := reg.AccountCatalog(ctx, envConn.ID); err != nil || cat.Status != "none" || cat.Models != nil || !cat.DiscoveredAt.IsZero() {
			t.Fatalf("after env switch AccountCatalog = (%+v, %v), want none with nil Models", cat, err)
		}
		// Unset env var: also fail closed.
		t.Setenv("TEST_SWITCH_ENV", "")
		if cat, err := reg.AccountCatalog(ctx, envConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("after env unset AccountCatalog = (%+v, %v), want none", cat, err)
		}

		// In-flight Discover under key-A whose env changes to key-B before writeback MUST be rejected.
		t.Setenv("TEST_SWITCH_ENV", "key-account-A")
		blockOnce.Store(true)
		errCh := make(chan error, 1)
		done := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseCh) })
		defer func() {
			release()
			<-done
		}()
		go func() {
			defer close(done)
			_, err := reg.Discover(ctx, envConn.ID)
			errCh <- err
		}()
		<-started
		t.Setenv("TEST_SWITCH_ENV", "key-account-B")
		release()
		if err := <-errCh; !errors.Is(err, model.ErrReauth) {
			t.Fatalf("late env Discover after key switch = %v, want ErrReauth", err)
		}
		if cat, err := reg.AccountCatalog(ctx, envConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("after late env Discover AccountCatalog = (%+v, %v), want none", cat, err)
		}

		// Store/SQLite desync for API key: external store secret change or deletion fails closed.
		apiConn, err := reg.AddKey(ctx, model.Provider{ID: "p2", Endpoint: srv.URL, Protocol: model.Chat}, "API", "key-1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, apiConn.ID); err != nil {
			t.Fatal(err)
		}
		store.mu.Lock()
		for k := range store.keys {
			if strings.Contains(k, apiConn.ID) {
				_ = store.MemoryStore.Set(k, "key-2")
			}
		}
		store.mu.Unlock()
		if cat, err := reg.AccountCatalog(ctx, apiConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("after external Store key swap AccountCatalog = (%+v, %v), want none", cat, err)
		}
		store.clearAll()
		if cat, err := reg.AccountCatalog(ctx, apiConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("after Store clear AccountCatalog = (%+v, %v), want none", cat, err)
		}
	})

	t.Run("chatgpt sign-out relogin reauth and refresh downgrade", func(t *testing.T) {
		f := newChatGPTFixture(t)
		store := newTrackingStore()
		opts := model.Options{
			Scope:    model.Scope{App: "cgpt-guards", User: "alice"},
			Database: filepath.Join(t.TempDir(), "registry.db"),
			Store:    store,
			ChatGPT:  &model.ChatGPTOptions{AppName: "Guards Fixture"},
		}
		reg, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		var refreshMode atomic.Value
		refreshMode.Store("normal")
		f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
			w.Header().Set("Content-Type", "application/json")
			code := q.Form.Get("code")
			expires := int64(3600)
			if strings.HasPrefix(code, "expiring") {
				expires = 1
			}
			access := "tok-" + code
			f.activeAccess.Store(access, true)
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      f.mintID(q.Form.Get("client_id"), "sub-same", start.Get("nonce")),
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    expires,
				"access_token":  access,
				"refresh_token": "ref-" + code,
			})
			return true
		}
		f.onRefresh = func(w http.ResponseWriter, q *http.Request) bool {
			w.Header().Set("Content-Type", "application/json")
			switch refreshMode.Load().(string) {
			case "normal", "normal-short":
				access := "tok-rotated"
				expires := int64(3600)
				if refreshMode.Load().(string) == "normal-short" {
					expires = 1
				}
				f.activeAccess.Store(access, true)
				_ = json.MarshalWrite(w, map[string]any{
					"token_type":    "Bearer",
					"expires_in":    expires,
					"access_token":  access,
					"refresh_token": "ref-rotated",
				})
			case "downgrade":
				_ = json.MarshalWrite(w, map[string]any{
					"id_token": f.mintID(q.Form.Get("client_id"), "sub-same", ""),
					"scope":    "openid profile email",
				})
			default:
				w.WriteHeader(http.StatusBadRequest)
				_ = json.MarshalWrite(w, map[string]string{"error": "invalid_grant"})
			}
			return true
		}

		ctx := t.Context()

		// Normal refresh rotation does NOT conjure a catalog when none has been discovered.
		rotConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Rot", "oaiapp_rot", "expiring-1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: rotConn.ID, ModelID: "m"}); err != nil {
			t.Fatalf("normal refresh Resolve: %v", err)
		}
		if cat, err := reg.AccountCatalog(ctx, rotConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("refresh rotation created catalog unexpectedly: %+v, %v", cat, err)
		}

		// Sign-out + relogin while pre-signout Discover is in flight must reject late response and not resurrect old catalog.
		modelsStarted := make(chan struct{})
		releaseModels := make(chan struct{})
		var holdModels atomic.Bool
		f.onModels = func(w http.ResponseWriter, q *http.Request) bool {
			if holdModels.Swap(false) {
				close(modelsStarted)
				<-releaseModels
			}
			fmt.Fprint(w, `{"models":[{"slug":"pre-signout","display_name":"Pre Signout","visibility":"list"}]}`)
			return true
		}

		conn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Main", "oaiapp_main", "login-1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, conn.ID); err != nil {
			t.Fatal(err)
		}

		holdModels.Store(true)
		errCh := make(chan error, 1)
		done := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseModels) })
		defer func() {
			release()
			<-done
		}()
		go func() {
			defer close(done)
			_, err := reg.Discover(ctx, conn.ID)
			errCh <- err
		}()
		<-modelsStarted

		if err := reg.SignOutChatGPT(ctx, conn.ID); err != nil {
			t.Fatal(err)
		}
		if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("signed_out AccountCatalog = (%+v, %v), want none", cat, err)
		}
		// Re-login same account BEFORE late pre-signout Discover finishes.
		if _, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{ConnectionID: conn.ID}, "Main", "", "login-2"); err != nil {
			t.Fatal(err)
		}
		release()
		if err := <-errCh; !errors.Is(err, model.ErrReauth) {
			t.Fatalf("late pre-signout Discover after relogin = %v, want ErrReauth", err)
		}
		if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("late pre-signout Discover resurrected catalog after relogin: %+v, %v", cat, err)
		}

		// Permanent refresh invalidation (reauth_required) deletes previously persisted snapshot.
		refreshMode.Store("normal-short")
		invConn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Inv", "oaiapp_inv", "expiring-2")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, invConn.ID); err != nil {
			t.Fatal(err)
		}
		if cat, err := reg.AccountCatalog(ctx, invConn.ID); err != nil || cat.Status != "ready" {
			t.Fatalf("before invalidation AccountCatalog = (%+v, %v), want ready", cat, err)
		}
		refreshMode.Store("invalid")
		if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: invConn.ID, ModelID: "m"}); !errors.Is(err, model.ErrReauth) {
			t.Fatalf("invalidated refresh Resolve = %v, want ErrReauth", err)
		}
		if st, err := reg.CredentialStatus(ctx, invConn.ID); err != nil || st != "reauth_required" {
			t.Fatalf("after invalidation CredentialStatus = (%q, %v), want reauth_required", st, err)
		}
		if cat, err := reg.AccountCatalog(ctx, invConn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("after reauth_required AccountCatalog = (%+v, %v), want none", cat, err)
		}

		// Simulate Store-only sign-out desync (SQLite still has snapshot row, Store has SignedOut=true) -> must fail closed.
		invConn2, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Inv2", "oaiapp_inv2", "login-3")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, invConn2.ID); err != nil {
			t.Fatal(err)
		}
		store.mu.Lock()
		for k, v := range store.keys {
			if strings.Contains(k, invConn2.ID) {
				var raw map[string]any
				if json.Unmarshal([]byte(v), &raw) == nil {
					raw["SignedOut"] = true
					raw["AccessToken"] = ""
					raw["RefreshToken"] = ""
					raw["IDToken"] = ""
					raw["Scope"] = ""
					if b, err := json.Marshal(raw); err == nil {
						_ = store.MemoryStore.Set(k, string(b))
					}
				}
			}
		}
		store.mu.Unlock()
		if cat, err := reg.AccountCatalog(ctx, invConn2.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("Store/SQLite desync AccountCatalog = (%+v, %v), want none", cat, err)
		}

		// Refresh downgrade to sharing_disabled fails closed immediately.
		refreshMode.Store("downgrade")
		expDown, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "Down2", "oaiapp_down2", "expiring-4")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: expDown.ID, ModelID: "m"}); !errors.Is(err, model.ErrPlanNotAuthorized) {
			t.Fatalf("downgraded Resolve = %v, want ErrPlanNotAuthorized", err)
		}
		if cat, err := reg.AccountCatalog(ctx, expDown.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("sharing_disabled AccountCatalog = (%+v, %v), want none", cat, err)
		}
	})
}

type abaStore struct {
	model.MemoryStore
	onGet func(key, value string, n int)
	calls atomic.Int32
}

func (s *abaStore) Get(key string) (string, error) {
	v, err := s.MemoryStore.Get(key)
	if err == nil && s.onGet != nil {
		s.onGet(key, v, int(s.calls.Add(1)))
	}
	return v, err
}

func TestAccountCatalogABACredentialIsolation(t *testing.T) {
	t.Run("api_key store A-B-A cannot bind B models to A", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			initial  string
			mutate   func(store *abaStore, key string, n int)
			wantAuth string // empty means rejected before wire request
		}{
			{
				name:    "A then mutate B then restore A",
				initial: "fixture-A",
				mutate: func(store *abaStore, key string, n int) {
					switch n {
					case 1:
						_ = store.MemoryStore.Set(key, "fixture-B")
					case 2:
						_ = store.MemoryStore.Set(key, "fixture-A")
					}
				},
				wantAuth: "",
			},
			{
				name:    "wire sends B then store restores A before commit",
				initial: "fixture-B",
				mutate: func(store *abaStore, key string, n int) {
					if n == 2 {
						_ = store.MemoryStore.Set(key, "fixture-A")
					}
				},
				wantAuth: "Bearer fixture-B",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var seenAuth atomic.Value
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					auth := r.Header.Get("Authorization")
					seenAuth.Store(auth)
					w.Header().Set("Content-Type", "application/json")
					if auth == "Bearer fixture-B" {
						fmt.Fprint(w, `{"data":[{"id":"b-exclusive-model"}]}`)
						return
					}
					fmt.Fprint(w, `{"data":[{"id":"a-model"}]}`)
				}))
				t.Cleanup(srv.Close)

				store := &abaStore{}
				reg, err := model.Open(model.Options{
					Scope:             model.Scope{App: "aba-api", User: "alice"},
					Database:          filepath.Join(t.TempDir(), "registry.db"),
					Store:             store,
					AllowLoopbackHTTP: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reg.Close() })

				ctx := t.Context()
				conn, err := reg.AddKey(ctx, model.Provider{ID: "p", Endpoint: srv.URL + "/v1", Protocol: model.Chat}, "API", tc.initial)
				if err != nil {
					t.Fatal(err)
				}
				store.onGet = func(key, value string, n int) {
					tc.mutate(store, key, n)
				}

				_, err = reg.Discover(ctx, conn.ID)
				if !errors.Is(err, model.ErrReauth) {
					t.Fatalf("Discover = %v, want ErrReauth", err)
				}
				gotAuth, _ := seenAuth.Load().(string)
				if gotAuth != tc.wantAuth {
					t.Fatalf("wire Authorization = %q, want %q", gotAuth, tc.wantAuth)
				}
				// Ensure current Store secret is fixture-A and AccountCatalog NEVER exposes b-exclusive-model.
				store.onGet = nil
				cat, err := reg.AccountCatalog(ctx, conn.ID)
				if err != nil || cat.Status != "none" || cat.Models != nil {
					t.Fatalf("AccountCatalog under A = (%+v, %v), want none without B models", cat, err)
				}
			})
		}
	})

	t.Run("environment wire B then restore A before commit fails closed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.Header.Get("Authorization") == "Bearer fixture-B" {
				// Switch env back to A right before Discover commits.
				t.Setenv("TEST_ABA_ENV", "fixture-A")
				fmt.Fprint(w, `{"data":[{"id":"b-exclusive-model"}]}`)
				return
			}
			fmt.Fprint(w, `{"data":[{"id":"a-model"}]}`)
		}))
		t.Cleanup(srv.Close)

		reg, err := model.Open(model.Options{
			Scope:             model.Scope{App: "aba-env", User: "alice"},
			Database:          filepath.Join(t.TempDir(), "registry.db"),
			Store:             &model.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		t.Setenv("TEST_ABA_ENV", "fixture-B")
		conn, err := reg.AddEnv(ctx, model.Provider{ID: "p", Endpoint: srv.URL + "/v1", Protocol: model.Chat}, "Env", "TEST_ABA_ENV")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, conn.ID); !errors.Is(err, model.ErrReauth) {
			t.Fatalf("Discover = %v, want ErrReauth", err)
		}
		if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("AccountCatalog under A = (%+v, %v), want none", cat, err)
		}
	})

	t.Run("chatgpt store A-B-A between resolve and wire request fails closed", func(t *testing.T) {
		const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
		f := newChatGPTFixture(t)
		f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
			w.Header().Set("Content-Type", "application/json")
			f.activeAccess.Store("tok-A", true)
			f.activeAccess.Store("tok-B", true)
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      f.mintID(q.Form.Get("client_id"), "sub-A", start.Get("nonce")),
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  "tok-A",
				"refresh_token": "ref-A",
			})
			return true
		}
		var seenAuth atomic.Value
		f.onModels = func(w http.ResponseWriter, q *http.Request) bool {
			auth := q.Header.Get("Authorization")
			seenAuth.Store(auth)
			if auth == "Bearer tok-B" {
				fmt.Fprint(w, `{"models":[{"slug":"sub-b-exclusive","display_name":"B Only","visibility":"list"}]}`)
				return true
			}
			fmt.Fprint(w, `{"models":[{"slug":"sub-a-model","display_name":"A Model","visibility":"list"}]}`)
			return true
		}

		store := &abaStore{}
		reg, err := model.Open(model.Options{
			Scope:    model.Scope{App: "aba-cgpt", User: "alice"},
			Database: filepath.Join(t.TempDir(), "registry.db"),
			Store:    store,
			ChatGPT:  &model.ChatGPTOptions{AppName: "ABA ChatGPT Fixture"},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		conn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "ChatGPT", "oaiapp_aba", "code-A")
		if err != nil {
			t.Fatal(err)
		}

		// Build synthetic session B (different subject & revision & token) to swap in between resolve and RoundTrip.
		var sessionA, sessionB string
		store.calls.Store(0)
		store.onGet = func(key, value string, n int) {
			if sessionA == "" {
				sessionA = value
				var m map[string]any
				if json.Unmarshal([]byte(value), &m) == nil {
					m["Subject"] = "sub-B"
					m["Revision"] = "rev-B"
					m["AccessToken"] = "tok-B"
					if b, err := json.Marshal(m); err == nil {
						sessionB = string(b)
					}
				}
			}
			switch n {
			case 2: // beginDiscovery finished with A -> swap store to B for RoundTrip
				_ = store.MemoryStore.Set(key, sessionB)
			case 3: // RoundTrip read B -> restore A before commitDiscovery
				_ = store.MemoryStore.Set(key, sessionA)
			}
		}

		_, err = reg.Discover(ctx, conn.ID)
		if !errors.Is(err, model.ErrReauth) {
			t.Fatalf("ChatGPT A-B-A Discover = %v, want ErrReauth", err)
		}
		if got := seenAuth.Load(); got != "Bearer tok-B" {
			t.Fatalf("ChatGPT wire Authorization = %v, want Bearer tok-B", got)
		}
		store.onGet = nil
		if cat, err := reg.AccountCatalog(ctx, conn.ID); err != nil || cat.Status != "none" || cat.Models != nil {
			t.Fatalf("ChatGPT AccountCatalog under A = (%+v, %v), want none", cat, err)
		}
	})
}

func TestAccountCatalogObservationIsolation(t *testing.T) {
	t.Run("env credential switch and late inference result do not contaminate observations", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"common-model"}]}`)
		}))
		t.Cleanup(srv.Close)

		opts := model.Options{
			Scope:             model.Scope{App: "obs-iso", User: "alice"},
			Database:          filepath.Join(t.TempDir(), "registry.db"),
			Store:             &model.MemoryStore{},
			AllowLoopbackHTTP: true,
		}
		reg, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		t.Setenv("TEST_OBS_ENV", "key-A")
		conn, err := reg.AddEnv(ctx, model.Provider{ID: "p", Endpoint: srv.URL + "/v1", Protocol: model.Chat}, "Env", "TEST_OBS_ENV")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Discover(ctx, conn.ID); err != nil {
			t.Fatal(err)
		}
		bindingA, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: conn.ID, ModelID: "common-model"})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.RecordResult(ctx, modelaccess.Native{}, bindingA, false); err != nil {
			t.Fatal(err)
		}
		if catA, err := reg.AccountCatalog(ctx, conn.ID); err != nil || len(catA.Models) != 1 || catA.Models[0].Availability != "unavailable" {
			t.Fatalf("under A AccountCatalog = (%+v, %v), want unavailable", catA, err)
		}

		// Switch env to B and discover common-model: MUST NOT inherit A's unavailable observation.
		t.Setenv("TEST_OBS_ENV", "key-B")
		gotB, err := reg.Discover(ctx, conn.ID)
		if err != nil || len(gotB) != 1 || gotB[0].Availability != "unknown" || gotB[0].Source != "provider" || !gotB[0].ObservedAt.IsZero() {
			t.Fatalf("under B Discover = (%+v, %v), want unknown/provider/zero ObservedAt", gotB, err)
		}
		catB, err := reg.AccountCatalog(ctx, conn.ID)
		if err != nil || catB.Status != "ready" || len(catB.Models) != 1 ||
			catB.Models[0].Availability != "unknown" || catB.Models[0].Source != "provider" || !catB.Models[0].ObservedAt.IsZero() {
			t.Fatalf("under B AccountCatalog = (%+v, %v), want unknown/provider/zero ObservedAt", catB, err)
		}
		if obsB, err := reg.Models(ctx, conn.ID); err != nil || len(obsB) != 0 {
			t.Fatalf("under B Models() = (%+v, %v), want empty", obsB, err)
		}

		// B records available; then a LATE inference failure from A arrives using bindingA.
		// B's observation MUST stay available and uncontaminated.
		bindingB, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: conn.ID, ModelID: "common-model"})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.RecordResult(ctx, modelaccess.Native{}, bindingB, true); err != nil {
			t.Fatal(err)
		}
		if err := reg.RecordResult(ctx, modelaccess.Native{}, bindingA, false); err != nil {
			t.Fatal(err)
		}
		catB, err = reg.AccountCatalog(ctx, conn.ID)
		if err != nil || len(catB.Models) != 1 || catB.Models[0].Availability != "available" || catB.Models[0].Source != "inference" {
			t.Fatalf("after late A failure, B AccountCatalog = (%+v, %v), want available", catB, err)
		}
		// Switching back to A preserves A's own historical observation without touching B.
		t.Setenv("TEST_OBS_ENV", "key-A")
		if obsA, err := reg.Models(ctx, conn.ID); err != nil || len(obsA) != 1 || obsA[0].Availability != "unavailable" {
			t.Fatalf("under A Models() = (%+v, %v), want unavailable", obsA, err)
		}
	})

	t.Run("legacy ownerless observations migrate non-destructively and are never treated as verified", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"legacy-model"}]}`)
		}))
		t.Cleanup(srv.Close)

		dbPath := filepath.Join(t.TempDir(), "legacy.db")
		rawDB, err := sql.Open("sqlite3", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = rawDB.Exec(`
			CREATE TABLE model_connections (
				id TEXT PRIMARY KEY, app TEXT NOT NULL, user TEXT NOT NULL,
				label TEXT, provider TEXT, endpoint TEXT, protocol TEXT, method TEXT, env TEXT,
				disabled INTEGER NOT NULL DEFAULT 0, background INTEGER NOT NULL DEFAULT 0,
				registration TEXT NOT NULL DEFAULT '', subject TEXT NOT NULL DEFAULT ''
			);
			CREATE TABLE model_observations (
				connection TEXT, model TEXT, observed TEXT, status TEXT, PRIMARY KEY(connection,model)
			);
			INSERT INTO model_connections(id,app,user,label,provider,endpoint,protocol,method,env)
			VALUES('conn-legacy','leg-app','alice','Env','p','` + srv.URL + `/v1','chat_completions','environment','TEST_LEGACY_OBS_ENV');
			INSERT INTO model_observations(connection,model,observed,status)
			VALUES('conn-legacy','legacy-model','2026-01-01T00:00:00Z','unavailable');
		`)
		if err != nil {
			t.Fatal(err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatal(err)
		}

		t.Setenv("TEST_LEGACY_OBS_ENV", "key-current")
		reg, err := model.Open(model.Options{
			Scope:             model.Scope{App: "leg-app", User: "alice"},
			Database:          dbPath,
			Store:             &model.MemoryStore{},
			AllowLoopbackHTTP: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		got, err := reg.Discover(ctx, "conn-legacy")
		if err != nil || len(got) != 1 || got[0].Availability != "unknown" || got[0].Source != "provider" {
			t.Fatalf("legacy DB Discover = (%+v, %v), want unknown/provider", got, err)
		}
		if obs, err := reg.Models(ctx, "conn-legacy"); err != nil || len(obs) != 0 {
			t.Fatalf("legacy ownerless observation exposed via Models(): (%+v, %v)", obs, err)
		}
		// Legacy row was preserved in SQLite with owner='' (non-destructive migration).
		checkDB, err := sql.Open("sqlite3", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = checkDB.Close() })
		var count int
		if err := checkDB.QueryRow("SELECT COUNT(*) FROM model_observations WHERE connection='conn-legacy' AND owner='' AND model='legacy-model'").Scan(&count); err != nil || count != 1 {
			t.Fatalf("legacy row count = %d, err = %v; want 1 preserved row with owner=''", count, err)
		}
	})

	t.Run("chatgpt normal refresh keeps observation while sign-out and relogin isolates it", func(t *testing.T) {
		const planScope = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
		f := newChatGPTFixture(t)
		f.onAuthCode = func(w http.ResponseWriter, q *http.Request, start url.Values) bool {
			w.Header().Set("Content-Type", "application/json")
			code := q.Form.Get("code")
			expires := int64(3600)
			if code == "c1" {
				expires = 1
			}
			access := "acc-" + code
			f.activeAccess.Store(access, true)
			_ = json.MarshalWrite(w, map[string]any{
				"id_token":      f.mintID(q.Form.Get("client_id"), "sub-cgpt", start.Get("nonce")),
				"scope":         planScope,
				"token_type":    "Bearer",
				"expires_in":    expires,
				"access_token":  access,
				"refresh_token": "ref-" + code,
			})
			return true
		}
		f.onRefresh = func(w http.ResponseWriter, q *http.Request) bool {
			w.Header().Set("Content-Type", "application/json")
			f.activeAccess.Store("acc-rotated", true)
			_ = json.MarshalWrite(w, map[string]any{
				"token_type":    "Bearer",
				"expires_in":    3600,
				"access_token":  "acc-rotated",
				"refresh_token": "ref-rotated",
			})
			return true
		}
		f.onModels = func(w http.ResponseWriter, q *http.Request) bool {
			fmt.Fprint(w, `{"models":[{"slug":"shared-m","display_name":"Shared","visibility":"list"}]}`)
			return true
		}

		opts := model.Options{
			Scope:    model.Scope{App: "cgpt-obs", User: "alice"},
			Database: filepath.Join(t.TempDir(), "registry.db"),
			Store:    newTrackingStore(),
			ChatGPT:  &model.ChatGPTOptions{AppName: "Obs ChatGPT"},
		}
		reg, err := model.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })

		ctx := t.Context()
		conn, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{}, "CGPT", "oaiapp_obs", "c1")
		if err != nil {
			t.Fatal(err)
		}
		// Resolve triggers normal refresh rotation; observation stays valid across refresh.
		b1, err := reg.Resolve(ctx, opts.Scope, model.Ref{ConnectionID: conn.ID, ModelID: "shared-m"})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.RecordResult(ctx, modelaccess.Native{}, b1, false); err != nil {
			t.Fatal(err)
		}
		if got, err := reg.Discover(ctx, conn.ID); err != nil || len(got) != 1 || got[0].Availability != "unavailable" {
			t.Fatalf("same-session Discover = (%+v, %v), want unavailable", got, err)
		}

		// Sign out and re-login same subject: new Revision isolates old observation.
		if err := reg.SignOutChatGPT(ctx, conn.ID); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.completeLogin(ctx, reg, model.ChatGPTLoginOptions{ConnectionID: conn.ID}, "CGPT", "", "c2"); err != nil {
			t.Fatal(err)
		}
		got2, err := reg.Discover(ctx, conn.ID)
		if err != nil || len(got2) != 1 || got2[0].Availability != "unknown" || got2[0].Source != "provider" {
			t.Fatalf("post-relogin Discover = (%+v, %v), want unknown/provider", got2, err)
		}
		// Late inference result using b1 MUST NOT contaminate post-relogin session.
		if err := reg.RecordResult(ctx, modelaccess.Native{}, b1, false); err != nil {
			t.Fatal(err)
		}
		if cat2, err := reg.AccountCatalog(ctx, conn.ID); err != nil || len(cat2.Models) != 1 || cat2.Models[0].Availability != "unknown" {
			t.Fatalf("after late b1 result, post-relogin AccountCatalog = (%+v, %v), want unknown", cat2, err)
		}
	})
}

func TestAccountCatalogLateDiscoveryDoesNotEraseNewIdentitySnapshot(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer fixture-B" {
			fmt.Fprint(w, `{"data":[{"id":"b-model-1"},{"id":"b-model-2"}]}`)
			return
		}
		fmt.Fprint(w, `{"data":[{"id":"a-model"}]}`)
	}))
	t.Cleanup(srv.Close)

	store := &abaStore{}
	reg, err := model.Open(model.Options{
		Scope:             model.Scope{App: "late-erase", User: "alice"},
		Database:          filepath.Join(t.TempDir(), "registry.db"),
		Store:             store,
		AllowLoopbackHTTP: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	ctx := t.Context()
	conn, err := reg.AddKey(ctx, model.Provider{ID: "p", Endpoint: srv.URL + "/v1", Protocol: model.Chat}, "API", "fixture-A")
	if err != nil {
		t.Fatal(err)
	}

	aCaptured := make(chan struct{})
	releaseA := make(chan struct{})
	var secretKey atomic.Value
	store.onGet = func(key, value string, n int) {
		secretKey.Store(key)
		if n == 1 && value == "fixture-A" {
			close(aCaptured)
			<-releaseA
		}
	}

	aErrCh := make(chan error, 1)
	aDone := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseA) })
	defer func() {
		release()
		<-aDone
	}()
	go func() {
		defer close(aDone)
		_, err := reg.Discover(ctx, conn.ID)
		aErrCh <- err
	}()

	<-aCaptured

	// Switch Store to fixture-B and let B complete Discover while A is paused before beginDiscovery.
	if err := store.MemoryStore.Set(secretKey.Load().(string), "fixture-B"); err != nil {
		t.Fatal(err)
	}
	if gotB, err := reg.Discover(ctx, conn.ID); err != nil || len(gotB) != 2 || gotB[0].ID != "b-model-1" {
		t.Fatalf("B Discover = (%+v, %v)", gotB, err)
	}
	catBefore, err := reg.AccountCatalog(ctx, conn.ID)
	if err != nil || catBefore.Status != "ready" || catBefore.DiscoveredAt.IsZero() || len(catBefore.Models) != 2 {
		t.Fatalf("B AccountCatalog before A resumes = (%+v, %v)", catBefore, err)
	}

	// Resume A: A must fail closed with ErrReauth AND MUST NOT erase or alter B's valid snapshot.
	release()
	if err := <-aErrCh; !errors.Is(err, model.ErrReauth) {
		t.Fatalf("stale A Discover = %v, want ErrReauth", err)
	}
	catAfter, err := reg.AccountCatalog(ctx, conn.ID)
	if err != nil || catAfter.Status != "ready" || !catAfter.DiscoveredAt.Equal(catBefore.DiscoveredAt) ||
		len(catAfter.Models) != 2 || catAfter.Models[0].ID != "b-model-1" || catAfter.Models[1].ID != "b-model-2" {
		t.Fatalf("B AccountCatalog after stale A = (%+v, %v), want unchanged ready with DiscoveredAt %v", catAfter, err, catBefore.DiscoveredAt)
	}
}
