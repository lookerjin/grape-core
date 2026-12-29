package model

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
)

type chatGPTTestStore struct {
	MemoryStore
	afterGet  func(string)
	beforeSet func(string)
}

func (s *chatGPTTestStore) Get(key string) (string, error) {
	value, err := s.MemoryStore.Get(key)
	if s.afterGet != nil {
		s.afterGet(key)
	}
	return value, err
}

func (s *chatGPTTestStore) Set(key, value string) error {
	if s.beforeSet != nil {
		s.beforeSet(key)
	}
	return s.MemoryStore.Set(key, value)
}

func TestChatGPTCredentialReadDoesNotLockRegistry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		expiresIn  time.Duration
		cancelRead bool
	}{
		{name: "ready read is cancelled", expiresIn: time.Hour, cancelRead: true},
		{name: "expired read is cancelled", expiresIn: -time.Minute, cancelRead: true},
		{name: "expired snapshot cannot refresh after sign out", expiresIn: -time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &chatGPTTestStore{}
			opts := Options{
				Scope: Scope{App: "credential-read", User: "user"}, Database: filepath.Join(t.TempDir(), "models.db"),
				Store: store, ChatGPT: &ChatGPTOptions{AppName: "Credential read fixture"}, AllowLoopbackHTTP: true,
			}
			open := func() *Registry {
				t.Helper()
				r, err := Open(opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = r.Close() })
				return r
			}
			owner, peer := open(), open()
			c, revision, err := owner.registerChatGPT(t.Context(), "fixture", "oaiapp_read_fixture")
			if err != nil {
				t.Fatal(err)
			}
			if err := owner.writeChatGPT(c.ID, chatGPTSession{
				ClientID: "oaiapp_read_fixture", Subject: "subscriber", Revision: revision, Scope: chatGPTScope,
				AccessToken: "fixture-access", RefreshToken: "fixture-refresh", Expires: time.Now().Add(tc.expiresIn),
			}); err != nil {
				t.Fatal(err)
			}
			chat, err := owner.AddKey(t.Context(), Provider{ID: "chat-fixture", Endpoint: "http://127.0.0.1:1/v1", Protocol: Chat}, "unrelated Chat", "fixture-key")
			if err != nil {
				t.Fatal(err)
			}
			peer.db.SetMaxOpenConns(1)
			if _, err := peer.db.ExecContext(t.Context(), "PRAGMA busy_timeout=250"); err != nil {
				t.Fatal(err)
			}

			previous := http.DefaultTransport
			http.DefaultTransport = roundTrip(func(q *http.Request) (*http.Response, error) {
				reply := httptest.NewRecorder()
				switch q.URL.String() {
				case chatGPTIssuer + "/.well-known/openid-configuration":
					_, _ = io.WriteString(reply, `{"issuer":"https://auth.openai.com","revocation_endpoint":"https://auth.openai.com/revoke-fixture"}`)
				case chatGPTIssuer + "/revoke-fixture":
					if err := q.ParseForm(); err != nil || q.Form.Get("token") != "fixture-refresh" {
						t.Error("unexpected revocation grant")
					}
				default:
					t.Error("a credential read presented a refresh grant")
					return nil, errors.New("unexpected fixture endpoint")
				}
				return reply.Result(), nil
			})
			defer func() { http.DefaultTransport = previous }()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			done := make(chan struct{})
			started, release := make(chan struct{}), make(chan struct{})
			var block atomic.Bool
			block.Store(true)
			store.afterGet = func(key string) {
				if key == owner.secretID(c.ID) && block.Swap(false) {
					close(started)
					<-release
				}
			}
			releaseRead := sync.OnceFunc(func() { close(release) })
			defer func() {
				releaseRead()
				<-done
			}()
			ref := Ref{ConnectionID: c.ID, ModelID: "fixture"}
			go func() {
				defer close(done)
				_, err := owner.Resolve(ctx, opts.Scope, ref)
				result <- err
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("credential read did not start")
			}
			want := ErrReauth
			if tc.cancelRead {
				cancel()
				want = context.Canceled
			}
			if err := peer.SetEnabled(t.Context(), chat.ID, false); err != nil {
				t.Fatalf("unrelated Chat update blocked by credential read: %v", err)
			}
			select {
			case <-done:
				t.Fatal("Resolve completed before its Store.Get returned")
			default:
			}
			if !tc.cancelRead {
				if err := peer.SignOutChatGPT(t.Context(), c.ID); err != nil {
					t.Fatal(err)
				}
			}
			releaseRead()
			if err := <-result; !errors.Is(err, want) {
				t.Fatalf("credential read returned %v, want %v", err, want)
			}
			if !tc.cancelRead {
				if status, err := owner.CredentialStatus(t.Context(), c.ID); status != "signed_out" || err != nil {
					t.Fatalf("signed-out connection status = %q, %v; want signed_out", status, err)
				}
			}
		})
	}
}

func TestChatGPTCancelledRefreshKeepsRegistrationLocked(t *testing.T) {
	store := &chatGPTTestStore{}
	opts := Options{
		Scope: Scope{App: "refresh-order", User: "user"}, Database: filepath.Join(t.TempDir(), "models.db"),
		Store: store, ChatGPT: &ChatGPTOptions{AppName: "Refresh fixture"},
	}
	open := func() *Registry {
		t.Helper()
		r, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	owner, peer := open(), open()
	c, revision, err := owner.registerChatGPT(t.Context(), "fixture", "oaiapp_refresh_fixture")
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.writeChatGPT(c.ID, chatGPTSession{
		ClientID: "oaiapp_refresh_fixture", Subject: "subscriber", Revision: revision, Scope: chatGPTScope,
		AccessToken: "fixture-expired", RefreshToken: "fixture-original-refresh", Expires: time.Now().Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	peer.db.SetMaxOpenConns(1)
	if _, err := peer.db.ExecContext(t.Context(), "PRAGMA busy_timeout=250"); err != nil {
		t.Fatal(err)
	}

	started, release := make(chan struct{}), make(chan struct{})
	writeStarted, writeRelease := make(chan struct{}), make(chan struct{})
	var holdWrite atomic.Bool
	holdWrite.Store(true)
	store.beforeSet = func(key string) {
		if key == owner.secretID(c.ID) && holdWrite.Swap(false) {
			close(writeStarted)
			<-writeRelease
		}
	}
	var refreshes atomic.Int32
	var revoked string
	previous := http.DefaultTransport
	http.DefaultTransport = roundTrip(func(q *http.Request) (*http.Response, error) {
		reply := func(body string) *http.Response {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
		}
		switch q.URL.String() {
		case chatGPTIssuer + "/api/accounts/oauth/token":
			if err := q.ParseForm(); err != nil || q.Form.Get("refresh_token") != "fixture-original-refresh" {
				t.Error("unexpected fixture refresh grant")
			}
			if refreshes.Add(1) == 1 {
				close(started)
			}
			select {
			case <-release:
				return reply(`{"access_token":"fixture-rotated","refresh_token":"fixture-rotated-refresh","token_type":"Bearer","expires_in":3600}`), nil
			case <-q.Context().Done():
				return nil, q.Context().Err()
			}
		case chatGPTIssuer + "/.well-known/openid-configuration":
			return reply(`{"issuer":"https://auth.openai.com","revocation_endpoint":"https://auth.openai.com/revoke-fixture"}`), nil
		case chatGPTIssuer + "/revoke-fixture":
			if err := q.ParseForm(); err != nil {
				t.Error(err)
			}
			revoked = q.Form.Get("token")
			return reply(""), nil
		default:
			return nil, errors.New("unexpected fixture endpoint")
		}
	})
	defer func() { http.DefaultTransport = previous }()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	done := make(chan struct{})
	finishExchange := sync.OnceFunc(func() { close(release) })
	finishWriteback := sync.OnceFunc(func() { close(writeRelease) })
	defer func() {
		finishExchange()
		finishWriteback()
		<-done
	}()
	ref := Ref{ConnectionID: c.ID, ModelID: "fixture"}
	go func() {
		defer close(done)
		_, err := owner.Resolve(ctx, opts.Scope, ref)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not reach the fixture")
	}
	cancel()

	// These attempts use a separate SQLite pool. The exchange is held at the
	// fixture, so SQLite must return busy to the sign-out writer and deny a
	// second refresh without presenting the original grant twice.
	err = peer.SignOutChatGPT(t.Context(), c.ID)
	if sqliteErr, ok := errors.AsType[sqlite3.Error](err); !ok || sqliteErr.Code != sqlite3.ErrBusy {
		t.Fatalf("sign out entered the cancelled refresh's transaction window: %v", err)
	}
	if _, err := peer.Resolve(t.Context(), opts.Scope, ref); !errors.Is(err, ErrCredentialUnavailable) || refreshes.Load() != 1 {
		t.Fatalf("concurrent resolution escaped the refresh lock: %v, refreshes=%d", err, refreshes.Load())
	}

	finishExchange()
	select {
	case <-writeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("rotated grant did not reach Store.Set")
	}
	err = peer.SignOutChatGPT(t.Context(), c.ID)
	if sqliteErr, ok := errors.AsType[sqlite3.Error](err); !ok || sqliteErr.Code != sqlite3.ErrBusy {
		t.Fatalf("sign out entered the cancelled refresh's writeback window: %v", err)
	}
	finishWriteback()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller got %v", err)
	}
	if _, err := peer.Resolve(t.Context(), opts.Scope, ref); err != nil || refreshes.Load() != 1 {
		t.Fatalf("replacement grant was not reused: %v, refreshes=%d", err, refreshes.Load())
	}
	if err := peer.SignOutChatGPT(t.Context(), c.ID); err != nil || revoked != "fixture-rotated-refresh" {
		t.Fatalf("sign out did not revoke the replacement grant: %v", err)
	}
	if status, err := owner.CredentialStatus(t.Context(), c.ID); status != "signed_out" || err != nil {
		t.Fatalf("signed-out connection status = %q, %v; want signed_out", status, err)
	}
	if _, err := owner.Resolve(t.Context(), opts.Scope, ref); !errors.Is(err, ErrReauth) || refreshes.Load() != 1 {
		t.Fatalf("signed-out grant was restored: %v, refreshes=%d", err, refreshes.Load())
	}
}
