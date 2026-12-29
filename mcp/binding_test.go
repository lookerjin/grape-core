package mcp

import (
	"errors"
	"net/url"
	"testing"
)

func TestEndpointEquivalenceAndScopes(t *testing.T) {
	a, err := ParseEndpoint("HTTP://127.0.0.1:80/mcp/")
	if err != nil {
		t.Fatal(err)
	}
	b, err := ParseEndpoint("http://127.0.0.1/mcp")
	if err != nil {
		t.Fatal(err)
	}
	if !a.Equal(b) {
		t.Fatalf("expected equivalent endpoints: %q vs %q", a, b)
	}

	httpsA, err := ParseEndpoint("HTTPS://Example.COM:443/v1/mcp")
	if err != nil {
		t.Fatal(err)
	}
	httpsB, err := ParseEndpoint("https://example.com/v1/mcp")
	if err != nil {
		t.Fatal(err)
	}
	if !httpsA.Equal(httpsB) {
		t.Fatalf("expected https default port equivalence: %q vs %q", httpsA, httpsB)
	}

	v6A, err := ParseEndpoint("http://[::1]:80/mcp")
	if err != nil {
		t.Fatal(err)
	}
	v6B, err := ParseEndpoint("http://[::1]/mcp")
	if err != nil {
		t.Fatal(err)
	}
	if !v6A.Equal(v6B) {
		t.Fatalf("expected IPv6 equivalence: %q vs %q", v6A, v6B)
	}

	diffPort, err := ParseEndpoint("http://127.0.0.1:8081/mcp")
	if err != nil {
		t.Fatal(err)
	}
	if a.Equal(diffPort) || a.SameOrigin(diffPort) {
		t.Fatalf("different port must not match: %q vs %q", a, diffPort)
	}

	for _, bad := range []string{
		"",
		"ftp://127.0.0.1/mcp",
		"http://user:pass@127.0.0.1:8080/mcp",
		"http://127.0.0.1:8080/mcp#frag",
		"http://127.0.0.1:8080/mcp%2fother",
		"/relative/only",
	} {
		if _, err := ParseEndpoint(bad); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding for %q, got %v", bad, err)
		}
	}

	exactBase, err := ParseEndpoint("http://127.0.0.1:9001/mcp")
	if err != nil {
		t.Fatal(err)
	}
	exactScope := EndpointScope{Base: exactBase, Scope: ScopeExact}
	mustAllow(t, exactScope, "http://127.0.0.1:9001/mcp")
	mustAllow(t, exactScope, "http://127.0.0.1:9001/mcp/")
	mustDeny(t, exactScope, "http://127.0.0.1:9002/mcp")
	mustDeny(t, exactScope, "http://127.0.0.1:9001/other")
	mustDeny(t, exactScope, "http://127.0.0.1:9001/mcp/../other")
	mustDeny(t, exactScope, "http://127.0.0.1:9001/mcp?x=1")
	mustDeny(t, exactScope, "https://127.0.0.1:9001/mcp")

	prefixScope := EndpointScope{Base: exactBase, Scope: ScopePathPrefix}
	mustAllow(t, prefixScope, "http://127.0.0.1:9001/mcp")
	mustAllow(t, prefixScope, "http://127.0.0.1:9001/mcp/message?sessionId=s1")
	mustDeny(t, prefixScope, "http://127.0.0.1:9001/mcp2")
	mustDeny(t, prefixScope, "http://127.0.0.1:9001/mcp/../other")
	mustDeny(t, prefixScope, "http://127.0.0.1:9002/mcp/message")

	originScope := EndpointScope{Base: exactBase, Scope: ScopeOrigin}
	mustAllow(t, originScope, "http://127.0.0.1:9001/sse")
	mustAllow(t, originScope, "http://127.0.0.1:9001/message?sessionId=s1")
	mustDeny(t, originScope, "http://127.0.0.1:9002/message?sessionId=s1")
	mustDeny(t, originScope, "https://127.0.0.1:9001/message?sessionId=s1")
}

func mustAllow(t *testing.T, scope EndpointScope, raw string) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := scope.AllowURL(u); err != nil {
		t.Fatalf("expected allow for %q under %+v, got %v", raw, scope, err)
	}
}

func mustDeny(t *testing.T, scope EndpointScope, raw string) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := scope.AllowURL(u); !errors.Is(err, ErrEndpointNotAllowed) {
		t.Fatalf("expected ErrEndpointNotAllowed for %q under %+v, got %v", raw, scope, err)
	}
}

func TestAuthorizeEndpointValidationAndReplacement(t *testing.T) {
	base := Server{
		Name:          "alpha",
		Transport:     "streamable",
		URL:           "http://127.0.0.1:9001/mcp",
		CredentialRef: "env:TOK_A",
		Headers:       map[string]string{"x-api-key": "env:KEY_A"},
		Enabled:       true,
		CredentialBinding: &CredentialBinding{
			Server:        "alpha",
			Transport:     "streamable_http",
			Endpoint:      "HTTP://127.0.0.1:9001/mcp/",
			CredentialRef: "env:TOK_A",
			HeaderRefs:    map[string]string{"X-Api-Key": "env:KEY_A"},
		},
	}
	scope, err := AuthorizeEndpoint(base)
	if err != nil || scope == nil || scope.Scope != ScopeExact {
		t.Fatalf("expected valid authorization, got scope=%+v err=%v", scope, err)
	}

	// Mismatched server, transport, endpoint, credential_ref, and header_refs must fail.
	badCases := []struct {
		name   string
		mutate func(s *Server)
	}{
		{"wrong_server", func(s *Server) { s.CredentialBinding.Server = "beta" }},
		{"wrong_plugin_key", func(s *Server) { s.PluginKey = "bundle/alpha" }},
		{"wrong_transport", func(s *Server) { s.CredentialBinding.Transport = "sse" }},
		{"wrong_endpoint", func(s *Server) { s.URL = "http://127.0.0.1:9002/mcp" }},
		{"wrong_credential_ref", func(s *Server) { s.CredentialRef = "env:TOK_B" }},
		{"added_header_ref", func(s *Server) { s.Headers["X-Extra"] = "env:KEY_B" }},
		{"stdio_binding", func(s *Server) { s.Transport = "stdio"; s.URL = "" }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			s.Headers = map[string]string{"x-api-key": "env:KEY_A"}
			s.CredentialBinding = base.CredentialBinding.Clone()
			tc.mutate(&s)
			if _, err := AuthorizeEndpoint(s); !errors.Is(err, ErrCredentialBinding) {
				t.Fatalf("expected ErrCredentialBinding for %s, got %v", tc.name, err)
			}
		})
	}

	// Replacement cannot drop an existing binding or silently retarget a reused credential.
	dropped := base
	dropped.CredentialBinding = nil
	if err := CheckReplacementAuthorization(&base, dropped); !errors.Is(err, ErrCredentialBinding) {
		t.Fatalf("expected rejection when dropping binding, got %v", err)
	}

	unboundPrior := base
	unboundPrior.CredentialBinding = nil
	retargeted := unboundPrior
	retargeted.URL = "http://127.0.0.1:9002/mcp"
	if err := CheckReplacementAuthorization(&unboundPrior, retargeted); !errors.Is(err, ErrCredentialBinding) {
		t.Fatalf("expected rejection when retargeting credential without binding, got %v", err)
	}

	// Disabled replacements must NOT bypass binding/retargeting checks either.
	disabledDrop := dropped
	disabledDrop.Enabled = false
	if err := CheckReplacementAuthorization(&base, disabledDrop); !errors.Is(err, ErrCredentialBinding) {
		t.Fatalf("expected rejection when dropping binding on disabled replacement, got %v", err)
	}
	disabledRetarget := retargeted
	disabledRetarget.Enabled = false
	if err := CheckReplacementAuthorization(&unboundPrior, disabledRetarget); !errors.Is(err, ErrCredentialBinding) {
		t.Fatalf("expected rejection when retargeting on disabled replacement, got %v", err)
	}
}

func TestGrantSetDecouplesLifecycleFromEnabledAndRemoval(t *testing.T) {
	urlA := "http://127.0.0.1:9101/mcp"
	urlB := "http://127.0.0.1:9102/mcp"

	t.Run("explicit_grant_survives_disable_clear_and_remove", func(t *testing.T) {
		var grants GrantSet
		srvA := Server{
			Name:          "svc",
			Transport:     "streamable",
			URL:           urlA,
			CredentialRef: "env:TOK_A",
			Enabled:       true,
			CredentialBinding: &CredentialBinding{
				Server:        "svc",
				Transport:     "streamable",
				Endpoint:      urlA,
				CredentialRef: "env:TOK_A",
			},
		}
		grants.RecordServer(srvA)

		// Dropping binding while disabled is rejected.
		if err := grants.Check(Server{Name: "svc", Transport: "streamable", URL: urlB, CredentialRef: "env:TOK_A", Enabled: false}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding for disabled drop, got %v", err)
		}
		// Clearing credentials while disabled is allowed, and does not delete the grant.
		if err := grants.Check(Server{Name: "svc", Transport: "streamable", URL: urlB, Enabled: false}); err != nil {
			t.Fatalf("disabling without credentials failed: %v", err)
		}
		// Re-enabling with old ref on B without binding is still rejected.
		if err := grants.Check(Server{Name: "svc", Transport: "streamable", URL: urlB, CredentialRef: "env:TOK_A", Enabled: true}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding after clear+re-enable on B, got %v", err)
		}
		// Reusing the same underlying env var via ${NAME} under another server name is rejected.
		if err := grants.Check(Server{Name: "other", Transport: "streamable", URL: urlB, Headers: map[string]string{"Authorization": "Bearer ${TOK_A}"}, Enabled: true}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding for cross-server ${TOK_A} reuse, got %v", err)
		}
		// Original endpoint with matching binding stays allowed.
		if err := grants.Check(srvA); err != nil {
			t.Fatalf("expected original endpoint A to remain authorized, got %v", err)
		}
		// Explicit re-authorization to B succeeds.
		srvB := Server{
			Name:          "svc",
			Transport:     "streamable",
			URL:           urlB,
			CredentialRef: "env:TOK_A",
			Enabled:       true,
			CredentialBinding: &CredentialBinding{
				Server:        "svc",
				Transport:     "streamable",
				Endpoint:      urlB,
				CredentialRef: "env:TOK_A",
			},
		}
		if err := grants.Check(srvB); err != nil {
			t.Fatalf("expected explicit re-auth to B to succeed, got %v", err)
		}
	})

	t.Run("disabled_tampered_startup_pins_binding_endpoint_not_url", func(t *testing.T) {
		var grants GrantSet
		grants.RecordServer(Server{
			Name:          "svc",
			Transport:     "streamable",
			URL:           urlB,
			CredentialRef: "env:TOK_A",
			Enabled:       false,
			CredentialBinding: &CredentialBinding{
				Server:        "svc",
				Transport:     "streamable",
				Endpoint:      urlA,
				CredentialRef: "env:TOK_A",
			},
		})
		if err := grants.Check(Server{Name: "svc", Transport: "streamable", URL: urlB, CredentialRef: "env:TOK_A", Enabled: true}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected tampered disabled startup to block B without re-auth, got %v", err)
		}
	})

	t.Run("implicit_grant_allows_original_endpoint_blocks_new_endpoint_and_transport", func(t *testing.T) {
		var grants GrantSet
		srvA := Server{
			Name:          "legacy",
			Transport:     "streamable",
			URL:           urlA,
			CredentialRef: "env:LEGACY_TOK",
			Enabled:       false,
		}
		grants.RecordServer(srvA)
		// Enabling on the original endpoint succeeds.
		enabledA := srvA
		enabledA.Enabled = true
		if err := grants.Check(enabledA); err != nil {
			t.Fatalf("expected original endpoint A to succeed, got %v", err)
		}
		// Retargeting to B fails.
		if err := grants.Check(Server{Name: "legacy", Transport: "streamable", URL: urlB, CredentialRef: "env:LEGACY_TOK", Enabled: true}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding when retargeting implicit grant to B, got %v", err)
		}
		// Changing transport on same URL fails without explicit binding.
		if err := grants.Check(Server{Name: "legacy", Transport: "sse", URL: urlA, CredentialRef: "env:LEGACY_TOK", Enabled: true}); !errors.Is(err, ErrCredentialBinding) {
			t.Fatalf("expected ErrCredentialBinding on transport change, got %v", err)
		}
	})
}
