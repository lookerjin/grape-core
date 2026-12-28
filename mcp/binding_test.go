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
}
