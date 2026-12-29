package mcp

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strings"
)

// Endpoint scope constants control which outbound HTTP request URLs (including
// redirects and SSE post-initialization message endpoints) may receive bound
// credentials.
const (
	// ScopeExact allows only the exact canonical authorized endpoint.
	// Default scope for streamable HTTP servers.
	ScopeExact = "exact"
	// ScopePathPrefix allows the exact canonical origin and paths equal to or
	// under the authorized path prefix.
	ScopePathPrefix = "path_prefix"
	// ScopeOrigin allows any path on the exact canonical origin (scheme, host,
	// effective port). Default scope for SSE servers so GET /sse and
	// server-advertised POST /message?sessionId=... stay within one origin.
	ScopeOrigin = "origin"
)

// Sentinel errors returned when credential-to-endpoint authorization fails.
var (
	ErrCredentialBinding  = errors.New("mcp credential binding denied")
	ErrEndpointNotAllowed = errors.New("mcp request target is outside authorized endpoint scope")
)

// CredentialBinding records user authorization binding one server's credential
// reference(s) to an explicit transport and endpoint scope.
// It stores only references and endpoint metadata, never secret material.
type CredentialBinding struct {
	Server        string            `json:"server" yaml:"server"`
	Transport     string            `json:"transport" yaml:"transport"`
	Endpoint      string            `json:"endpoint" yaml:"endpoint"`
	Scope         string            `json:"scope,omitempty" yaml:"scope,omitempty"`
	CredentialRef string            `json:"credential_ref,omitempty" yaml:"credential_ref,omitempty"`
	HeaderRefs    map[string]string `json:"header_refs,omitempty" yaml:"header_refs,omitempty"`
}

// Clone returns a deep copy of b, or nil when b is nil.
func (b *CredentialBinding) Clone() *CredentialBinding {
	if b == nil {
		return nil
	}
	out := *b
	if b.HeaderRefs != nil {
		out.HeaderRefs = maps.Clone(b.HeaderRefs)
	}
	return &out
}

// CanonicalEndpoint is the normalized identity of an HTTP(S) MCP endpoint.
type CanonicalEndpoint struct {
	Scheme   string
	Host     string
	Port     string
	Path     string
	RawQuery string
}

// Origin returns the canonical scheme://host[:port] representation.
func (e CanonicalEndpoint) Origin() string {
	host := e.Host
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if (e.Scheme == "http" && e.Port == "80") || (e.Scheme == "https" && e.Port == "443") {
		return e.Scheme + "://" + host
	}
	return e.Scheme + "://" + net.JoinHostPort(e.Host, e.Port)
}

// String returns the canonical endpoint URL.
func (e CanonicalEndpoint) String() string {
	out := e.Origin() + e.Path
	if e.RawQuery != "" {
		out += "?" + e.RawQuery
	}
	return out
}

// SameOrigin reports whether e and other share the exact canonical scheme,
// lowercase hostname, and effective port.
func (e CanonicalEndpoint) SameOrigin(other CanonicalEndpoint) bool {
	return e.Scheme == other.Scheme && e.Host == other.Host && e.Port == other.Port
}

// Equal reports canonical endpoint equivalence (origin, cleaned path, query).
func (e CanonicalEndpoint) Equal(other CanonicalEndpoint) bool {
	return e.SameOrigin(other) && e.Path == other.Path && e.RawQuery == other.RawQuery
}

// ParseEndpoint validates and canonicalizes an HTTP(S) MCP endpoint URL.
// Embedded userinfo, non-HTTP(S) schemes, fragments, and encoded slash tricks
// are rejected.
func ParseEndpoint(raw string) (CanonicalEndpoint, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return CanonicalEndpoint{}, fmt.Errorf("%w: endpoint URL is empty", ErrCredentialBinding)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return CanonicalEndpoint{}, fmt.Errorf("%w: invalid endpoint URL", ErrCredentialBinding)
	}
	if u.Fragment != "" {
		return CanonicalEndpoint{}, fmt.Errorf("%w: endpoint URL must not include a fragment", ErrCredentialBinding)
	}
	return canonicalizeURL(u)
}

func canonicalizeURL(u *url.URL) (CanonicalEndpoint, error) {
	if u == nil {
		return CanonicalEndpoint{}, fmt.Errorf("%w: missing request URL", ErrEndpointNotAllowed)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return CanonicalEndpoint{}, fmt.Errorf("%w: unsupported endpoint scheme %q", ErrCredentialBinding, u.Scheme)
	}
	if u.User != nil {
		return CanonicalEndpoint{}, fmt.Errorf("%w: endpoint URL must not contain userinfo", ErrCredentialBinding)
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return CanonicalEndpoint{}, fmt.Errorf("%w: endpoint URL is missing host", ErrCredentialBinding)
	}
	port := strings.TrimSpace(u.Port())
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	if rawPath := u.RawPath; rawPath != "" {
		lower := strings.ToLower(rawPath)
		if strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c") {
			return CanonicalEndpoint{}, fmt.Errorf("%w: endpoint path contains encoded path separator", ErrCredentialBinding)
		}
	}
	cleaned := cleanEndpointPath(u.Path)
	return CanonicalEndpoint{
		Scheme:   scheme,
		Host:     host,
		Port:     port,
		Path:     cleaned,
		RawQuery: u.RawQuery,
	}, nil
}

func cleanEndpointPath(raw string) string {
	if raw == "" {
		return "/"
	}
	if !strings.HasPrefix(raw, "/") {
		raw = "/" + raw
	}
	return path.Clean(raw)
}

// EndpointScope enforces which runtime HTTP request URLs may receive bound
// credentials.
type EndpointScope struct {
	Base  CanonicalEndpoint
	Scope string
}

// AllowURL reports whether u is inside the authorized endpoint scope.
func (s EndpointScope) AllowURL(u *url.URL) error {
	target, err := canonicalizeURL(u)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrEndpointNotAllowed, err)
	}
	if !s.Base.SameOrigin(target) {
		return fmt.Errorf("%w: target origin does not match authorized endpoint", ErrEndpointNotAllowed)
	}
	switch s.Scope {
	case ScopeOrigin:
		return nil
	case ScopePathPrefix:
		if !pathWithinPrefix(target.Path, s.Base.Path) {
			return fmt.Errorf("%w: target path is outside authorized prefix", ErrEndpointNotAllowed)
		}
		return nil
	case ScopeExact:
		if target.Path != s.Base.Path || target.RawQuery != s.Base.RawQuery {
			return fmt.Errorf("%w: target path does not match authorized endpoint", ErrEndpointNotAllowed)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported endpoint scope %q", ErrEndpointNotAllowed, s.Scope)
	}
}

// AllowRawURL parses raw and checks it against the scope.
func (s EndpointScope) AllowRawURL(raw string) error {
	ep, err := ParseEndpoint(raw)
	if err != nil {
		return err
	}
	u := &url.URL{
		Scheme:   ep.Scheme,
		Host:     net.JoinHostPort(ep.Host, ep.Port),
		Path:     ep.Path,
		RawQuery: ep.RawQuery,
	}
	return s.AllowURL(u)
}

func pathWithinPrefix(targetPath, prefix string) bool {
	if prefix == "/" {
		return true
	}
	return targetPath == prefix || strings.HasPrefix(targetPath, prefix+"/")
}

// NormalizeTransport maps transport aliases onto "stdio", "sse", or "streamable".
func NormalizeTransport(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "streamable", "streamable_http", "http":
		return "streamable"
	case "sse":
		return "sse"
	case "stdio":
		return "stdio"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

// EffectiveTransport returns the normalized transport for server.
func EffectiveTransport(server Server) string {
	if t := NormalizeTransport(server.Transport); t != "" {
		return t
	}
	if strings.TrimSpace(server.URL) != "" {
		if strings.Contains(strings.ToLower(server.URL), "sse") {
			return "sse"
		}
		return "streamable"
	}
	return "stdio"
}

// HasCredentials reports whether server configures a CredentialRef or any
// non-empty header reference.
func (s Server) HasCredentials() bool {
	if strings.TrimSpace(s.CredentialRef) != "" {
		return true
	}
	for _, value := range s.Headers {
		if strings.TrimSpace(value) != "" {
			return true
		}
	}
	return false
}

func defaultScopeForTransport(transport string) string {
	if transport == "sse" {
		return ScopeOrigin
	}
	return ScopeExact
}

func normalizeScope(scope, transport string) (string, error) {
	scope = strings.ToLower(strings.TrimSpace(scope))
	if scope == "" {
		return defaultScopeForTransport(transport), nil
	}
	switch scope {
	case ScopeExact, ScopePathPrefix, ScopeOrigin:
		return scope, nil
	default:
		return "", fmt.Errorf("%w: unsupported endpoint scope %q", ErrCredentialBinding, scope)
	}
}

func validateBindingSyntax(b *CredentialBinding) error {
	if b == nil {
		return nil
	}
	if strings.TrimSpace(b.Scope) != "" {
		switch strings.ToLower(strings.TrimSpace(b.Scope)) {
		case ScopeExact, ScopePathPrefix, ScopeOrigin:
		default:
			return fmt.Errorf("%w: unsupported scope %q", ErrCredentialBinding, b.Scope)
		}
	}
	if err := checkRef(b.CredentialRef); err != nil {
		return fmt.Errorf("%w: credential_ref: %v", ErrCredentialBinding, err)
	}
	for key, value := range b.HeaderRefs {
		if err := checkRef(value); err != nil && strings.TrimSpace(value) != "" {
			return fmt.Errorf("%w: header_refs %s: %v", ErrCredentialBinding, key, err)
		}
	}
	return nil
}

func canonicalHeaderRefs(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		out[http.CanonicalHeaderKey(strings.TrimSpace(k))] = trimmed
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func serverIdentity(server Server) string {
	if strings.TrimSpace(server.PluginKey) != "" {
		return strings.TrimSpace(server.PluginKey)
	}
	return strings.TrimSpace(server.Name)
}

// AuthorizeEndpoint validates any configured CredentialBinding against server
// BEFORE credentials are resolved, and returns the runtime EndpointScope guard
// for remote HTTP/SSE servers carrying credentials.
func AuthorizeEndpoint(server Server) (*EndpointScope, error) {
	transport := EffectiveTransport(server)
	if server.CredentialBinding == nil {
		if transport == "stdio" || !server.HasCredentials() {
			return nil, nil
		}
		ep, err := ParseEndpoint(server.URL)
		if err != nil {
			return nil, err
		}
		return &EndpointScope{
			Base:  ep,
			Scope: defaultScopeForTransport(transport),
		}, nil
	}

	b := server.CredentialBinding
	if err := validateBindingSyntax(b); err != nil {
		return nil, err
	}
	if transport != "streamable" && transport != "sse" {
		return nil, fmt.Errorf("%w: credential binding requires remote HTTP transport, got %q", ErrCredentialBinding, transport)
	}
	if wantID := serverIdentity(server); strings.TrimSpace(b.Server) != wantID {
		return nil, fmt.Errorf("%w: binding server %q does not match %q", ErrCredentialBinding, b.Server, wantID)
	}
	boundTransport := NormalizeTransport(b.Transport)
	if boundTransport != transport {
		return nil, fmt.Errorf("%w: binding transport %q does not match %q", ErrCredentialBinding, b.Transport, transport)
	}
	boundEP, err := ParseEndpoint(b.Endpoint)
	if err != nil {
		return nil, err
	}
	scopeName, err := normalizeScope(b.Scope, transport)
	if err != nil {
		return nil, err
	}
	scope := EndpointScope{Base: boundEP, Scope: scopeName}

	targetEP, err := ParseEndpoint(server.URL)
	if err != nil {
		return nil, err
	}
	switch scopeName {
	case ScopePathPrefix:
		if err := scope.AllowRawURL(server.URL); err != nil {
			return nil, fmt.Errorf("%w: endpoint does not match authorized prefix", ErrCredentialBinding)
		}
	default:
		if !targetEP.Equal(boundEP) {
			return nil, fmt.Errorf("%w: endpoint does not match authorized binding", ErrCredentialBinding)
		}
	}

	if strings.TrimSpace(b.CredentialRef) != strings.TrimSpace(server.CredentialRef) {
		return nil, fmt.Errorf("%w: credential_ref does not match authorized binding", ErrCredentialBinding)
	}
	wantHeaders := canonicalHeaderRefs(server.Headers)
	boundHeaders := canonicalHeaderRefs(b.HeaderRefs)
	if !maps.Equal(wantHeaders, boundHeaders) {
		return nil, fmt.Errorf("%w: header references do not match authorized binding", ErrCredentialBinding)
	}
	return &scope, nil
}

// EndpointGrant records the authorized transport, endpoint scope, and
// credential reference(s) for a remote MCP server, decoupled from whether the
// server is currently enabled or registered.
type EndpointGrant struct {
	Server        string
	Transport     string
	Scope         EndpointScope
	CredentialRef string
	HeaderRefs    map[string]string
	Explicit      bool
}

// Clone returns a deep copy of g.
func (g EndpointGrant) Clone() EndpointGrant {
	if g.HeaderRefs != nil {
		g.HeaderRefs = maps.Clone(g.HeaderRefs)
	}
	return g
}

func (g EndpointGrant) allowsConfiguredEndpoint(ep CanonicalEndpoint, rawURL string) bool {
	if g.Scope.Scope == ScopePathPrefix {
		return g.Scope.AllowRawURL(rawURL) == nil
	}
	return ep.Equal(g.Scope.Base)
}

func (g EndpointGrant) tokens() map[string]struct{} {
	return credentialTokens(g.CredentialRef, g.HeaderRefs)
}

// GrantFromBinding builds an explicit EndpointGrant directly from b.
func GrantFromBinding(b CredentialBinding) (EndpointGrant, error) {
	if err := validateBindingSyntax(&b); err != nil {
		return EndpointGrant{}, err
	}
	server := strings.TrimSpace(b.Server)
	if server == "" {
		return EndpointGrant{}, fmt.Errorf("%w: binding server is empty", ErrCredentialBinding)
	}
	transport := NormalizeTransport(b.Transport)
	if transport != "streamable" && transport != "sse" {
		return EndpointGrant{}, fmt.Errorf("%w: credential binding requires remote HTTP transport, got %q", ErrCredentialBinding, b.Transport)
	}
	ep, err := ParseEndpoint(b.Endpoint)
	if err != nil {
		return EndpointGrant{}, err
	}
	scopeName, err := normalizeScope(b.Scope, transport)
	if err != nil {
		return EndpointGrant{}, err
	}
	return EndpointGrant{
		Server:        server,
		Transport:     transport,
		Scope:         EndpointScope{Base: ep, Scope: scopeName},
		CredentialRef: strings.TrimSpace(b.CredentialRef),
		HeaderRefs:    canonicalHeaderRefs(b.HeaderRefs),
		Explicit:      true,
	}, nil
}

// GrantFromServer extracts the EndpointGrant authorized by server when it is a
// remote HTTP/SSE server carrying credentials or an explicit binding.
func GrantFromServer(server Server) (EndpointGrant, bool, error) {
	scope, err := AuthorizeEndpoint(server)
	if err != nil {
		return EndpointGrant{}, false, err
	}
	if scope == nil {
		return EndpointGrant{}, false, nil
	}
	return EndpointGrant{
		Server:        serverIdentity(server),
		Transport:     EffectiveTransport(server),
		Scope:         *scope,
		CredentialRef: strings.TrimSpace(server.CredentialRef),
		HeaderRefs:    canonicalHeaderRefs(server.Headers),
		Explicit:      server.CredentialBinding != nil,
	}, true, nil
}

// GrantSet tracks endpoint grants across server lifecycle transitions
// (disable/re-enable, remove/re-add, replacement, and credential ref reuse)
// independently of whether a server is currently enabled or registered.
type GrantSet struct {
	byServer  map[string]EndpointGrant
	boundRefs map[string]struct{}
}

// Record stores grant for its server identity and pins all referenced
// credential targets so they cannot later be implicitly retargeted.
func (s *GrantSet) Record(grant EndpointGrant) {
	if s == nil {
		return
	}
	if s.byServer == nil {
		s.byServer = make(map[string]EndpointGrant)
	}
	if s.boundRefs == nil {
		s.boundRefs = make(map[string]struct{})
	}
	if grant.Server != "" {
		s.byServer[grant.Server] = grant.Clone()
	}
	for tok := range grant.tokens() {
		s.boundRefs[tok] = struct{}{}
	}
}

// RecordServer seeds endpoint grant state from an initial configured server
// regardless of whether it is enabled. When a disabled or failing server
// carries an explicit CredentialBinding whose target URL was tampered with,
// the binding's authorized endpoint (not the tampered URL) is pinned.
func (s *GrantSet) RecordServer(server Server) {
	if s == nil {
		return
	}
	if grant, ok, err := GrantFromServer(server); err == nil && ok {
		s.Record(grant)
		return
	}
	if server.CredentialBinding != nil {
		if grant, err := GrantFromBinding(*server.CredentialBinding); err == nil {
			grant.Server = serverIdentity(server)
			s.Record(grant)
		}
	}
	if EffectiveTransport(server) != "stdio" && server.HasCredentials() {
		if s.boundRefs == nil {
			s.boundRefs = make(map[string]struct{})
		}
		for tok := range credentialTokens(server.CredentialRef, server.Headers) {
			s.boundRefs[tok] = struct{}{}
		}
	}
}

// Check enforces that next cannot strip an explicit binding or implicitly
// authorize a new endpoint/transport for a previously granted server or
// credential reference, regardless of whether next.Enabled is true or false.
func (s *GrantSet) Check(next Server) error {
	if next.CredentialBinding != nil {
		_, err := AuthorizeEndpoint(next)
		return err
	}
	if !next.HasCredentials() || EffectiveTransport(next) == "stdio" {
		return nil
	}
	nextEP, err := ParseEndpoint(next.URL)
	if err != nil {
		return err
	}
	if s == nil {
		return nil
	}
	nextTransport := EffectiveTransport(next)
	id := serverIdentity(next)
	grant, hasServerGrant := s.byServer[id]
	if hasServerGrant {
		if grant.Explicit {
			return fmt.Errorf("%w: replacement cannot drop credential_binding while keeping credentials", ErrCredentialBinding)
		}
		if grant.Transport != nextTransport {
			return fmt.Errorf("%w: transport change requires explicit credential_binding re-authorization", ErrCredentialBinding)
		}
		if !grant.allowsConfiguredEndpoint(nextEP, next.URL) {
			return fmt.Errorf("%w: endpoint change requires explicit credential_binding re-authorization", ErrCredentialBinding)
		}
	}
	var covered map[string]struct{}
	if hasServerGrant {
		covered = grant.tokens()
	}
	for tok := range credentialTokens(next.CredentialRef, next.Headers) {
		if _, ok := covered[tok]; ok {
			continue
		}
		if _, bound := s.boundRefs[tok]; bound {
			return fmt.Errorf("%w: credential reference is already bound; explicit credential_binding re-authorization required", ErrCredentialBinding)
		}
	}
	return nil
}

// CheckReplacementAuthorization enforces that a dynamic SetMCP replacement
// cannot strip an existing CredentialBinding or retarget prior credential
// references to a different endpoint or transport without explicit
// re-authorization, regardless of whether next is enabled.
func CheckReplacementAuthorization(prior *Server, next Server) error {
	var grants GrantSet
	if prior != nil {
		grants.RecordServer(*prior)
	}
	return grants.Check(next)
}

func credentialTokens(credRef string, headers map[string]string) map[string]struct{} {
	out := map[string]struct{}{}
	addRefTokens(out, credRef)
	for _, v := range headers {
		addRefTokens(out, v)
	}
	return out
}

func addRefTokens(out map[string]struct{}, raw string) {
	ref := strings.TrimSpace(raw)
	if ref == "" {
		return
	}
	switch {
	case strings.HasPrefix(ref, "env:") && len(ref) > len("env:"):
		out["env:"+strings.TrimPrefix(ref, "env:")] = struct{}{}
	case strings.HasPrefix(ref, "file:") && len(ref) > len("file:"):
		out["file:"+filepath.Clean(strings.TrimPrefix(ref, "file:"))] = struct{}{}
	default:
		matches := interpolation.FindAllStringSubmatch(ref, -1)
		if len(matches) == 0 {
			out[ref] = struct{}{}
			return
		}
		for _, m := range matches {
			out["env:"+m[1]] = struct{}{}
		}
	}
}
