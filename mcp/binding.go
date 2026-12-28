package mcp

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"path"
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

// CheckReplacementAuthorization enforces that a dynamic SetMCP replacement
// cannot strip an existing CredentialBinding or retarget prior credential
// references to a different endpoint or transport without explicit
// re-authorization.
func CheckReplacementAuthorization(prior *Server, next Server) error {
	if prior == nil || !next.Enabled || !next.HasCredentials() {
		return nil
	}
	nextTransport := EffectiveTransport(next)
	if nextTransport == "stdio" {
		return nil
	}
	if next.CredentialBinding != nil {
		// AuthorizeEndpoint will perform full binding validation in dialMCP.
		return nil
	}
	if prior.CredentialBinding != nil {
		return fmt.Errorf("%w: replacement cannot drop credential_binding while keeping credentials", ErrCredentialBinding)
	}
	priorTransport := EffectiveTransport(*prior)
	if priorTransport == "stdio" || !prior.HasCredentials() {
		return nil
	}
	if !reusesCredentialRef(*prior, next) {
		return nil
	}
	if priorTransport != nextTransport {
		return fmt.Errorf("%w: transport change requires explicit credential_binding re-authorization", ErrCredentialBinding)
	}
	priorEP, err1 := ParseEndpoint(prior.URL)
	nextEP, err2 := ParseEndpoint(next.URL)
	if err1 != nil || err2 != nil || !priorEP.Equal(nextEP) {
		return fmt.Errorf("%w: endpoint change requires explicit credential_binding re-authorization", ErrCredentialBinding)
	}
	return nil
}

func reusesCredentialRef(prior, next Server) bool {
	if p := strings.TrimSpace(prior.CredentialRef); p != "" && p == strings.TrimSpace(next.CredentialRef) {
		return true
	}
	priorHeaders := canonicalHeaderRefs(prior.Headers)
	nextHeaders := canonicalHeaderRefs(next.Headers)
	if len(priorHeaders) == 0 || len(nextHeaders) == 0 {
		return false
	}
	priorVals := make(map[string]struct{}, len(priorHeaders))
	for _, v := range priorHeaders {
		priorVals[v] = struct{}{}
	}
	for _, v := range nextHeaders {
		if _, ok := priorVals[v]; ok {
			return true
		}
	}
	return false
}
