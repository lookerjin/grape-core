package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Stage identifies the startup phase in which an MCP server failed.
// When a transport does not expose a narrower phase, the enclosing upper
// stage (StageInit) is reported.
type Stage string

const (
	StageCredentials Stage = "credentials"
	StageInit        Stage = "init"
	StageInitialize  Stage = "initialize"
	StageListTools   Stage = "list_tools"
)

// Reason classifies why an MCP server failed to start.
// When the cause cannot be determined safely from typed errors, HTTP status,
// or Core boundaries, ReasonUnknown is reported.
type Reason string

const (
	ReasonCredentialMissing  Reason = "credential_missing"
	ReasonCredentialDenied   Reason = "credential_denied"
	ReasonCredentialConflict Reason = "credential_conflict"
	ReasonCancelled          Reason = "cancelled"
	ReasonTimeout            Reason = "timeout"
	ReasonAuthFailed         Reason = "auth_failed"
	ReasonHTTPStatus         Reason = "http_status"
	ReasonTransport          Reason = "transport"
	ReasonProtocol           Reason = "protocol"
	ReasonUnknown            Reason = "unknown"
)

// Credential resolution sentinel errors returned by ResolveHeaders and ResolveRef.
var (
	ErrCredentialMissing  = errors.New("mcp credential missing")
	ErrCredentialDenied   = errors.New("mcp credential denied")
	ErrCredentialConflict = errors.New("mcp credential conflict")
)

// StartupError reports an audited MCP server startup failure.
// It exposes only audited diagnostic fields and never wraps raw upstream
// errors, headers, credentials, or response bodies.
type StartupError struct {
	Server     string `json:"server"`
	Transport  string `json:"transport,omitempty"`
	Stage      Stage  `json:"stage"`
	Reason     Reason `json:"reason"`
	HTTPStatus int    `json:"http_status,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

func (e *StartupError) Error() string {
	if e == nil {
		return ""
	}
	stage := e.Stage
	if stage == "" {
		stage = StageInit
	}
	reason := e.Reason
	if reason == "" {
		reason = ReasonUnknown
	}
	if e.Detail != "" {
		return fmt.Sprintf("mcp %s (%s/%s): %s", e.Server, stage, reason, e.Detail)
	}
	return fmt.Sprintf("mcp %s (%s/%s)", e.Server, stage, reason)
}

// Unwrap preserves safe cancellation and timeout semantics without exposing
// raw upstream transport errors or response payloads.
func (e *StartupError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Reason {
	case ReasonCancelled:
		return context.Canceled
	case ReasonTimeout:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// Server is one configured MCP server. Header values and CredentialRef are
// env:NAME references, not secret material.
type Server struct {
	Name          string            `json:"name"`
	Transport     string            `json:"transport"`
	Command       string            `json:"command,omitempty"`
	Args          []string          `json:"args,omitempty"`
	URL           string            `json:"url,omitempty"`
	Headers           map[string]string  `json:"headers,omitempty"`
	CredentialRef     string             `json:"credential_ref,omitempty"`
	CredentialBinding *CredentialBinding `json:"credential_binding,omitempty"`
	Enabled           bool               `json:"enabled"`
	Timeout       time.Duration     `json:"timeout,omitempty"`
	Source        string            `json:"source,omitempty"`
	// Trust is "host" when the operator accepts an unconfined stdio process.
	// Plugin files cannot set this. Only user config can.
	Trust string `json:"trust,omitempty"`
	// Level is "write" or "read". Empty means write.
	Level string `json:"level,omitempty"`
	// PluginKey is "plugin/server" for a server that came from a plugin.
	// Empty means the server came from user config.
	PluginKey string `json:"plugin_key,omitempty"`
}

// Status is a connection snapshot. It does not include header values.
type Status struct {
	Version    uint64   `json:"version,omitempty"`
	Tools      []string `json:"tools,omitempty"`
	Name       string   `json:"name"`
	Transport  string   `json:"transport"`
	State      string   `json:"state"`
	Stage      Stage    `json:"stage,omitempty"`
	Reason     Reason   `json:"reason,omitempty"`
	HTTPStatus int      `json:"http_status,omitempty"`
	Detail     string   `json:"detail,omitempty"`
	// Isolation is "none" for a stdio server, which runs on the host.
	Isolation string `json:"isolation,omitempty"`
}

// Connector opens one server. Implementations live in the runtime.
type Connector interface {
	Connect(ctx context.Context, server Server) (Status, error)
}

// Store is an in-memory server list with predictable merge order.
type Store struct {
	servers []Server
}

// Add inserts or replaces a server by name. The existing position is kept
// on replace so order stays stable.
func (s *Store) Add(server Server) error {
	if err := validate(server); err != nil {
		return err
	}
	for i := range s.servers {
		if s.servers[i].Name == server.Name {
			s.servers[i] = server
			return nil
		}
	}
	s.servers = append(s.servers, server)
	return nil
}

// Remove deletes a server by name.
func (s *Store) Remove(name string) error {
	for i := range s.servers {
		if s.servers[i].Name == name {
			s.servers = append(s.servers[:i], s.servers[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("mcp server %q not found", name)
}

// Enable changes the enabled bit.
func (s *Store) Enable(name string, enabled bool) error {
	for i := range s.servers {
		if s.servers[i].Name == name {
			s.servers[i].Enabled = enabled
			return nil
		}
	}
	return fmt.Errorf("mcp server %q not found", name)
}

// List returns the servers in insertion order.
func (s *Store) List() []Server {
	out := make([]Server, len(s.servers))
	for i, server := range s.servers {
		out[i] = redact(server)
	}
	return out
}

// Inspect returns one redacted server.
func (s *Store) Inspect(name string) (Server, error) {
	for _, server := range s.servers {
		if server.Name == name {
			return redact(server), nil
		}
	}
	return Server{}, fmt.Errorf("mcp server %q not found", name)
}

// Merge applies layers in order. Later layers replace the same name.
// The result keeps the first-seen position.
func Merge(layers ...[]Server) ([]Server, error) {
	var store Store
	for _, layer := range layers {
		for _, server := range layer {
			if err := store.Add(server); err != nil {
				return nil, err
			}
		}
	}
	return store.servers, nil
}

// ParseClaudeConfig reads a Claude-style .mcp.json object.
// Supported server fields are command, args, url, and headers.
// Other fields are ignored and are not treated as synonyms.
func ParseClaudeConfig(raw []byte, source string) ([]Server, error) {
	var doc struct {
		MCPServers map[string]struct {
			Command string            `json:"command"`
			Args    []string          `json:"args"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(doc.MCPServers))
	for name := range doc.MCPServers {
		names = append(names, name)
	}
	sort.Strings(names)
	var out []Server
	for _, name := range names {
		item := doc.MCPServers[name]
		server := Server{
			Name:    name,
			Command: item.Command,
			Args:    item.Args,
			URL:     item.URL,
			Headers: item.Headers,
			Enabled: false,
			Source:  source,
		}
		if server.URL != "" {
			server.Transport = "sse"
		} else if server.Command != "" {
			server.Transport = "stdio"
		}
		if err := validate(server); err != nil {
			return nil, err
		}
		out = append(out, server)
	}
	return out, nil
}

// CheckStdio reports whether a stdio command may be launched.
// allow is the product permission check. A nil allow denies every command.
func CheckStdio(server Server, allow func(command string) error) error {
	if server.Transport != "stdio" && server.Transport != "" {
		return nil
	}
	if strings.TrimSpace(server.Command) == "" {
		return fmt.Errorf("stdio server %s has no command", server.Name)
	}
	if allow == nil {
		return fmt.Errorf("stdio server %s is not permitted", server.Name)
	}
	if err := allow(server.Command); err != nil {
		return fmt.Errorf("stdio server %s: %w", server.Name, err)
	}
	return nil
}

// Connect checks stdio permission before calling the connector.
func Connect(ctx context.Context, server Server, allow func(string) error, connector Connector) (Status, error) {
	if server.Transport == "stdio" || (server.Transport == "" && server.Command != "") {
		if err := CheckStdio(server, allow); err != nil {
			return Status{Name: server.Name, Transport: "stdio", State: "denied", Detail: err.Error()}, err
		}
	}
	if connector == nil {
		return Status{}, fmt.Errorf("mcp connector is nil")
	}
	return connector.Connect(ctx, server)
}

func validate(server Server) error {
	if strings.TrimSpace(server.Name) == "" {
		return fmt.Errorf("mcp server name is empty")
	}
	if err := checkRef(server.CredentialRef); err != nil {
		return fmt.Errorf("server %s: %w", server.Name, err)
	}
	for key, value := range server.Headers {
		if err := checkRef(value); err != nil && strings.TrimSpace(value) != "" {
			return fmt.Errorf("server %s header %s: %w", server.Name, key, err)
		}
	}
	if err := validateBindingSyntax(server.CredentialBinding); err != nil {
		return fmt.Errorf("server %s: %w", server.Name, err)
	}
	return nil
}

var interpolation = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func checkRef(value string) error {
	value = strings.TrimSpace(value)
	switch {
	case value == "":
		return nil
	case strings.HasPrefix(value, "env:") && len(value) > len("env:"):
		return nil
	case strings.HasPrefix(value, "file:") && len(value) > len("file:"):
		return nil
	case interpolation.MatchString(value):
		return nil
	default:
		return fmt.Errorf("value must be an env:NAME, file:PATH, or ${NAME} reference")
	}
}

// HeaderPolicy controls how a server may read credentials.
// Plugin servers cannot read file: refs. Their env: and ${NAME} names
// must be listed in AllowEnv.
type HeaderPolicy struct {
	Plugin   bool
	AllowEnv map[string]struct{}
}

func (p HeaderPolicy) allowEnv(name string) error {
	if !p.Plugin {
		return nil
	}
	if _, ok := p.AllowEnv[name]; ok {
		return nil
	}
	return fmt.Errorf("%w: env %s is not allowed for this plugin server", ErrCredentialDenied, name)
}

// CheckRef verifies that value is permitted under policy without reading files
// or environment values.
func CheckRef(value string, policy HeaderPolicy) error {
	value = strings.TrimSpace(value)
	switch {
	case value == "":
		return nil
	case strings.HasPrefix(value, "file:"):
		if policy.Plugin {
			return fmt.Errorf("%w: plugin MCP servers cannot use file: references", ErrCredentialDenied)
		}
		return nil
	case strings.HasPrefix(value, "env:"):
		name := strings.TrimPrefix(value, "env:")
		return policy.allowEnv(name)
	default:
		if err := checkRef(value); err != nil {
			return err
		}
		for _, match := range interpolation.FindAllStringSubmatch(value, -1) {
			if err := policy.allowEnv(match[1]); err != nil {
				return err
			}
		}
		return nil
	}
}

// ResolveRef expands one credential reference under policy.
// A missing target is an error that names the reference and not a secret.
// Plugin policy refuses file: without reading the file.
func ResolveRef(value string, policy HeaderPolicy) (string, error) {
	resolved, _, err := resolveValue(value, policy)
	return resolved, err
}

func resolveValue(value string, policy HeaderPolicy) (string, []string, error) {
	value = strings.TrimSpace(value)
	switch {
	case value == "":
		return "", nil, nil
	case strings.HasPrefix(value, "file:"):
		if policy.Plugin {
			return "", nil, fmt.Errorf("%w: plugin MCP servers cannot use file: references", ErrCredentialDenied)
		}
		path := strings.TrimPrefix(value, "file:")
		raw, err := os.ReadFile(path)
		if err != nil {
			return "", nil, fmt.Errorf("%w: missing file:%s", ErrCredentialMissing, path)
		}
		got := strings.TrimSpace(string(raw))
		return got, []string{got}, nil
	case strings.HasPrefix(value, "env:"):
		name := strings.TrimPrefix(value, "env:")
		if err := policy.allowEnv(name); err != nil {
			return "", nil, err
		}
		got, ok := os.LookupEnv(name)
		if !ok || got == "" {
			return "", nil, fmt.Errorf("%w: missing env:%s", ErrCredentialMissing, name)
		}
		return got, []string{got}, nil
	default:
		var secrets []string
		var failure error
		out := interpolation.ReplaceAllStringFunc(value, func(match string) string {
			if failure != nil {
				return ""
			}
			name := interpolation.FindStringSubmatch(match)[1]
			if err := policy.allowEnv(name); err != nil {
				failure = err
				return ""
			}
			got, ok := os.LookupEnv(name)
			if !ok || got == "" {
				failure = fmt.Errorf("%w: missing ${%s}", ErrCredentialMissing, name)
				return ""
			}
			secrets = append(secrets, got)
			return got
		})
		if failure != nil {
			return "", nil, failure
		}
		return out, secrets, nil
	}
}

// ResolveHeaders resolves every header reference.
func ResolveHeaders(headers map[string]string, policy HeaderPolicy) (map[string]string, []string, error) {
	if len(headers) == 0 {
		return nil, nil, nil
	}
	out := make(map[string]string, len(headers))
	var secrets []string
	for key, value := range headers {
		resolved, extra, err := resolveValue(value, policy)
		if err != nil {
			return nil, nil, fmt.Errorf("header %s: %w", key, err)
		}
		out[key] = resolved
		secrets = append(secrets, extra...)
	}
	return out, secrets, nil
}

func redact(server Server) Server {
	server.CredentialBinding = server.CredentialBinding.Clone()
	if len(server.Headers) == 0 {
		return server
	}
	masked := make(map[string]string, len(server.Headers))
	for key := range server.Headers {
		masked[key] = "env:***"
	}
	server.Headers = masked
	return server
}
