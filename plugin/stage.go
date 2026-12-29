package plugin

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/hooks"
	"github.com/lookerjin/grape-core/mcp"
	"github.com/lookerjin/grape-core/rules"
	"github.com/lookerjin/grape-core/skill"
)

type stageMode int

const (
	stageNone stageMode = iota
	stageInstall
	stageUpdate
)

// ValidationPolicy checks staged bundle components, conflicts, and
// authorization grants without executing the candidate plugin.
type ValidationPolicy struct {
	Config config.Config
	// PluginTools maps "plugin/agent" to granted custom tool names.
	PluginTools map[string][]string
	// BuiltinTools optionally overrides the known built-in workspace tool names.
	// When empty, grape-core's built-in workspace tool names are used.
	BuiltinTools []string
	// ReservedAgents lists agent or tool names that a plugin agent cannot collide with.
	ReservedAgents []string
	// FixedAgent reports whether the runtime uses a caller-supplied fixed agent,
	// which cannot be combined with plugin agents.
	FixedAgent bool
}

// StagedCandidate describes the staged copy being validated before Commit.
// Component paths in StagedRecord point inside StagingDir; Record carries the
// final install paths that Commit will persist.
type StagedCandidate struct {
	StagingDir   string
	Record       Record
	StagedRecord Record
	Previous     *Record
}

// StageOptions configures preconditions and validation for staged local
// install and update transactions.
type StageOptions struct {
	// ExpectedFingerprint, when non-empty on an update, requires the currently
	// installed record to match this fingerprint both when preparing and committing.
	ExpectedFingerprint string
	// ExpectedSourceFingerprint, when non-empty, requires the staged copy's
	// fingerprint to match this digest.
	ExpectedSourceFingerprint string
	// Policy validates components, conflicts, dependencies, and authorization
	// grants against the staged copy without executing the candidate plugin.
	Policy *ValidationPolicy
	// Validate optionally runs caller validation against the staged copy
	// outside the write lock before Commit.
	Validate func(StagedCandidate) error
}

type stageState struct {
	mu                  sync.Mutex
	mode                stageMode
	staging             string
	name                string
	expectedFingerprint string
	candidate           Record
	stagedRecord        Record
	previous            *Record
	committed           bool
	discarded           bool
}

var defaultBuiltinTools = []string{
	"read_file",
	"list_file",
	"search_file",
	"search_content",
	"read_multiple_files",
	"save_file",
	"replace_content",
	"run_command",
	"git_status",
	"git_diff",
}

// Test seams. Production leaves them nil.
var (
	failRename   func(oldpath, newpath string) error
	failStore    func(path string) error
	beforeCommit func(name string)
)

// PrepareInstallLocal copies src into a staging directory under the manager
// root, validates the staged copy without executing it, and returns a Change
// that commits only if no plugin with the same name was installed concurrently.
// Callers should defer change.Discard() so uncommitted staging directories are cleaned up.
func (m *Manager) PrepareInstallLocal(src string, opts StageOptions) (*Change, error) {
	abs, err := resolveSourceDir(src)
	if err != nil {
		return nil, err
	}
	return m.prepareTree(stageInstall, "", abs, abs, "", opts)
}

// PrepareUpdateLocal copies src into a staging directory under the manager
// root, validates the staged copy and expected prior state without executing
// the candidate plugin, and returns a Change that commits only if the target
// plugin is still installed, disabled, and unchanged at Commit time.
// If name is non-empty, the staged manifest name must match it.
// Committed upgrades remain disabled and require explicit Enable.
// Callers should defer change.Discard() so uncommitted staging directories are cleaned up.
func (m *Manager) PrepareUpdateLocal(name, src string, opts StageOptions) (*Change, error) {
	abs, err := resolveSourceDir(src)
	if err != nil {
		return nil, err
	}
	return m.prepareTree(stageUpdate, strings.TrimSpace(name), abs, abs, "", opts)
}

func resolveSourceDir(src string) (string, error) {
	abs, err := filepath.Abs(src)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("plugin source is not a directory")
	}
	return abs, nil
}

func (m *Manager) prepareTree(mode stageMode, expectedName, src, sourceLabel, revision string, opts StageOptions) (*Change, error) {
	staging, err := os.MkdirTemp(m.root, ".staging-")
	if err != nil {
		return nil, err
	}
	keepStaging := false
	defer func() {
		if !keepStaging {
			_ = os.RemoveAll(staging)
		}
	}()
	if err := copyTree(src, staging); err != nil {
		return nil, err
	}
	manifest, err := ReadManifest(staging)
	if err != nil {
		return nil, err
	}
	if mode == stageUpdate && expectedName != "" && manifest.Name != expectedName {
		return nil, fmt.Errorf("%w: manifest name %q does not match target plugin %q", agent.ErrPlugin, manifest.Name, expectedName)
	}
	components, err := Discover(staging)
	if err != nil {
		return nil, err
	}
	sum, err := fingerprintStrict(staging)
	if err != nil {
		return nil, err
	}
	if opts.ExpectedSourceFingerprint != "" && sum != opts.ExpectedSourceFingerprint {
		return nil, fmt.Errorf("%w: staged source fingerprint %s does not match expected %s", agent.ErrPlugin, sum, opts.ExpectedSourceFingerprint)
	}

	before, err := m.load()
	if err != nil {
		return nil, err
	}
	var (
		prevPtr    *Record
		expectedFP string
	)
	switch mode {
	case stageInstall:
		if _, exists := before[manifest.Name]; exists {
			return nil, fmt.Errorf("%w: plugin %q is already installed", agent.ErrPlugin, manifest.Name)
		}
	case stageUpdate:
		prev, exists := before[manifest.Name]
		if !exists {
			return nil, fmt.Errorf("%w: plugin %q is not installed", agent.ErrPlugin, manifest.Name)
		}
		if prev.Enabled {
			return nil, fmt.Errorf("%w: plugin %q must be disabled before update", agent.ErrPlugin, manifest.Name)
		}
		if opts.ExpectedFingerprint != "" && prev.Fingerprint != opts.ExpectedFingerprint {
			return nil, fmt.Errorf("%w: plugin %q fingerprint %s does not match expected %s", agent.ErrPlugin, manifest.Name, prev.Fingerprint, opts.ExpectedFingerprint)
		}
		expectedFP = prev.Fingerprint
		prevCopy := cloneRecord(prev)
		prevPtr = &prevCopy
	default:
		return nil, fmt.Errorf("unsupported stage mode")
	}

	final := filepath.Join(m.root, manifest.Name)
	stagedRec := Record{
		Name:        manifest.Name,
		Version:     manifest.Version,
		Description: manifest.Description,
		Source:      sourceLabel,
		Revision:    revision,
		Fingerprint: sum,
		Enabled:     false,
		Components:  slices.Clone(components),
	}
	finalRec := Record{
		Name:        manifest.Name,
		Version:     manifest.Version,
		Description: manifest.Description,
		Source:      sourceLabel,
		Revision:    revision,
		Fingerprint: sum,
		Enabled:     false,
		Components:  rewritePaths(components, staging, final),
	}

	if err := validateStagedBundle(manifest, stagedRec, before, opts.Policy); err != nil {
		return nil, err
	}
	if opts.Validate != nil {
		cand := StagedCandidate{
			StagingDir:   staging,
			Record:       cloneRecord(finalRec),
			StagedRecord: cloneRecord(stagedRec),
		}
		if prevPtr != nil {
			p := cloneRecord(*prevPtr)
			cand.Previous = &p
		}
		if err := opts.Validate(cand); err != nil {
			return nil, err
		}
	}

	after := maps.Clone(before)
	after[finalRec.Name] = finalRec
	keepStaging = true
	return &Change{
		manager: m,
		before:  before,
		after:   after,
		stage: &stageState{
			mode:                mode,
			staging:             staging,
			name:                manifest.Name,
			expectedFingerprint: expectedFP,
			candidate:           finalRec,
			stagedRecord:        stagedRec,
			previous:            prevPtr,
		},
	}, nil
}

func (c *Change) commitStaged() (func() error, error) {
	s := c.stage
	s.mu.Lock()
	if s.committed {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: staged plugin change already committed", agent.ErrPlugin)
	}
	if s.discarded {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: staged plugin change already discarded", agent.ErrPlugin)
	}
	name := s.name
	s.mu.Unlock()

	if beforeCommit != nil {
		beforeCommit(name)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return nil, fmt.Errorf("%w: staged plugin change already committed", agent.ErrPlugin)
	}
	if s.discarded {
		return nil, fmt.Errorf("%w: staged plugin change already discarded", agent.ErrPlugin)
	}

	m := c.manager
	lock, err := m.lockWrites()
	if err != nil {
		_ = os.RemoveAll(s.staging)
		s.discarded = true
		return nil, err
	}
	defer lock.Close()

	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(s.staging)
			s.discarded = true
		}
	}()

	current, err := m.load()
	if err != nil {
		return nil, err
	}
	switch s.mode {
	case stageInstall:
		if _, exists := current[s.name]; exists {
			return nil, fmt.Errorf("%w: plugin %q was installed before commit", agent.ErrPlugin, s.name)
		}
	case stageUpdate:
		prev, exists := current[s.name]
		if !exists {
			return nil, fmt.Errorf("%w: plugin %q was removed before commit", agent.ErrPlugin, s.name)
		}
		if prev.Enabled {
			return nil, fmt.Errorf("%w: plugin %q was enabled before commit", agent.ErrPlugin, s.name)
		}
		if prev.Fingerprint != s.expectedFingerprint {
			return nil, fmt.Errorf("%w: plugin %q was replaced before commit", agent.ErrPlugin, s.name)
		}
	default:
		return nil, fmt.Errorf("unsupported stage mode")
	}
	if !reflect.DeepEqual(current, c.before) {
		return nil, fmt.Errorf("%w: installed plugins changed while preparing change", agent.ErrPlugin)
	}

	if err := verifyStagedIdentity(s.staging, s.candidate.Fingerprint); err != nil {
		return nil, err
	}

	final := filepath.Join(m.root, s.name)
	backup := final + ".bak"
	if err := os.RemoveAll(backup); err != nil {
		return nil, err
	}
	hadFinal := false
	if _, err := os.Lstat(final); err == nil {
		hadFinal = true
		if err := renameDir(final, backup); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	restore := func() error {
		if hadFinal {
			return os.Rename(backup, final)
		}
		return nil
	}
	if err := renameDir(s.staging, final); err != nil {
		return nil, errors.Join(err, restore())
	}

	rec := cloneRecord(s.candidate)
	rec.Enabled = false
	rec.InstalledAt = time.Now().UTC()
	next := maps.Clone(current)
	next[rec.Name] = rec
	if err := m.store(next); err != nil {
		return nil, errors.Join(err, os.RemoveAll(final), restore())
	}
	_ = os.RemoveAll(backup)
	committed = true
	s.committed = true
	s.candidate = rec
	c.after[rec.Name] = rec
	return nil, nil
}

func renameDir(oldpath, newpath string) error {
	if failRename != nil {
		if err := failRename(oldpath, newpath); err != nil {
			return err
		}
	}
	return os.Rename(oldpath, newpath)
}

func verifyStagedIdentity(staging, wantFingerprint string) error {
	info, err := os.Lstat(staging)
	if err != nil {
		return fmt.Errorf("%w: staged candidate missing: %v", agent.ErrPlugin, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: staged candidate is not a directory", agent.ErrPlugin)
	}
	liveSum, err := fingerprintStrict(staging)
	if err != nil {
		return fmt.Errorf("%w: verify staged candidate: %v", agent.ErrPlugin, err)
	}
	if liveSum != wantFingerprint {
		return fmt.Errorf("%w: staged candidate changed after validation", agent.ErrPlugin)
	}
	return nil
}

func validateStagedBundle(manifest Manifest, staged Record, before map[string]Record, policy *ValidationPolicy) error {
	var (
		defs                []Definition
		candidateSkillRoots []string
		hookSpecs           []hooks.Spec
		mcpServers          []mcp.Server
		seenMCP             = map[string]bool{}
	)
	for _, comp := range staged.Components {
		comp.Plugin = manifest.Name
		switch comp.Kind {
		case KindSkill:
			candidateSkillRoots = append(candidateSkillRoots, comp.Path)
		case KindRule:
			if _, err := rules.Load(rules.Source{Name: "plugin:" + comp.Name, Path: comp.Path}); err != nil {
				return fmt.Errorf("%w: rule %s: %v", agent.ErrPlugin, comp.Name, err)
			}
		case KindHook:
			specs, err := hooks.Load(comp.Path)
			if err != nil {
				return fmt.Errorf("%w: hook %s: %v", agent.ErrPlugin, comp.Name, err)
			}
			hookSpecs = append(hookSpecs, specs...)
		case KindCommand, KindAgent:
			d, err := ParseDefinition(comp)
			if err != nil {
				return fmt.Errorf("%w: %s: %v", agent.ErrPlugin, comp.Name, err)
			}
			if d.Kind == KindAgent && d.Name == "grape" {
				return fmt.Errorf("%w: incompatible plugin agent %q", agent.ErrPlugin, d.Name)
			}
			defs = append(defs, d)
		case KindMCP:
			if seenMCP[comp.Path] {
				continue
			}
			seenMCP[comp.Path] = true
			raw, err := os.ReadFile(comp.Path)
			if err != nil {
				return fmt.Errorf("%w: mcp %s: %v", agent.ErrPlugin, comp.Name, err)
			}
			servers, err := mcp.ParseClaudeConfig(raw, comp.Path)
			if err != nil {
				return fmt.Errorf("%w: mcp %s: %v", agent.ErrPlugin, comp.Name, err)
			}
			mcpServers = append(mcpServers, servers...)
		}
	}

	candidateEnabled := cloneRecord(staged)
	candidateEnabled.Enabled = true
	if policy == nil {
		if _, err := Resolve([]Record{candidateEnabled}, "error"); err != nil {
			return err
		}
		if len(candidateSkillRoots) > 0 {
			if _, err := skill.Discover("error", candidateSkillRoots...); err != nil {
				return err
			}
		}
		return nil
	}

	conflictPolicy := policy.Config.Plugins.Conflict
	if conflictPolicy == "" {
		conflictPolicy = "error"
	}
	validationRecords := buildValidationRecords(before, candidateEnabled, policy.Config.Plugins.Enabled)
	resolved, err := Resolve(validationRecords, conflictPolicy)
	if err != nil {
		return err
	}
	var skillRoots []string
	for _, p := range policy.Config.Skills.Paths {
		if strings.TrimSpace(p) != "" {
			skillRoots = append(skillRoots, p)
		}
	}
	for _, comp := range resolved.Components {
		if comp.Kind == KindSkill {
			skillRoots = append(skillRoots, comp.Path)
		}
	}
	if len(skillRoots) > 0 {
		if _, err := skill.Discover(conflictPolicy, skillRoots...); err != nil {
			return err
		}
	}

	builtins := policy.BuiltinTools
	if len(builtins) == 0 {
		builtins = defaultBuiltinTools
	}
	for _, d := range defs {
		if d.Kind != KindAgent {
			continue
		}
		if policy.FixedAgent || d.Name == "grape" || slices.Contains(policy.ReservedAgents, d.Name) {
			return fmt.Errorf("%w: conflicting plugin agent %q", agent.ErrPlugin, d.Name)
		}
		grantKey := d.Plugin + "/" + d.Name
		for _, toolName := range d.Tools {
			customCount := 0
			for _, granted := range policy.PluginTools[grantKey] {
				if granted == toolName {
					customCount++
				}
			}
			if slices.Contains(policy.Config.Plugins.AllowBuiltinTools[grantKey], toolName) {
				if customCount > 0 || policy.Config.Workspace.DisableCodingTools {
					return fmt.Errorf("%w: %w: ambiguous or disabled builtin %q for agent %s", agent.ErrPlugin, agent.ErrPermissionDenied, toolName, d.Name)
				}
				if !slices.Contains(builtins, toolName) {
					return fmt.Errorf("%w: unknown builtin %q for agent %s", agent.ErrPlugin, toolName, d.Name)
				}
				continue
			}
			if customCount != 1 {
				return fmt.Errorf("%w: %w: agent %s requires a unique grant for %s", agent.ErrPlugin, agent.ErrPermissionDenied, d.Name, toolName)
			}
		}
	}

	if len(hookSpecs) > 0 {
		hookKey := manifest.Name + "/hooks"
		if !slices.Contains(policy.Config.Hooks.Allow, hookKey) {
			return fmt.Errorf("%w: %w: hook %q is not allowed", agent.ErrPlugin, agent.ErrPermissionDenied, hookKey)
		}
	}

	for _, server := range mcpServers {
		pluginKey := manifest.Name + "/" + server.Name
		grant, ok := policy.Config.MCP.AllowPluginServers.Get(pluginKey)
		if !ok {
			return fmt.Errorf("%w: %w: mcp server %q is not allowed", agent.ErrPlugin, agent.ErrPermissionDenied, pluginKey)
		}
		if isMCPStdio(server) {
			if strings.TrimSpace(server.Command) == "" {
				return fmt.Errorf("%w: stdio mcp server %q has no command", agent.ErrPlugin, pluginKey)
			}
			if grant.Trust != "host" {
				return fmt.Errorf("%w: %w: stdio mcp server %q requires trust: host", agent.ErrPlugin, agent.ErrPermissionDenied, pluginKey)
			}
		}
		hp := mcp.HeaderPolicy{Plugin: true, AllowEnv: map[string]struct{}{}}
		for _, envName := range policy.Config.MCP.PluginEnvAllow[pluginKey] {
			hp.AllowEnv[envName] = struct{}{}
		}
		if err := mcp.CheckRef(server.CredentialRef, hp); err != nil {
			return fmt.Errorf("%w: %w: mcp server %q: %v", agent.ErrPlugin, agent.ErrPermissionDenied, pluginKey, err)
		}
		headerKeys := make([]string, 0, len(server.Headers))
		for k := range server.Headers {
			headerKeys = append(headerKeys, k)
		}
		sort.Strings(headerKeys)
		for _, k := range headerKeys {
			if err := mcp.CheckRef(server.Headers[k], hp); err != nil {
				return fmt.Errorf("%w: %w: mcp server %q header %s: %v", agent.ErrPlugin, agent.ErrPermissionDenied, pluginKey, k, err)
			}
		}
	}
	return nil
}

func buildValidationRecords(before map[string]Record, candidateEnabled Record, enabledFilter []string) []Record {
	var allow map[string]bool
	if len(enabledFilter) > 0 {
		allow = make(map[string]bool, len(enabledFilter))
		for _, name := range enabledFilter {
			allow[name] = true
		}
	}
	out := make([]Record, 0, len(before)+1)
	for _, rec := range before {
		if rec.Name == candidateEnabled.Name {
			continue
		}
		cp := cloneRecord(rec)
		if allow != nil {
			cp.Enabled = cp.Enabled && allow[cp.Name]
		}
		out = append(out, cp)
	}
	out = append(out, candidateEnabled)
	return out
}

func isMCPStdio(server mcp.Server) bool {
	switch strings.ToLower(strings.TrimSpace(server.Transport)) {
	case "sse", "streamable", "streamable_http", "http":
		return false
	case "stdio":
		return true
	default:
		return strings.TrimSpace(server.URL) == ""
	}
}

func cloneRecord(rec Record) Record {
	rec.Components = slices.Clone(rec.Components)
	return rec
}
