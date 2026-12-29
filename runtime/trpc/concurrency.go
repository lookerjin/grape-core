package trpcruntime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lookerjin/grape-core/agent"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/tool"
)

var builtinWorkspaceToolNames = []string{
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

var skillToolNames = []string{
	"skill_load",
	"skill_list_docs",
	"skill_select_docs",
	"skill_run",
	"skill_exec",
	"skill_write_stdin",
	"skill_poll_session",
	"skill_kill_session",
}

func cloneConcurrencyConfig(in tool.ConcurrencyConfig) tool.ConcurrencyConfig {
	out := tool.ConcurrencyConfig{MaxConcurrency: in.MaxConcurrency}
	if len(in.Groups) == 0 {
		return out
	}
	out.Groups = make([]tool.ConcurrencyGroup, len(in.Groups))
	for i, group := range in.Groups {
		out.Groups[i] = tool.ConcurrencyGroup{
			ToolNames: slices.Clone(group.ToolNames),
			Limit:     group.Limit,
		}
	}
	return out
}

func hasConcurrencyConfig(cfg tool.ConcurrencyConfig) bool {
	return cfg.MaxConcurrency != 0 || len(cfg.Groups) > 0
}

// isReadOnlySubagent conservatively reports whether spec and every nested
// static subagent in its subtree can only perform Core-classified read
// operations. It returns false whenever executable skills, external ToolSets,
// trusted/opaque tools, or non-read tools exist anywhere in the subtree.
func (rt *Runtime) isReadOnlySubagent(spec SubagentSpec) bool {
	if rt == nil || !rt.cfg.KnowledgeOnly() {
		return false
	}
	if len(spec.ToolSets) > 0 {
		return false
	}
	for _, item := range spec.Tools {
		if item == nil {
			return false
		}
		decl := item.Declaration()
		if decl == nil || decl.Name == "" {
			return false
		}
		if t, ok := adapted(item); ok && !t.trusted && t.kind == "read" {
			continue
		}
		if rt.allowNestedRead(spec.Name, decl.Name) {
			continue
		}
		return false
	}
	for _, ts := range spec.ToolSpecs {
		if ts.Tool == nil {
			continue
		}
		if ts.Trusted {
			return false
		}
		t, ok := adapted(ts.Tool)
		if !ok || t.trusted || t.kind != "read" {
			return false
		}
	}
	for _, child := range spec.Subagents {
		if !rt.isReadOnlySubagent(child) {
			return false
		}
	}
	return true
}

func (rt *Runtime) validateSubagentConcurrency(fixed trpcagent.Agent) error {
	if fixed != nil && hasConcurrencyConfig(rt.subagentConcurrency) {
		return agent.Invalid("subagent_concurrency", errors.New("SubagentConcurrency requires Core-built agents and cannot be combined with FixedAgent"))
	}
	rootOther := make(map[string]struct{})
	if !rt.cfg.Workspace.DisableCodingTools {
		for _, name := range builtinWorkspaceToolNames {
			rootOther[name] = struct{}{}
		}
	}
	if rt.cfg.Memory.Enabled {
		rootOther["memory_recall"] = struct{}{}
	}
	addToolNames(rootOther, rt.tools)
	addSpecToolNames(rootOther, rt.specs)
	addToolNames(rootOther, rt.trustedTools)
	for _, name := range skillToolNames {
		rootOther[name] = struct{}{}
	}
	if err := rt.validateConcurrencyScope("subagent_concurrency", rt.subagentConcurrency, rt.subagents, false, rootOther); err != nil {
		return err
	}
	return rt.validateNestedConcurrency("subagent_concurrency", rt.subagents)
}

func (rt *Runtime) validateNestedConcurrency(scope string, specs []SubagentSpec) error {
	for _, spec := range specs {
		childScope := scope + "." + spec.Name
		other := make(map[string]struct{})
		addToolNames(other, spec.Tools)
		addSpecToolNames(other, spec.ToolSpecs)
		for _, name := range skillToolNames {
			other[name] = struct{}{}
		}
		if err := rt.validateConcurrencyScope(childScope, spec.SubagentConcurrency, spec.Subagents, len(spec.ToolSets) > 0, other); err != nil {
			return err
		}
		if err := rt.validateNestedConcurrency(childScope, spec.Subagents); err != nil {
			return err
		}
	}
	return nil
}

func (rt *Runtime) validateConcurrencyScope(
	scope string,
	cfg tool.ConcurrencyConfig,
	children []SubagentSpec,
	hasExternalToolSets bool,
	nonSubagentNames map[string]struct{},
) error {
	if !hasConcurrencyConfig(cfg) {
		return nil
	}
	if cfg.MaxConcurrency < 0 {
		return agent.Invalid(scope, fmt.Errorf("max_concurrency must be non-negative, got %d", cfg.MaxConcurrency))
	}
	if hasExternalToolSets {
		return agent.Invalid(scope, errors.New("SubagentConcurrency cannot be combined with external ToolSets on the owning agent"))
	}
	if !rt.cfg.KnowledgeOnly() {
		return agent.Invalid(scope, errors.New("SubagentConcurrency requires skills.knowledge_only to be true"))
	}
	byName := make(map[string]SubagentSpec, len(children))
	for _, child := range children {
		if _, dup := byName[child.Name]; dup {
			return agent.Invalid(scope, fmt.Errorf("duplicate sibling subagent %q", child.Name))
		}
		byName[child.Name] = child
	}
	if len(cfg.Groups) == 0 {
		var roNames []string
		for _, child := range children {
			if !rt.isReadOnlySubagent(child) {
				continue
			}
			if _, collides := nonSubagentNames[child.Name]; collides {
				return agent.Invalid(scope, fmt.Errorf("subagent %q collides with a non-subagent tool on the same agent", child.Name))
			}
			roNames = append(roNames, child.Name)
		}
		if len(roNames) == 0 {
			return agent.Invalid(scope, errors.New("no read-only static subagents available for SubagentConcurrency"))
		}
		return nil
	}
	seen := make(map[string]struct{})
	for i, group := range cfg.Groups {
		if group.Limit <= 0 {
			return agent.Invalid(scope, fmt.Errorf("group %d limit must be positive, got %d", i, group.Limit))
		}
		if len(group.ToolNames) == 0 {
			return agent.Invalid(scope, fmt.Errorf("group %d must list at least one subagent", i))
		}
		for _, name := range group.ToolNames {
			if name == "" || strings.TrimSpace(name) != name {
				return agent.Invalid(scope, fmt.Errorf("group %d contains invalid tool name %q", i, name))
			}
			if _, dup := seen[name]; dup {
				return agent.Invalid(scope, fmt.Errorf("subagent %q appears in multiple concurrency group entries", name))
			}
			seen[name] = struct{}{}
			child, ok := byName[name]
			if !ok {
				return agent.Invalid(scope, fmt.Errorf("unknown direct static subagent %q in group %d", name, i))
			}
			if _, collides := nonSubagentNames[name]; collides {
				return agent.Invalid(scope, fmt.Errorf("subagent %q collides with a non-subagent tool on the same agent", name))
			}
			if !rt.isReadOnlySubagent(child) {
				return agent.Invalid(scope, fmt.Errorf("subagent %q is not a read-only subtree", name))
			}
		}
	}
	return nil
}

// compileConcurrencyConfig builds the effective tRPC tool.ConcurrencyConfig for
// one owning agent. Verified read-only sibling subagents keep their configured
// parallel groups and optional overall cap; every other direct tool on the
// owning agent (including non-read-only subagents, unselected subagents,
// workspace tools, managed MCP tools, and skill tools) is placed in a single
// Limit: 1 serial group so non-parallel tools never overlap with each other.
func (rt *Runtime) compileConcurrencyConfig(
	ctx context.Context,
	cfg tool.ConcurrencyConfig,
	children []SubagentSpec,
	directTools []tool.Tool,
	mcpSets []tool.ToolSet,
	hasSkills bool,
) (tool.ConcurrencyConfig, bool, error) {
	if !hasConcurrencyConfig(cfg) {
		return tool.ConcurrencyConfig{}, false, nil
	}
	compiled := tool.ConcurrencyConfig{MaxConcurrency: cfg.MaxConcurrency}
	parallelMembers := make(map[string]struct{})
	if len(cfg.Groups) > 0 {
		compiled.Groups = make([]tool.ConcurrencyGroup, 0, len(cfg.Groups)+1)
		for _, group := range cfg.Groups {
			compiled.Groups = append(compiled.Groups, tool.ConcurrencyGroup{
				ToolNames: slices.Clone(group.ToolNames),
				Limit:     group.Limit,
			})
			for _, name := range group.ToolNames {
				parallelMembers[name] = struct{}{}
			}
		}
	} else {
		var roNames []string
		for _, child := range children {
			if rt.isReadOnlySubagent(child) {
				roNames = append(roNames, child.Name)
				parallelMembers[child.Name] = struct{}{}
			}
		}
		if len(roNames) == 0 {
			return tool.ConcurrencyConfig{}, false, nil
		}
		compiled.Groups = make([]tool.ConcurrencyGroup, 0, 2)
		compiled.Groups = append(compiled.Groups, tool.ConcurrencyGroup{
			ToolNames: roNames,
			Limit:     cfg.MaxConcurrency,
		})
	}

	var serialNames []string
	serialSeen := make(map[string]struct{})
	addSerial := func(name string) {
		if name == "" {
			return
		}
		if _, ok := parallelMembers[name]; ok {
			return
		}
		if _, ok := serialSeen[name]; ok {
			return
		}
		serialSeen[name] = struct{}{}
		serialNames = append(serialNames, name)
	}

	for _, set := range mcpSets {
		if set == nil {
			continue
		}
		setName := set.Name()
		for _, item := range set.Tools(ctx) {
			if item == nil || item.Declaration() == nil {
				continue
			}
			eff := item.Declaration().Name
			if setName != "" {
				eff = setName + "_" + eff
			}
			if _, collides := parallelMembers[eff]; collides {
				return tool.ConcurrencyConfig{}, false, agent.Invalid("subagent_concurrency", fmt.Errorf("MCP tool %q collides with parallel subagent", eff))
			}
			addSerial(eff)
		}
	}
	for _, item := range directTools {
		if item == nil || item.Declaration() == nil {
			continue
		}
		addSerial(item.Declaration().Name)
	}
	if hasSkills {
		for _, name := range skillToolNames {
			addSerial(name)
		}
	}
	if len(serialNames) > 0 {
		compiled.Groups = append(compiled.Groups, tool.ConcurrencyGroup{
			ToolNames: serialNames,
			Limit:     1,
		})
	}
	return compiled, true, nil
}

func addToolNames(dst map[string]struct{}, items []tool.Tool) {
	for _, item := range items {
		if item == nil || item.Declaration() == nil || item.Declaration().Name == "" {
			continue
		}
		dst[item.Declaration().Name] = struct{}{}
	}
}

func addSpecToolNames(dst map[string]struct{}, specs []ToolSpec) {
	for _, spec := range specs {
		if spec.Tool == nil || spec.Tool.Declaration() == nil || spec.Tool.Declaration().Name == "" {
			continue
		}
		dst[spec.Tool.Declaration().Name] = struct{}{}
	}
}
