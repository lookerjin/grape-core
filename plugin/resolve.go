package plugin

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// ComponentID uniquely identifies one discovered component across installed
// plugins. Its canonical string form is "<plugin>/<kind>/<name>".
type ComponentID struct {
	Plugin string `json:"plugin" yaml:"plugin"`
	Kind   Kind   `json:"kind" yaml:"kind"`
	Name   string `json:"name" yaml:"name"`
}

// String returns the canonical "<plugin>/<kind>/<name>" identifier.
func (id ComponentID) String() string {
	if id.Plugin == "" || id.Kind == "" || id.Name == "" {
		return ""
	}
	return id.Plugin + "/" + string(id.Kind) + "/" + id.Name
}

// Valid reports whether id has a valid plugin segment, supported kind, and name.
func (id ComponentID) Valid() bool {
	if id.Plugin == "" || strings.TrimSpace(id.Plugin) != id.Plugin || id.Plugin == "." || id.Plugin == ".." || strings.ContainsAny(id.Plugin, `/\`) {
		return false
	}
	if !ValidKind(id.Kind) {
		return false
	}
	return id.Name != "" && strings.TrimSpace(id.Name) == id.Name
}

// ValidKind reports whether kind is one of the supported plugin component kinds.
func ValidKind(kind Kind) bool {
	switch kind {
	case KindSkill, KindMCP, KindHook, KindRule, KindCommand, KindAgent:
		return true
	default:
		return false
	}
}

// ParseComponentID parses a canonical "<plugin>/<kind>/<name>" component identifier.
func ParseComponentID(raw string) (ComponentID, error) {
	parts := strings.SplitN(raw, "/", 3)
	if len(parts) != 3 {
		return ComponentID{}, fmt.Errorf("invalid plugin component id %q: expected <plugin>/<kind>/<name>", raw)
	}
	id := ComponentID{
		Plugin: parts[0],
		Kind:   Kind(parts[1]),
		Name:   parts[2],
	}
	if !id.Valid() {
		return ComponentID{}, fmt.Errorf("invalid plugin component id %q", raw)
	}
	return id, nil
}

// ComponentRef returns the stable ComponentID for comp owned by pluginName.
func ComponentRef(pluginName string, comp Component) ComponentID {
	if pluginName == "" {
		pluginName = comp.Plugin
	}
	name := comp.Name
	if pluginName != "" && (comp.Kind == KindHook || comp.Kind == KindMCP) {
		name = strings.TrimPrefix(name, pluginName+"/")
	}
	return ComponentID{
		Plugin: pluginName,
		Kind:   comp.Kind,
		Name:   name,
	}
}

// ComponentID returns the stable ComponentID for c using c.Plugin.
func (c Component) ComponentID() ComponentID {
	return ComponentRef(c.Plugin, c)
}

// ComponentReason explains why a discovered component is inactive in a snapshot.
// An empty value means the component is active.
type ComponentReason string

const (
	ReasonActive            ComponentReason = ""
	ReasonPluginDisabled    ComponentReason = "plugin_disabled"
	ReasonComponentDisabled ComponentReason = "component_disabled"
	ReasonConflictShadowed  ComponentReason = "conflict_shadowed"
	ReasonUnauthorizedHook  ComponentReason = "unauthorized_hook"
	ReasonUnauthorizedMCP   ComponentReason = "unauthorized_mcp"
	ReasonUntrustedMCPHost  ComponentReason = "untrusted_mcp_host"
)

// ComponentStatus describes one discovered component in a resolved snapshot.
type ComponentStatus struct {
	ID            ComponentID     `json:"id"`
	Plugin        string          `json:"plugin"`
	Kind          Kind            `json:"kind"`
	Name          string          `json:"name"`
	Path          string          `json:"path"`
	PluginEnabled bool            `json:"plugin_enabled"`
	Selected      bool            `json:"selected"`
	Enabled       bool            `json:"enabled"`
	Reason        ComponentReason `json:"reason,omitempty"`
}

// ResolveOptions configures plugin and component selection, conflict handling,
// and optional authorization checks for one deterministic snapshot.
type ResolveOptions struct {
	// Policy is "error" (default), "earliest", or "latest".
	Policy string
	// EnabledPlugins, when non-empty, restricts active plugins to these names.
	EnabledPlugins []string
	// Components sets per-component enable/disable overrides keyed by
	// "<plugin>/<kind>/<name>". Omitted entries inherit parent plugin state.
	// A disabled parent plugin always takes precedence over an explicit true.
	Components map[string]bool
	// Authorize, when non-nil, checks whether a selected, conflict-winning
	// component is authorized to activate. Returning a non-empty reason keeps
	// the component inactive with that reason. Returning an error aborts resolution.
	Authorize func(Component) (ComponentReason, error)
}

// Status looks up one component status by its stable ComponentID.
func (r Resolved) Status(id ComponentID) (ComponentStatus, bool) {
	for _, st := range r.Statuses {
		if st.ID == id {
			return st, true
		}
	}
	return ComponentStatus{}, false
}

// ResolveWithOptions evaluates all installed records under opts and returns
// one consistent snapshot containing active plugins, active components, and
// per-component discovery statuses with inactive reasons.
func ResolveWithOptions(records []Record, opts ResolveOptions) (Resolved, error) {
	policy := opts.Policy
	if policy == "" {
		policy = "error"
	}
	switch policy {
	case "error", "earliest", "latest":
	default:
		return Resolved{}, fmt.Errorf("unknown conflict policy %q", policy)
	}
	overrides := make(map[ComponentID]bool, len(opts.Components))
	for raw, enabled := range opts.Components {
		id, err := ParseComponentID(raw)
		if err != nil {
			return Resolved{}, err
		}
		overrides[id] = enabled
	}
	var allowPlugins map[string]bool
	if len(opts.EnabledPlugins) > 0 {
		allowPlugins = make(map[string]bool, len(opts.EnabledPlugins))
		for _, name := range opts.EnabledPlugins {
			allowPlugins[name] = true
		}
	}

	sortedRecords := make([]Record, len(records))
	for i, rec := range records {
		rec.Components = slices.Clone(rec.Components)
		sortedRecords[i] = rec
	}
	slices.SortFunc(sortedRecords, func(a, b Record) int { return cmp.Compare(a.Name, b.Name) })

	type winnerEntry struct {
		comp      Component
		statusIdx int
	}
	var (
		enabledPlugins []Record
		statuses       []ComponentStatus
		winners        []winnerEntry
		seen           = map[string]int{} // conflict key -> index in winners
	)

	for _, rec := range sortedRecords {
		pluginEnabled := rec.Enabled
		if allowPlugins != nil {
			pluginEnabled = pluginEnabled && allowPlugins[rec.Name]
		}
		if pluginEnabled {
			enabledCopy := rec
			enabledCopy.Enabled = true
			enabledPlugins = append(enabledPlugins, enabledCopy)
		}
		comps := slices.Clone(rec.Components)
		slices.SortFunc(comps, compareComponent)
		for _, comp := range comps {
			comp.Plugin = rec.Name
			id := ComponentRef(rec.Name, comp)
			st := ComponentStatus{
				ID:            id,
				Plugin:        rec.Name,
				Kind:          comp.Kind,
				Name:          comp.Name,
				Path:          comp.Path,
				PluginEnabled: pluginEnabled,
			}
			if !pluginEnabled {
				st.Reason = ReasonPluginDisabled
				statuses = append(statuses, st)
				continue
			}
			if override, ok := overrides[id]; ok && !override {
				st.Reason = ReasonComponentDisabled
				statuses = append(statuses, st)
				continue
			}
			st.Selected = true
			statusIdx := len(statuses)
			statuses = append(statuses, st)

			key := string(comp.Kind) + "\x00" + comp.Name
			prevWinnerIdx, conflict := seen[key]
			if !conflict {
				seen[key] = len(winners)
				winners = append(winners, winnerEntry{comp: comp, statusIdx: statusIdx})
				continue
			}
			prev := winners[prevWinnerIdx]
			switch policy {
			case "error":
				return Resolved{}, fmt.Errorf("%w: %s %s from %s and %s", ErrConflict, comp.Kind, comp.Name, prev.comp.Path, comp.Path)
			case "earliest":
				statuses[statusIdx].Reason = ReasonConflictShadowed
			case "latest":
				statuses[prev.statusIdx].Reason = ReasonConflictShadowed
				winners[prevWinnerIdx] = winnerEntry{comp: comp, statusIdx: statusIdx}
			}
		}
	}

	slices.SortFunc(winners, func(a, b winnerEntry) int {
		return compareComponent(a.comp, b.comp)
	})
	var components []Component
	for _, w := range winners {
		if opts.Authorize != nil {
			reason, err := opts.Authorize(w.comp)
			if err != nil {
				return Resolved{}, err
			}
			if reason != ReasonActive {
				statuses[w.statusIdx].Enabled = false
				statuses[w.statusIdx].Reason = reason
				continue
			}
		}
		statuses[w.statusIdx].Enabled = true
		statuses[w.statusIdx].Reason = ReasonActive
		components = append(components, w.comp)
	}

	slices.SortFunc(statuses, func(a, b ComponentStatus) int {
		if c := cmp.Compare(a.Plugin, b.Plugin); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return cmp.Compare(a.ID.Name, b.ID.Name)
	})

	return Resolved{
		Plugins:    enabledPlugins,
		Components: components,
		Statuses:   statuses,
	}, nil
}

func compareComponent(a, b Component) int {
	if c := cmp.Compare(a.Kind, b.Kind); c != 0 {
		return c
	}
	return cmp.Compare(a.Name, b.Name)
}
